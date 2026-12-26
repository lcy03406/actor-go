package actor

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"time"
)

type ActorControl struct {
	ctx         context.Context
	alogger     *slog.Logger
	ilogger     *slog.Logger
	from        From
	fromSeq     func(From) From //生成一个新的唯一请求ID
	traceSend   TraceOption
	mgr         *Manager
	cancel      func()
	timerFn     func(i *timerStub) func()
	active      bool   // Actor 运行状态：true=激活，false=空闲。 spawn 时默认为 false，由用户调用 Open 翻转为 true。
	OnQuit      func() //用户注册，退出时框架调用
	timers      map[TimerId]timerItem
	timerId     TimerId
	postpone    []postponeItem
	postponeSet map[any]struct{}
	// postponeTimer 延后队列的兜底 flush 定时器（见 armPostponeFlush）：
	// 队列非空时武装，保证不发消息的 actor 也能周期性重试。
	postponeTimer TimerId
	// selfId 本控制块所属 Actor 的身份（定时器日志的 from 用；测试作用域为受测实体 id）。
	selfId ActorIdBase
	// 以下三个字段是可替换的外部边界（生产恒为 nil，走默认实现；测试作用域安装可控实现）：
	//   - transport：出站投递（Post / Call / Multicast / Broadcast），见 transport；
	//   - sched：定时器调度（Timer / StopTimer），见 timerScheduler；
	//   - sleepFn：ACall 忙重试的退避等待（生产按 ctx 真实等待，测试可推进虚拟钟）。
	transport transport
	sched     timerScheduler
	sleepFn   func(ctx context.Context, d time.Duration)
}

// transport 是 ActorControl 的出站投递边界。
// 生产为 nil（APost/ACall/... 直接走 Manager 泛型路由 FPost/FCall/FMulticast/FBroadcast）；
// 测试作用域（TestControl）安装拦截实现来记录、脚本化或回环投递。
// 它只替换"投递出去"这一步：延后队列、忙重试、错误分类、From 序号等仍是 ActorControl 的真实逻辑。
type transport interface {
	post(from From, target any, req any, once bool) error
	call(ctx context.Context, from From, target any, req any) (any, error)
	multicast(from From, targets []any, req any, once bool) []error
	broadcast(from From, req any) (int, error)
}

// timerScheduler 是 ActorControl 的定时边界（墙钟）。
// 生产为 nil（time.AfterFunc 到期后向 Actor 邮箱投递 timerInvoke，由 run goroutine 串行执行）；
// 测试作用域安装虚拟调度器，在 FireDue 时同步调用同一落点 fireTimer。
type timerScheduler interface {
	AfterFunc(d time.Duration, fn func()) timerHandle
}

// timerHandle 调度器返回的取消句柄（等价 *time.Timer 的 Stop）。
type timerHandle interface {
	Stop() bool
}

type timerItem struct {
	stub *timerStub
	stop func() bool
	from From
	name string
}

type postponeItem struct {
	id any // 目标 Actor ID（必须可比较，如 string, int, uint64）
	fn func() error
}

// postponeFlushInterval 延后队列的兜底 flush 周期。
//
// 队列的常规重试入口是发送方下一次 APost/ACall/AMulticast（poseponePost），
// 但长期不发消息的 actor 会把队列压到本次生命周期结束；本定时器是这条路径的兜底。
const postponeFlushInterval = 100 * time.Millisecond

// newFromSeq 构造控制块的 From 序号生成器：ReqSeq = <actorName>.<递增序号>，
// Origin 缺省沿用调用方传入的 Origin（顶层消息即以 ReqSeq 为 Origin）。
// 生产 Actor（newActorContext）与测试作用域（NewTestControl）共用，保证两侧序号形态一致。
func newFromSeq(actorName string) func(From) From {
	seqCounter := new(int)
	return func(f From) From {
		*seqCounter++
		reqSeq := actorName + "." + strconv.Itoa(*seqCounter)
		origin := f.Origin
		if origin == "" {
			origin = reqSeq
		}
		return From{Origin: origin, ReqSeq: reqSeq}
	}
}

// controlBase 是构造 ActorControl 的公共底座字段：生产（newActorContext）与测试作用域
// （NewTestControl）都经 newControlBase 起手，避免两处各写字面量导致初始化字段漂移
// （如 traceSend 被遗漏）。可替换边界（transport / sched / sleepFn / timerFn）由调用方
// 在拿到控制块后按形态补齐。
type controlBase struct {
	ctx     context.Context
	logger  *slog.Logger
	fromSeq func(From) From
	trace   TraceOption
	mgr     *Manager
	cancel  func()
	selfId  ActorIdBase
}

func newControlBase(in controlBase) ActorControl {
	return ActorControl{
		ctx:       in.ctx,
		alogger:   in.logger,
		ilogger:   in.logger,
		fromSeq:   in.fromSeq,
		traceSend: in.trace,
		mgr:       in.mgr,
		cancel:    in.cancel,
		selfId:    in.selfId,
	}
}

func (a *ActorControl) clear() {
	// 退出前最后一次 flush：延后队列挂在**本次生命周期**的 ActorControl 上（下次
	// spawn 是新生命周期，按语义不自动重发），ctx 一丢队列就消失。因此这里是队列的
	// 唯一终局出口，发不出去的部分必须逐条告警——否则消息静默消失、调用方无从感知。
	a.flushPostpone()
	for len(a.timers) > 0 {
		for id, timer := range a.timers {
			if timer.stop != nil {
				timer.stop()
			}
			delete(a.timers, id)
		}
	}
	// 先执行 OnQuit，再取消 ctx：退出钩子（如 grain 退出落盘）需要 context 尚未取消
	// 才能完成清理 I/O。cancel 用 defer 兜底，即使 OnQuit panic 也能保证 ctx 被取消。
	defer func() {
		if a.cancel != nil {
			a.cancel()
		}
	}()
}

func (a *ActorControl) Context() context.Context {
	return a.ctx
}

// Logger 返回 Actor 的日志记录器。
func (a *ActorControl) Logger() *slog.Logger {
	return a.ilogger
}

// InvokeLogger 设置一次调用的日志记录器。
func (a *ActorControl) invokeLogger(from From) {
	a.from = from
	a.ilogger = a.alogger.With("from", from)
}

// InvokeLogger 设置Actor日志记录器，取消一次调用的日志记录器。
func (a *ActorControl) resetLogger() {
	a.ilogger = a.alogger
}

// Manager 返回 Actor 系统顶层 Manager，用于跨 Group 的 Actor 通信。
// 通过 Manager 可以向其他 Group 的 Actor 发送 Post/Call/Broadcast 消息。
//
// 示例：
//
//	// 在 Player handler 中向 Room Actor 发送消息
//	roomId := room.RoomId{RoomId: 123}
//	actor.Post(ctx.Manager(), roomId, &room.JoinRoom{PlayerId: ctx.Id().String()})
func (a *ActorControl) Manager() *Manager {
	return a.mgr
}

func (a *ActorControl) PushOnQuit(fn func()) {
	if fn == nil {
		return
	}
	old := a.OnQuit
	if old == nil {
		a.OnQuit = fn
		return
	}
	a.OnQuit = func() {
		fn()
		old()
	}
}

// Quit 请求 Actor 退出：置 active=false（回到空闲态）。
// 与 Open 对称——两者都只翻转 active 标记（Open: false→true，Quit: true→false），
// 真正的 actorWake/actorIdle 由 run goroutine 在 handler 返回后比较状态跳变统一结算。
// 由于 active 跳变（true→false），结算时必然触发一次 actorIdle，使 actor 回到 idle 池。
//
// 当前正在执行的 handler 会正常执行完毕，已在 mailbox 中的后续消息会以 ActorClosedError 失败。
func (a *ActorControl) Quit() {
	a.active = false
}

// Active 返回当前 active 标记（Open 置 true，Quit 置 false）。
// 生产 run goroutine 据此结算 actorWake / actorIdle；测试作用域用它断言生命周期翻转。
func (a *ActorControl) Active() bool {
	return a.active
}

// Open 将 Actor 置为活跃状态，与 Quit 相对：置 active=true（离开空闲态）。
//
// Open/Quit 都只设置 active 标记，不直接操作 idle 计数。
// 真正的 actorWake/actorIdle 由 run goroutine 在 handler 返回后
// 通过比较处理前后的 active 状态统一结算（settle），这样：
//   - Open 与 Quit 完全对称（各自只在状态跳变时触发一次计数变化）；
//   - 不存在 spawn 场景下的补偿分支与重复计数。
//
// Actor 在处理 spawn 消息前默认空闲（active=false，不占用运行资源）。
// 用户需要在 spawn/serve 回调中显式调用 Open（或 grain.State.Activate）
// 来激活 Actor，使其进入持续运行态。
//
// 若不调用 Open（且不调用 Quit），Actor 处理完当前消息后保持空闲状态，
// 按已有逻辑处理下一条可 spawn 消息或空闲销毁。
func (a *ActorControl) Open() {
	a.active = true
}

// Timer 在指定延迟后向 Actor 自身发送回调，返回可取消的 Timer Id。
//
// 定时器记账（id 分配 / timers 表 / StopTimer / 到期存续校验 / 日志 from / panic 捕获）
// 全部是本方法 + fireTimer 的真实逻辑；可替换的只有"墙钟调度"这一步：
// 生产走 time.AfterFunc + 邮箱 timerInvoke，测试作用域走虚拟调度器（sched != nil）。
func (a *ActorControl) Timer(name string, d time.Duration, fn func()) TimerId {
	if a.timers == nil {
		a.timers = make(map[TimerId]timerItem)
	}
	// 从 timerId+1 开始线性探查下一个空位；到达 math.MaxInt 后回绕到 1，
	// 避免 id++ 溢出到 math.MinInt。若回绕一圈仍无空位（理论上不可能，
	// 因为 timer 数量恒等于已注册槽位数），则退回 timerId+1 兜底，杜绝无限循环。
	id := a.timerId + 1
	if id == math.MaxInt {
		id = 1
	}
	start := id
	for {
		if _, ok := a.timers[id]; !ok {
			break
		}
		if id == math.MaxInt {
			id = 1
		} else {
			id++
		}
		if id == start {
			// 整轮探查无空位，强制复用起始位（理论上不可达，仅作防御）。
			break
		}
	}
	a.timerId = id
	from := a.fromSeq(a.from)
	i := &timerStub{fn: fn, id: id}
	var stop func() bool
	if a.sched != nil {
		stop = a.sched.AfterFunc(d, func() { a.fireTimer(i) }).Stop
	} else {
		t := time.AfterFunc(d, a.timerFn(i))
		stop = t.Stop
	}
	a.timers[id] = timerItem{stub: i, stop: stop, from: from, name: name}
	a.ilogger.Debug("timer start", "next", from, "timer", name, "id", id)
	return id
}

// fireTimer 是定时器到期的统一落点：生产由 timerInvoke.Invoke 在 Actor 邮箱内调用，
// 测试作用域由虚拟调度器调用。存续校验 / 日志 from / panic 捕获在此共用一份。
func (a *ActorControl) fireTimer(i *timerStub) {
	item, ok := a.timers[i.id]
	if !ok || item.stub != i {
		return
	}
	delete(a.timers, i.id)
	defer func() {
		if r := recover(); r != nil {
			a.ilogger.Warn("timer invoke panic", "id", a.selfId, "panic", r)
		}
		a.resetLogger()
	}()
	a.invokeLogger(makeFromBase(a.selfId, "timer."+i.id.String()))
	i.fn()
}

// StopTimer 取消定时器，返回true表示成功取消，false表示已经触发了或ID不存在
func (a *ActorControl) StopTimer(timerId TimerId) bool {
	if a.timers == nil {
		return false
	}
	timer, ok := a.timers[timerId]
	if !ok {
		return false
	}
	if timer.stop != nil {
		timer.stop() // 不用管 Stop 结果，即使取消失败也没事
	}
	delete(a.timers, timerId) // 只要从 map 里拿掉，就不会执行 Handler 回调函数
	a.ilogger.Debug("timer stop", "next", timer.from, "timer", timer.name, "id", timerId)
	return true
}

func (a *ActorControl) poseponePost() {
	if len(a.postpone) == 0 {
		return
	}

	// 1. 取出所有待处理项，并清空队列（切断底层数组共享，防止嵌套 append 覆盖）
	list := a.postpone
	a.postpone = nil

	// 2. 遍历执行，并收集仍需重试的项
	newPostpone := make([]postponeItem, 0, len(list))
	newSet := make(map[any]struct{})

	for _, item := range list {
		err := item.fn()
		if _, ok := err.(*ActorBusyError); ok {
			// 仍繁忙：保留
			newPostpone = append(newPostpone, item)
			newSet[item.id] = struct{}{}
		}
		// 成功或其他不可恢复错误：不保留，即从集合中移除该 ID
	}

	// 3. 原子替换
	a.postpone = newPostpone
	a.postponeSet = newSet
	if len(newPostpone) == 0 {
		a.stopPostponeFlush()
	}
}

// flushPostpone 生命周期结束时的最后一次延后重试：尽最大努力把队列发完，仍
// 剩余的部分随本次生命周期一起消失，逐条 Error 告警。
//
// 调用点只有 clear()（Quit 与回到空闲池两条退出路径共用）——这是队列的终局，
// 不再续拍定时器。
func (a *ActorControl) flushPostpone() {
	a.stopPostponeFlush()
	if len(a.postpone) == 0 {
		return
	}
	a.poseponePost()
	for _, item := range a.postpone {
		a.ilogger.Error("postpone dropped: message never delivered", "target", item.id)
	}
	a.postpone = nil
	a.postponeSet = nil
}

// armPostponeFlush 武装延后队列的兜底 flush 定时器（幂等；队列排空后自动停止续拍）。
//
// 常规重试入口 poseponePost 只在发送方下一次发消息时被驱动，纯"最后一发"的 actor
// （如 Post 完立即 Quit 的死亡掉落路径）压根不会再发消息，队列将一直挂着直到生命
// 周期结束；本定时器把重试从"被动"变成"周期性主动"。
func (a *ActorControl) armPostponeFlush() {
	if a.postponeTimer != 0 || len(a.postpone) == 0 {
		return
	}
	a.postponeTimer = a.Timer("PostponeFlush", postponeFlushInterval, func() {
		a.postponeTimer = 0
		a.poseponePost()
		a.armPostponeFlush()
	})
}

// stopPostponeFlush 取消兜底 flush 定时器（队列已排空或生命周期结束）。
func (a *ActorControl) stopPostponeFlush() {
	if a.postponeTimer == 0 {
		return
	}
	a.StopTimer(a.postponeTimer)
	a.postponeTimer = 0
}

func appendPostpone[A ActorId, Q Request[A, R, Q0, R0], R PtrReply[R0], Q0 any, R0 any](a *ActorControl, id A, req Q) {
	fn := func() error {
		err := sendPost(a, a.fromSeq(a.from), id, req, false)
		if err != nil {
			a.ilogger.Warn("postpone fail", "err", err)
		}
		return err
	}
	a.postpone = append(a.postpone, postponeItem{id: id, fn: fn})
	if a.postponeSet == nil {
		a.postponeSet = make(map[any]struct{})
	}
	a.postponeSet[id] = struct{}{}
	a.armPostponeFlush()
}

func (a *ActorControl) hasPostpone(id any) bool {
	_, ok := a.postponeSet[id]
	return ok
}

// sendPost 是"立即投递一次 Post"的唯一出口：测试作用域装了 transport 则走它，
// 否则走生产路由 FPost。延后队列 / 忙判定 / 日志在调用方（APost 等）照常执行。
func sendPost[A ActorId, Q Request[A, R, Q0, R0], R PtrReply[R0], Q0 any, R0 any](a *ActorControl, from From, id A, req Q, once bool) error {
	if a.transport != nil {
		return a.transport.post(from, id, req, once)
	}
	return FPost(a.Manager(), a.ilogger, from, id, req)
}

// sendCall 是"发起一次 Call"的唯一出口：测试作用域走 transport（返回值按 R 断言），
// 否则走生产路由 FCall。重试 / 延后判定在 ACall 里照常执行。
func sendCall[A ActorId, Q Request[A, R, Q0, R0], R PtrReply[R0], Q0 any, R0 any](a *ActorControl, from From, id A, req Q) (R, error) {
	var zero R
	if a.transport == nil {
		return FCall(a.Context(), a.Manager(), a.ilogger, from, id, req)
	}
	v, err := a.transport.call(a.Context(), from, id, req)
	if err != nil {
		return zero, err
	}
	if v == nil {
		return zero, nil
	}
	r, ok := v.(R)
	if !ok {
		return zero, fmt.Errorf("actor: test transport call reply %T does not match %T", v, zero)
	}
	return r, nil
}

// sendMulticast 是"立即投递一次 Multicast"的唯一出口：测试作用域装了 transport 则走它，
// 否则走生产路由 FMulticast。返回值与 ids 按位对应（nil = 已投递），只承载"投递这一步"
// 的逐目标错误；延后队列判定与 busy / postponed 分类在 AMulticast* 里照常执行。
func sendMulticast[A ActorId, Q Request[A, R, Q0, R0], R PtrReply[R0], Q0 any, R0 any](a *ActorControl, from From, ids []A, req Q, once bool) ([]error, error) {
	errs := make([]error, len(ids))
	if len(ids) == 0 {
		return errs, nil
	}
	if a.transport != nil {
		return a.transport.multicast(from, anyTargets(ids), req, once), nil
	}
	list, err := FMulticast(a.Manager(), a.ilogger, from, ids, req)
	if err != nil {
		return nil, err
	}
	// FMulticast 的返回列表由"已找到的 actor + notfound"两段拼成，不保证与 ids 同序：
	// 按 id 回填到 ids 的位置，与 transport 实现保持同一口径（按位对应）。
	byID := make(map[A]error, len(list))
	for _, ie := range list {
		byID[ie.Id] = ie.Err
	}
	for i, id := range ids {
		errs[i] = byID[id]
	}
	return errs, nil
}

func anyTargets[A ActorId](ids []A) []any {
	out := make([]any, len(ids))
	for i, id := range ids {
		out[i] = id
	}
	return out
}

// APostOnce 向指定 Group 中的 Actor 发送 fire-and-forget 消息。
// 返回 ActorBusyError 或 ActorPostponeError 表示消息因对方正忙而没有成功投递，调用方可以再次发送同一请求。
// 返回其它错误如消息路由错误等，通常调用方业务逻辑不应重试。
func APostOnce[A ActorId, Q Request[A, R, Q0, R0], R PtrReply[R0], Q0 any, R0 any](a *ActorControl, id A, req Q) error {
	a.poseponePost()
	if a.hasPostpone(id) {
		err := &ActorPostponeError{Id: id}
		a.ilogger.Warn("postonce postpone error")
		return err
	}
	err := sendPost(a, a.fromSeq(a.from), id, req, true)
	if err != nil {
		a.ilogger.Warn("postonce fail", "err", err)
	}
	return err
}

// APost 向指定 Group 中的 Actor 发送 fire-and-forget 消息。对方忙则延后重试。
// 返回 ActorBusyError 或 ActorPostponeError 表示消息已进入延迟队列，将自动重试，调用方不应再次发送同一请求，否则会重复。
// 返回其它错误如消息路由错误等，不进入延迟队列，不会自动重试，通常调用方业务逻辑也不应重试。
// 与普通Post类似，保证消息顺序但不保证逻辑顺序。延后期间本actor将转而执行后续逻辑，特别是能处理对方发来的请求，避免死锁。
func APost[A ActorId, Q Request[A, R, Q0, R0], R PtrReply[R0], Q0 any, R0 any](a *ActorControl, id A, req Q) (err error) {
	a.poseponePost()
	if a.hasPostpone(id) {
		// 仍然很忙，排队等待
		err = &ActorPostponeError{Id: id}
		a.ilogger.Info("post postpone")
	} else {
		// 无排队，尝试立即发送
		err = sendPost(a, a.fromSeq(a.from), id, req, false)
		if err == nil {
			return
		}
		if _, ok := err.(*ActorBusyError); !ok {
			// 不可恢复错误
			a.ilogger.Warn("post fail", "err", err)
			return
		}
		// 恰好忙起来了呢
		a.ilogger.Warn("post busy", "err", err)
	}
	appendPostpone(a, id, req)
	return
}

// ACall 向指定 Group 中的 Actor 发送请求，结果作为返回值返回（R, error）。
// 返回 ActorBusyError 或 ActorPostponeError 表示消息因对方正忙而没有成功投递，调用方可以再次发送同一请求。
// 返回其它错误如消息路由错误、对端处理错误等，通常调用方业务逻辑不应重试。
func ACall[A ActorId, Q Request[A, R, Q0, R0], R PtrReply[R0], Q0 any, R0 any](a *ActorControl, id A, req Q) (rep R, err error) {
	for i := range 3 {
		if i > 0 {
			t := time.Duration(i*i*20) * time.Millisecond
			a.sleep(a.Context(), t)
		}
		a.poseponePost()
		if a.hasPostpone(id) {
			err = &ActorPostponeError{Id: id}
			a.ilogger.Info("call postpone", "retry", i, "err", err)
			continue
		}
		rep, err = sendCall(a, a.fromSeq(a.from), id, req)
		if err == nil {
			a.ilogger.Info("recv reply", "rep", rep)
			return
		}
		a.ilogger.Warn("call fail", "retry", i, "err", err)
		if _, ok := err.(*ActorBusyError); !ok {
			return
		}
	}
	a.ilogger.Warn("call retry fail", "err", err)
	return
}

// sleep ACall 忙重试的退避等待：生产按 ctx 取消等待；测试作用域可同步推进虚拟钟。
func (a *ActorControl) sleep(ctx context.Context, d time.Duration) {
	if a.sleepFn != nil {
		a.sleepFn(ctx, d)
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

func splitPostpone[A ActorId](a *ActorControl, ids []A) (p []A, np []A) {
	for _, id := range ids {
		if a.hasPostpone(id) {
			p = append(p, id)
		} else {
			np = append(np, id)
		}
	}
	return
}

// collectIdErr 把 sendMulticast 的按位错误表收成只含失败项的 IdErr 列表（nil = 已投递）。
func collectIdErr[A ActorId](ids []A, errs []error) []IdErr[A] {
	var list []IdErr[A]
	for i, id := range ids {
		if errs[i] != nil {
			list = append(list, IdErr[A]{Id: id, Err: errs[i]})
		}
	}
	return list
}

// AMulticastOnce 向指定 Group 的一组 Actor 发送 fire-and-forget 消息。
// 返回列表只含未成功投递的目标：ActorBusyError 或 ActorPostponeError 表示因对方正忙而没有成功投递，
// 调用方可以再次发送同一请求。返回其它错误如消息路由错误等，通常调用方业务逻辑不应重试。
func AMulticastOnce[A ActorId, Q Request[A, R, Q0, R0], R PtrReply[R0], Q0 any, R0 any](a *ActorControl, ids []A, req Q) ([]IdErr[A], error) {
	a.poseponePost()
	p, np := splitPostpone(a, ids)
	errs, err := sendMulticast(a, a.fromSeq(a.from), np, req, true)
	if err != nil {
		return nil, err
	}
	list := collectIdErr(np, errs)
	for _, id := range p {
		list = append(list, IdErr[A]{Id: id, Err: &ActorPostponeError{Id: id}})
	}
	return list, nil
}

// AMulticastOnceKeys 向指定 Group 的一组 Actor 发送 fire-and-forget 消息。
func AMulticastOnceKeys[X any, A ActorId, Q Request[A, R, Q0, R0], R PtrReply[R0], Q0 any, R0 any](a *ActorControl, ids map[A]X, req Q) ([]IdErr[A], error) {
	keys := make([]A, 0, len(ids))
	for k := range ids {
		keys = append(keys, k)
	}
	return AMulticastOnce(a, keys, req)
}

// AMulticast 向指定 Group 的一组 Actor 发送 fire-and-forget 消息。对方忙则延后重试。
// 返回列表只含未成功投递的目标：ActorBusyError 或 ActorPostponeError 表示消息已进入延迟队列，
// 将自动重试，调用方不应再次发送同一请求，否则会重复。
// 返回其它错误如消息路由错误等，不进入延迟队列，不会自动重试，通常调用方业务逻辑也不应重试。
func AMulticast[A ActorId, Q Request[A, R, Q0, R0], R PtrReply[R0], Q0 any, R0 any](a *ActorControl, ids []A, req Q) ([]IdErr[A], error) {
	a.poseponePost()
	p, np := splitPostpone(a, ids)
	errs, err := sendMulticast(a, a.fromSeq(a.from), np, req, false)
	if err != nil {
		return nil, err
	}
	var result []IdErr[A]
	for i, id := range np {
		e := errs[i]
		if e == nil {
			continue
		}
		result = append(result, IdErr[A]{Id: id, Err: e})
		if _, ok := e.(*ActorBusyError); ok {
			appendPostpone(a, id, req)
		}
	}
	for _, id := range p {
		result = append(result, IdErr[A]{Id: id, Err: &ActorPostponeError{Id: id}})
		appendPostpone(a, id, req)
	}
	return result, nil
}

// AMulticastKeys 向指定 Group 的一组 Actor 发送 fire-and-forget 消息。
func AMulticastKeys[X any, A ActorId, Q Request[A, R, Q0, R0], R PtrReply[R0], Q0 any, R0 any](a *ActorControl, ids map[A]X, req Q) ([]IdErr[A], error) {
	keys := make([]A, 0, len(ids))
	for k := range ids {
		keys = append(keys, k)
	}
	return AMulticast(a, keys, req)
}

// ABroadcast 向指定 Group 的所有 Actor 广播 fire-and-forget 消息。
func ABroadcast[A ActorId, Q Request[A, R, Q0, R0], R PtrReply[R0], Q0 any, R0 any](a *ActorControl, req Q) (int, error) {
	if a.transport != nil {
		return a.transport.broadcast(a.fromSeq(a.from), req)
	}
	return FBroadcast(a.Manager(), a.ilogger, a.fromSeq(a.from), req)
}
