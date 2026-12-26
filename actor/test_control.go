package actor

// TestControl 是单测作用域：它持有的是一个**真实的 *ActorControl**，只在其两个
// 外部边界上做拦截，不再提供一套与之平行的假控制块：
//
//   - transport（出站投递）：Post / PostOnce / Call / Multicast / Broadcast 记录目标与
//     消息，Call 可按用例脚本回包（任意 reply 类型，在泛型入口用类型断言取回）；
//   - timerScheduler（墙钟调度）：定时器到期判定基于调用方提供的虚拟时钟，FireDue
//     手动触发；到期落点仍走真实 fireTimer（存续校验 / from=timer.N / panic 捕获）。
//
// 其余语义全部走真实 ActorControl：fromSeq 序号、延后队列与忙重试、错误分类、
// Timer / StopTimer 记账、Quit / Open 的 active 翻转、Logger、Context。
//
// Context 取自 mgr（真实 Manager 根 ctx），因此 worldvars / seq 等 per-Manager 绑定值
// 在测试里同样可解析；mgr 为 nil 时退回 Options.Context / context.Background()。

import (
	"context"
	"io"
	"log/slog"
	"sort"
	"strconv"
	"sync"
	"time"
)

// TestPost 记录一条被测试作用域截获的投递。
type TestPost struct {
	Target any
	Req    any
	Once   bool // true = APostOnce / AMulticastOnce；false = APost / AMulticast / Broadcast
}

// TestControlOptions 配置测试作用域。
type TestControlOptions struct {
	// Now 虚拟墙钟（默认 time.Now）。定时器到期判定与 TTL 类判定基于此钟。
	Now func() time.Time
	// Logger 控制块日志（默认丢弃）。测试可传入带自定义 handler 的 logger 以捕获日志。
	Logger *slog.Logger
	// Context 覆盖 Context()（默认取 Manager 根 ctx；mgr 为 nil 时用 context.Background()）。
	Context context.Context
	// Actor 本控制块所属 Actor 的身份（默认 testActorId("test")），用于日志 from 序号。
	Actor ActorIdBase
	// Advance 虚拟钟推进钩子（可选）：ACall 忙重试的退避等待会调它，使测试不需要真实 Sleep。
	Advance func(d time.Duration)
	// Bus 内存对端总线（可选）：去向已 Subscribe 对端的 Post 排入总线队列，由 Pump 投递；
	// 未注册目标仍走记录 / OnPost 脚本。
	Bus *TestBus
}

type testActorId string

func (id testActorId) ActorType() ActorType { return "test" }
func (id testActorId) String() string       { return string(id) }

type virtualTimer struct {
	deadline time.Time
	fn       func()
}

// TestControl 是测试作用域；用 Control() 取出真实 *ActorControl 传给业务代码。
type TestControl struct {
	mu      sync.Mutex
	ctrl    *ActorControl
	posts   []TestPost
	calls   []TestPost
	onCall  func(target any, req any) (any, error)
	onPost  func(target any, req any, once bool) error
	now     func() time.Time
	advance func(d time.Duration)
	bus     *TestBus
	// 虚拟调度器状态（只存到期时间与回调；真正的定时器记账在 ActorControl.timers）。
	timers map[int]*virtualTimer
	nextID int
}

// NewTestControl 创建测试作用域。mgr 可为 nil（此时 Context 为 Background，
// 除非 Options.Context 指定）；传入真实 Manager 时 Context() 携带其 per-Manager 绑定值。
func NewTestControl(mgr *Manager, opts TestControlOptions) *TestControl {
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	ctx := opts.Context
	if ctx == nil {
		if mgr != nil {
			ctx = mgr.ctx
		} else {
			ctx = context.Background()
		}
	}
	actorId := opts.Actor
	if actorId == nil {
		actorId = testActorId("test")
	}
	tc := &TestControl{
		now:     now,
		advance: opts.Advance,
		bus:     opts.Bus,
		timers:  make(map[int]*virtualTimer),
	}
	seq := new(int)
	fromSeq := func(f From) From {
		*seq++
		reqSeq := string(actorId.ActorType()) + "." + actorId.String() + "." + strconv.Itoa(*seq)
		origin := f.Origin
		if origin == "" {
			origin = reqSeq
		}
		return From{Origin: origin, ReqSeq: reqSeq}
	}
	tc.ctrl = &ActorControl{
		ctx:       ctx,
		alogger:   logger,
		ilogger:   logger,
		from:      From{},
		fromSeq:   fromSeq,
		mgr:       mgr,
		cancel:    func() {},
		selfId:    actorId,
		transport: tc,
		sched:     tc,
		sleepFn:   tc.sleep,
	}
	return tc
}

// Control 返回真实测试控制块（可传给任何接受 *ActorControl 的业务函数）。
func (tc *TestControl) Control() *ActorControl { return tc.ctrl }

// OnCall 设置 ACall 的脚本回包。fn 返回的 any 会按调用方的 reply 类型断言；
// 返回 nil 表示零值 reply + nil error。
func (tc *TestControl) OnCall(fn func(target any, req any) (any, error)) {
	tc.mu.Lock()
	tc.onCall = fn
	tc.mu.Unlock()
}

// OnPost 设置 Post / PostOnce / Multicast / Broadcast 的脚本结果（默认 nil = 成功投递）。
func (tc *TestControl) OnPost(fn func(target any, req any, once bool) error) {
	tc.mu.Lock()
	tc.onPost = fn
	tc.mu.Unlock()
}

// Posts 返回已截获的 Post / PostOnce / Multicast / Broadcast 记录（拷贝）。
func (tc *TestControl) Posts() []TestPost {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	out := make([]TestPost, len(tc.posts))
	copy(out, tc.posts)
	return out
}

// TakePosts 返回并清空 Post 记录。
func (tc *TestControl) TakePosts() []TestPost {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	out := tc.posts
	tc.posts = nil
	return out
}

// Calls 返回已截获的 Call 记录（拷贝）。
func (tc *TestControl) Calls() []TestPost {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	out := make([]TestPost, len(tc.calls))
	copy(out, tc.calls)
	return out
}

// TakeCalls 返回并清空 Call 记录。
func (tc *TestControl) TakeCalls() []TestPost {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	out := tc.calls
	tc.calls = nil
	return out
}

// ResetRecords 清空 Post / Call 记录（保留脚本回包与定时器）。
func (tc *TestControl) ResetRecords() {
	tc.mu.Lock()
	tc.posts = nil
	tc.calls = nil
	tc.mu.Unlock()
}

// ── transport 实现 ─────────────────────────────────────────────

func (tc *TestControl) post(from From, target any, req any, once bool) error {
	tc.mu.Lock()
	tc.posts = append(tc.posts, TestPost{Target: target, Req: req, Once: once})
	fn := tc.onPost
	bus := tc.bus
	tc.mu.Unlock()
	if bus != nil && bus.enqueue(from, target, req, once) {
		return nil // 已注册对端：由总线队列投递，不走脚本
	}
	if fn != nil {
		return fn(target, req, once)
	}
	return nil
}

func (tc *TestControl) call(_ context.Context, _ From, target any, req any) (any, error) {
	tc.mu.Lock()
	tc.calls = append(tc.calls, TestPost{Target: target, Req: req})
	fn := tc.onCall
	tc.mu.Unlock()
	if fn != nil {
		return fn(target, req)
	}
	return nil, nil
}

func (tc *TestControl) multicast(from From, targets []any, req any, once bool) []error {
	tc.mu.Lock()
	for _, target := range targets {
		tc.posts = append(tc.posts, TestPost{Target: target, Req: req, Once: once})
	}
	fn := tc.onPost
	bus := tc.bus
	tc.mu.Unlock()
	errs := make([]error, len(targets))
	for i, target := range targets {
		if bus != nil && bus.enqueue(from, target, req, once) {
			continue
		}
		if fn != nil {
			errs[i] = fn(target, req, once)
		}
	}
	return errs
}

func (tc *TestControl) broadcast(_ From, req any) (int, error) {
	tc.mu.Lock()
	tc.posts = append(tc.posts, TestPost{Target: nil, Req: req})
	fn := tc.onPost
	tc.mu.Unlock()
	if fn != nil {
		return 0, fn(nil, req, false)
	}
	return 0, nil
}

// ── timerScheduler 实现（虚拟墙钟）─────────────────────────────

func (tc *TestControl) AfterFunc(d time.Duration, fn func()) timerHandle {
	tc.mu.Lock()
	tc.nextID++
	id := tc.nextID
	tc.timers[id] = &virtualTimer{deadline: tc.now().Add(d), fn: fn}
	tc.mu.Unlock()
	return &virtualHandle{tc: tc, id: id}
}

type virtualHandle struct {
	tc *TestControl
	id int
}

func (h *virtualHandle) Stop() bool {
	h.tc.mu.Lock()
	defer h.tc.mu.Unlock()
	if _, ok := h.tc.timers[h.id]; !ok {
		return false
	}
	delete(h.tc.timers, h.id)
	return true
}

// PendingTimers 尚未到期的虚拟定时器数量（调度器侧）。
func (tc *TestControl) PendingTimers() int {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	return len(tc.timers)
}

// TimerCallbacks 返回尚未到期的虚拟定时器回调（按注册顺序；测试用于模拟陈旧回调）。
func (tc *TestControl) TimerCallbacks() []func() {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	ids := make([]int, 0, len(tc.timers))
	for id := range tc.timers {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	out := make([]func(), 0, len(ids))
	for _, id := range ids {
		out = append(out, tc.timers[id].fn)
	}
	return out
}

// FireDue 触发所有已到期的虚拟定时器（按到期时间、再按注册顺序），返回触发数。
// 回调经真实 fireTimer 落点执行；回调里新注册的定时器若也已到期，会在下一轮 FireDue 触发。
func (tc *TestControl) FireDue() int {
	now := tc.now()
	type dueItem struct {
		id int
		t  *virtualTimer
	}
	var due []dueItem
	tc.mu.Lock()
	for id, t := range tc.timers {
		if !t.deadline.After(now) {
			due = append(due, dueItem{id: id, t: t})
			delete(tc.timers, id)
		}
	}
	tc.mu.Unlock()
	sort.Slice(due, func(i, j int) bool {
		if due[i].t.deadline.Equal(due[j].t.deadline) {
			return due[i].id < due[j].id
		}
		return due[i].t.deadline.Before(due[j].t.deadline)
	})
	for _, item := range due {
		item.t.fn()
	}
	return len(due)
}

// sleep ACall 忙重试的退避等待：推进可选虚拟钟（不触发定时器——生产中该 handler 正
// 阻塞在 ACall 里，邮箱内的定时器消息也要等它返回后才处理）。
func (tc *TestControl) sleep(_ context.Context, d time.Duration) {
	if tc.advance != nil {
		tc.advance(d)
	}
}

// compile check: TestControl 是 ActorControl 的两个外部边界。
var (
	_ transport      = (*TestControl)(nil)
	_ timerScheduler = (*TestControl)(nil)
)
