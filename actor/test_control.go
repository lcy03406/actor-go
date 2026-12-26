package actor

// TestControl 是单测作用域：它持有的是一个**真实的 *ActorControl**，只在其两个
// 外部边界上做拦截：
//
//   - transport（出站投递）：原样转交 TestNet——端点注册（Peer/Stub）、记录、队列、
//     未路由判定都在 TestNet，本类型不持有任何记录或脚本；
//   - timerScheduler（墙钟调度）：定时器到期判定基于调用方提供的虚拟时钟，FireDue
//     手动触发；到期落点仍走真实 fireTimer（存续校验 / from=timer.N / panic 捕获）。
//
// 其余语义全部走真实 ActorControl：fromSeq 序号、延后队列与忙重试、错误分类、
// Timer / StopTimer 记账、Quit / Open 的 active 翻转、Logger、Context。
//
// 控制块经 newControlBase + newFromSeq 构造（与生产 newActorContext 共用底座），
// 初始化字段不会与生产漂移。
//
// 出站没有"静默成功"缺省值：Options.Net 为 nil 时自建一个空 TestNet，任何出站都会
// 返回 *ActorNotFoundError 并计入 Unrouted。一个 Actor 一个 TestControl，同一用例里的
// 多个 TestControl 共享同一个 TestNet（Options.Net）。
//
// Context 取自 mgr（真实 Manager 根 ctx），因此 worldvars / seq 等 per-Manager 绑定值
// 在测试里同样可解析；mgr 为 nil 时退回 Options.Context / context.Background()。

import (
	"context"
	"io"
	"log/slog"
	"sort"
	"sync"
	"time"
)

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
	// Net 出站网络（可选）：同一用例里的多个 TestControl 共享同一个 TestNet 才能互相
	// Peer/Stub 路由。nil 时自建一个空 TestNet（任何出站都会报未路由）。
	Net *TestNet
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
	net     *TestNet
	now     func() time.Time
	advance func(d time.Duration)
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
	net := opts.Net
	if net == nil {
		net = NewTestNet()
	}
	tc := &TestControl{
		net:     net,
		now:     now,
		advance: opts.Advance,
		timers:  make(map[int]*virtualTimer),
	}
	ctrl := newControlBase(controlBase{
		ctx:     ctx,
		logger:  logger,
		fromSeq: newFromSeq(actorBaseName(actorId)),
		mgr:     mgr,
		cancel:  func() {},
		selfId:  actorId,
	})
	ctrl.transport = tc
	ctrl.sched = tc
	ctrl.sleepFn = tc.sleep
	tc.ctrl = &ctrl
	return tc
}

// Control 返回真实测试控制块（可传给任何接受 *ActorControl 的业务函数）。
func (tc *TestControl) Control() *ActorControl { return tc.ctrl }

// Net 返回本控制块使用的出站网络（Options.Net 未指定时是自建的私有空网络）。
func (tc *TestControl) Net() *TestNet { return tc.net }

// ── transport 实现（全部委托 TestNet）───────────────────────────

func (tc *TestControl) post(from From, target any, req any, once bool) error {
	return tc.net.deliverPost(from, target, req, once)
}

func (tc *TestControl) call(_ context.Context, from From, target any, req any) (any, error) {
	return tc.net.deliverCall(from, target, req)
}

func (tc *TestControl) multicast(from From, targets []any, req any, once bool) []error {
	return tc.net.deliverMulticast(from, targets, req)
}

func (tc *TestControl) broadcast(from From, req any) (int, error) {
	return tc.net.deliverBroadcast(from, req)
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
