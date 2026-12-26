package actor

// TestNet 是测试作用域的出站网络：每条用例一个，是测试作用域**唯一**的出站路由器。
// TestControl 只负责把一个真实 ActorControl 的 transport 边界接到它上面；所有出站
// （记录、端点路由、队列、未路由判定）都在这里闭环，不存在"没登记就算成功"的默认路径。
//
// 端点只有两种形态，按 target 注册（同一 target 重复注册——无论 Peer 还是 Stub——以后者为准，
// 已入队但尚未 Pump 的消息投递时按当时注册表复核，注销或换成 Stub 后不再执行旧 recv）：
//
//   - Peer(target, recv)：对端 Actor 的真实入站 handler。Post 族入 FIFO 队列，由测试显式
//     调用 Pump 按序交给 recv，直到队列排空（recv 处理中再 Post 继续入队）。Call 到 Peer
//     没有回包通道，直接返回错误（需要回包请注册 Stub）。
//   - Stub(target, fn)：脚本端点，同一个 fn 同时接 Post 与 Call。Post 只取返回的 error
//     作为投递结果（reply 忽略）；Call 的 (reply, error) 原样回给调用方。
//
// 未注册的目标既不静默成功也不进延后队列：Post/Call/Multicast 返回 *ActorNotFoundError，
// 并同时记入出站日志与 Unrouted()；测试夹具应在用例结束时检查 Unrouted() 并判失败。
//
// 除 Unrouted 外还有两个夹具应在用例结束时判失败的清单（它们同样不是业务失败，而是测试
// 夹具与生产出站不一致的信号）：
//   - Misused()：端点种类错配（Post 打到只接 Call 的 Stub、Call 打到 Peer / 只接 Post 的
//     Stub），错误类型为 *TestNetMisuseError。生产代码若吞掉返回值，仅看业务断言发现不了；
//   - Dropped()：已入 Peer 队列、但 Pump 投递时端点已被注销或替换为非 Peer 而丢弃的消息。
//     这些消息不会投给任何人，也不计入 Pump 的返回值。
//
// 另记 Overrides()：同一 target 被重复注册时的覆盖痕迹（旧/新端点种类），供用例失败时
// 排查"夹具默认端点被后注册者换掉"。
//
// 为什么 Peer 不在一进 post 就同步回调对端：生产中 Post 只是投进对方邮箱，发送方当前
// handler 返回之后才知道回执已到。同步重入会让回执在 send 返回前改写发起方状态
// （例如 AdvancePeer 还没写回 GuardWall，AffordStart 已经到了）；显式 Pump 让测试
// 在消息边界上观察中间态，也保留真实的异步因果顺序。
//
// 出站日志（Sent / Take）策略：每次出站尝试在入口记一条，整个 TestNet 生命周期累积，
// 不自动清空（TestNet 随用例结束丢弃，不跨用例）；Sent 返回快照，分段断言用 Take
// 取走并清空。延后队列重试会如实再记一条。

import (
	"fmt"
	"sort"
	"sync"
)

// TestSendKind 出站尝试的种类（对应 APost / APostOnce / ACall / AMulticast* / ABroadcast）。
type TestSendKind string

const (
	TestSendPost      TestSendKind = "post"
	TestSendPostOnce  TestSendKind = "post_once"
	TestSendCall      TestSendKind = "call"
	TestSendMulticast TestSendKind = "multicast"
	TestSendBroadcast TestSendKind = "broadcast"
)

// TestSent 记录一次出站尝试。
type TestSent struct {
	Kind   TestSendKind
	From   From
	Target any // Broadcast 为 nil；Multicast 按目标各记一条
	Req    any
	Queued bool  // true = 已入 Peer 队列等待 Pump
	Err    error // nil = 入队或 Stub 成功；非 nil = Stub 返回的错误 / Call 到 Peer / 未路由
}

// TestNetMisuseError 是"端点种类错配"错误：Post 打到只接 Call 的 Stub、Call 打到 Peer 或
// 只接 Post 的 Stub。它属于*夹具配置错误*（不是脚本端点模拟的业务失败），测试夹具应在
// 用例结束时通过 TestNet.Misused() 判失败。
type TestNetMisuseError struct {
	Kind   TestSendKind
	Target any
	Msg    string
}

func (e *TestNetMisuseError) Error() string { return e.Msg }

// TestOverride 记录一次同名 target 的端点覆盖（后注册者覆盖前者）。
type TestOverride struct {
	Target any
	Old    string // 被覆盖端点的种类：peer / stub / post-only stub / call-only stub
	New    string
}

type testNetEndpoint struct {
	peer func(from From, req any)
	post func(from From, req any) error
	call func(from From, req any) (any, error)
}

func endpointKind(ep *testNetEndpoint) string {
	switch {
	case ep == nil:
		return "none"
	case ep.peer != nil:
		return "peer"
	case ep.post != nil && ep.call != nil:
		return "stub"
	case ep.post != nil:
		return "post-only stub"
	default:
		return "call-only stub"
	}
}

type testNetEnvelope struct {
	kind   TestSendKind
	from   From
	target any
	req    any
}

type TestNet struct {
	mu        sync.Mutex
	endpoints map[any]*testNetEndpoint
	queue     []testNetEnvelope
	sent      []TestSent
	unrouted  []TestSent
	misused   []TestSent
	dropped   []TestSent
	overrides []TestOverride
}

// NewTestNet 创建一个没有任何端点的出站网络（任何出站都会报未路由）。
func NewTestNet() *TestNet {
	return &TestNet{endpoints: make(map[any]*testNetEndpoint)}
}

// Peer 把 target 注册为对端 Actor（等价于该 Actor 的邮箱消费者：recv 的参数是投递信封的
// From 与 Req，From 与生产 invokeLogger 同口径），返回注销函数。
func (n *TestNet) Peer(target any, recv func(from From, req any)) (unsub func()) {
	return n.register(target, &testNetEndpoint{peer: recv})
}

// Stub 把 target 注册为脚本端点（Post 与 Call 共用同一个 fn），返回注销函数。
// Post：fn 返回的 error 即投递结果；Call：fn 返回的 (reply, error) 原样交还调用方。
func (n *TestNet) Stub(target any, fn func(from From, req any) (any, error)) (unsub func()) {
	return n.register(target, &testNetEndpoint{
		post: func(from From, req any) error { _, err := fn(from, req); return err },
		call: fn,
	})
}

// StubPost 把 target 注册为只接 Post 族的脚本端点：fn 返回 error 即投递结果（nil=成功）。
// 收到 Call 会显式报错（不静默回零值），需要回包请用 Stub / StubCall。
func (n *TestNet) StubPost(target any, fn func(from From, req any) error) (unsub func()) {
	return n.register(target, &testNetEndpoint{post: fn})
}

// StubCall 把 target 注册为只接 Call 的脚本端点：fn 返回的 (reply, error) 原样交还调用方。
// 收到 Post 会显式报错（不静默成功），需要接 Post 请用 Stub / StubPost。
func (n *TestNet) StubCall(target any, fn func(from From, req any) (any, error)) (unsub func()) {
	return n.register(target, &testNetEndpoint{call: fn})
}

func (n *TestNet) register(target any, ep *testNetEndpoint) func() {
	n.mu.Lock()
	if old := n.endpoints[target]; old != nil {
		n.overrides = append(n.overrides, TestOverride{Target: target, Old: endpointKind(old), New: endpointKind(ep)})
	}
	n.endpoints[target] = ep
	n.mu.Unlock()
	return func() {
		n.mu.Lock()
		if cur, ok := n.endpoints[target]; ok && cur == ep {
			delete(n.endpoints, target)
		}
		n.mu.Unlock()
	}
}

// Pending 返回队列中尚未投递给对端的消息数。
func (n *TestNet) Pending() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.queue)
}

// Pump 依次把队列中的消息投给对端 handler，直到队列排空；返回本次投递的消息数。
// 对端处理函数 panic 时原样传播（定位到具体的入站 handler）。已注销/被替换为非 Peer
// 端点的消息不再投递（不计入返回值），但会记入 Dropped() 供夹具判失败。
func (n *TestNet) Pump() int {
	delivered := 0
	for {
		n.mu.Lock()
		if len(n.queue) == 0 {
			n.mu.Unlock()
			return delivered
		}
		env := n.queue[0]
		n.queue = n.queue[1:]
		ep := n.endpoints[env.target]
		if ep == nil || ep.peer == nil {
			n.dropped = append(n.dropped, TestSent{
				Kind: env.kind, From: env.from, Target: env.target, Req: env.req, Queued: true,
			})
			n.mu.Unlock()
			continue
		}
		n.mu.Unlock()
		ep.peer(env.from, env.req)
		delivered++
	}
}

// Sent 返回出站日志的拷贝（不清空）。
func (n *TestNet) Sent() []TestSent {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]TestSent, len(n.sent))
	copy(out, n.sent)
	return out
}

// Take 取走并清空出站日志（分段断言用）。未路由清单不受影响，仍由 Unrouted 查询。
func (n *TestNet) Take() []TestSent {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := n.sent
	n.sent = nil
	return out
}

// Unrouted 返回所有未路由到端点的出站尝试（目标从未注册 Peer/Stub）。测试夹具应在用例
// 结束时断言其为空——哪怕生产代码忽略了 APost 的返回值，漏发/发错目标也会在这里暴露。
func (n *TestNet) Unrouted() []TestSent {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]TestSent, len(n.unrouted))
	copy(out, n.unrouted)
	return out
}

// Misused 返回所有端点种类错配的出站尝试（错误类型 *TestNetMisuseError）：Post 打到只接
// Call 的 Stub、Call 打到 Peer 或只接 Post 的 Stub。夹具应在用例结束时判其为空；生产代码
// 吞掉返回值也漏不掉。不随 Take 清空。
func (n *TestNet) Misused() []TestSent {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]TestSent, len(n.misused))
	copy(out, n.misused)
	return out
}

// Dropped 返回所有已入 Peer 队列、但 Pump 投递时端点已注销或已被替换为非 Peer 端点而
// 丢弃的消息。夹具应在用例结束时判其为空（通常意味着 Pump 前把对端换掉了或提前注销）。
// 不随 Take 清空。
func (n *TestNet) Dropped() []TestSent {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]TestSent, len(n.dropped))
	copy(out, n.dropped)
	return out
}

// Overrides 返回同名 target 被重复注册的覆盖痕迹（旧/新端点种类），仅供诊断，不判失败。
func (n *TestNet) Overrides() []TestOverride {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]TestOverride, len(n.overrides))
	copy(out, n.overrides)
	return out
}

// ── 路由实现（TestControl 的 transport 边界调用）─────────────────

func (n *TestNet) record(rec TestSent) {
	n.mu.Lock()
	n.sent = append(n.sent, rec)
	n.mu.Unlock()
}

// unrouted 记录并返回未路由错误（ActorNotFoundError，ACall 视其为不可重试错误）。
func (n *TestNet) unroutedErr(rec TestSent) error {
	var id ActorIdBase
	if v, ok := rec.Target.(ActorIdBase); ok {
		id = v
	} else {
		id = testNetTargetId{target: rec.Target}
	}
	err := &ActorNotFoundError{Id: id}
	rec.Err = err
	n.mu.Lock()
	n.sent = append(n.sent, rec)
	n.unrouted = append(n.unrouted, rec)
	n.mu.Unlock()
	return err
}

// misuse 记录并返回端点种类错配错误（*TestNetMisuseError），同时记进 sent 与 misused。
func (n *TestNet) misuse(rec TestSent, msg string) error {
	err := &TestNetMisuseError{Kind: rec.Kind, Target: rec.Target, Msg: msg}
	rec.Err = err
	n.mu.Lock()
	n.sent = append(n.sent, rec)
	n.misused = append(n.misused, rec)
	n.mu.Unlock()
	return err
}

type testNetTargetId struct{ target any }

func (t testNetTargetId) ActorType() ActorType { return "test" }
func (t testNetTargetId) String() string       { return fmt.Sprint(t.target) }

func (n *TestNet) postOne(from From, target any, req any, kind TestSendKind) error {
	rec := TestSent{Kind: kind, From: from, Target: target, Req: req}
	n.mu.Lock()
	ep := n.endpoints[target]
	if ep != nil && ep.peer != nil {
		n.queue = append(n.queue, testNetEnvelope{kind: kind, from: from, target: target, req: req})
		rec.Queued = true
		n.sent = append(n.sent, rec)
		n.mu.Unlock()
		return nil
	}
	n.mu.Unlock()
	if ep == nil {
		return n.unroutedErr(rec)
	}
	if ep.post == nil {
		return n.misuse(rec, fmt.Sprintf("actor: test post to call-only stub %v (%T): register Stub / StubPost for Post family", target, req))
	}
	rec.Err = ep.post(from, req)
	n.record(rec)
	return rec.Err
}

func (n *TestNet) deliverPost(from From, target any, req any, once bool) error {
	kind := TestSendPost
	if once {
		kind = TestSendPostOnce
	}
	return n.postOne(from, target, req, kind)
}

func (n *TestNet) deliverCall(from From, target any, req any) (any, error) {
	rec := TestSent{Kind: TestSendCall, From: from, Target: target, Req: req}
	n.mu.Lock()
	ep := n.endpoints[target]
	n.mu.Unlock()
	if ep == nil {
		return nil, n.unroutedErr(rec)
	}
	if ep.peer != nil {
		return nil, n.misuse(rec, fmt.Sprintf("actor: test call to peer %v (%T): Peer only receives Post family; register Stub for Call", target, req))
	}
	if ep.call == nil {
		return nil, n.misuse(rec, fmt.Sprintf("actor: test call to post-only stub %v (%T): register Stub / StubCall for Call", target, req))
	}
	reply, err := ep.call(from, req)
	rec.Err = err
	n.record(rec)
	return reply, err
}

func (n *TestNet) deliverMulticast(from From, targets []any, req any) []error {
	errs := make([]error, len(targets))
	for i, target := range targets {
		errs[i] = n.postOne(from, target, req, TestSendMulticast)
	}
	return errs
}

func (n *TestNet) deliverBroadcast(from From, req any) (int, error) {
	n.mu.Lock()
	// 按目标的字符串表示排序，保证多个 Peer 时入队顺序确定。
	targets := make([]any, 0, len(n.endpoints))
	for target, ep := range n.endpoints {
		if ep.peer != nil {
			targets = append(targets, target)
		}
	}
	sort.Slice(targets, func(i, j int) bool { return fmt.Sprint(targets[i]) < fmt.Sprint(targets[j]) })
	for _, target := range targets {
		n.queue = append(n.queue, testNetEnvelope{kind: TestSendBroadcast, from: from, target: target, req: req})
	}
	n.sent = append(n.sent, TestSent{Kind: TestSendBroadcast, From: from, Req: req, Queued: len(targets) > 0})
	n.mu.Unlock()
	return len(targets), nil
}
