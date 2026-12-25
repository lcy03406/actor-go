package actor

// TestControl 是 ActorControl 的测试替身（不启动真实 Actor）：
//   - 截获 APost / APostOnce / AMulticast* / ACall，记录目标与消息，供测试断言
//     「发了什么、给谁、几次、什么顺序」；
//   - ACall 可按用例脚本回包（任意 reply 类型，在泛型入口用类型断言取回），
//     不需要按消息族定义接口；
//   - Timer / StopTimer 走虚拟时钟表（FireDue 手动触发），与测试的步进时钟配合；
//   - Logger / Context / Manager 照常可用（Context 默认取 Manager 根 ctx，
//     seq / worldvars 等绑定值可正常读取）。

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// TestPost 记录一条被 TestControl 截获的投递。
type TestPost struct {
	Target any
	Req    any
	Once   bool // true = APostOnce / AMulticastOnce；false = APost / AMulticast / Broadcast
}

// TestControlOptions 配置 TestControl。
type TestControlOptions struct {
	// Now 虚拟时钟（默认 time.Now）。虚拟定时器的到期判定基于此钟。
	Now func() time.Time
	// Logger 控制块日志（默认丢弃）。测试可传入带自定义 handler 的 logger 以捕获日志。
	Logger *slog.Logger
	// Context 覆盖 Context()（默认取 Manager 根 ctx；mgr 为 nil 时用 context.Background()）。
	Context context.Context
}

type testTimer struct {
	id       TimerId
	name     string
	deadline time.Time
	fn       func()
}

// TestControl 是测试用控制块；用 Control() 取出 *ActorControl 传给业务代码。
type TestControl struct {
	mu     sync.Mutex
	ctrl   *ActorControl
	posts  []TestPost
	calls  []TestPost
	onCall func(target any, req any) (any, error)
	onPost func(target any, req any, once bool) error
	timers map[TimerId]*testTimer
	nextID TimerId
	now    func() time.Time
	quit   bool
	opened int
	seq    atomic.Int64
	logger *slog.Logger
}

// NewTestControl 创建测试控制块。mgr 可为 nil（此时 Context 为 Background，
// 除非 Options.Context 指定）。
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
	tc := &TestControl{
		now:    now,
		timers: make(map[TimerId]*testTimer),
		logger: logger,
	}
	fromSeq := func(f From) From {
		seq := fmt.Sprintf("test.%d", tc.seq.Add(1))
		origin := f.Origin
		if origin == "" {
			origin = seq
		}
		return From{Origin: origin, ReqSeq: seq}
	}
	tc.ctrl = &ActorControl{
		ctx:       ctx,
		alogger:   logger,
		ilogger:   logger,
		from:      OriginFrom("test"),
		fromSeq:   fromSeq,
		mgr:       mgr,
		cancel:    func() {},
		testHooks: tc,
	}
	return tc
}

// Control 返回测试控制块（可传给任何接受 *ActorControl 的业务函数）。
func (tc *TestControl) Control() *ActorControl { return tc.ctrl }

// OnCall 设置 ACall 的脚本回包。fn 返回的 any 会按调用方的 reply 类型断言；
// 返回 nil 表示零值 reply + nil error。
func (tc *TestControl) OnCall(fn func(target any, req any) (any, error)) {
	tc.mu.Lock()
	tc.onCall = fn
	tc.mu.Unlock()
}

// OnPost 设置 Post / PostOnce 的脚本结果（默认 nil = 成功）。
func (tc *TestControl) OnPost(fn func(target any, req any, once bool) error) {
	tc.mu.Lock()
	tc.onPost = fn
	tc.mu.Unlock()
}

// Posts 返回已截获的 Post / PostOnce / Multicast 记录（拷贝）。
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

// QuitCalled 是否调用过 Quit。
func (tc *TestControl) QuitCalled() bool {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	return tc.quit
}

// OpenCount 调用过 Open 的次数。
func (tc *TestControl) OpenCount() int {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	return tc.opened
}

// PendingTimers 尚未触发的虚拟定时器数量。
func (tc *TestControl) PendingTimers() int {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	return len(tc.timers)
}

// TimerCallbacks 返回尚未触发的虚拟定时器回调（按注册顺序；测试用于模拟陈旧回调）。
func (tc *TestControl) TimerCallbacks() []func() {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	ids := make([]TimerId, 0, len(tc.timers))
	for id := range tc.timers {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := make([]func(), 0, len(ids))
	for _, id := range ids {
		out = append(out, tc.timers[id].fn)
	}
	return out
}

// FireDue 触发所有已到期的虚拟定时器（按到期时间、再按注册顺序），返回触发数。
// 回调里新注册的定时器若也已到期，会在下一轮 FireDue 触发。
func (tc *TestControl) FireDue() int {
	now := tc.now()
	var due []*testTimer
	tc.mu.Lock()
	for id, t := range tc.timers {
		if !t.deadline.After(now) {
			due = append(due, t)
			delete(tc.timers, id)
		}
	}
	tc.mu.Unlock()
	sort.Slice(due, func(i, j int) bool {
		if due[i].deadline.Equal(due[j].deadline) {
			return due[i].id < due[j].id
		}
		return due[i].deadline.Before(due[j].deadline)
	})
	for _, t := range due {
		t.fn()
	}
	return len(due)
}

func (tc *TestControl) recordPost(target any, req any, once bool) error {
	tc.mu.Lock()
	tc.posts = append(tc.posts, TestPost{Target: target, Req: req, Once: once})
	fn := tc.onPost
	tc.mu.Unlock()
	if fn != nil {
		return fn(target, req, once)
	}
	return nil
}

func (tc *TestControl) recordCall(target any, req any) (any, error) {
	tc.mu.Lock()
	tc.calls = append(tc.calls, TestPost{Target: target, Req: req})
	fn := tc.onCall
	tc.mu.Unlock()
	if fn != nil {
		return fn(target, req)
	}
	return nil, nil
}

func (tc *TestControl) timerStart(name string, d time.Duration, fn func()) TimerId {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	tc.nextID++
	id := tc.nextID
	tc.timers[id] = &testTimer{id: id, name: name, deadline: tc.now().Add(d), fn: fn}
	return id
}

func (tc *TestControl) timerStop(id TimerId) bool {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	if _, ok := tc.timers[id]; !ok {
		return false
	}
	delete(tc.timers, id)
	return true
}

func (tc *TestControl) markQuit() {
	tc.mu.Lock()
	tc.quit = true
	tc.mu.Unlock()
}

func (tc *TestControl) markOpen() {
	tc.mu.Lock()
	tc.opened++
	tc.mu.Unlock()
}
