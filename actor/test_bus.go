package actor

// TestBus 是测试作用域在 transport 边界上的内存对端总线。
//
// 去向已注册对端的 Post / PostOnce（以及 Multicast 里已注册的目标）被排入总线队列，
// 由测试显式调用 Pump 按 FIFO 逐条交给对端的入站处理函数；对端处理过程中再发出的
// Post 继续入队，直到队列排空。不注册的目标仍走 TestControl 原有的记录 / OnPost /
// OnCall 脚本路径（家族上报、建筑 Call 等外部边界不需要对端）。
//
// 为什么不能一进 post 就同步回调对端：生产中 Post 只是投进对方邮箱，发送方当前
// handler 返回之后才知道回执已到。同步重入会让回执在 send 返回前改写发起方状态
//（例如 AdvancePeer 还没写回 GuardWall，AffordStart 已经到了）；显式 Pump 让测试
// 在消息边界上观察中间态，也保留真实的异步因果顺序。

import "sync"

type testBusEndpoint struct {
	recv func(req any)
}

type testBusEnvelope struct {
	from   From
	target any
	req    any
	once   bool
}

type TestBus struct {
	mu        sync.Mutex
	endpoints map[any]*testBusEndpoint
	queue     []testBusEnvelope
}

// NewTestBus 创建一个空的内存对端总线。
func NewTestBus() *TestBus {
	return &TestBus{endpoints: make(map[any]*testBusEndpoint)}
}

// Subscribe 注册 target 的入站处理函数（等价于该 Actor 的邮箱消费者），返回注销函数。
// 同一 target 重复注册以后者为准；注销只移除自己注册的那一个。
func (b *TestBus) Subscribe(target any, recv func(req any)) (unsubscribe func()) {
	ep := &testBusEndpoint{recv: recv}
	b.mu.Lock()
	b.endpoints[target] = ep
	b.mu.Unlock()
	return func() {
		b.mu.Lock()
		if cur, ok := b.endpoints[target]; ok && cur == ep {
			delete(b.endpoints, target)
		}
		b.mu.Unlock()
	}
}

func (b *TestBus) enqueue(from From, target any, req any, once bool) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.endpoints[target]; !ok {
		return false
	}
	b.queue = append(b.queue, testBusEnvelope{from: from, target: target, req: req, once: once})
	return true
}

// Pending 返回队列中尚未投递给对端的消息数。
func (b *TestBus) Pending() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.queue)
}

// Pump 依次投递队列中的消息，直到队列排空；返回本次投递的消息数。
// 对端处理函数 panic 时原样传播（定位到具体的入站 handler）。
func (b *TestBus) Pump() int {
	delivered := 0
	for {
		b.mu.Lock()
		if len(b.queue) == 0 {
			b.mu.Unlock()
			return delivered
		}
		env := b.queue[0]
		b.queue = b.queue[1:]
		ep := b.endpoints[env.target]
		b.mu.Unlock()
		if ep == nil {
			continue
		}
		ep.recv(env.req)
		delivered++
	}
}
