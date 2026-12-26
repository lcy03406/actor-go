package actor

import (
	"context"
	"sync"
	"sync/atomic"
)

type groupErased interface {
	closeGroup()
	joinGroup()
	count() int
}

type groupBase[A ActorId] interface {
	groupErased
	findHandler(reqType string) (handler[A], bool)
	isStopping() bool
	closeActor(id A) bool
	killActor(id A) bool
	joinActor(id A) bool
}

type group[A ActorId, S anyState] struct {
	ctx      context.Context
	cancel   context.CancelFunc
	options  Options
	mu       sync.RWMutex
	stopping atomic.Bool
	mgr      *Manager
	registry map[string]handler[A]
	onSpawn  OnSpawnFn[A, S]
	actors   map[A]*actorRuntime[A, S]
	idle     atomic.Int32
}

func newGroup[A ActorId, S anyState](m *Manager, registry map[string]handler[A], onSpawn OnSpawnFn[A, S], options Options) *group[A, S] {
	ctx, cancel := context.WithCancel(m.ctx)
	return &group[A, S]{
		ctx:      ctx,
		cancel:   cancel,
		options:  options,
		mgr:      m,
		registry: registry,
		onSpawn:  onSpawn,
		actors:   make(map[A]*actorRuntime[A, S]),
	}
}

func (g *group[A, S]) findHandler(reqType string) (handler[A], bool) {
	h, ok := g.registry[reqType]
	return h, ok
}

func (g *group[A, S]) isStopping() bool {
	return g.stopping.Load()
}

// holdActor 在 map 读锁内查找并 tryHold（取一个发送引用，已关闭则失败）。
// 返回非 nil 时调用方持有一个引用，负责用完 unhold；
// 已关闭（正在退出）或不存在返回 nil。
func (g *group[A, S]) holdActor(id A) *actorRuntime[A, S] {
	g.mu.RLock()
	defer g.mu.RUnlock()
	a := g.actors[id]
	if a == nil || !a.tryHold() {
		return nil
	}
	return a
}

// holdActorForRef 在读锁内查找并 tryHold 目标 Actor，返回用于构造 ActorRef 的运行时句柄。
// 调用方负责在 ActorRef.Release() 中 unhold。
func (g *group[A, S]) holdActorForRef(id A) *actorRuntime[A, S] {
	g.mu.RLock()
	defer g.mu.RUnlock()
	a := g.actors[id]
	if a == nil || !a.tryHold() {
		return nil
	}
	return a
}

func (g *group[A, S]) spawnActor(id A) (*actorRuntime[A, S], bool) {
	// newActor 在锁外预分配，锁内仅做 map 插入。
	actor := newActor(id, g, g.options)
	for {
		g.mu.Lock()
		if g.isStopping() {
			g.mu.Unlock()
			return nil, false
		}
		old := g.actors[id]
		if old == nil {
			g.actors[id] = actor
			g.actorIdle(id) // 与 map insert 原子：防止外部在 actorWake 前读到未标 idle 的 actor
			//初始为Idle状态，在实际处理到spawn消息时Wake
			//注意这里不要再取引用，newActor 初始 holder=2 已含调用方引用
			g.mu.Unlock()
			return actor, true
		}
		if old.tryHold() {
			// 旧的还活着，复用它（tryHold 已为本次发送取引用）。
			g.mu.Unlock()
			return old, false
		}
		// 旧 Actor 已在关闭：必须在锁外等它彻底退出（removeActor 要拿写锁，持锁等会死锁；
		// 等它退出也保证旧的 OnQuit/落盘先于新 Actor 启动）。doneCh 关闭与移出 map
		// 在同一写锁临界区内完成，醒来后重试即可看到 old==nil。
		done := old.doneCh
		g.mu.Unlock()
		<-done
	}
}

// resolveActor 唤醒已有 actor 或创建新 actor。
// 找到已关闭（正在退出）的 actor 时返回 nil——不覆盖创建新 actor，
// 需等旧 actor 完全退出（从 map 删除）后才能 spawn。
func (g *group[A, S]) resolveActor(id A, allow_spawn bool) (*actorRuntime[A, S], error) {
	if g.isStopping() {
		return nil, &GroupClosedError{Id: id}
	}
	actor := g.holdActor(id)
	if actor != nil {
		return actor, nil
	}
	if !allow_spawn {
		return nil, &ActorNotFoundError{Id: id}
	}
	actor, spawn := g.spawnActor(id)
	if actor == nil {
		// 检查 stopping 后到 spawnActor 取锁之间 group 被关闭：spawnActor 返回 nil,false。
		// 必须报错，否则调用方会对 nil actor 解引用（如 handlerPost 的 defer a.unhold()）。
		return nil, &GroupClosedError{Id: id}
	}
	if spawn {
		go actor.run()
	}
	return actor, nil
}

func (g *group[A, S]) holdActors(ids []A) ([]*actorRuntime[A, S], []A) {
	values := make([]*actorRuntime[A, S], 0, len(ids))
	notfound := make([]A, 0)
	g.mu.RLock()
	defer g.mu.RUnlock()
	for _, id := range ids {
		a := g.actors[id]
		if a != nil && a.tryHold() {
			//FIXME 这里有一处语义没对齐，如果多播请求是allow_spawn的，当前实现能否spawn成功取决于是否还在idle缓存中，应实现可spawn或明确多播不spawn
			values = append(values, a)
		} else {
			notfound = append(notfound, id)
		}
	}
	return values, notfound
}

func (g *group[A, S]) holdAllActors() []*actorRuntime[A, S] {
	values := make([]*actorRuntime[A, S], 0, len(g.actors))
	g.mu.RLock()
	defer g.mu.RUnlock()
	for _, a := range g.actors {
		if a.tryHold() {
			values = append(values, a)
		}
	}
	return values
}

func unhold[A ActorId, S anyState](actors []*actorRuntime[A, S]) {
	for _, a := range actors {
		a.unhold()
	}
}

func (g *group[A, S]) broadcast(m invokable[A, S]) (int, error) {
	if g.isStopping() {
		return 0, &GroupClosedError{}
	}
	count := 0
	actors := g.holdAllActors()
	defer unhold(actors)
	for _, a := range actors {
		if a.send(m) == nil {
			count++
		}
	}
	return count, nil
}

func (g *group[A, S]) multicast(ids []A, m invokable[A, S]) ([]IdErr[A], error) {
	if g.isStopping() {
		return nil, &GroupClosedError{}
	}
	list := make([]IdErr[A], 0, len(ids))
	actors, notfound := g.holdActors(ids)
	defer unhold(actors)

	for _, a := range actors {
		err := a.send(m)
		list = append(list, IdErr[A]{Id: a.id, Err: err})
	}
	for _, id := range notfound {
		err := &ActorNotFoundError{Id: id}
		list = append(list, IdErr[A]{Id: id, Err: err})
	}
	return list, nil
}

func (g *group[A, S]) count() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.actors) - int(g.idle.Load())
}

// closeGroup 关闭整个 group：
//   - stopping=true 阻止新 actor spawn
//   - cancel(ctx) 级联取消所有 actor 的 ctx（清理 timer、中断 in-flight handler 中监听 ctx.Done 的操作）
//   - requestClose 每个 actor（标记 closed 拒绝新 send + closeGroup quit 通知 run 退出）
//
// cancel(ctx) 与 requestClose 不重复：前者清理 ctx 关联资源，后者拒绝 send 并让 run 循环退出。
func (g *group[A, S]) closeGroup() {
	if !g.stopping.CompareAndSwap(false, true) {
		return
	}
	g.cancel()
	// 读锁即可：requestClose 的 closed CAS 与 tryHold 的复核保证互斥，不修改 map。
	g.mu.RLock()
	for _, a := range g.actors {
		a.requestClose()
	}
	g.mu.RUnlock()
}

// joinGroup 等待所有 actor 的 run 循环退出。
// 快照当前 actors 的 done chan 后逐个等待。close() 后 stopping=true 不会 spawn 新 actor，
// 快照完整；新 actor 只可能在快照前加入（Finalize 场景下 broadcast 后并发 Post 创建的新 actor
// 不在快照中，与 C++ joinGroup 语义一致——只等当前已存在的 actor）。
func (g *group[A, S]) joinGroup() {
	g.mu.RLock()
	dones := make([]chan struct{}, 0, len(g.actors))
	for _, a := range g.actors {
		dones = append(dones, a.doneCh)
	}
	g.mu.RUnlock()
	for _, d := range dones {
		<-d
	}
}

// closeActor 温和关闭单个 actor：requestClose（标记 closed + close quit）。
// 不 cancel ctx，in-flight handler 正常完成。
// 读锁即可：与并发 tryHold 的竞态由 closed 复核兜住（见 tryHold），不需要写锁。
func (g *group[A, S]) closeActor(id A) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	a, ok := g.actors[id]
	if !ok {
		return false
	}
	a.requestClose()
	return true
}

// killActor 强制关闭单个 actor：cancel ctx（中断 handler）+ requestClose。
// 锁策略同 closeActor：查表用读锁，cancel/置位靠 ctx 与 closed 复核自身的原子性。
func (g *group[A, S]) killActor(id A) bool {
	g.mu.RLock()
	a, ok := g.actors[id]
	g.mu.RUnlock()
	if !ok {
		return false
	}
	a.kill()
	return true
}

// joinActor 等待指定 actor 的 run 循环完全退出。
// 「不在 map」与「doneCh 已关闭」等价（见 removeActor）：返回 true 时已等到退出，
// 返回 false 时它早已退出并清理完毕——两种情况调用方都可直接认为 join 完成。
func (g *group[A, S]) joinActor(id A) bool {
	g.mu.RLock()
	a, ok := g.actors[id]
	g.mu.RUnlock()
	if !ok {
		return false
	}
	<-a.doneCh
	return true
}

func (g *group[A, S]) actorIdle(_ A) {
	g.idle.Add(1)
}

func (g *group[A, S]) actorWake(_ A) {
	g.idle.Add(-1)
}

func (g *group[A, S]) actorQuit(a *actorRuntime[A, S], buf []invokable[A, S]) ([]invokable[A, S], bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if a.isClosed() {
		//已经准备关了，不需要这边处理
		return buf, false
	}
	if a.holder.Load() > 1 {
		//有别人正在send（或 ActorRef 持有引用），先不关
		return buf, false
	}
	//持写锁挡住了新的 tryHold/holdActor（它们要读锁），holder == 1 说明之前拿到引用的也都用完了，
	//不会有人再 send，尝试排空 mailbox
	buf = a.pumpMailbox(buf)
	if len(buf) > 0 {
		//还有事情没处理，不能退出
		return buf, false
	}
	//这就准备退了
	a.requestClose()
	return buf, true
}

// removeActor 是 run 循环唯一的退出出口：在同一个写锁临界区内把 Actor 移出 map 并关闭 doneCh。
// 清理（OnQuit / 排空 mailbox 回错误 / cancel / 日志）在调用前已全部完成，临界区内只剩这两步，
// 因此「不在 map」与「doneCh 已关闭」完全等价，不存在看到缺席但尚未退干净的窗口。
func (g *group[A, S]) removeActor(a *actorRuntime[A, S]) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.actors[a.id] == a {
		delete(g.actors, a.id)
	}
	close(a.doneCh)
}
