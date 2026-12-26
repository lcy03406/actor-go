package actor

import (
	"context"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
)

// actorRuntime 是 Group 中一个 Actor 槽位的运行时。
type actorRuntime[A ActorId, S anyState] struct {
	ctx     context.Context
	cancel  context.CancelFunc
	id      A
	g       *group[A, S]
	logger  *slog.Logger
	closed  atomic.Bool
	mailbox chan invokable[A, S]
	doneCh  chan struct{}
	holder  atomic.Int32 //引用计数，初始1，为0时关闭mailbox

	closeOnce sync.Once
}

func newActor[A ActorId, S anyState](id A, g *group[A, S], options Options) *actorRuntime[A, S] {
	ctx, cancel := context.WithCancel(g.ctx)
	a := &actorRuntime[A, S]{
		ctx:     ctx,
		cancel:  cancel,
		id:      id,
		g:       g,
		logger:  g.mgr.rootLogger.With("actor", actorNameOf(id)),
		mailbox: make(chan invokable[A, S], options.BufMails),
		doneCh:  make(chan struct{}),
	}
	// holder=2：1 管理器引用（阻止退出）+ 1 调用方引用（这次 spawn 的发送方，用完 unhold）。
	a.holder.Store(2)
	return a
}

// isClosed 报告是否已请求关闭。无锁读：closed 只会 false→true。
func (a *actorRuntime[A, S]) isClosed() bool {
	return a.closed.Load()
}

// tryHold 为一次发送（或 ActorRef）取一个引用；已请求关闭则失败。
//
// 加引用，加完复核一次：若期间已被置 closed，归还引用并失败。
// 复核通过时，requestClose 的释放还没发生（置 closed 先于释放管理器引用），
// 它减引用时必然看到本次引用，mailbox 不会在本引用归还前被关闭；
// 反之若复核失败，则本次引用不留痕（不会出现在 mailbox 已关之后又加回来）。
func (a *actorRuntime[A, S]) tryHold() bool {
	a.holder.Add(1)
	if a.closed.Load() {
		a.unhold()
		return false
	}
	return true
}

// unhold 归还一个引用；引用归零则关闭 mailbox。
// closeOnce 兜底：tryHold 的回退路径可能与 requestClose 的释放同时把计数减到 0。
func (a *actorRuntime[A, S]) unhold() {
	if a.holder.Add(-1) == 0 {
		a.closeOnce.Do(func() { close(a.mailbox) })
	}
}

func (a *actorRuntime[A, S]) send(m invokable[A, S]) error {
	select {
	case a.mailbox <- m:
		return nil
	default:
		a.logger.Warn("mailbox full, dropping message")
		return &ActorBusyError{a.id}
	}
}

// requestClose 请求 actor 退出：置 closed 拒绝新发送，再释放管理器引用
// （引用归零则关闭 mailbox，唤醒阻塞在接收上的 run 循环）。幂等。
func (a *actorRuntime[A, S]) requestClose() {
	if a.closed.CompareAndSwap(false, true) {
		a.unhold() // 释放管理器引用
	}
}

// kill 强制关闭：cancel ctx（中断 in-flight handler 中监听 ctx.Done 的操作）+ requestClose。
func (a *actorRuntime[A, S]) kill() {
	a.cancel()
	a.requestClose()
}

func (a *actorRuntime[A, S]) run() {
	// 退出清理全部完成后，由 removeActor 在写锁内一次性完成「移出 map + 关闭 doneCh」。
	// 两个信号互相蕴含：doneCh 关闭 ⇒ 已不在 map（JoinActor 返回后 Count 精确）；
	// 不在 map ⇒ doneCh 已关闭（spawnActor / joinActor 看到缺席即可判定已彻底退出）。
	defer a.g.removeActor(a)
	buf := make([]invokable[A, S], 0)
	var ctx *ActorContext[A, S]
MainLoop:
	for {
		if a.isClosed() {
			break MainLoop
		}
		//pop all messages
		buf = a.pumpMailbox(buf)
		if len(buf) == 0 {
			//blocking pop one
			m, ok := <-a.mailbox
			if !ok {
				break MainLoop
			}
			buf = append(buf, m)
			buf = a.pumpMailbox(buf)
		}
		x := 0
		for x < len(buf) {
			if a.isClosed() {
				buf = buf[x:]
				break MainLoop
			}
			x, ctx = a.invokeBatch(buf, x, ctx)

		}
		buf = buf[:0]
		var ok bool
		if ctx == nil {
			buf, ok = a.g.actorQuit(a, buf)
			if ok {
				break MainLoop
			}
		}
	}
	if ctx == nil {
		a.g.actorWake(a.id)
	} else {
		ctx.clear()
		ctx = nil
	}
	closeErr := &ActorClosedError{a.id}
	for _, m := range buf {
		m.Fail(closeErr)
	}
	for m := range a.mailbox {
		m.Fail(closeErr)
	}
	if ctx != nil {
		ctx.clear()
	}
	// OnQuit 钩子（在 ctx.clear 内执行）需要 context 尚未取消才能完成落盘等清理 I/O，
	// 因此将 cancel 放在 clear 之后。KillActor 场景下 kill() 已提前 cancel 以中断
	// in-flight handler，取消信号仍会及时传播。
	a.cancel()
	a.logger.Info("actor closed")
}

func (a *actorRuntime[A, S]) invokeBatch(buf []invokable[A, S], x int, ctx *ActorContext[A, S]) (nx int, nctx *ActorContext[A, S]) {
	var prevActive bool // 当前消息进入 invoke 前的 active 状态，供 panic 恢复结算使用
	defer func() {
		if r := recover(); r != nil {
			stackbuf := make([]byte, 4096)
			n := runtime.Stack(stackbuf, false)
			err, _ := r.(error)
			a.logger.Warn("handler invoke panic recovered; replacing message in-place with recovery",
				"id", a.id, "panic", r, "stack", string(stackbuf[:n]))

			// 结算 idle 计数（与正常路径对称：比较 prevActive 与 nctx.ctrl.active 的跳变）。
			if prevActive && !nctx.ctrl.active {
				a.g.actorIdle(a.id)
			} else if !prevActive && nctx.ctrl.active {
				a.g.actorWake(a.id)
			}
			// 让被 panic 的原消息的 caller 及时拿到错误，不再阻塞。
			buf[nx].Fail(&HandlerCallError{a.id, "", err})

			// 原地替换 buf[nx] 为 recovery 消息，保持队列顺序（后续消息仍在后面）：
			//   - 注册了 PanicReq handler → 替换为 PanicReq invokable，交用户处理（落盘/Open/Quit）；
			//   - 未注册 → 替换为安全占位 panicDropInvoke，actor 保持存活。
			if h, ok := a.g.findHandler("__panic__"); ok {
				if entry, ok2 := h.(*handlerEntry[A, S, *PanicReq[A], *Ok, PanicReq[A], Ok]); ok2 {
					// 防护：recovery handler 自身又 panic，放弃替换，避免无限循环。
					if _, isPanic := buf[nx].(*invoke[A, S, *PanicReq[A], *Ok, PanicReq[A], Ok]); isPanic {
						a.logger.Warn("panic recovery handler panicked; giving up", "id", a.id)
						buf[nx] = &panicDropInvoke[A, S]{err: err}
					} else {
						buf[nx] = &invoke[A, S, *PanicReq[A], *Ok, PanicReq[A], Ok]{
							h:   entry,
							req: &PanicReq[A]{Err: err},
						}
					}
				} else {
					a.logger.Warn("panic handler registered with wrong type; actor keeps alive", "id", a.id)
					buf[nx] = &panicDropInvoke[A, S]{err: err}
				}
			} else {
				a.logger.Warn("no panic recovery handler registered; actor keeps alive", "id", a.id)
				buf[nx] = &panicDropInvoke[A, S]{err: err}
			}
			// 不销毁 actor：保留 nctx（含 state/timers/active），原地替换的消息将在
			// 本轮 for 循环继续被处理。recover 后 body 续跑到下方 if !nctx.ctrl.active 分支，
			// 已激活（active=true）的 actor 不会 clear，保持活跃；未激活的 actor 回 idle 池，仍存活。
		}
	}()
	nctx = ctx
	for nx = x; nx < len(buf); nx++ {
		m := buf[nx]
		spawning := nctx == nil
		if !m.Allow(a.id, spawning) {
			continue
		}
		if spawning {
			// 创建 ctx 且默认 active=false（空闲/未激活），
			// 由用户在回调中调用 Open / grain.State.Activate 翻转为 true。
			nctx = newActorContext(a)
		}
		// 记录进入 invoke 前的 active 状态（spawning 时此处必为 false，早于 OnSpawn，
		// 以便 OnSpawn 内的 Open/Quit 能让 prevActive 与最终 active 的跳变被正确结算）。
		prevActive = nctx.ctrl.active
		if spawning {
			onSpawn := a.g.onSpawn
			if onSpawn != nil {
				nctx.ctrl.invokeLogger(MakeFrom(a.id, "OnSpawn"))
				err := onSpawn(nctx)
				if err != nil {
					// OnSpawn 初始化失败：丢弃本次创建，Actor 不进入 idle 池也不注册，
					// ctx 直接 clear。随后 nctx==nil，本轮不会再调用 spawn handler，
					// 当前 spawn 消息的 caller 会收到该错误。
					nctx.clear()
					nctx = nil
					// 让当前 spawn 消息的 caller 收到初始化错误（避免永久阻塞）；
					// 随后 continue 跳过 Invoke，避免对 nil ctx 解引用导致 panic。
					m.Fail(err)
					continue
				}
				nctx.ctrl.resetLogger()
			}
		}
		m.Invoke(nctx, spawning) // 若 panic，被上面 defer 捕获：原地替换 buf[nx] 并保留 nctx
		// 结算 idle 计数：Open/Quit 只翻 active 标记，run loop 比较状态跳变。
		// active: false→true（Open） ⇒ actorWake；true→false（Quit） ⇒ actorIdle。
		if prevActive && !nctx.ctrl.active {
			a.g.actorIdle(a.id)
		} else if !prevActive && nctx.ctrl.active {
			a.g.actorWake(a.id)
		}
		// 退出条件统一为：本轮消息处理完处于空闲态（active=false）。
		// 涵盖 spawn 未 Open、Open 后 Quit 等所有回到空闲池的场景。
		if !nctx.ctrl.active {
			nctx.clear()
			nctx = nil
		}
	}
	return
}

func (a *actorRuntime[A, S]) pumpMailbox(buffer []invokable[A, S]) []invokable[A, S] {
	for {
		select {
		case m, ok := <-a.mailbox:
			if !ok {
				// mailbox 已被 unhold 归零关闭。关闭后 select 的接收 case 永远就绪
				// （返回零值），若无此检查将无限 append 零值接口——buf 无限增长直到
				// OOM，且 default 分支永不可达，run 卡死在此永远回不到 closed 检查
				// （2026-09-15 verify 全量 go test 偶发 40GB OOM 的根因）。
				return buffer
			}
			buffer = append(buffer, m)
		default:
			return buffer
		}
	}
}
