package actor

// timerStub 是一次定时器注册的凭据（id + 回调）；到期存续校验以指针身份比对。
type timerStub struct {
	fn func()
	id TimerId
}

type timerInvoke[A ActorId, S anyState] struct {
	*timerStub
}

func (i timerInvoke[A, S]) Allow(id A, spawning bool) bool {
	return !spawning
}

// Invoke 由 run goroutine 在邮箱内执行（与普通消息串行）；到期的存续校验 /
// 日志 from=timer.N / panic 捕获统一走 ActorControl.fireTimer，测试作用域共用同一落点。
func (i timerInvoke[A, S]) Invoke(actor *ActorContext[A, S], spawning bool) {
	actor.ctrl.fireTimer(i.timerStub)
}

func (i timerInvoke[A, S]) Fail(err error) {
}
