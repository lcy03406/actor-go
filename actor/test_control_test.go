package actor

import (
	"errors"
	"log/slog"
	"testing"
	"time"
)

type tcID string

func (id tcID) ActorType() ActorType { return "tc" }
func (id tcID) String() string       { return string(id) }

type tcPostReq struct{ N int }

func (*tcPostReq) ReqType(tcID, *tcPostReply) string { return "tc.post" }

type tcPostReply struct{ R int }

type tcCallReq struct{ N int }

func (*tcCallReq) ReqType(tcID, *tcCallReply) string { return "tc.call" }

type tcCallReply struct{ R int }

type tcWriter struct{ n int }

func (w *tcWriter) Write(p []byte) (int, error) {
	w.n += len(p)
	return len(p), nil
}

func TestTestControlDelegatesOutboundToNet(t *testing.T) {
	w := &tcWriter{}
	logger := slog.New(slog.NewTextHandler(w, nil))
	net := NewTestNet()
	tc := NewTestControl(nil, TestControlOptions{Logger: logger, Net: net})
	a := tc.Control()

	net.Stub(tcID("peer"), func(_ From, req any) (any, error) {
		if _, ok := req.(*tcPostReq); ok {
			return nil, nil
		}
		return nil, errors.New("unexpected")
	})
	if err := APost(a, tcID("peer"), &tcPostReq{N: 1}); err != nil {
		t.Fatalf("APost: %v", err)
	}
	if err := APostOnce(a, tcID("peer"), &tcPostReq{N: 2}); err != nil {
		t.Fatalf("APostOnce: %v", err)
	}
	sent := net.Sent()
	if len(sent) != 2 || sent[0].Kind != TestSendPost || sent[1].Kind != TestSendPostOnce {
		t.Fatalf("sent = %+v", sent)
	}
	if sent[0].Target != tcID("peer") || sent[0].Req.(*tcPostReq).N != 1 || sent[1].Req.(*tcPostReq).N != 2 {
		t.Fatalf("sent = %+v", sent)
	}

	net.Stub(tcID("b"), func(_ From, req any) (any, error) {
		return &tcCallReply{R: req.(*tcCallReq).N * 2}, nil
	})
	rep, err := ACall(a, tcID("b"), &tcCallReq{N: 21})
	if err != nil || rep.R != 42 {
		t.Fatalf("call = %v, %v; want 42", rep, err)
	}
	net.Stub(tcID("b"), func(From, any) (any, error) {
		return nil, errors.New("boom")
	})
	if _, err := ACall(a, tcID("b"), &tcCallReq{N: 1}); err == nil || err.Error() != "boom" {
		t.Fatalf("call err = %v, want boom", err)
	}

	a.Logger().Info("hello")
	if w.n == 0 {
		t.Fatal("logger not wired to test control")
	}
}

func TestTestControlVirtualTimersAndQuit(t *testing.T) {
	now := time.Unix(100, 0)
	tc := NewTestControl(nil, TestControlOptions{Now: func() time.Time { return now }})
	a := tc.Control()

	fired := 0
	id := a.Timer("t", 5*time.Second, func() { fired++ })
	now = now.Add(4 * time.Second)
	if n := tc.FireDue(); n != 0 || fired != 0 {
		t.Fatalf("early fire: n=%d fired=%d", n, fired)
	}
	now = now.Add(time.Second)
	if n := tc.FireDue(); n != 1 || fired != 1 {
		t.Fatalf("due fire: n=%d fired=%d", n, fired)
	}
	if a.StopTimer(id) {
		t.Fatal("StopTimer on fired timer should be false")
	}

	id2 := a.Timer("t2", time.Second, func() { fired++ })
	if !a.StopTimer(id2) {
		t.Fatal("StopTimer on pending timer should be true")
	}
	now = now.Add(2 * time.Second)
	if n := tc.FireDue(); n != 0 || fired != 1 {
		t.Fatalf("stopped timer fired: n=%d fired=%d", n, fired)
	}
	if tc.PendingTimers() != 0 {
		t.Fatalf("pending timers = %d", tc.PendingTimers())
	}

	// Quit / Open 走真实 active 标记（不再有独立的测试标记）。
	a.Open()
	if !a.Active() {
		t.Fatal("Open 后 active 应为 true")
	}
	a.Quit()
	if a.Active() {
		t.Fatal("Quit 后 active 应为 false")
	}
}

// TestTestControlKeepsRealPostponeAndRetry 出站拦截只替换投递这一步：
// busy 错误仍走真实的 ACall 退避重试，重试等待由虚拟钟推进而非真实 sleep。
func TestTestControlKeepsRealPostponeAndRetry(t *testing.T) {
	now := time.Unix(100, 0)
	net := NewTestNet()
	tc := NewTestControl(nil, TestControlOptions{
		Now:     func() time.Time { return now },
		Advance: func(d time.Duration) { now = now.Add(d) },
		Net:     net,
	})
	a := tc.Control()

	attempts := 0
	net.Stub(tcID("b"), func(_ From, req any) (any, error) {
		attempts++
		if attempts == 1 {
			return nil, &ActorBusyError{Id: tcID("b")}
		}
		return &tcCallReply{R: 7}, nil
	})
	before := now
	rep, err := ACall(a, tcID("b"), &tcCallReq{N: 1})
	if err != nil || rep.R != 7 {
		t.Fatalf("call = %v, %v; want 7 after busy retry", rep, err)
	}
	if attempts != 2 || len(net.Sent()) != 2 {
		t.Fatalf("attempts=%d sent=%d, want 2（每次重试各记一条）", attempts, len(net.Sent()))
	}
	if !now.After(before) {
		t.Fatal("busy 重试应通过虚拟钟推进等待，而不是真实 sleep")
	}

	// APost 遇 busy 仍进入真实延后队列（返回 ActorBusyError），下一次投递由 poseponePost 驱动。
	net.Stub(tcID("peer"), func(_ From, req any) (any, error) {
		return nil, &ActorBusyError{Id: tcID("peer")}
	})
	if err := APost(a, tcID("peer"), &tcPostReq{N: 2}); err == nil {
		t.Fatal("busy 的 APost 应返回错误（已入延后队列）")
	} else if _, ok := err.(*ActorBusyError); !ok {
		t.Fatalf("err = %T, want *ActorBusyError", err)
	}
	if len(a.postpone) != 1 {
		t.Fatalf("postpone 队列 = %d, want 1（真实延后逻辑）", len(a.postpone))
	}
}

// TestTestControlMulticastReusesPostponeQueue Multicast* 与 Post 共用同一条延后队列与
// 忙/延后分类（transport 路径同样适用）：已排队的 id 回报 ActorPostponeError 且不重发，
// busy 的目标进延后队列，成功的目标不出现在返回列表（只报失败项）。
func TestTestControlMulticastReusesPostponeQueue(t *testing.T) {
	net := NewTestNet()
	tc := NewTestControl(nil, TestControlOptions{Net: net})
	a := tc.Control()
	net.Stub(tcID("busy"), func(From, any) (any, error) {
		return nil, &ActorBusyError{Id: tcID("busy")}
	})
	net.Stub(tcID("ok"), func(From, any) (any, error) { return nil, nil })
	// busy 先进延后队列（APost 遇 busy）。
	if err := APost(a, tcID("busy"), &tcPostReq{N: 1}); err == nil {
		t.Fatal("busy 的 APost 应返回错误（已入延后队列）")
	}

	// AMulticastOnce：busy 仍在队 ⇒ ActorPostponeError；ok 已投递 ⇒ 不出现在返回列表。
	list, err := AMulticastOnce(a, []tcID{"busy", "ok"}, &tcPostReq{N: 2})
	if err != nil {
		t.Fatalf("AMulticastOnce: %v", err)
	}
	if len(list) != 1 || list[0].Id != "busy" {
		t.Fatalf("AMulticastOnce list = %+v, want only busy postponed", list)
	}
	if _, ok := list[0].Err.(*ActorPostponeError); !ok {
		t.Fatalf("AMulticastOnce busy err = %T, want *ActorPostponeError", list[0].Err)
	}

	// AMulticast：x 首次遇 busy ⇒ 回报 ActorBusyError 并进队；y 成功不报；busy 仍在队 ⇒ ActorPostponeError。
	net.Stub(tcID("x"), func(From, any) (any, error) {
		return nil, &ActorBusyError{Id: tcID("x")}
	})
	net.Stub(tcID("y"), func(From, any) (any, error) { return nil, nil })
	list, err = AMulticast(a, []tcID{"x", "y", "busy"}, &tcPostReq{N: 3})
	if err != nil {
		t.Fatalf("AMulticast: %v", err)
	}
	if len(list) != 2 {
		t.Fatalf("AMulticast list = %+v, want 2 failures (x busy, busy postponed)", list)
	}
	if _, ok := list[0].Err.(*ActorBusyError); !ok || list[0].Id != "x" {
		t.Fatalf("AMulticast[0] = %+v, want x busy", list[0])
	}
	if _, ok := list[1].Err.(*ActorPostponeError); !ok || list[1].Id != "busy" {
		t.Fatalf("AMulticast[1] = %+v, want busy postponed", list[1])
	}
	if !a.hasPostpone(tcID("x")) || !a.hasPostpone(tcID("busy")) {
		t.Fatalf("延后队列应包含 x 与 busy，实际 %v", a.postponeSet)
	}
}
