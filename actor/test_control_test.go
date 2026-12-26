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

func TestTestControlRecordsPostAndCall(t *testing.T) {
	w := &tcWriter{}
	logger := slog.New(slog.NewTextHandler(w, nil))
	tc := NewTestControl(nil, TestControlOptions{Logger: logger})
	a := tc.Control()

	if err := APost(a, tcID("peer"), &tcPostReq{N: 1}); err != nil {
		t.Fatalf("APost: %v", err)
	}
	if err := APostOnce(a, tcID("peer"), &tcPostReq{N: 2}); err != nil {
		t.Fatalf("APostOnce: %v", err)
	}
	posts := tc.Posts()
	if len(posts) != 2 {
		t.Fatalf("posts = %d, want 2", len(posts))
	}
	if posts[0].Once != false || posts[1].Once != true {
		t.Fatalf("once flags = %v/%v, want false/true", posts[0].Once, posts[1].Once)
	}
	if posts[0].Target != tcID("peer") || posts[0].Req.(*tcPostReq).N != 1 {
		t.Fatalf("post[0] = %+v", posts[0])
	}

	tc.OnCall(func(target any, req any) (any, error) {
		return &tcCallReply{R: req.(*tcCallReq).N * 2}, nil
	})
	rep, err := ACall(a, tcID("b"), &tcCallReq{N: 21})
	if err != nil || rep.R != 42 {
		t.Fatalf("call = %v, %v; want 42", rep, err)
	}
	if calls := tc.Calls(); len(calls) != 1 || calls[0].Req.(*tcCallReq).N != 21 {
		t.Fatalf("calls = %+v", calls)
	}

	tc.OnCall(func(target any, req any) (any, error) {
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
	tc := NewTestControl(nil, TestControlOptions{
		Now:     func() time.Time { return now },
		Advance: func(d time.Duration) { now = now.Add(d) },
	})
	a := tc.Control()

	attempts := 0
	tc.OnCall(func(target any, req any) (any, error) {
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
	if attempts != 2 || len(tc.Calls()) != 2 {
		t.Fatalf("attempts=%d calls=%d, want 2", attempts, len(tc.Calls()))
	}
	if !now.After(before) {
		t.Fatal("busy 重试应通过虚拟钟推进等待，而不是真实 sleep")
	}

	// APost 遇 busy 仍进入真实延后队列（返回 ActorPostponeError），下一次投递由 poseponePost 驱动。
	tc.OnPost(func(target any, req any, once bool) error {
		return &ActorBusyError{Id: tcID("peer")}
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
