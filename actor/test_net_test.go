package actor

import (
	"errors"
	"strings"
	"testing"
)

func TestTestNetPeerQueuesAndPumpsRoundTrip(t *testing.T) {
	net := NewTestNet()
	a := NewTestControl(nil, TestControlOptions{Actor: tcID("a"), Net: net})
	b := NewTestControl(nil, TestControlOptions{Actor: tcID("b"), Net: net})

	var gotAtA []int
	var gotFromB From
	net.Peer(tcID("a"), func(from From, req any) {
		gotAtA = append(gotAtA, req.(*tcPostReq).N)
		gotFromB = from
	})
	net.Peer(tcID("b"), func(_ From, req any) {
		if err := APost(b.Control(), tcID("a"), &tcPostReq{N: req.(*tcPostReq).N + 1}); err != nil {
			t.Fatalf("peer reply: %v", err)
		}
	})

	if err := APostOnce(a.Control(), tcID("b"), &tcPostReq{N: 1}); err != nil {
		t.Fatalf("APostOnce: %v", err)
	}
	// 异步语义：post 返回时消息仅在总线队列里，尚未进入对端 handler。
	if net.Pending() != 1 || len(gotAtA) != 0 {
		t.Fatalf("投递前的总线状态：pending=%d gotAtA=%v", net.Pending(), gotAtA)
	}
	// 出站日志：无论走 Peer 还是 Stub 都在入口记一条。
	sent := a.Net().Sent()
	if len(sent) != 1 || sent[0].Kind != TestSendPostOnce || sent[0].Target != tcID("b") ||
		sent[0].Req.(*tcPostReq).N != 1 || !sent[0].Queued || sent[0].Err != nil {
		t.Fatalf("出站记录 = %+v", sent)
	}
	// Pump 一次推平：a→b 入站，b 处理中回邮 b→a 继续入队并在同一次 Pump 内到达 a。
	if n := net.Pump(); n != 2 {
		t.Fatalf("Pump 应投递 2 条，实际 %d", n)
	}
	if len(gotAtA) != 1 || gotAtA[0] != 2 {
		t.Fatalf("回邮应到达 a，实际 %v", gotAtA)
	}
	// 对端 handler 收到的 From 与生产 invokeLogger 同口径：发起方 b 的 ReqSeq（b.1）。
	if gotFromB.ReqSeq != "tc.b.1" || gotFromB.Origin != "tc.b.1" {
		t.Fatalf("回邮 From = %+v, want tc.b.1（发送方 b 的首条消息）", gotFromB)
	}
	if net.Pending() != 0 {
		t.Fatalf("Pump 后队列应排空，实际 %d", net.Pending())
	}
}

func TestTestNetUnroutedIsErrorNotSilentSuccess(t *testing.T) {
	net := NewTestNet()
	a := NewTestControl(nil, TestControlOptions{Actor: tcID("a"), Net: net})

	// 未注册目标：Post / PostOnce / Call / Multicast 都返回 ActorNotFoundError，绝不静默成功。
	if err := APost(a.Control(), tcID("ghost"), &tcPostReq{N: 1}); err == nil {
		t.Fatal("未路由的 APost 应报错")
	} else if _, ok := err.(*ActorNotFoundError); !ok {
		t.Fatalf("APost 未路由 err = %T, want *ActorNotFoundError", err)
	}
	if _, err := ACall(a.Control(), tcID("ghost"), &tcCallReq{N: 1}); err == nil {
		t.Fatal("未路由的 ACall 应报错")
	} else if _, ok := err.(*ActorNotFoundError); !ok {
		t.Fatalf("ACall 未路由 err = %T, want *ActorNotFoundError", err)
	}
	if list, err := AMulticastOnce(a.Control(), []tcID{"ghost1", "ghost2"}, &tcPostReq{N: 2}); err != nil || len(list) != 2 {
		t.Fatalf("未路由 AMulticastOnce = %+v, %v; want 2 条 ActorNotFoundError", list, err)
	}
	if n := len(net.Unrouted()); n != 4 {
		t.Fatalf("Unrouted = %d, want 4（1 Post + 1 Call + 2 Multicast）", n)
	}
	if len(net.Sent()) != 4 {
		t.Fatalf("Sent = %d, want 4（出站日志与未路由清单并行记录）", len(net.Sent()))
	}

	// 注册 Peer 后路由成功；注销后回到未路由错误。
	unsub := net.Peer(tcID("ghost"), func(From, any) {})
	if err := APostOnce(a.Control(), tcID("ghost"), &tcPostReq{N: 3}); err != nil {
		t.Fatalf("已注册 Peer 应投递成功: %v", err)
	}
	if net.Pending() != 1 {
		t.Fatalf("Pending = %d, want 1", net.Pending())
	}
	unsub()
	if err := APostOnce(a.Control(), tcID("ghost"), &tcPostReq{N: 4}); err == nil {
		t.Fatal("注销后应回到未路由错误")
	}
	if n := len(net.Unrouted()); n != 5 {
		t.Fatalf("Unrouted = %d, want 5", n)
	}

	// Options.Net 为 nil 时自建空网络：同样不存在静默成功的默认路径。
	solo := NewTestControl(nil, TestControlOptions{Actor: tcID("solo")})
	if err := APost(solo.Control(), tcID("x"), &tcPostReq{N: 1}); err == nil {
		t.Fatal("未指定 Net 时出站也应报未路由错误")
	}
	if len(solo.Net().Unrouted()) != 1 {
		t.Fatalf("solo Unrouted = %d, want 1", len(solo.Net().Unrouted()))
	}
}

func TestTestNetStubHandlesPostAndCall(t *testing.T) {
	net := NewTestNet()
	a := NewTestControl(nil, TestControlOptions{Actor: tcID("a"), Net: net})
	net.Stub(tcID("svc"), func(_ From, req any) (any, error) {
		switch r := req.(type) {
		case *tcPostReq:
			if r.N == 13 {
				return nil, errors.New("script rejected")
			}
			return nil, nil
		case *tcCallReq:
			return &tcCallReply{R: r.N * 2}, nil
		}
		return nil, errors.New("unexpected req")
	})

	if rep, err := ACall(a.Control(), tcID("svc"), &tcCallReq{N: 21}); err != nil || rep.R != 42 {
		t.Fatalf("ACall = %v, %v; want 42", rep, err)
	}
	if err := APostOnce(a.Control(), tcID("svc"), &tcPostReq{N: 1}); err != nil {
		t.Fatalf("Stub 的 Post 应返回脚本的 nil error: %v", err)
	}
	if err := APostOnce(a.Control(), tcID("svc"), &tcPostReq{N: 13}); err == nil || err.Error() != "script rejected" {
		t.Fatalf("Stub 的 Post 应原样返回脚本错误，实际 %v", err)
	}
	sent := net.Sent()
	if len(sent) != 3 || sent[0].Kind != TestSendCall || sent[1].Kind != TestSendPostOnce || sent[1].Queued {
		t.Fatalf("出站记录 = %+v", sent)
	}
}

func TestTestNetDirectionalStubsRejectWrongKind(t *testing.T) {
	net := NewTestNet()
	a := NewTestControl(nil, TestControlOptions{Actor: tcID("a"), Net: net})
	net.StubPost(tcID("p"), func(From, any) error { return nil })
	net.StubCall(tcID("c"), func(_ From, req any) (any, error) { return &tcCallReply{R: 1}, nil })
	_, err := ACall(a.Control(), tcID("p"), &tcCallReq{N: 1})
	if err == nil || !strings.Contains(err.Error(), "post-only stub") {
		t.Fatalf("Call 到 post-only stub 应显式报错，实际 %v", err)
	}
	if _, ok := err.(*TestNetMisuseError); !ok {
		t.Fatalf("错向 Call 错误类型 = %T, want *TestNetMisuseError", err)
	}
	err = APostOnce(a.Control(), tcID("c"), &tcPostReq{N: 1})
	if err == nil || !strings.Contains(err.Error(), "call-only stub") {
		t.Fatalf("Post 到 call-only stub 应显式报错，实际 %v", err)
	}
	if _, ok := err.(*TestNetMisuseError); !ok {
		t.Fatalf("错向 Post 错误类型 = %T, want *TestNetMisuseError", err)
	}
	if len(net.Unrouted()) != 0 {
		t.Fatalf("错向投递记入错误但不进未路由清单，实际 %+v", net.Unrouted())
	}
	if m := net.Misused(); len(m) != 2 || m[0].Kind != TestSendCall || m[1].Kind != TestSendPostOnce {
		t.Fatalf("Misused = %+v, want 2 条（1 Call + 1 PostOnce）", m)
	}
}

func TestTestNetCallToPeerFailsAndStubReplacesPeer(t *testing.T) {
	net := NewTestNet()
	a := NewTestControl(nil, TestControlOptions{Actor: tcID("a"), Net: net})
	net.Peer(tcID("b"), func(From, any) { t.Fatal("ACall 不投递给 Peer，不应触发对端入站") })
	_, err := ACall(a.Control(), tcID("b"), &tcCallReq{N: 1})
	if err == nil || !strings.Contains(err.Error(), "Peer only receives Post") {
		t.Fatalf("ACall 到 Peer 应显式报错，实际 %v", err)
	}
	if _, ok := err.(*TestNetMisuseError); !ok {
		t.Fatalf("ACall 到 Peer 错误类型 = %T, want *TestNetMisuseError", err)
	}
	if len(net.Misused()) != 1 {
		t.Fatalf("Call 到 Peer 应记入 Misused，实际 %+v", net.Misused())
	}
	// 同一 target 重新注册 Stub 覆盖 Peer；之后 Call 走脚本，Post 也不再入队。
	net.Stub(tcID("b"), func(_ From, req any) (any, error) {
		switch r := req.(type) {
		case *tcCallReq:
			return &tcCallReply{R: r.N + 1}, nil
		case *tcPostReq:
			return nil, nil
		}
		return nil, errors.New("unexpected req")
	})
	rep, err := ACall(a.Control(), tcID("b"), &tcCallReq{N: 41})
	if err != nil || rep.R != 42 {
		t.Fatalf("Stub 覆盖 Peer 后 ACall = %v, %v; want 42", rep, err)
	}
	if err := APostOnce(a.Control(), tcID("b"), &tcPostReq{N: 1}); err != nil {
		t.Fatalf("Stub 覆盖 Peer 后 APost 应走脚本: %v", err)
	}
	if net.Pending() != 0 {
		t.Fatalf("Stub 覆盖后不应再入 Peer 队列，pending=%d", net.Pending())
	}
	ov := net.Overrides()
	if len(ov) != 1 || ov[0].Target != tcID("b") || ov[0].Old != "peer" || ov[0].New != "stub" {
		t.Fatalf("同名覆盖应留痕 peer→stub，实际 %+v", ov)
	}
}

func TestTestNetMulticastMixesPeerStubAndUnrouted(t *testing.T) {
	net := NewTestNet()
	a := NewTestControl(nil, TestControlOptions{Actor: tcID("a"), Net: net})
	gotB := 0
	net.Peer(tcID("b"), func(_ From, req any) { gotB += req.(*tcPostReq).N })
	net.Stub(tcID("c"), func(_ From, req any) (any, error) {
		return nil, errors.New("no route: c")
	})
	res, err := AMulticastOnce(a.Control(), []tcID{"b", "c", "d"}, &tcPostReq{N: 3})
	if err != nil {
		t.Fatalf("AMulticastOnce: %v", err)
	}
	if len(res) != 2 || res[0].Id != "c" || res[0].Err.Error() != "no route: c" || res[1].Id != "d" {
		t.Fatalf("multicast 失败项 = %+v, want c(脚本错误) + d(未路由)", res)
	}
	if _, ok := res[1].Err.(*ActorNotFoundError); !ok {
		t.Fatalf("未路由 multi err = %T, want *ActorNotFoundError", res[1].Err)
	}
	if gotB != 0 || net.Pending() != 1 {
		t.Fatalf("Peer 目标应入队未投递，gotB=%d pending=%d", gotB, net.Pending())
	}
	if n := net.Pump(); n != 1 || gotB != 3 {
		t.Fatalf("Pump n=%d gotB=%d", n, gotB)
	}
}

func TestTestNetBroadcastReachesPeersOnly(t *testing.T) {
	net := NewTestNet()
	a := NewTestControl(nil, TestControlOptions{Actor: tcID("a"), Net: net})
	got := map[tcID]int{}
	net.Peer(tcID("p1"), func(_ From, req any) { got[tcID("p1")] += req.(*tcPostReq).N })
	net.Peer(tcID("p2"), func(_ From, req any) { got[tcID("p2")] += req.(*tcPostReq).N })
	net.Stub(tcID("s"), func(From, any) (any, error) {
		t.Fatal("Broadcast 不应投给 Stub")
		return nil, nil
	})
	n, err := ABroadcast(a.Control(), &tcPostReq{N: 5})
	if err != nil || n != 2 {
		t.Fatalf("ABroadcast = %d, %v; want 2", n, err)
	}
	if net.Pump() != 2 || got[tcID("p1")] != 5 || got[tcID("p2")] != 5 {
		t.Fatalf("Broadcast 投递 = %v", got)
	}
	sent := net.Sent()
	if len(sent) != 1 || sent[0].Kind != TestSendBroadcast || sent[0].Target != nil || !sent[0].Queued {
		t.Fatalf("Broadcast 记录 = %+v", sent)
	}
}

func TestTestNetTakeClearsSentButKeepsUnrouted(t *testing.T) {
	net := NewTestNet()
	a := NewTestControl(nil, TestControlOptions{Actor: tcID("a"), Net: net})
	net.Stub(tcID("ok"), func(From, any) (any, error) { return nil, nil })
	_ = APostOnce(a.Control(), tcID("ok"), &tcPostReq{N: 1})
	_ = APostOnce(a.Control(), tcID("ghost"), &tcPostReq{N: 2})

	if got := net.Take(); len(got) != 2 {
		t.Fatalf("Take = %d, want 2", len(got))
	}
	if len(net.Sent()) != 0 {
		t.Fatalf("Take 后 Sent 应清空，实际 %d", len(net.Sent()))
	}
	if net.Unrouted() == nil || len(net.Unrouted()) != 1 {
		t.Fatalf("Take 不应清掉未路由清单：%+v", net.Unrouted())
	}
}

func TestTestNetPumpRecordsDroppedEnvelopes(t *testing.T) {
	net := NewTestNet()
	a := NewTestControl(nil, TestControlOptions{Actor: tcID("a"), Net: net})
	unsub := net.Peer(tcID("b"), func(From, any) { t.Fatal("被替换后旧 Peer 不应被调用") })
	if err := APostOnce(a.Control(), tcID("b"), &tcPostReq{N: 1}); err != nil {
		t.Fatalf("APostOnce: %v", err)
	}
	// 注销后再 Post 是未路由；这里测的是"已入队、Pump 前被注销/替换"的静默丢弃：必须记入 Dropped。
	unsub()
	net.Peer(tcID("c"), func(From, any) { t.Fatal("被 Stub 覆盖后旧 Peer 不应被调用") })
	if err := APostOnce(a.Control(), tcID("c"), &tcPostReq{N: 2}); err != nil {
		t.Fatalf("APostOnce: %v", err)
	}
	net.StubPost(tcID("c"), func(From, any) error { return nil })

	if n := net.Pump(); n != 0 {
		t.Fatalf("Pump 应无投递（两条都已失效），实际 %d", n)
	}
	d := net.Dropped()
	if len(d) != 2 || d[0].Target != tcID("b") || d[0].Kind != TestSendPostOnce || d[0].Req.(*tcPostReq).N != 1 ||
		d[1].Target != tcID("c") || d[1].Req.(*tcPostReq).N != 2 {
		t.Fatalf("Dropped = %+v, want b(1) + c(2)", d)
	}
	if len(net.Unrouted()) != 0 || len(net.Misused()) != 0 {
		t.Fatalf("丢弃不应混入 Unrouted/Misused：unrouted=%d misused=%d", len(net.Unrouted()), len(net.Misused()))
	}
}
