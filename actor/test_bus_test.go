package actor

import (
	"errors"
	"testing"
)

func TestTestBusQueuesAndPumpsRoundTrip(t *testing.T) {
	bus := NewTestBus()
	a := NewTestControl(nil, TestControlOptions{Actor: tcID("a"), Bus: bus})
	b := NewTestControl(nil, TestControlOptions{Actor: tcID("b"), Bus: bus})

	var gotAtA []int
	bus.Subscribe(tcID("a"), func(req any) {
		gotAtA = append(gotAtA, req.(*tcPostReq).N)
	})
	bus.Subscribe(tcID("b"), func(req any) {
		if err := APost(b.Control(), tcID("a"), &tcPostReq{N: req.(*tcPostReq).N + 1}); err != nil {
			t.Fatalf("peer reply: %v", err)
		}
	})

	if err := APostOnce(a.Control(), tcID("b"), &tcPostReq{N: 1}); err != nil {
		t.Fatalf("APostOnce: %v", err)
	}
	// 异步语义：post 返回时消息仅在总线队列里，尚未进入对端 handler。
	if bus.Pending() != 1 || len(gotAtA) != 0 {
		t.Fatalf("投递前的总线状态：pending=%d gotAtA=%v", bus.Pending(), gotAtA)
	}
	if posts := a.Posts(); len(posts) != 1 || posts[0].Req.(*tcPostReq).N != 1 || !posts[0].Once {
		t.Fatalf("出站记录应保留：%+v", posts)
	}
	// Pump 一次推平：a→b 入站，b 处理中回邮 b→a 继续入队并在同一次 Pump 内到达 a。
	if n := bus.Pump(); n != 2 {
		t.Fatalf("Pump 应投递 2 条，实际 %d", n)
	}
	if len(gotAtA) != 1 || gotAtA[0] != 2 {
		t.Fatalf("回邮应到达 a，实际 %v", gotAtA)
	}
	if bus.Pending() != 0 {
		t.Fatalf("Pump 后队列应排空，实际 %d", bus.Pending())
	}
}

func TestTestBusFallsBackForUnregisteredTarget(t *testing.T) {
	bus := NewTestBus()
	a := NewTestControl(nil, TestControlOptions{Actor: tcID("a"), Bus: bus})

	scripted := 0
	a.OnPost(func(target any, req any, once bool) error {
		scripted++
		return errors.New("handled by script: " + string(target.(tcID)))
	})
	if err := APostOnce(a.Control(), tcID("ghost"), &tcPostReq{N: 1}); err == nil || err.Error() != "handled by script: ghost" {
		t.Fatalf("未注册目标应走 OnPost 脚本，实际 %v", err)
	}
	if scripted != 1 || bus.Pending() != 0 {
		t.Fatalf("scripted=%d pending=%d", scripted, bus.Pending())
	}

	// 注销后重新变回未注册目标，回到脚本路径。
	unsub := bus.Subscribe(tcID("ghost2"), func(any) { t.Fatal("已注销，不应再投递") })
	unsub()
	if err := APostOnce(a.Control(), tcID("ghost2"), &tcPostReq{N: 2}); err == nil {
		t.Fatal("注销后应回到脚本路径（返回脚本错误）")
	}
	if scripted != 2 {
		t.Fatalf("注销后脚本应再被调用一次，实际 %d", scripted)
	}
}

func TestTestBusMulticastMixesRegisteredAndScripted(t *testing.T) {
	bus := NewTestBus()
	a := NewTestControl(nil, TestControlOptions{Actor: tcID("a"), Bus: bus})
	gotB := 0
	bus.Subscribe(tcID("b"), func(req any) { gotB += req.(*tcPostReq).N })

	a.OnPost(func(target any, req any, once bool) error {
		return errors.New("no route: " + string(target.(tcID)))
	})
	res, err := AMulticastOnce(a.Control(), []tcID{"b", "c"}, &tcPostReq{N: 3})
	if err != nil || len(res) != 1 || res[0].Id != "c" || res[0].Err == nil || res[0].Err.Error() != "no route: c" {
		t.Fatalf("multicast res=%v err=%v", res, err)
	}
	if gotB != 0 || bus.Pending() != 1 {
		t.Fatalf("已注册目标应入队未投递，gotB=%d pending=%d", gotB, bus.Pending())
	}
	if n := bus.Pump(); n != 1 || gotB != 3 {
		t.Fatalf("Pump n=%d gotB=%d", n, gotB)
	}
}
