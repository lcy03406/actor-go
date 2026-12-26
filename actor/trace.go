package actor

import (
	"log/slog"
)

type From struct {
	Origin string `json:"origin,omitempty"`  //初始来源
	ReqSeq string `json:"req_seq,omitempty"` //请求序号
}

func (f From) String() string {
	return f.Origin + ":" + f.ReqSeq
}

func OriginFrom(origin string) From {
	return From{Origin: origin, ReqSeq: origin}
}

func MakeFrom[A ActorId](id A, seq string) From {
	return makeFromBase(id, seq)
}

// makeFromBase 与 MakeFrom 同义，入参是擦除具体类型的 ActorIdBase（如控制块保存的 selfId）。
func makeFromBase(id ActorIdBase, seq string) From {
	reqSeq := string(id.ActorType()) + "." + id.String() + "." + seq
	return From{Origin: reqSeq, ReqSeq: reqSeq}
}

func traceLogSend(logger *slog.Logger, title string, next From, to any, reqType string, req any) {
	logger.Info(title, "next", next.String(), "to", to, "req", reqType, "msg", req)
}
