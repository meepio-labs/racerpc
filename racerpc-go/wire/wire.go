// Package wire 实现跨语言控制面信封的 Go 侧编解码，与 Java WireEnvelopeCodec 语义一致。
//
// wire 信封承载控制面元数据（serviceKey/methodName/error 等）+ 业务参数/返回值的字节。
// 业务参数本身是 protobuf 消息，每个参数 toByteArray 后填入 RpcRequestWire.Arguments，
// proto 全限定名填入 ParameterTypeNames，供对端还原。
package wire

import (
	"fmt"
	"log/slog"

	"github.com/meepio-labs/racerpc/racerpc-go/errcode"
	pb "github.com/meepio-labs/racerpc/racerpc-go/proto/rpc"
	"google.golang.org/protobuf/proto"
)

// ProtoArg 是一个业务参数：消息本身 + 它的 proto 全限定名。
// 全限定名由 proto.Message.ProtoReflect().Descriptor().FullName() 取得。
type ProtoArg struct {
	Msg proto.Message
}

func fullName(m proto.Message) string {
	return string(m.ProtoReflect().Descriptor().FullName())
}

// BuildRequest 构造一个 REQUEST 帧的 body（RpcRequestWire protobuf 字节）。
func BuildRequest(serviceKey, methodName string, args []proto.Message) ([]byte, error) {
	b := &pb.RpcRequestWire{
		ServiceKey:         serviceKey,
		MethodName:         methodName,
		ParameterTypeNames: make([]string, len(args)),
		Arguments:          make([][]byte, len(args)),
	}
	for i, a := range args {
		if a == nil {
			b.ParameterTypeNames[i] = ""
			b.Arguments[i] = nil
			continue
		}
		bs, err := proto.Marshal(a)
		if err != nil {
			return nil, fmt.Errorf("marshal arg[%d]: %w", i, err)
		}
		b.ParameterTypeNames[i] = fullName(a)
		b.Arguments[i] = bs
	}
	return proto.Marshal(b)
}

// ParsedRequest 是 ParseRequest 的结果。
type ParsedRequest struct {
	ServiceKey  string
	MethodName  string
	ParamTypes  []string
	ParamBytes  [][]byte
}

// ParseRequest 解析 REQUEST 帧的 body。
func ParseRequest(body []byte) (*ParsedRequest, error) {
	w := &pb.RpcRequestWire{}
	if err := proto.Unmarshal(body, w); err != nil {
		return nil, fmt.Errorf("unmarshal RpcRequestWire: %w", err)
	}
	return &ParsedRequest{
		ServiceKey:  w.GetServiceKey(),
		MethodName:  w.GetMethodName(),
		ParamTypes:  w.GetParameterTypeNames(),
		ParamBytes:  w.GetArguments(),
	}, nil
}

// BuildResponse 成功：value 是业务返回消息。
func BuildResponse(value proto.Message) ([]byte, error) {
	b := &pb.RpcResponseWire{HasError: false}
	if value != nil {
		bs, err := proto.Marshal(value)
		if err != nil {
			return nil, fmt.Errorf("marshal response value: %w", err)
		}
		b.Value = bs
		b.ValueTypeName = fullName(value)
	}
	return proto.Marshal(b)
}

// BuildErrorResponse 构造错误响应。code 必须为 errcode 合法码，否则回落 UNKNOWN 并记日志，
// 防止未知/拼写错误的错误码上线导致跨语言 consumer 误判重试/熔断策略。
func BuildErrorResponse(code, message string) ([]byte, error) {
	if !errcode.IsValid(code) {
		slog.Warn("rpc unknown error code, fallback to UNKNOWN", "code", code)
		code = errcode.UNKNOWN
	}
	b := &pb.RpcResponseWire{
		HasError:     true,
		ErrorCode:    code,
		ErrorMessage: message,
	}
	return proto.Marshal(b)
}

// ParsedResponse 是 ParseResponse 的结果。
type ParsedResponse struct {
	HasError      bool
	ErrorCode     string
	ErrorMessage  string
	ValueBytes    []byte
	ValueTypeName string
}

// ParseResponse 解析 RESPONSE 帧的 body。
func ParseResponse(body []byte) (*ParsedResponse, error) {
	w := &pb.RpcResponseWire{}
	if err := proto.Unmarshal(body, w); err != nil {
		return nil, fmt.Errorf("unmarshal RpcResponseWire: %w", err)
	}
	return &ParsedResponse{
		HasError:      w.GetHasError(),
		ErrorCode:     w.GetErrorCode(),
		ErrorMessage:  w.GetErrorMessage(),
		ValueBytes:    w.GetValue(),
		ValueTypeName: w.GetValueTypeName(),
	}, nil
}
