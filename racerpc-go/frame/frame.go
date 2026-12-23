// Package frame 实现 Java DefaultFrameCodec 的等价编解码，逐字节兼容。
//
// 布局（大端，总头 32B）：
//
//	magic(4) | version(1) | frameType(1) | serializeType(1) | compressType(1)
//	| consistencyLevel(1) | reserved(1) | streamId(4) | requestId(8)
//	| sequence(4) | bodyLength(4) | attachLength(4)
//	| body | attachments
//
// magic = 0x52414345 (ASCII "RACE")。
package frame

import (
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	Magic   uint32 = 0x52414345
	Version byte   = 1
	// HeaderLength 实际为 34 字节（magic4 + 6 个单字节字段 + streamId4 + requestId8 + sequence4 + bodyLen4 + attachLen4）。
	HeaderLength int = 34
)

// 帧长度上限，与 Java ProtocolConstants 保持一致。
// bodyLength / attachLength 来自对端，属于不可信输入：超限必须在解析完头部后立刻拒绝并关闭连接，
// 否则对端声明一个超大长度再持续发送数据，就能把读缓冲撑到内存耗尽。
const (
	MaxBodyLength   int = 10 * 1024 * 1024
	MaxAttachLength int = 64 * 1024
	// MaxFrameLength 单帧理论最大长度（头 + 最大 body + 最大 attachments）。
	MaxFrameLength int = HeaderLength + MaxBodyLength + MaxAttachLength
)

// FrameType 协议帧类型，与 Java FrameType 一致。
type FrameType byte

const (
	FrameRequest       FrameType = 1
	FrameResponse      FrameType = 2
	FrameStreamOpen    FrameType = 3
	FrameStreamData    FrameType = 4
	FrameStreamClose   FrameType = 5
	FrameStreamRst     FrameType = 6
	FrameHeartbeatPing FrameType = 7
	FrameHeartbeatPong FrameType = 8
	FrameControl       FrameType = 9
)

// SerializeType 序列化算法，与 Java SerializeType 一致。
type SerializeType byte

const (
	SerializeProtobuf SerializeType = 1
	SerializeHessian2 SerializeType = 2
	SerializeJSON     SerializeType = 3
)

// CompressType 压缩算法。v1 只定义 NONE：Java 侧 GZIP/SNAPPY 只有占位枚举，
// 四端都没有实现压缩与解压，收到非 NONE 必须在解码期拒绝，否则接收方会把
// 压缩字节当明文反序列化，报出的错误与真实原因完全无关。
type CompressType byte

const (
	CompressNone CompressType = 0
)

// ConsistencyLevel 一致性级别，与 Java ConsistencyLevel 一致（AP=1, CP=2）。
type ConsistencyLevel byte

const (
	ConsistencyAP ConsistencyLevel = 1
	ConsistencyCP ConsistencyLevel = 2
)

// Frame 协议帧数据模型，与 Java Frame 字段一一对应。
type Frame struct {
	Version          byte
	FrameType        FrameType
	SerializeType    SerializeType
	CompressType     CompressType
	ConsistencyLevel ConsistencyLevel
	StreamID         int32
	RequestID        int64
	Sequence         int32
	Body             []byte
	Attachments      map[string]string
}

// Heartbeat constructs a RACE control frame with the standard empty payload and header defaults.
func Heartbeat(kind FrameType, requestID int64) *Frame {
	return &Frame{FrameType: kind, RequestID: requestID, SerializeType: SerializeProtobuf, ConsistencyLevel: ConsistencyAP}
}

// Encode 把 Frame 编码为字节切片（含 34B 头 + body + attachments）。
func Encode(f *Frame) []byte {
	body := f.Body
	if body == nil {
		body = []byte{}
	}
	attachBytes := EncodeAttachments(f.Attachments)
	out := make([]byte, 0, HeaderLength+len(body)+len(attachBytes))
	hdr := make([]byte, HeaderLength)
	binary.BigEndian.PutUint32(hdr[0:4], Magic)
	hdr[4] = f.Version
	if hdr[4] == 0 {
		hdr[4] = Version
	}
	hdr[5] = byte(f.FrameType)
	hdr[6] = byte(f.SerializeType)
	hdr[7] = byte(f.CompressType)
	hdr[8] = byte(f.ConsistencyLevel)
	hdr[9] = 0 // reserved
	binary.BigEndian.PutUint32(hdr[10:14], uint32(f.StreamID))
	binary.BigEndian.PutUint64(hdr[14:22], uint64(f.RequestID))
	binary.BigEndian.PutUint32(hdr[22:26], uint32(f.Sequence))
	binary.BigEndian.PutUint32(hdr[26:30], uint32(len(body)))
	binary.BigEndian.PutUint32(hdr[30:34], uint32(len(attachBytes)))
	out = append(out, hdr...)
	out = append(out, body...)
	out = append(out, attachBytes...)
	return out
}

// ErrShortRead 读到的字节不足以构成一个完整帧。
var ErrShortRead = errors.New("frame: not enough bytes")

// ErrMagicMismatch magic 不匹配，连接应被关闭以重置帧边界。
type ErrMagicMismatch struct {
	Got uint32
}

func (e *ErrMagicMismatch) Error() string {
	return fmt.Sprintf("frame: magic mismatch: expected 0x%x got 0x%x", Magic, e.Got)
}

// ErrFrameTooLarge 头部声明的长度超过上限，连接应被关闭。
type ErrFrameTooLarge struct {
	Field  string
	Length uint32
	Max    int
}

func (e *ErrFrameTooLarge) Error() string {
	return fmt.Sprintf("frame: %s %d exceeds limit %d", e.Field, e.Length, e.Max)
}

// ErrUnsupportedHeader 头字段取值超出 v1 定义范围（版本、压缩算法），连接应被关闭。
type ErrUnsupportedHeader struct {
	Field string
	Value byte
}

func (e *ErrUnsupportedHeader) Error() string {
	return fmt.Sprintf("frame: unsupported %s %d", e.Field, e.Value)
}

// Decode 从 in 解码一个完整帧。若字节不足返回 ErrShortRead（半包，调用方应等待更多数据）。
// magic 不匹配返回 *ErrMagicMismatch，长度超限返回 *ErrFrameTooLarge，
// 版本或压缩算法不受支持返回 *ErrUnsupportedHeader（均为协议错误，调用方应关闭连接）。
func Decode(in []byte) (*Frame, int, error) {
	if len(in) < HeaderLength {
		return nil, 0, ErrShortRead
	}
	magic := binary.BigEndian.Uint32(in[0:4])
	if magic != Magic {
		return nil, 0, &ErrMagicMismatch{Got: magic}
	}
	if v := in[4]; v != Version {
		return nil, 0, &ErrUnsupportedHeader{Field: "version", Value: v}
	}
	if c := in[7]; c != byte(CompressNone) {
		return nil, 0, &ErrUnsupportedHeader{Field: "compressType", Value: c}
	}
	if declared := binary.BigEndian.Uint32(in[26:30]); declared > uint32(MaxBodyLength) {
		return nil, 0, &ErrFrameTooLarge{Field: "bodyLength", Length: declared, Max: MaxBodyLength}
	}
	if declared := binary.BigEndian.Uint32(in[30:34]); declared > uint32(MaxAttachLength) {
		return nil, 0, &ErrFrameTooLarge{Field: "attachLength", Length: declared, Max: MaxAttachLength}
	}
	bodyLen := int(binary.BigEndian.Uint32(in[26:30]))
	attachLen := int(binary.BigEndian.Uint32(in[30:34]))
	total := HeaderLength + bodyLen + attachLen
	if len(in) < total {
		return nil, 0, ErrShortRead
	}
	f := &Frame{
		Version:          in[4],
		FrameType:        FrameType(in[5]),
		SerializeType:    SerializeType(in[6]),
		CompressType:     CompressType(in[7]),
		ConsistencyLevel: ConsistencyLevel(in[8]),
		StreamID:         int32(binary.BigEndian.Uint32(in[10:14])),
		RequestID:        int64(binary.BigEndian.Uint64(in[14:22])),
		Sequence:         int32(binary.BigEndian.Uint32(in[22:26])),
	}
	bodyStart := HeaderLength
	bodyEnd := bodyStart + bodyLen
	f.Body = make([]byte, bodyLen)
	copy(f.Body, in[bodyStart:bodyEnd])
	attachBytes := in[bodyEnd : bodyEnd+attachLen]
	f.Attachments = DecodeAttachments(attachBytes)
	return f, total, nil
}
