// Package frame 实现 Java DefaultFrameCodec 的等价编解码，逐字节兼容。
//
// 布局（大端，总头 34B）：
//
//	magic(4) | version(1) | frameType(1) | serializeType(1) | compressType(1)
//	| consistencyLevel(1) | reserved(1) | streamId(4) | requestId(8)
//	| sequence(4) | bodyLength(4) | attachLength(4)
//	| body | attachments
//
// magic = 0x52414345 (ASCII "RACE")。
package frame

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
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

// CompressType 压缩算法。GZIP 作用于 body，attachments 始终明文；
// SNAPPY 在协议中保留但四端都未实现，解码期必须拒绝。
type CompressType byte

const (
	CompressNone   CompressType = 0
	CompressGzip   CompressType = 1
	CompressSnappy CompressType = 2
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

// RstMessageTooLong 是 STREAM_RST 附件超限时替换后的固定错误串，与 Java 侧一致。
const RstMessageTooLong = "error message exceeds RACE attachment limit"

// ResetAttachments 构造 STREAM_RST 的附件（errorCode + error）。
//
// RST 是流终止的唯一信号：附件编码失败会让客户端一直等流结束。业务异常消息不可控，
// 因此超限时替换为固定短串，保证这里返回的附件一定能编码发出。
func ResetAttachments(code, message string) map[string]string {
	attachments := map[string]string{
		"errorCode": normalizeResetCode(code),
		"error":     message,
	}
	if len(EncodeAttachments(attachments)) <= MaxAttachLength {
		return attachments
	}
	attachments["error"] = RstMessageTooLong
	if len(EncodeAttachments(attachments)) > MaxAttachLength {
		// errorCode 也异常超长时退回 UNKNOWN，优先保证 RST 可传输。
		attachments["errorCode"] = "UNKNOWN"
	}
	return attachments
}

// normalizeResetCode 只接受协议内的错误码形状（大写字母、数字、下划线）。
// 非契约值统一归为 UNKNOWN，避免异常输入把附件撑大或污染客户端错误分类。
func normalizeResetCode(code string) string {
	if code == "" || len(code) > 32 || code[0] < 'A' || code[0] > 'Z' {
		return "UNKNOWN"
	}
	for i := 0; i < len(code); i++ {
		c := code[i]
		if (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' {
			return "UNKNOWN"
		}
	}
	return code
}

// Encode 把 Frame 编码为字节切片（含 34B 头 + body + attachments）。
// 不支持的版本或压缩类型会返回 *ErrUnsupportedHeader，避免写出接收端必然拒绝的帧。
func Encode(f *Frame) ([]byte, error) {
	body := f.Body
	if body == nil {
		body = []byte{}
	}
	version := f.Version
	if version == 0 {
		version = Version
	}
	if version != Version {
		return nil, &ErrUnsupportedHeader{Field: "version", Value: version}
	}
	if len(body) > MaxBodyLength {
		return nil, &ErrFrameTooLarge{Field: "bodyLength", Length: uint32(len(body)), Max: MaxBodyLength}
	}
	compressType := f.CompressType
	if err := ValidateCompressType(compressType); err != nil {
		return nil, err
	}
	if compressType == CompressGzip && len(body) > 0 {
		if compressed, err := Gzip(body); err == nil && len(compressed) < len(body) && len(compressed) <= MaxBodyLength {
			body = compressed
		} else {
			// 压缩无收益或越界时回退明文，接收端按头部 NONE 直接读取原始字节。
			compressType = CompressNone
		}
	} else if compressType == CompressGzip {
		compressType = CompressNone
	}
	attachBytes := EncodeAttachments(f.Attachments)
	if len(attachBytes) > MaxAttachLength {
		return nil, &ErrFrameTooLarge{Field: "attachLength", Length: uint32(len(attachBytes)), Max: MaxAttachLength}
	}
	out := make([]byte, 0, HeaderLength+len(body)+len(attachBytes))
	hdr := make([]byte, HeaderLength)
	binary.BigEndian.PutUint32(hdr[0:4], Magic)
	hdr[4] = version
	hdr[5] = byte(f.FrameType)
	hdr[6] = byte(f.SerializeType)
	hdr[7] = byte(compressType)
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
	return out, nil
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

// ValidateCompressType checks a v1 compression setting. SNAPPY is reserved but
// not implemented, so both configuration and wire encoding must reject it.
func ValidateCompressType(c CompressType) error {
	if c != CompressNone && c != CompressGzip {
		return &ErrUnsupportedHeader{Field: "compressType", Value: byte(c)}
	}
	return nil
}

// ErrCompression 正文压缩字节无法解压（数据损坏或不是 gzip），连接应被关闭。
type ErrCompression struct {
	Reason string
}

func (e *ErrCompression) Error() string {
	return "frame: compression error: " + e.Reason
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
	if c := CompressType(in[7]); ValidateCompressType(c) != nil {
		return nil, 0, &ErrUnsupportedHeader{Field: "compressType", Value: byte(c)}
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
	if f.CompressType == CompressGzip {
		decompressed, err := Gunzip(f.Body, MaxBodyLength)
		if err != nil {
			return nil, 0, err
		}
		f.Body = decompressed
	}
	attachBytes := in[bodyEnd : bodyEnd+attachLen]
	f.Attachments = DecodeAttachments(attachBytes)
	return f, total, nil
}

// MaybeCompress 按策略给帧打上 GZIP 标记，实际压缩在 Encode 内完成。
// minBytes<0 时使用 DefaultCompressMinBytes；0 表示压缩所有非空 body。
func MaybeCompress(f *Frame, compress CompressType, minBytes int) {
	if compress != CompressGzip || len(f.Body) == 0 {
		return
	}
	if minBytes < 0 {
		minBytes = DefaultCompressMinBytes
	}
	if len(f.Body) >= minBytes {
		f.CompressType = CompressGzip
	}
}

// DefaultCompressMinBytes 默认压缩阈值，与 Java CompressionConfig 一致。
const DefaultCompressMinBytes = 1024

// Gzip 压缩字节切片。
func Gzip(in []byte) ([]byte, error) {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(in); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Gunzip 解压并把输出限制在 max 字节内，防止压缩炸弹。
func Gunzip(in []byte, max int) ([]byte, error) {
	if len(in) == 0 {
		return nil, &ErrCompression{Reason: "empty body marked as GZIP"}
	}
	r, err := gzip.NewReader(bytes.NewReader(in))
	if err != nil {
		return nil, &ErrCompression{Reason: "invalid gzip body"}
	}
	defer r.Close()
	var buf bytes.Buffer
	limited := io.LimitReader(r, int64(max)+1)
	if _, err := buf.ReadFrom(limited); err != nil {
		return nil, &ErrCompression{Reason: err.Error()}
	}
	if buf.Len() > max {
		return nil, &ErrFrameTooLarge{Field: "decompressedBodyLength", Length: uint32(buf.Len()), Max: max}
	}
	return buf.Bytes(), nil
}
