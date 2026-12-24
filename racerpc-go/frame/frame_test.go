package frame

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"strings"
	"testing"
)

// GoldenHex 由 Java DefaultFrameCodec 对确定性 Frame 编码产出（见 racerpc-protocol FrameGoldenTest）。
// 跨语言字节等价的核心验证：Go 编码必须与之完全一致。
const GoldenHex = "52414345010101000100000012341122334455667788000000070000000a0000001468656c6c6f2d626f6479000100077472616365496400000005742d303031"

func TestEncodeDecodeRoundTrip(t *testing.T) {
	original := &Frame{
		Version:          1,
		FrameType:        FrameRequest,
		SerializeType:    SerializeProtobuf,
		CompressType:     CompressNone,
		ConsistencyLevel: ConsistencyAP,
		StreamID:         0x1234,
		RequestID:        0x1122334455667788,
		Sequence:         7,
		Body:             []byte("hello-body"),
		Attachments: map[string]string{
			"traceId": "t-001",
			"grayTag": "gray",
		},
	}
	enc := mustEncode(t, original)
	got, n, err := Decode(enc)
	if err != nil {
		t.Fatalf("decode failed: %v", err)
	}
	if n != len(enc) {
		t.Fatalf("consumed = %d, want %d", n, len(enc))
	}
	if got.RequestID != original.RequestID || got.StreamID != original.StreamID {
		t.Fatalf("ids mismatch: got stream=%d req=%d", got.StreamID, got.RequestID)
	}
	if !bytes.Equal(got.Body, original.Body) {
		t.Fatalf("body mismatch")
	}
	if got.Attachments["traceId"] != "t-001" || got.Attachments["grayTag"] != "gray" {
		t.Fatalf("attachments mismatch: %v", got.Attachments)
	}
}

func TestShortRead(t *testing.T) {
	_, _, err := Decode([]byte{0x52, 0x41, 0x43})
	if err != ErrShortRead {
		t.Fatalf("want ErrShortRead, got %v", err)
	}
}

func TestMagicMismatch(t *testing.T) {
	bad := make([]byte, 40) // > HeaderLength，确保进入 magic 检查而非 shortRead
	bad[0], bad[1], bad[2], bad[3] = 0, 0, 0, 0
	_, _, err := Decode(bad)
	if _, ok := err.(*ErrMagicMismatch); !ok {
		t.Fatalf("want ErrMagicMismatch, got %v", err)
	}
}

// 头部声明超限长度时必须在解析到头部就失败，不能等到把 payload 收齐再判，
// 否则对端只要持续发送字节就能把读缓冲撑爆。
func TestDecodeRejectsOversizedBody(t *testing.T) {
	hdr := make([]byte, HeaderLength)
	binary.BigEndian.PutUint32(hdr[0:4], Magic)
	hdr[4] = Version
	hdr[5] = byte(FrameRequest)
	hdr[6] = byte(SerializeProtobuf)
	hdr[8] = byte(ConsistencyAP)
	binary.BigEndian.PutUint32(hdr[26:30], uint32(MaxBodyLength)+1)

	_, _, err := Decode(hdr)
	tooLarge, ok := err.(*ErrFrameTooLarge)
	if !ok {
		t.Fatalf("want *ErrFrameTooLarge, got %v", err)
	}
	if tooLarge.Field != "bodyLength" {
		t.Fatalf("field = %q, want bodyLength", tooLarge.Field)
	}
}

func TestDecodeRejectsOversizedAttachments(t *testing.T) {
	hdr := make([]byte, HeaderLength)
	binary.BigEndian.PutUint32(hdr[0:4], Magic)
	hdr[4] = Version
	hdr[5] = byte(FrameRequest)
	hdr[6] = byte(SerializeProtobuf)
	hdr[8] = byte(ConsistencyAP)
	binary.BigEndian.PutUint32(hdr[30:34], uint32(MaxAttachLength)+1)

	_, _, err := Decode(hdr)
	tooLarge, ok := err.(*ErrFrameTooLarge)
	if !ok {
		t.Fatalf("want *ErrFrameTooLarge, got %v", err)
	}
	if tooLarge.Field != "attachLength" {
		t.Fatalf("field = %q, want attachLength", tooLarge.Field)
	}
}

// 边界值本身必须放行，保证上限不会误伤正常大报文。
func TestDecodeAcceptsFramesAtLimit(t *testing.T) {
	f := &Frame{
		FrameType:        FrameRequest,
		SerializeType:    SerializeProtobuf,
		ConsistencyLevel: ConsistencyAP,
		Body:             make([]byte, MaxBodyLength),
	}
	enc := mustEncode(t, f)
	got, n, err := Decode(enc)
	if err != nil {
		t.Fatalf("decode at limit failed: %v", err)
	}
	if n != len(enc) || len(got.Body) != MaxBodyLength {
		t.Fatalf("consumed = %d body = %d, want %d", n, len(got.Body), MaxBodyLength)
	}
}

// golden 是 Java DefaultFrameCodec 对同一个 Frame 的编码结果（hex），
// 由 Java 端 FrameGoldenTest 产出。跨语言字节等价的核心验证：Go 编码必须与之完全一致。
// 注：attachments 在跨语言协议中是 kv 集合（顺序不影响语义），但 Java 用 LinkedHashMap
// 插入序、Go map 无序，为做严格字节比对，golden 只放单个 attachment 规避顺序问题；
// 多 attachment 的语义等价由 TestEncodeDecodeRoundTrip 覆盖。
func TestGoldenBytesMatchJava(t *testing.T) {
	golden, _ := hex.DecodeString(GoldenHex)
	enc := mustEncode(t, goldenFrame())
	if !bytes.Equal(enc, golden) {
		t.Fatalf("Go frame bytes != Java golden\n go:  %s\n java:%s",
			hex.EncodeToString(enc), GoldenHex)
	}
}

func goldenFrame() *Frame {
	return &Frame{
		Version:          1,
		FrameType:        FrameRequest,
		SerializeType:    SerializeProtobuf,
		CompressType:     CompressNone,
		ConsistencyLevel: ConsistencyAP,
		StreamID:         0x1234,
		RequestID:        0x1122334455667788,
		Sequence:         7,
		Body:             []byte("hello-body"),
		Attachments: map[string]string{
			"traceId": "t-001",
		},
	}
}

func TestEncodeDefaultsToVersionOne(t *testing.T) {
	if version := mustEncode(t, &Frame{FrameType: FrameRequest})[4]; version != Version {
		t.Fatalf("default wire version = %d; want %d", version, Version)
	}
}

func TestEncodeRejectsUnsupportedVersion(t *testing.T) {
	_, err := Encode(&Frame{FrameType: FrameRequest, Version: Version + 1})
	bad, ok := err.(*ErrUnsupportedHeader)
	if !ok || bad.Field != "version" {
		t.Fatalf("want version header error, got %v", err)
	}
}

func TestEncodeRejectsOversizedBody(t *testing.T) {
	_, err := Encode(&Frame{FrameType: FrameRequest, Body: make([]byte, MaxBodyLength+1)})
	tooLarge, ok := err.(*ErrFrameTooLarge)
	if !ok || tooLarge.Field != "bodyLength" {
		t.Fatalf("want bodyLength error, got %v", err)
	}
}

func TestEncodeRejectsOversizedAttachments(t *testing.T) {
	_, err := Encode(&Frame{
		FrameType:   FrameRequest,
		Attachments: map[string]string{"value": strings.Repeat("x", MaxAttachLength)},
	})
	tooLarge, ok := err.(*ErrFrameTooLarge)
	if !ok || tooLarge.Field != "attachLength" {
		t.Fatalf("want attachLength error, got %v", err)
	}
}

// Java DefaultFrameCodec 会拒绝未知版本，Go 必须同样拒绝，否则协议升版时四端行为分叉。
func TestDecodeRejectsUnsupportedVersion(t *testing.T) {
	enc := mustEncode(t, &Frame{FrameType: FrameRequest, SerializeType: SerializeProtobuf, ConsistencyLevel: ConsistencyAP})
	enc[4] = Version + 1
	_, _, err := Decode(enc)
	bad, ok := err.(*ErrUnsupportedHeader)
	if !ok || bad.Field != "version" {
		t.Fatalf("want version header error, got %v", err)
	}
}

// SNAPPY 只是协议保留值：四端未实现，收到必须当协议错误，不能把压缩字节当明文交给反序列化。
func TestDecodeRejectsSnappy(t *testing.T) {
	enc := rawFrame(Version, byte(CompressSnappy), []byte("compressed"))
	_, _, err := Decode(enc)
	bad, ok := err.(*ErrUnsupportedHeader)
	if !ok || bad.Field != "compressType" {
		t.Fatalf("want compressType header error, got %v", err)
	}
}

func TestEncodeRejectsSnappy(t *testing.T) {
	_, err := Encode(&Frame{
		FrameType:        FrameRequest,
		SerializeType:    SerializeProtobuf,
		CompressType:     CompressSnappy,
		ConsistencyLevel: ConsistencyAP,
		Body:             []byte("plain"),
	})
	bad, ok := err.(*ErrUnsupportedHeader)
	if !ok || bad.Field != "compressType" {
		t.Fatalf("want compressType header error, got %v", err)
	}
}

func mustEncode(t *testing.T, f *Frame) []byte {
	t.Helper()
	wire, err := Encode(f)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return wire
}
