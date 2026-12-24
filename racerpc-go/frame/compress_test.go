package frame

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"strings"
	"testing"
)

// 与 Java FrameCompressionTest / Python / Node 共用同一份 gzip 固定样本。
const compressFixturePlain = "RACE-gzip-fixture:RACE-gzip-fixture:RACE-gzip-fixture:RACE-gzip-fixture:" +
	"RACE-gzip-fixture:RACE-gzip-fixture:RACE-gzip-fixture:RACE-gzip-fixture:" +
	"RACE-gzip-fixture:RACE-gzip-fixture:RACE-gzip-fixture:RACE-gzip-fixture:" +
	"RACE-gzip-fixture:RACE-gzip-fixture:RACE-gzip-fixture:RACE-gzip-fixture:"

const compressFixtureHex = "1f8b08000000000002ff0b727476d54dafca2cd04dcbac28292d4ab50a1a1541120100b00b76a420010000"

func TestGzipRoundTrip(t *testing.T) {
	body := []byte(strings.Repeat("compress-me-", 600))
	f := &Frame{FrameType: FrameRequest, SerializeType: SerializeProtobuf,
		ConsistencyLevel: ConsistencyAP, RequestID: 9, Body: body}
	MaybeCompress(f, CompressGzip, 0)
	wire := mustEncode(t, f)
	if wire[7] != byte(CompressGzip) {
		t.Fatalf("wire compressType = %d, want GZIP", wire[7])
	}
	bodyLen := int(binary.BigEndian.Uint32(wire[26:30]))
	if bodyLen >= len(body) {
		t.Fatalf("compressed body %d not smaller than %d", bodyLen, len(body))
	}
	got, n, err := Decode(wire)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if n != len(wire) {
		t.Fatalf("consumed %d of %d", n, len(wire))
	}
	if got.CompressType != CompressGzip {
		t.Fatalf("decoded compressType = %d", got.CompressType)
	}
	if !bytes.Equal(got.Body, body) {
		t.Fatalf("decoded body mismatch")
	}
}

func TestSmallBodyStaysPlain(t *testing.T) {
	body := []byte("tiny")
	f := &Frame{FrameType: FrameRequest, SerializeType: SerializeProtobuf,
		ConsistencyLevel: ConsistencyAP, RequestID: 9, Body: body}
	MaybeCompress(f, CompressGzip, DefaultCompressMinBytes)
	if f.CompressType != CompressNone {
		t.Fatalf("below threshold must stay NONE, got %d", f.CompressType)
	}
	got, _, err := Decode(mustEncode(t, f))
	if err != nil || !bytes.Equal(got.Body, body) {
		t.Fatalf("roundtrip: err=%v body=%q", err, got.Body)
	}
}

func TestZeroThresholdCompressesNonEmptyBody(t *testing.T) {
	f := &Frame{FrameType: FrameRequest, SerializeType: SerializeProtobuf,
		ConsistencyLevel: ConsistencyAP, Body: bytes.Repeat([]byte("a"), 64)}
	MaybeCompress(f, CompressGzip, 0)
	if f.CompressType != CompressGzip {
		t.Fatalf("zero threshold must select GZIP, got %d", f.CompressType)
	}
}

func TestDecodesCrossLanguageFixture(t *testing.T) {
	gz, err := hex.DecodeString(compressFixtureHex)
	if err != nil {
		t.Fatal(err)
	}
	wire := rawFrame(Version, byte(CompressGzip), gz)
	got, _, err := Decode(wire)
	if err != nil {
		t.Fatalf("decode fixture: %v", err)
	}
	if string(got.Body) != compressFixturePlain {
		t.Fatalf("fixture body = %q", got.Body)
	}
}

func TestSnappyRejected(t *testing.T) {
	wire := rawFrame(Version, byte(CompressSnappy), []byte("x"))
	if _, _, err := Decode(wire); err == nil {
		t.Fatal("SNAPPY must be rejected")
	}
}

func TestOtherVersionRejected(t *testing.T) {
	wire := rawFrame(2, byte(CompressNone), []byte("x"))
	if _, _, err := Decode(wire); err == nil {
		t.Fatal("version 2 must be rejected")
	}
}

func TestGunzipBombRejected(t *testing.T) {
	gz, err := Gzip(make([]byte, 1024*1024))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Gunzip(gz, 4096); err == nil {
		t.Fatal("decompressed size must be bounded")
	}
}

func TestEmptyGzipBodyRejected(t *testing.T) {
	if _, err := Gunzip(nil, MaxBodyLength); err == nil {
		t.Fatal("empty body marked as GZIP must be rejected")
	}
}

func rawFrame(version, compress byte, body []byte) []byte {
	out := make([]byte, HeaderLength+len(body))
	binary.BigEndian.PutUint32(out[0:4], Magic)
	out[4] = version
	out[5] = byte(FrameRequest)
	out[6] = byte(SerializeProtobuf)
	out[7] = compress
	out[8] = byte(ConsistencyAP)
	binary.BigEndian.PutUint32(out[10:14], 1)
	binary.BigEndian.PutUint64(out[14:22], 9)
	binary.BigEndian.PutUint32(out[26:30], uint32(len(body)))
	copy(out[HeaderLength:], body)
	return out
}
