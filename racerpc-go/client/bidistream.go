package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"github.com/meepio-labs/racerpc/racerpc-go/rpccontext"
	"github.com/meepio-labs/racerpc/racerpc-go/wire"
	"google.golang.org/protobuf/proto"
)

// BidiStream 双向流句柄。Send 发送业务消息，Recv 接收对端推送。
// 适用于 client-streaming（只 Send 不 Recv，或 Recv 单个 close）与 bidi-streaming。
type BidiStream struct {
	client    *Client
	conn      net.Conn
	state     *streamState
	streamID  int32
	requestID int64

	sendClosed atomic.Bool
}

// InvokeBidiStream 发起双向流。返回 BidiStream 供业务双向收发。
//   - newMsg：每个入站分片用此工厂构造空消息再 Unmarshal。
//   - timeoutMillis：0 表示不限；超时关闭流并返回 ctx.Err()。
func (c *Client) InvokeBidiStream(serviceKey, methodName string, args []proto.Message,
	newMsg NewMsgFn, timeoutMillis int64) (*BidiStream, error) {
	return c.InvokeBidiStreamCtx(context.Background(), serviceKey, methodName, args, newMsg, timeoutMillis)
}

// InvokeBidiStreamCtx 是 InvokeBidiStream 的带 ctx 版本，ctx 中的 rpccontext
// 会随 STREAM_OPEN 的 attachments 透传给 Provider。
func (c *Client) InvokeBidiStreamCtx(ctx context.Context, serviceKey, methodName string, args []proto.Message,
	newMsg NewMsgFn, timeoutMillis int64) (stream *BidiStream, callErr error) {
	if c.closed.Load() {
		return nil, errors.New("client closed")
	}
	// 追踪先于建请求体：序列化失败同样留一条失败 Span。
	traceID, spanID, trace := c.startStreamTrace(ctx, serviceKey, methodName, "consumer")
	// 建流失败（序列化、容量、断连、写失败）都在此结束 Span。成功返回后
	// Span 归 streamState 所有，由 finish 在流终止时结束。
	defer func() {
		if callErr != nil {
			trace.end(callErr)
		}
	}()
	body, err := wire.BuildRequest(serviceKey, methodName, args)
	if err != nil {
		return nil, err
	}
	c.connMu.RLock()
	conn := c.conn
	c.connMu.RUnlock()
	if conn == nil {
		return nil, fmt.Errorf("connection unavailable: reconnecting")
	}
	id := int64(atomic.AddUint64(&c.nextID, 1))
	streamID := int32(id)
	sh := &streamState{
		newMsg:       newMsg,
		done:         make(chan struct{}),
		bidi:         true,
		recvCh:       make(chan bidiInbound, c.streamRecvQueue),
		maxRecvBytes: c.streamRecvBufferBytes.Load(),
		conn:         conn,
		trace:        trace,
	}
	c.pendingMu.Lock()
	if !c.hasCapacityLocked() {
		c.pendingMu.Unlock()
		return nil, &RpcError{Code: "LIMIT", Message: "client connection pending limit reached"}
	}
	c.streamMu.Lock()
	c.streams[streamID] = sh
	c.streamMu.Unlock()
	c.pendingMu.Unlock()

	atts := c.attachments(ctx, serviceKey, methodName)
	atts[rpccontext.TraceIDKey] = traceID
	atts[rpccontext.SpanIDKey] = spanID
	req := &frame.Frame{
		FrameType:        frame.FrameStreamOpen,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: frame.ConsistencyAP,
		StreamID:         streamID,
		RequestID:        id,
		Body:             body,
		Attachments:      atts,
	}
	err = c.writeFrameBounded(conn, req, c.writeTimeout())
	if err != nil {
		c.streamMu.Lock()
		delete(c.streams, streamID)
		c.streamMu.Unlock()
		return nil, fmt.Errorf("write stream open: %w", err)
	}

	bs := &BidiStream{
		client:    c,
		conn:      conn,
		state:     sh,
		streamID:  streamID,
		requestID: id,
	}

	if timeoutMillis > 0 {
		go func() {
			timer := time.NewTimer(time.Duration(timeoutMillis) * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
				// 超时后主动 RST：Provider 据此停止推送并尽快归还 inflight。
				if sh.finish(context.DeadlineExceeded) {
					c.sendStreamReset(conn, streamID, id, "TIMEOUT",
						fmt.Sprintf("client cancelled: stream timeout after %dms", timeoutMillis))
				}
			case <-sh.done:
			}
		}()
	}

	// 流结束时清理 map
	go func() {
		<-sh.done
		c.streamMu.Lock()
		delete(c.streams, streamID)
		c.streamMu.Unlock()
	}()

	return bs, nil
}

// Send 发送一条业务消息（STREAM_DATA）。client-streaming/bidi 用。
func (b *BidiStream) Send(msg proto.Message) error {
	if b.sendClosed.Load() {
		return errors.New("send side already closed")
	}
	body, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	f := &frame.Frame{
		FrameType:        frame.FrameStreamData,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: frame.ConsistencyAP,
		StreamID:         b.streamID,
		RequestID:        b.requestID,
		Body:             body,
	}
	return b.client.writeFrameBounded(b.conn, f, b.client.writeTimeout())
}

// CloseSend 告知对端 client 侧发送完毕（STREAM_CLOSE）。
// 之后仍可 Recv 对端剩余推送。
func (b *BidiStream) CloseSend() error {
	if !b.sendClosed.CompareAndSwap(false, true) {
		return nil
	}
	f := &frame.Frame{
		FrameType:        frame.FrameStreamClose,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: frame.ConsistencyAP,
		StreamID:         b.streamID,
		RequestID:        b.requestID,
	}
	return b.client.writeFrameBounded(b.conn, f, b.client.writeTimeout())
}

// Recv 接收对端一条推送。流正常结束时返回 nil, io.EOF。
func (b *BidiStream) Recv() (proto.Message, error) {
	select {
	case env := <-b.state.recvCh:
		b.state.releaseRecvBytes(env.size)
		return env.msg, nil
	case <-b.state.done:
		// The read loop may already have queued DATA before processing CLOSE or RST.
		select {
		case env := <-b.state.recvCh:
			b.state.releaseRecvBytes(env.size)
			return env.msg, nil
		default:
			return nil, b.state.terminalErr
		}
	}
}

// Close 主动关闭流（STREAM_RST）。幂等。
func (b *BidiStream) Close() error {
	b.state.finish(errors.New("client closed stream"))
	f := &frame.Frame{
		FrameType:        frame.FrameStreamRst,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: frame.ConsistencyAP,
		StreamID:         b.streamID,
		RequestID:        b.requestID,
	}
	_ = b.client.writeFrameBounded(b.conn, f, b.client.writeTimeout())
	return nil
}
