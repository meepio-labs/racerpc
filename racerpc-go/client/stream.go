package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
	"github.com/meepio-labs/racerpc/racerpc-go/rpccontext"
	"github.com/meepio-labs/racerpc/racerpc-go/wire"
	"google.golang.org/protobuf/proto"
)

// StreamHandler Consumer 侧流处理器，与 Java StreamHandler 语义一致。
type StreamHandler interface {
	// OnData 收到一个数据分片。data 已按 newMsg 工厂还原为 protobuf 消息。
	OnData(sequence int, data proto.Message)
	// OnComplete 流正常结束（收到 STREAM_CLOSE）。
	OnComplete()
	// OnError 流异常（收到 STREAM_RST 或连接断开）。
	OnError(err error)
}

// NewMsgFn 流返回类型的消息工厂，consumer 侧预知（流返回类型固定）。
type NewMsgFn func() proto.Message

// InvokeStream 发起 server-streaming 调用。Provider 持续推 STREAM_DATA，最终 STREAM_CLOSE。
//   - newMsg：每个分片用此工厂构造空消息再 Unmarshal STREAM_DATA body（裸 protobuf 字节）。
//   - handler：分片回调。
//   - timeoutMillis：0 表示不限。
func (c *Client) InvokeStream(serviceKey, methodName string, args []proto.Message,
	newMsg NewMsgFn, handler StreamHandler, timeoutMillis int64) error {
	return c.InvokeStreamCtx(context.Background(), serviceKey, methodName, args, newMsg, handler, timeoutMillis)
}

// InvokeStreamCtx 是 InvokeStream 的带 ctx 版本，ctx 中的 rpccontext 会随
// STREAM_OPEN 的 attachments 透传给 Provider（traceId/tenantId/grayTag 等）。
func (c *Client) InvokeStreamCtx(ctx context.Context, serviceKey, methodName string, args []proto.Message,
	newMsg NewMsgFn, handler StreamHandler, timeoutMillis int64) (callErr error) {
	if c.closed.Load() {
		return errors.New("client closed")
	}
	// 追踪先于建请求体：与 unary 一致，序列化失败也留一条失败 Span。
	traceID, spanID, trace := c.startStreamTrace(ctx, serviceKey, methodName, "consumer")
	sh := &streamState{handler: handler, newMsg: newMsg, done: make(chan struct{}), trace: trace}
	// 兜底：建链失败、写失败、超时等早退路径都必须结束 Span。正常收到
	// CLOSE/RST 时 finish 已经结束过，这里只是一次 CAS 空转。
	defer func() {
		if callErr != nil {
			sh.finish(callErr)
		}
	}()
	body, err := wire.BuildRequest(serviceKey, methodName, args)
	if err != nil {
		return err
	}
	id := int64(atomic.AddUint64(&c.nextID, 1))
	streamID := int32(id)
	c.pendingMu.Lock()
	if !c.hasCapacityLocked() {
		c.pendingMu.Unlock()
		return &RpcError{Code: "LIMIT", Message: "client connection pending limit reached"}
	}
	c.streamMu.Lock()
	c.streams[streamID] = sh
	c.streamMu.Unlock()
	c.pendingMu.Unlock()
	defer func() {
		c.streamMu.Lock()
		delete(c.streams, streamID)
		c.streamMu.Unlock()
	}()

	// traceId/spanId 随 STREAM_OPEN 透传给 Provider，缺失时用本端生成的值，
	// 保证整条链路共享一个 traceId。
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
	c.connMu.RLock()
	conn := c.conn
	c.connMu.RUnlock()
	if conn == nil {
		return fmt.Errorf("connection unavailable: reconnecting")
	}
	err = c.writeFrameBounded(conn, req, c.writeTimeout())
	if err != nil {
		return fmt.Errorf("write stream open: %w", err)
	}

	// 等待流结束
	if timeoutMillis > 0 {
		select {
		case <-sh.done:
			return sh.terminalError()
		case <-time.After(time.Duration(timeoutMillis) * time.Millisecond):
			// 超时后主动 RST：Provider 据此取消会话、停止推送并尽快归还 inflight。
			// 先摘掉本地注册，之后到达的 STREAM_DATA 直接丢弃，不再回调 handler。
			c.streamMu.Lock()
			delete(c.streams, streamID)
			c.streamMu.Unlock()
			_ = c.writeFrameBounded(conn, &frame.Frame{
				FrameType:        frame.FrameStreamRst,
				SerializeType:    frame.SerializeProtobuf,
				ConsistencyLevel: frame.ConsistencyAP,
				StreamID:         streamID,
				RequestID:        id,
				Attachments:      map[string]string{"error": "client cancelled: stream timeout"},
			}, c.writeTimeout())
			return fmt.Errorf("stream timeout after %dms", timeoutMillis)
		}
	}
	<-sh.done
	return sh.terminalError()
}

type streamState struct {
	handler StreamHandler
	newMsg  NewMsgFn
	done    chan struct{} // OnComplete/OnError 后关闭
	// trace 覆盖 STREAM_OPEN 到流终止的 Span，在 finish 里一次性结束。
	trace *streamTrace
	// finished 保证终止原因只写一次。close(done) 必须在写 terminalErr 之后，
	// 读端先等 done 关闭再读 terminalErr，因此不需要额外的锁。
	finished atomic.Bool
	// bidi 模式：recvCh 按序保存入站消息，done 关闭后可读取终止原因。
	// bidi=true 时 deliverStreamFrame 走 chan 分流，不走 handler 回调。
	bidi   bool
	recvCh chan bidiInbound
	// maxRecvBytes / recvBytes 控制入站队列的字节占用：单帧正文可达 10 MiB，
	// 只限条数时一条流最多可缓存几百 MiB。
	maxRecvBytes int64
	recvBytes    atomic.Int64
	terminalErr  error
	// conn 是发起该流的连接。bidi 入站溢出时用它回 STREAM_RST，
	// 必须记录在流上，避免重连后把 RST 写到新连接。
	conn net.Conn
}

// bidiInbound 携带消息的线路字节数，Recv 取走时按同一口径归还字节预算。
type bidiInbound struct {
	msg  proto.Message
	size int64
}

// reserveRecvBytes 为一条待入队消息预占字节额度。返回 false 表示超过预算，
// 调用方应结束该流而不是让它无限占用内存。
func (s *streamState) reserveRecvBytes(n int64) bool {
	if n <= 0 {
		return true
	}
	if s.recvBytes.Add(n) > s.maxRecvBytes {
		s.recvBytes.Add(-n)
		return false
	}
	return true
}

// releaseRecvBytes 在消息被 Recv 取走或入队失败时归还额度。
func (s *streamState) releaseRecvBytes(n int64) {
	if n <= 0 {
		return
	}
	s.recvBytes.Add(-n)
}

func newStreamState(h StreamHandler, newMsg NewMsgFn) *streamState {
	return &streamState{handler: h, newMsg: newMsg, done: make(chan struct{})}
}

// finish 记录终止原因并唤醒等待者。返回 false 表示该流已经结束，
// 调用方据此避免重复发送终止帧。
func (s *streamState) finish(err error) bool {
	if !s.finished.CompareAndSwap(false, true) {
		return false
	}
	s.terminalErr = err
	// 先收尾 Span 再唤醒等待者：调用方从 InvokeStream 返回时 Span 一定已关闭。
	s.trace.end(err)
	close(s.done)
	return true
}

// terminalError 在 done 关闭后读取流终止原因。close(done) 与写入 terminalErr 之间
// 有 channel 的 happens-before 保证，读端不会看到写了一半的状态。
func (s *streamState) terminalError() error {
	return s.terminalErr
}

// deliverStreamFrame 由 readLoop 调用，分发 STREAM_* 帧到对应 streamState。
func (c *Client) deliverStreamFrame(f *frame.Frame) {
	c.streamMu.RLock()
	sh, ok := c.streams[f.StreamID]
	c.streamMu.RUnlock()
	if !ok {
		return
	}
	if f.FrameType == frame.FrameStreamData {
		sh.trace.onDataFrame()
	}
	// bidi 模式：走 chan，不走回调 handler
	if sh.bidi {
		switch f.FrameType {
		case frame.FrameStreamData:
			msg := sh.newMsg()
			if err := proto.Unmarshal(f.Body, msg); err != nil {
				sh.finish(fmt.Errorf("unmarshal stream data: %w", err))
				return
			}
			size := int64(len(f.Body))
			if !sh.reserveRecvBytes(size) {
				// 条数没满但字节超限同样要结束该流：Provider 持续推送大帧时，
				// 只限条数会让单条流缓存几百 MiB。
				overflow := &RpcError{Code: "LIMIT", Message: "bidi receive buffer full, stream reset"}
				if sh.finish(overflow) {
					c.sendStreamReset(sh.conn, f.StreamID, f.RequestID, overflow.Code, overflow.Message)
				}
				return
			}
			select {
			case sh.recvCh <- bidiInbound{msg: msg, size: size}:
			case <-sh.done:
				sh.releaseRecvBytes(size)
			default:
				// 业务迟迟不 Recv 时不能在这里阻塞读循环，否则同连接上的
				// unary 响应、其他流和心跳都会被这一个流拖住。队列满即结束
				// 本流并回 RST，让 Provider 停止推送、归还 inflight。
				sh.releaseRecvBytes(size)
				overflow := &RpcError{Code: "LIMIT", Message: "bidi receive queue full, stream reset"}
				if sh.finish(overflow) {
					c.sendStreamReset(sh.conn, f.StreamID, f.RequestID, overflow.Code, overflow.Message)
				}
			}
		case frame.FrameStreamClose:
			sh.finish(io.EOF)
		case frame.FrameStreamRst:
			msg := f.Attachments["error"]
			if msg == "" {
				msg = "stream reset"
			}
			sh.finish(errors.New(msg))
		}
		return
	}
	// server-streaming 回调模式
	switch f.FrameType {
	case frame.FrameStreamData:
		msg := sh.newMsg()
		if err := proto.Unmarshal(f.Body, msg); err != nil {
			unmarshalErr := fmt.Errorf("unmarshal stream data: %w", err)
			sh.handler.OnError(unmarshalErr)
			sh.finish(unmarshalErr)
			return
		}
		sh.handler.OnData(int(f.Sequence), msg)
	case frame.FrameStreamClose:
		sh.handler.OnComplete()
		sh.finish(nil)
	case frame.FrameStreamRst:
		msg := f.Attachments["error"]
		if msg == "" {
			msg = "stream reset"
		}
		err := errors.New(msg)
		sh.handler.OnError(err)
		// 与非流式调用一致：错误既回调给 handler，也作为 InvokeStream 的返回值。
		sh.finish(err)
	}
}

// sendStreamReset 异步回 STREAM_RST。读循环触发的重置不能同步等写锁和写超时，
// 否则慢连接会再次卡住整条读循环。失败由写超时机制关闭连接兜底。
func (c *Client) sendStreamReset(conn net.Conn, streamID int32, requestID int64, code, message string) {
	if conn == nil {
		return
	}
	f := &frame.Frame{
		FrameType:        frame.FrameStreamRst,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: frame.ConsistencyAP,
		StreamID:         streamID,
		RequestID:        requestID,
		Attachments:      map[string]string{"errorCode": code, "error": message},
	}
	go func() {
		_ = c.writeFrameBounded(conn, f, c.writeTimeout())
	}()
}
