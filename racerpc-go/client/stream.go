package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/meepio-labs/racerpc/racerpc-go/frame"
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
	newMsg NewMsgFn, handler StreamHandler, timeoutMillis int64) error {
	if c.closed.Load() {
		return errors.New("client closed")
	}
	body, err := wire.BuildRequest(serviceKey, methodName, args)
	if err != nil {
		return err
	}
	id := int64(atomic.AddUint64(&c.nextID, 1))
	streamID := int32(id)
	sh := &streamState{handler: handler, newMsg: newMsg, done: make(chan struct{})}
	c.streamMu.Lock()
	c.streams[streamID] = sh
	c.streamMu.Unlock()
	defer func() {
		c.streamMu.Lock()
		delete(c.streams, streamID)
		c.streamMu.Unlock()
	}()

	req := &frame.Frame{
		FrameType:        frame.FrameStreamOpen,
		SerializeType:    frame.SerializeProtobuf,
		ConsistencyLevel: frame.ConsistencyAP,
		StreamID:         streamID,
		RequestID:        id,
		Body:             body,
		Attachments:      c.attachments(ctx, serviceKey, methodName),
	}
	c.mu.Lock()
	c.connMu.RLock()
	conn := c.conn
	c.connMu.RUnlock()
	if conn == nil {
		c.mu.Unlock()
		return fmt.Errorf("connection unavailable: reconnecting")
	}
	err = c.writeFrameTo(conn, req)
	c.mu.Unlock()
	if err != nil {
		return fmt.Errorf("write stream open: %w", err)
	}

	// 等待流结束
	if timeoutMillis > 0 {
		select {
		case <-sh.done:
			return nil
		case <-time.After(time.Duration(timeoutMillis) * time.Millisecond):
			return errors.New("stream timeout")
		}
	}
	<-sh.done
	return nil
}

type streamState struct {
	handler StreamHandler
	newMsg  NewMsgFn
	done    chan struct{} // OnComplete/OnError 后关闭
	once    sync.Once
	// bidi 模式：recvCh 按序保存入站消息，done 关闭后可读取终止原因。
	// bidi=true 时 deliverStreamFrame 走 chan 分流，不走 handler 回调。
	bidi        bool
	recvCh      chan proto.Message
	terminalErr error
}

func newStreamState(h StreamHandler, newMsg NewMsgFn) *streamState {
	return &streamState{handler: h, newMsg: newMsg, done: make(chan struct{})}
}

func (s *streamState) finish(err error) {
	s.once.Do(func() {
		s.terminalErr = err
		close(s.done)
	})
}

// deliverStreamFrame 由 readLoop 调用，分发 STREAM_* 帧到对应 streamState。
func (c *Client) deliverStreamFrame(f *frame.Frame) {
	c.streamMu.RLock()
	sh, ok := c.streams[f.StreamID]
	c.streamMu.RUnlock()
	if !ok {
		return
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
			select {
			case sh.recvCh <- msg:
			case <-sh.done:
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
			sh.handler.OnError(fmt.Errorf("unmarshal stream data: %w", err))
			sh.finish(nil)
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
		sh.handler.OnError(errors.New(msg))
		sh.finish(nil)
	}
}
