package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.FrameProtocolException;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.registry.InstanceInfo;
import com.meepio.middleware.rpc.serialize.Serializer;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.stream.StreamHandler;
import com.meepio.middleware.rpc.transport.Transport;
import com.meepio.middleware.rpc.transport.TransportFactory;
import com.meepio.middleware.rpc.observation.MetricsProvider;
import com.meepio.middleware.rpc.observation.MetricsRegistry;
import com.meepio.middleware.rpc.observation.TraceIds;
import com.meepio.middleware.rpc.observation.TraceProvider;
import com.meepio.middleware.rpc.observation.TraceSpan;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * RPC 消费端：管理到实例的连接，发请求收响应，支持超时。
 */
public class RpcClient {

    private static final Logger log = LoggerFactory.getLogger(RpcClient.class);

    private final TransportFactory transportFactory;
    private final SerializerFactory serializerFactory;
    private final ContextMapper contextMapper;
    private final SerializeType defaultSerializeType;
    private final com.meepio.middleware.rpc.stream.StreamManager streamManager;

    public static final int DEFAULT_MAX_CONNECTIONS = 256;
    public static final int DEFAULT_MAX_PENDING_PER_CONNECTION = 1024;
    private int maxConnections = DEFAULT_MAX_CONNECTIONS;
    private int maxPending = DEFAULT_MAX_PENDING_PER_CONNECTION;
    private boolean closed;
    private final Map<String, Connection> connections = new LinkedHashMap<>(16, 0.75f, true);

    /** Configure before the first call. Idle connections are evicted least-recently-used first. */
    public synchronized void setConnectionLimits(int maximum, int pendingPerConnection) {
        if (!connections.isEmpty() || maximum <= 0 || pendingPerConnection <= 0) {
            throw new IllegalArgumentException("configure positive connection limits before use");
        }
        maxConnections = maximum;
        maxPending = pendingPerConnection;
    }

    private volatile long streamWriteTimeoutMillis = BidiStream.DEFAULT_WRITE_TIMEOUT_MILLIS;
    public static final int DEFAULT_STREAM_RECV_QUEUE_SIZE = BidiStream.DEFAULT_INBOUND_QUEUE_SIZE;
    private volatile int streamRecvQueueSize = DEFAULT_STREAM_RECV_QUEUE_SIZE;
    public static final long DEFAULT_STREAM_RECV_BUFFER_BYTES = BidiStream.DEFAULT_INBOUND_BUFFER_BYTES;
    private volatile long streamRecvBufferBytes = DEFAULT_STREAM_RECV_BUFFER_BYTES;

    /** 双向流发送等待出站缓冲可写的最长时间（毫秒）。0 表示不等待，缓冲已满时立即失败。 */
    public void setStreamWriteTimeoutMillis(long millis) {
        if (millis < 0) {
            throw new IllegalArgumentException("stream write timeout must not be negative");
        }
        this.streamWriteTimeoutMillis = millis;
    }

    /** 设置 Consumer 每条新 bidi 流缓存的未读消息数（默认 64），必须为正数。 */
    public void setStreamRecvQueue(int size) {
        if (size <= 0) {
            throw new IllegalArgumentException("stream receive queue size must be positive");
        }
        this.streamRecvQueueSize = size;
    }

    public int getStreamRecvQueue() {
        return streamRecvQueueSize;
    }

    /**
     * 设置 Consumer 每条新 bidi 流缓存的未读正文累计字节上限（默认 32 MiB），必须为正数。
     * 超限时已缓存消息仍可读完，随后以 LIMIT 结束该流，同连接上的 unary 与其他流不受影响。
     */
    public void setStreamRecvBufferBytes(long bytes) {
        if (bytes <= 0) {
            throw new IllegalArgumentException("stream receive buffer bytes must be positive");
        }
        this.streamRecvBufferBytes = bytes;
    }

    public long getStreamRecvBufferBytes() {
        return streamRecvBufferBytes;
    }

    public long getStreamWriteTimeoutMillis() { return streamWriteTimeoutMillis; }

    private static final class Connection {
        final Transport transport;
        final Map<Long, CompletableFuture<Frame>> pending = new ConcurrentHashMap<>();
        final Map<Integer, PendingStream> streams = new ConcurrentHashMap<>();
        final Map<Integer, BidiStream<?>> bidiStreams = new ConcurrentHashMap<>();

        Connection(Transport transport) { this.transport = transport; }
        int outstanding() { return pending.size() + streams.size() + bidiStreams.size(); }

        void disconnected() {
            RpcException error = new RpcException(RpcErrorCode.NETWORK, "connection closed");
            pending.forEach((id, future) -> {
                if (pending.remove(id, future)) future.completeExceptionally(error);
            });
            streams.forEach((id, stream) -> {
                if (streams.remove(id, stream)) {
                    stream.cancelTimer();
                    stream.trace.end(error);
                    DESERIALIZE_EXECUTOR.execute(() -> stream.handler.onError(error));
                }
            });
            bidiStreams.forEach((id, stream) -> {
                if (bidiStreams.remove(id, stream)) {
                    stream.onDisconnected(error);
                }
            });
        }
    }

    private static final class PendingStream {
        final StreamHandler handler;
        final StreamTrace trace;
        volatile ScheduledFuture<?> timer;

        PendingStream(StreamHandler handler, StreamTrace trace) {
            this.handler = handler;
            this.trace = trace == null ? new StreamTrace(null) : trace;
        }

        void cancelTimer() {
            if (timer != null) timer.cancel(false);
        }
    }

    private final AtomicInteger requestIdSeq = new AtomicInteger(1);

    private volatile MetricsProvider metrics = new SafeMetrics(MetricsRegistry.get());
    private final UnaryHooks hooks = new UnaryHooks();

    public void setInterceptors(java.util.List<UnaryInterceptor> values) { hooks.set(values); }

    CompletableFuture<Object> beginCall(UnaryInterceptor.Stage stage, String service, String method,
                                        Object[] arguments, InvocationContext context) {
        CompletableFuture<Object> outcome = new CompletableFuture<>();
        long start = System.nanoTime();
        outcome.whenComplete((value, failure) -> {
            String name = stage == UnaryInterceptor.Stage.CLIENT_CALL
                    ? "rpc_client_logical_calls_total" : "rpc_client_attempts_total";
            metrics.incrementCounter(name, tags("service", service, "method", method,
                    "outcome", UnaryHooks.outcome(failure)));
            if (stage == UnaryInterceptor.Stage.CLIENT_CALL) {
                metrics.recordHistogram("rpc_client_logical_duration_seconds", System.nanoTime() - start,
                        tags("service", service, "method", method));
            }
        });
        try {
            if (hooks.enabled()) hooks.begin(stage, service, method, transportType(),
                    contextMapper.toAttachments(context), arguments, outcome);
        } catch (RuntimeException rejected) {
            outcome.completeExceptionally(rejected);
        }
        return outcome;
    }

    private static void forward(CompletableFuture<Object> source, CompletableFuture<Object> dest) {
        source.whenComplete((value, failure) -> {
            if (failure == null) dest.complete(value);
            else dest.completeExceptionally(UnaryHooks.unwrap(failure));
        });
    }

    public void setMetricsProvider(MetricsProvider metrics) {
        this.metrics = new SafeMetrics(metrics == null ? MetricsRegistry.get() : metrics);
    }

    /**
     * 流式调用（invokeStream / invokeBidiStream）的追踪实现。unary 调用由治理链上的
     * TracingClusterInvoker 负责采集，不读取此字段。
     */
    private volatile TraceProvider traceProvider;

    /** 设置流式调用的追踪实现；为 null 表示不采集。 */
    public void setTraceProvider(TraceProvider traceProvider) {
        this.traceProvider = traceProvider;
    }

    public TraceProvider getTraceProvider() {
        return traceProvider;
    }

    // 诊断计数（并发问题排查用）
    private final AtomicInteger responsesReceived = new AtomicInteger();
    private final AtomicInteger responsesNoPending = new AtomicInteger();
    private final AtomicInteger requestsSent = new AtomicInteger();
    private final AtomicInteger sendFailed = new AtomicInteger();

    public int getResponsesReceived() { return responsesReceived.get(); }
    public int getResponsesNoPending() { return responsesNoPending.get(); }
    public int getRequestsSent() { return requestsSent.get(); }
    public int getSendFailed() { return sendFailed.get(); }

    public RpcClient(TransportFactory transportFactory, SerializerFactory serializerFactory,
                     ContextMapper contextMapper, SerializeType defaultSerializeType) {
        this(transportFactory, serializerFactory, contextMapper, defaultSerializeType,
                new com.meepio.middleware.rpc.stream.DefaultStreamManager());
    }

    public RpcClient(TransportFactory transportFactory, SerializerFactory serializerFactory,
                     ContextMapper contextMapper, SerializeType defaultSerializeType,
                     com.meepio.middleware.rpc.stream.StreamManager streamManager) {
        this.transportFactory = transportFactory;
        this.serializerFactory = serializerFactory;
        this.contextMapper = contextMapper;
        this.defaultSerializeType = defaultSerializeType;
        this.streamManager = streamManager;
    }

    public String transportType() { return transportFactory.type(); }

    /** 发起一次 unary 调用 */
    public CompletableFuture<Object> invoke(InstanceInfo instance, RpcRequest request,
                                            InvocationContext ctx, long timeoutMillis) {
        if (request.clusterAttempt) return invokeAttempt(instance, request, ctx, timeoutMillis);
        final String service = request.getServiceKey() == null ? "unknown" : request.getServiceKey();
        final String method = request.getMethodName() == null ? "unknown" : request.getMethodName();
        CompletableFuture<Object> call = beginCall(UnaryInterceptor.Stage.CLIENT_CALL, service, method,
                request.getArguments(), ctx);
        if (!call.isDone()) forward(invokeAttempt(instance, request, ctx, timeoutMillis), call);
        return call;
    }

    private CompletableFuture<Object> invokeAttempt(InstanceInfo instance, RpcRequest request,
                                             InvocationContext ctx, long timeoutMillis) {
        String service = request.getServiceKey() == null ? "unknown" : request.getServiceKey();
        String method = request.getMethodName() == null ? "unknown" : request.getMethodName();
        CompletableFuture<Object> attempt = beginCall(UnaryInterceptor.Stage.CLIENT_ATTEMPT, service, method,
                request.getArguments(), ctx);
        if (!attempt.isDone()) {
            try {
                forward(sendRequest(instance, request, ctx, timeoutMillis, service, method), attempt);
            } catch (RuntimeException failure) {
                attempt.completeExceptionally(failure);
            }
        }
        return attempt;
    }

    private CompletableFuture<Object> sendRequest(InstanceInfo instance, RpcRequest request,
                InvocationContext ctx, long timeoutMillis, String service, String method) {
        final long startNs = System.nanoTime();
        long requestId = nextRequestId();
        int streamId = (int) requestId;

        CompletableFuture<Frame> respFuture = new CompletableFuture<>();
        Connection connection;
        try {
            connection = acquire(instance, c -> c.pending.put(requestId, respFuture));
        } catch (RuntimeException e) {
            recordClientResult(service, method, startNs, "error");
            throw e instanceof RpcException ? e : new RpcException(RpcErrorCode.NETWORK, "connect failed", e);
        }
        Serializer serializer;
        Frame req;
        try {
            // 构造请求帧
            serializer = serializerFactory.get(defaultSerializeType);
            byte[] body = serializer.serialize(request);
            req = new Frame()
                    .setFrameType(FrameType.REQUEST)
                    .setSerializeType(defaultSerializeType)
                    .setStreamId(streamId)
                    .setRequestId(requestId)
                    .setBody(body);
            Map<String, String> attachments = contextMapper.toAttachments(ctx);
            req.setAttachments(new java.util.HashMap<>(attachments == null ? java.util.Collections.emptyMap() : attachments));
            req.addAttachment("timeoutMillis", String.valueOf(timeoutMillis));
            req.addAttachment(ProtocolConstants.ATTACH_SERVICE_KEY, service);
            req.addAttachment(ProtocolConstants.ATTACH_METHOD_NAME, method);
        } catch (RuntimeException failure) {
            connection.pending.remove(requestId, respFuture);
            recordClientResult(service, method, startNs, "error");
            throw failure;
        }
        // 超时
        if (timeoutMillis > 0) {
            scheduleTimeout(requestId, timeoutMillis, respFuture);
        }

        send(connection.transport, req, error -> {
            if (connection.pending.remove(requestId, respFuture)) {
                respFuture.completeExceptionally(error);
            }
        });

        return respFuture.thenApplyAsync(f -> {
            if (f.getAttachment("error") != null && (f.getBody() == null || f.getBody().length == 0)) {
                throw new RpcException(RpcErrorCode.fromWire(f.getAttachment("errorCode")), f.getAttachment("error"));
            }
            RpcResponse resp = serializer.deserialize(f.getBody(), RpcResponse.class);
            if (resp == null) throw new RpcException(RpcErrorCode.SERIALIZE, "empty RPC response");
            if (resp.isHasError()) {
                throw new RpcException(RpcErrorCode.fromWire(resp.getErrorCode()), resp.getErrorMessage());
            }
            return resp.getValue();
        }, DESERIALIZE_EXECUTOR).whenComplete((v, ex) -> {
            connection.pending.remove(requestId, respFuture);
            recordClientResult(service, method, startNs, ex == null ? "success" : "error");
        });
    }

    /** 客户端放弃流时通知 Provider 取消。失败只记 debug：连接可能已经断开，调用方本来就要放弃。 */
    private void sendStreamCancel(Transport transport, Frame reset) {
        Consumer<Throwable> ignored = cause ->
                log.debug("send STREAM_RST failed, streamId={}", reset.getStreamId(), cause);
        try {
            transport.send(reset, ignored);
        } catch (RuntimeException e) {
            ignored.accept(e);
        }
    }

    private void send(Transport transport, Frame frame, Consumer<RpcException> onFailure) {
        Consumer<Throwable> failed = cause -> {
            sendFailed.incrementAndGet();
            // Netty wraps codec failures in EncoderException.
            for (Throwable t = cause; t != null; t = t.getCause()) {
                if (t instanceof FrameProtocolException) {
                    onFailure.accept(new RpcException(RpcErrorCode.SERIALIZE, t.getMessage(), cause));
                    return;
                }
            }
            onFailure.accept(new RpcException(RpcErrorCode.NETWORK, "send failed", cause));
        };
        requestsSent.incrementAndGet();
        try {
            transport.send(frame, failed);
        } catch (RuntimeException e) {
            failed.accept(e);
        }
    }

    private void recordClientResult(String service, String method, long startNs, String result) {
        metrics.incrementCounter("rpc_client_requests_total", tags("service", service, "method", method, "result", result));
        metrics.recordHistogram("rpc_client_duration_seconds", System.nanoTime() - startNs, tags("service", service, "method", method));
    }

    private static Map<String, String> tags(String... kv) {
        Map<String, String> m = new LinkedHashMap<String, String>();
        for (int i = 0; i + 1 < kv.length; i += 2) {
            m.put(kv[i], kv[i + 1]);
        }
        return m;
    }

    /** 反序列化用独立线程池，避免在 Netty EventLoop 线程同步执行导致响应处理排队 */
    private static final java.util.concurrent.ExecutorService DESERIALIZE_EXECUTOR =
            java.util.concurrent.Executors.newFixedThreadPool(
                    Math.max(2, Runtime.getRuntime().availableProcessors()),
                    new java.util.concurrent.ThreadFactory() {
                        private final java.util.concurrent.atomic.AtomicInteger n = new java.util.concurrent.atomic.AtomicInteger();
                        @Override
                        public Thread newThread(Runnable r) {
                            Thread t = new Thread(r, "rpc-deserialize-" + n.incrementAndGet());
                            t.setDaemon(true);
                            return t;
                        }
                    });

    private synchronized Connection acquire(InstanceInfo instance, Consumer<Connection> register) {
        if (closed) throw new RpcException(RpcErrorCode.NETWORK, "client closed");
        String address = instance.address();
        Connection connection = connections.get(address);
        if (connection == null || !connection.transport.isActive()) {
            if (connection != null) {
                connections.remove(address);
                DESERIALIZE_EXECUTOR.execute(connection::disconnected);
                connection.transport.close();
            }
            if (connections.size() >= maxConnections) evictIdle();
            Connection created = new Connection(transportFactory.createClient(instance));
            created.transport.onFrame(frame -> receive(created, frame));
            created.transport.onDisconnect(() -> DESERIALIZE_EXECUTOR.execute(created::disconnected));
            connections.put(address, created);
            connection = created;
        }
        if (connection.outstanding() >= maxPending) {
            throw new RpcException(RpcErrorCode.LIMIT, "client connection pending limit reached");
        }
        register.accept(connection);
        if (!connection.transport.isActive()) DESERIALIZE_EXECUTOR.execute(connection::disconnected);
        return connection;
    }

    private void evictIdle() {
        java.util.Iterator<Connection> entries = connections.values().iterator();
        while (entries.hasNext()) {
            Connection idle = entries.next();
            if (idle.outstanding() == 0) {
                entries.remove();
                idle.transport.close();
                return;
            }
        }
        throw new RpcException(RpcErrorCode.LIMIT, "client connection pool full");
    }

    private void receive(Connection connection, Frame frame) {
        if (frame.getFrameType() == FrameType.RESPONSE) {
            responsesReceived.incrementAndGet();
            CompletableFuture<Frame> future = connection.pending.get(frame.getRequestId());
            if (future == null) responsesNoPending.incrementAndGet();
            else future.complete(frame);
        } else {
            handleStreamFrame(connection, frame);
        }
    }

    private long nextRequestId() {
        int id = requestIdSeq.getAndIncrement();
        long base = System.currentTimeMillis();
        return (base << 20) | (id & 0xFFFFF);
    }

    private void scheduleTimeout(long requestId, long timeoutMillis, CompletableFuture<Frame> future) {
        ScheduledFuture<?> timer = RpcTimers.CLIENT.schedule(() -> {
            future.completeExceptionally(new RpcException(RpcErrorCode.TIMEOUT,
                    "request " + requestId + " timeout after " + timeoutMillis + "ms"));
        }, timeoutMillis, TimeUnit.MILLISECONDS);
        future.whenComplete((frame, error) -> timer.cancel(false));
    }

    /**
     * 发起 server-streaming 调用。Provider 持续推送 STREAM_DATA，最终 STREAM_CLOSE。
     * @param handler Consumer 侧流处理器，接收每个数据分片
     */
    public void invokeStream(InstanceInfo instance, RpcRequest request, InvocationContext ctx,
                             long timeoutMillis, final com.meepio.middleware.rpc.stream.StreamHandler handler) {
        if (ctx == null) {
            ctx = new InvocationContext();
        }
        ctx.setTraceId(TraceIds.orNewTraceId(ctx.getTraceId()));
        ctx.setSpanId(TraceIds.orNewSpanId(ctx.getSpanId()));

        long requestId = nextRequestId();
        int streamId = (int) requestId;

        Serializer serializer = serializerFactory.get(defaultSerializeType);
        byte[] body = serializer.serialize(request);
        Frame open = new Frame()
                .setFrameType(FrameType.STREAM_OPEN)
                .setSerializeType(defaultSerializeType)
                .setStreamId(streamId)
                .setRequestId(requestId)
                .setBody(body);
        open.setAttachments(contextMapper.toAttachments(ctx));

        StreamTrace trace = startStreamTrace(request, ctx);
        PendingStream stream = new PendingStream(handler, trace);
        Connection connection;
        try {
            connection = acquire(instance, c -> c.streams.put(streamId, stream));
        } catch (RuntimeException failed) {
            trace.end(failed);
            throw failed;
        }
        if (timeoutMillis > 0) {
            stream.timer = RpcTimers.CLIENT.schedule(() -> {
                if (connection.streams.remove(streamId, stream)) {
                    // 超时即放弃本次流：先摘本地注册，再告知 Provider 取消，避免对方继续推送。
                    RpcException timeout = new RpcException(RpcErrorCode.TIMEOUT,
                            "stream " + streamId + " timeout after " + timeoutMillis + "ms");
                    stream.trace.end(timeout);
                    sendStreamCancel(connection.transport, open.response(FrameType.STREAM_RST)
                            .addAttachment("error", "client cancelled: stream timeout"));
                    DESERIALIZE_EXECUTOR.execute(() -> handler.onError(timeout));
                }
            }, timeoutMillis, TimeUnit.MILLISECONDS);
        }
        send(connection.transport, open, error -> {
            if (connection.streams.remove(streamId, stream)) {
                stream.cancelTimer();
                stream.trace.end(error);
                DESERIALIZE_EXECUTOR.execute(() -> handler.onError(error));
            }
        });
    }

    /**
     * 发起双向流调用。返回的句柄可以继续发送消息，并独立读取 Provider 响应。
     *
     * @param timeoutMillis 整条流的超时时间，0 表示不限
     * @param responseType Provider 每条 STREAM_DATA 的反序列化类型
     */
    public <T> BidiStream<T> invokeBidiStream(InstanceInfo instance, RpcRequest request,
                                               InvocationContext ctx, long timeoutMillis,
                                               Class<T> responseType) {
        if (responseType == null) {
            throw new IllegalArgumentException("bidi response type is required");
        }
        if (!"native".equals(transportFactory.type())) {
            throw new RpcException(RpcErrorCode.BAD_REQUEST,
                    "bidi streaming requires the native RACE transport");
        }
        if (ctx == null) {
            ctx = new InvocationContext();
        }
        ctx.setTraceId(TraceIds.orNewTraceId(ctx.getTraceId()));
        ctx.setSpanId(TraceIds.orNewSpanId(ctx.getSpanId()));
        long requestId = nextRequestId();
        int streamId = (int) requestId;
        Serializer serializer = serializerFactory.get(defaultSerializeType);
        byte[] body = serializer.serialize(request);
        ProtocolConstants.checkBodyLength(body.length);

        Map<String, String> attachments = new java.util.HashMap<String, String>();
        Map<String, String> contextAttachments = contextMapper.toAttachments(ctx);
        if (contextAttachments != null) {
            attachments.putAll(contextAttachments);
        }
        attachments.put("timeoutMillis", String.valueOf(timeoutMillis));
        attachments.put(ProtocolConstants.ATTACH_SERVICE_KEY,
                request.getServiceKey() == null ? "unknown" : request.getServiceKey());
        attachments.put(ProtocolConstants.ATTACH_METHOD_NAME,
                request.getMethodName() == null ? "unknown" : request.getMethodName());

        Frame open = new Frame()
                .setFrameType(FrameType.STREAM_OPEN)
                .setSerializeType(defaultSerializeType)
                .setConsistencyLevel(ctx.getConsistencyLevel())
                .setStreamId(streamId)
                .setRequestId(requestId)
                .setBody(body)
                .setAttachments(attachments);

        StreamTrace trace = startStreamTrace(request, ctx);
        AtomicReference<BidiStream<T>> created = new AtomicReference<BidiStream<T>>();
        Connection connection;
        try {
            connection = acquire(instance, c -> {
                final BidiStream<T>[] holder = new BidiStream[1];
                holder[0] = new BidiStream<T>(c.transport, serializer, responseType, streamId, requestId,
                        defaultSerializeType, open.getConsistencyLevel(), streamWriteTimeoutMillis,
                        streamRecvQueueSize, streamRecvBufferBytes,
                        stream -> c.bidiStreams.remove(streamId, stream), trace);
                c.bidiStreams.put(streamId, holder[0]);
                created.set(holder[0]);
            });
        } catch (RuntimeException failed) {
            trace.end(failed);
            throw failed;
        }
        BidiStream<T> stream = created.get();
        if (stream == null) {
            RpcException failed = new RpcException(RpcErrorCode.NETWORK, "failed to register bidi stream");
            trace.end(failed);
            throw failed;
        }
        if (timeoutMillis > 0) {
            stream.setTimeout(RpcTimers.CLIENT.schedule(() -> stream.fail(
                    new RpcException(RpcErrorCode.TIMEOUT,
                            "bidi stream " + streamId + " timeout after " + timeoutMillis + "ms"), true),
                    timeoutMillis, TimeUnit.MILLISECONDS));
        }
        send(connection.transport, open, error -> stream.fail(error, false));
        return stream;
    }

    private void handleStreamFrame(Connection connection, Frame f) {
        int streamId = f.getStreamId();
        BidiStream<?> bidi = connection.bidiStreams.get(streamId);
        if (bidi != null) {
            bidi.onInboundFrame(f);
            return;
        }
        PendingStream stream = connection.streams.get(streamId);
        if (stream == null) return;

        switch (f.getFrameType()) {
            case STREAM_DATA:
                stream.trace.onDataFrame();
                stream.handler.onData(f.getSequence(), f.getBody());
                break;
            case STREAM_CLOSE:
            case STREAM_RST:
                if (connection.streams.remove(streamId, stream)) {
                    stream.cancelTimer();
                    if (f.getFrameType() == FrameType.STREAM_CLOSE) {
                        stream.trace.end(null);
                        stream.handler.onComplete();
                    } else {
                        String message = f.getAttachment("error");
                        RpcException reset = new RpcException(RpcErrorCode.fromWire(f.getAttachment("errorCode")),
                                message != null ? message : "stream reset");
                        stream.trace.end(reset);
                        stream.handler.onError(reset);
                    }
                }
                break;
            default:
                break;
        }
    }

    /**
     * 为一条流开启 Span；追踪实现抛错时降级为不采集。流式 Span 覆盖 STREAM_OPEN 到终止帧，
     * STREAM_DATA 只累加计数。
     */
    private StreamTrace startStreamTrace(RpcRequest request, InvocationContext ctx) {
        TraceProvider provider = traceProvider;
        String service = request.getServiceKey() == null ? "unknown" : request.getServiceKey();
        String method = request.getMethodName() == null ? "unknown" : request.getMethodName();
        if (provider == null) {
            return new StreamTrace(null);
        }
        try {
            TraceSpan span = provider.startSpan(service + "#" + method);
            if (span == null) {
                return new StreamTrace(null);
            }
            span.tag("serviceKey", service);
            span.tag("method", method);
            span.tag("streamRole", "consumer");
            span.tag("traceId", ctx.getTraceId());
            span.tag("spanId", ctx.getSpanId());
            return new StreamTrace(span);
        } catch (RuntimeException failed) {
            log.warn("trace provider start stream span failed", failed);
            return new StreamTrace(null);
        }
    }

    public void close() {
        java.util.List<Connection> closing;
        synchronized (this) {
            closed = true;
            closing = new java.util.ArrayList<>(connections.values());
            connections.clear();
        }
        for (Connection connection : closing) {
            connection.disconnected();
            try { connection.transport.close(); }
            catch (RuntimeException error) { log.warn("closing client connection failed", error); }
        }
    }
}
