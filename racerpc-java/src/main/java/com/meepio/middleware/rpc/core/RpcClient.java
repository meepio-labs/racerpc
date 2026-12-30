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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * RPC 消费端：管理到实例的连接，发请求收响应，支持超时。
 *
 * <p>连接管理（2026-12 改造）：
 * <ul>
 *   <li>按 provider 地址（host:port）维护 {@link ConnectionSlot}，同一地址并发建连只发起一次（singleflight），不再使用全局 synchronized；</li>
 *   <li>建连异步化（{@link TransportFactory#createClientAsync}），并受 connectTimeoutMillis 与调用 deadline 双重约束；</li>
 *   <li>连接按地址池化，超上限时只淘汰空闲连接；</li>
 *   <li>断线后按指数退避 + jitter 重连；</li>
 *   <li>支持按注册中心快照变更（{@link #onServiceView}）新增预热 / 下线清理 / 元数据更新；</li>
 *   <li>pending 满默认快速失败（LIMIT），可选有界等待（等待时间计入调用 deadline，超时返回 TIMEOUT）。</li>
 * </ul>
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
    public static final long DEFAULT_CONNECT_TIMEOUT_MILLIS = 2000L;
    public static final long DEFAULT_RECONNECT_BASE_MILLIS = 200L;
    public static final long DEFAULT_RECONNECT_MAX_MILLIS = 5000L;
    public static final long DEFAULT_RECONNECT_JITTER_MILLIS = 200L;
    public static final long DEFAULT_ORPHAN_GRACE_MILLIS = 60000L;
    public static final int DEFAULT_WAIT_QUEUE_CAPACITY = 1024;

    private int maxConnections = DEFAULT_MAX_CONNECTIONS;
    private int maxPending = DEFAULT_MAX_PENDING_PER_CONNECTION;
    private volatile long connectTimeoutMillis = DEFAULT_CONNECT_TIMEOUT_MILLIS;
    private volatile long reconnectBaseMillis = DEFAULT_RECONNECT_BASE_MILLIS;
    private volatile long reconnectMaxMillis = DEFAULT_RECONNECT_MAX_MILLIS;
    private volatile long reconnectJitterMillis = DEFAULT_RECONNECT_JITTER_MILLIS;
    private volatile long pendingWaitMillis = 0L;
    private volatile int waitQueueCapacity = DEFAULT_WAIT_QUEUE_CAPACITY;
    private volatile long orphanGraceMillis = DEFAULT_ORPHAN_GRACE_MILLIS;
    private volatile boolean closed;

    /** 按地址维护连接槽：singleflight 建连、退避窗口、活跃连接。 */
    private static final class ConnectionSlot {
        final String address;
        volatile InstanceInfo instance;
        volatile Connection active;
        final AtomicReference<CompletableFuture<Connection>> inFlight = new AtomicReference<CompletableFuture<Connection>>();
        final AtomicInteger attempts = new AtomicInteger();
        volatile long nextAttemptAtNanos;

        ConnectionSlot(String address, InstanceInfo instance) {
            this.address = address;
            this.instance = instance;
        }
    }

    /** 等待 pending 名额的请求者（FIFO），由 release / 超时定时器完成。 */
    private static final class Waiter {
        final CompletableFuture<Void> future = new CompletableFuture<Void>();
        final String service;
        boolean granted;

        Waiter(String service) {
            this.service = service;
        }
    }

    /** 到某个 provider 地址的连接及其上所有在途调用。 */
    private final class Connection {
        final Transport transport;
        final String address;
        final String serviceKey;
        final Map<Long, CompletableFuture<Frame>> pending = new ConcurrentHashMap<Long, CompletableFuture<Frame>>();
        final Map<Integer, PendingStream> streams = new ConcurrentHashMap<Integer, PendingStream>();
        final Map<Integer, BidiStream<?>> bidiStreams = new ConcurrentHashMap<Integer, BidiStream<?>>();
        final Object limitLock = new Object();
        final AtomicInteger admitted = new AtomicInteger();
        final ArrayDeque<Waiter> waiters = new ArrayDeque<Waiter>();
        final AtomicBoolean closed = new AtomicBoolean();
        volatile boolean draining;

        Connection(Transport transport, String address, String serviceKey) {
            this.transport = transport;
            this.address = address;
            this.serviceKey = serviceKey == null ? "unknown" : serviceKey;
        }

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
            int released;
            List<Waiter> failedWaiters = new ArrayList<Waiter>();
            synchronized (limitLock) {
                released = admitted.getAndSet(0);
                while (!waiters.isEmpty()) {
                    Waiter waiter = waiters.poll();
                    if (waiter != null && !waiter.future.isDone()) failedWaiters.add(waiter);
                }
            }
            if (released > 0) {
                adjustGauge(pendingByService, "rpc_client_pending", serviceKey, -released);
            }
            for (Waiter waiter : failedWaiters) {
                adjustGauge(waitersByService, "rpc_client_waiters", waiter.service, -1);
                waiter.future.completeExceptionally(error);
            }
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

    private final ConcurrentHashMap<String, ConnectionSlot> slots = new ConcurrentHashMap<String, ConnectionSlot>();
    private final AtomicInteger openConnections = new AtomicInteger();
    /** serviceKey -> 当前注册中心快照中的地址集合（用于下线清理与引用判断）。 */
    private final ConcurrentHashMap<String, Set<String>> serviceAddresses = new ConcurrentHashMap<String, Set<String>>();
    private final ConcurrentHashMap<String, AtomicInteger> pendingByService = new ConcurrentHashMap<String, AtomicInteger>();
    private final ConcurrentHashMap<String, AtomicInteger> waitersByService = new ConcurrentHashMap<String, AtomicInteger>();

    private static final ExecutorService WARMUP_EXECUTOR = Executors.newFixedThreadPool(2, new java.util.concurrent.ThreadFactory() {
        private final AtomicInteger seq = new AtomicInteger();
        @Override
        public Thread newThread(Runnable r) {
            Thread t = new Thread(r, "rpc-client-warmup-" + seq.incrementAndGet());
            t.setDaemon(true);
            return t;
        }
    });

    /** 预热结果汇总。 */
    public static final class WarmupReport {
        private final int attempted;
        private final int succeeded;
        private final int failed;

        WarmupReport(int attempted, int succeeded, int failed) {
            this.attempted = attempted;
            this.succeeded = succeeded;
            this.failed = failed;
        }

        public int getAttempted() { return attempted; }
        public int getSucceeded() { return succeeded; }
        public int getFailed() { return failed; }

        @Override
        public String toString() {
            return "WarmupReport{attempted=" + attempted + ", succeeded=" + succeeded + ", failed=" + failed + '}';
        }
    }

    /** Configure before the first call. Idle connections are evicted first when the pool is full. */
    public synchronized void setConnectionLimits(int maximum, int pendingPerConnection) {
        if (!slots.isEmpty() || maximum <= 0 || pendingPerConnection <= 0) {
            throw new IllegalArgumentException("configure positive connection limits before use");
        }
        maxConnections = maximum;
        maxPending = pendingPerConnection;
    }

    /** 单次建连超时（毫秒），默认 2000，范围 500..5000。 */
    public void setConnectTimeoutMillis(long millis) {
        if (millis <= 0) throw new IllegalArgumentException("connect timeout must be positive");
        this.connectTimeoutMillis = millis;
    }

    public long getConnectTimeoutMillis() { return connectTimeoutMillis; }

    /** 断线重连指数退避参数。 */
    public void setReconnectBackoff(long baseMillis, long maxMillis, long jitterMillis) {
        if (baseMillis <= 0 || maxMillis < baseMillis || jitterMillis < 0) {
            throw new IllegalArgumentException("invalid reconnect backoff: base=" + baseMillis + ", max=" + maxMillis + ", jitter=" + jitterMillis);
        }
        this.reconnectBaseMillis = baseMillis;
        this.reconnectMaxMillis = maxMillis;
        this.reconnectJitterMillis = jitterMillis;
    }

    /** pending 满时的等待策略：waitMillis<=0 表示不等待立即 LIMIT；>0 时启用有界等待队列。 */
    public void setPendingWaitPolicy(long waitMillis, int queueCapacity) {
        if (waitMillis < 0 || queueCapacity <= 0) {
            throw new IllegalArgumentException("invalid pending wait policy: waitMillis=" + waitMillis + ", queueCapacity=" + queueCapacity);
        }
        this.pendingWaitMillis = waitMillis;
        this.waitQueueCapacity = queueCapacity;
    }

    /** 下线连接优雅关闭的宽限时间（毫秒）。 */
    public void setOrphanGraceMillis(long millis) {
        if (millis < 0) throw new IllegalArgumentException("orphan grace must not be negative");
        this.orphanGraceMillis = millis;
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
        final long deadlineNanos = timeoutMillis > 0
                ? startNs + TimeUnit.MILLISECONDS.toNanos(timeoutMillis) : Long.MAX_VALUE;
        final long requestId = nextRequestId();
        final CompletableFuture<Object> result = new CompletableFuture<Object>();
        acquire(instance, deadlineNanos).whenComplete((connection, acquireFailure) -> {
            if (acquireFailure != null || connection == null) {
                Throwable cause = acquireFailure == null ? new RpcException(RpcErrorCode.NETWORK, "connect failed")
                        : UnaryHooks.unwrap(acquireFailure);
                if (cause instanceof RpcException && ((RpcException) cause).getCode() == RpcErrorCode.TIMEOUT) {
                    metrics.incrementCounter("rpc_client_timeout_total", tags("service", service, "stage", "connect"));
                }
                recordClientResult(service, method, startNs, "error");
                result.completeExceptionally(cause);
                return;
            }
            ensureCapacity(connection, deadlineNanos).whenComplete((permit, limitFailure) -> {
                if (limitFailure != null) {
                    Throwable cause = UnaryHooks.unwrap(limitFailure);
                    if (cause instanceof RpcException) {
                        RpcErrorCode code = ((RpcException) cause).getCode();
                        if (code == RpcErrorCode.TIMEOUT) {
                            metrics.incrementCounter("rpc_client_timeout_total", tags("service", service, "stage", "queue"));
                        } else if (code == RpcErrorCode.LIMIT) {
                            metrics.incrementCounter("rpc_client_queue_rejected_total", tags("service", service, "reason", "limit"));
                        }
                    }
                    recordClientResult(service, method, startNs, "error");
                    result.completeExceptionally(cause);
                    return;
                }
                sendOnAdmitted(connection, request, ctx, timeoutMillis, service, method, startNs, deadlineNanos, requestId, result);
            });
        });
        return result;
    }

    private void sendOnAdmitted(Connection connection, RpcRequest request, InvocationContext ctx,
                                long timeoutMillis, String service, String method, long startNs,
                                long deadlineNanos, long requestId, CompletableFuture<Object> result) {
        CompletableFuture<Frame> respFuture = new CompletableFuture<Frame>();
        final Serializer serializer;
        Frame req;
        try {
            serializer = serializerFactory.get(defaultSerializeType);
            byte[] body = serializer.serialize(request);
            req = new Frame()
                    .setFrameType(FrameType.REQUEST)
                    .setSerializeType(defaultSerializeType)
                    .setStreamId((int) requestId)
                    .setRequestId(requestId)
                    .setBody(body);
            Map<String, String> attachments = contextMapper.toAttachments(ctx);
            req.setAttachments(new java.util.HashMap<String, String>(attachments == null
                    ? java.util.Collections.<String, String>emptyMap() : attachments));
            req.addAttachment("timeoutMillis", String.valueOf(timeoutMillis));
            req.addAttachment(ProtocolConstants.ATTACH_SERVICE_KEY, service);
            req.addAttachment(ProtocolConstants.ATTACH_METHOD_NAME, method);
        } catch (RuntimeException failure) {
            release(connection);
            recordClientResult(service, method, startNs, "error");
            result.completeExceptionally(failure);
            return;
        }
        long remainingMillis = remainingMillis(deadlineNanos, timeoutMillis);
        if (timeoutMillis > 0 && remainingMillis <= 0) {
            release(connection);
            metrics.incrementCounter("rpc_client_timeout_total", tags("service", service, "stage", "response"));
            recordClientResult(service, method, startNs, "error");
            result.completeExceptionally(new RpcException(RpcErrorCode.TIMEOUT,
                    "request " + requestId + " timeout"));
            return;
        }
        connection.pending.put(requestId, respFuture);
        if (timeoutMillis > 0) {
            scheduleTimeout(requestId, remainingMillis, respFuture);
        }
        send(connection.transport, req, error -> {
            if (connection.pending.remove(requestId, respFuture)) {
                respFuture.completeExceptionally(error);
            }
        });
        respFuture.thenApplyAsync(f -> {
            if (f.getAttachment("error") != null && (f.getBody() == null || f.getBody().length == 0)) {
                throw new RpcException(RpcErrorCode.fromWire(f.getAttachment("errorCode")), f.getAttachment("error"));
            }
            RpcResponse resp = serializer.deserialize(f.getBody(), RpcResponse.class);
            if (resp == null) throw new RpcException(RpcErrorCode.SERIALIZE, "empty RPC response");
            if (resp.isHasError()) {
                throw new RpcException(RpcErrorCode.fromWire(resp.getErrorCode()), resp.getErrorMessage());
            }
            return resp.getValue();
        }, DESERIALIZE_EXECUTOR).whenComplete((value, ex) -> {
            connection.pending.remove(requestId, respFuture);
            if (ex != null) {
                Throwable cause = UnaryHooks.unwrap(ex);
                if (cause instanceof RpcException && ((RpcException) cause).getCode() == RpcErrorCode.TIMEOUT) {
                    metrics.incrementCounter("rpc_client_timeout_total", tags("service", service, "stage", "response"));
                }
                release(connection);
                recordClientResult(service, method, startNs, "error");
                result.completeExceptionally(cause);
            } else {
                release(connection);
                recordClientResult(service, method, startNs, "success");
                result.complete(value);
            }
        });
    }

    private static long remainingMillis(long deadlineNanos, long timeoutMillis) {
        if (timeoutMillis <= 0 || deadlineNanos == Long.MAX_VALUE) {
            return timeoutMillis > 0 ? timeoutMillis : Long.MAX_VALUE;
        }
        long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0) return 0;
        return (remainingNanos + 999_999L) / 1_000_000L;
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
    private static final ExecutorService DESERIALIZE_EXECUTOR =
            Executors.newFixedThreadPool(
                    Math.max(2, Runtime.getRuntime().availableProcessors()),
                    new java.util.concurrent.ThreadFactory() {
                        private final AtomicInteger n = new AtomicInteger();
                        @Override
                        public Thread newThread(Runnable r) {
                            Thread t = new Thread(r, "rpc-deserialize-" + n.incrementAndGet());
                            t.setDaemon(true);
                            return t;
                        }
                    });

    // ------------------------------------------------------------------ 连接管理

    private static <T> CompletableFuture<T> failedFuture(RpcException error) {
        CompletableFuture<T> future = new CompletableFuture<T>();
        future.completeExceptionally(error);
        return future;
    }

    private void adjustGauge(ConcurrentHashMap<String, AtomicInteger> counts, String metric, String service, int delta) {
        String key = service == null ? "unknown" : service;
        AtomicInteger counter = counts.get(key);
        if (counter == null) {
            AtomicInteger created = new AtomicInteger();
            AtomicInteger raced = counts.putIfAbsent(key, created);
            counter = raced == null ? created : raced;
        }
        int value = counter.addAndGet(delta);
        if (value < 0) {
            counter.compareAndSet(value, 0);
            value = 0;
        }
        metrics.setGauge(metric, value, tags("service", key));
    }

    /** 异步获取到 provider 地址的连接（singleflight + 调用 deadline 约束）。 */
    private CompletableFuture<Connection> acquire(InstanceInfo instance, long deadlineNanos) {
        if (closed) {
            return failedFuture(new RpcException(RpcErrorCode.NETWORK, "client closed"));
        }
        String address = instance.address();
        ConnectionSlot slot = slots.get(address);
        if (slot == null) {
            ConnectionSlot created = new ConnectionSlot(address, instance);
            ConnectionSlot raced = slots.putIfAbsent(address, created);
            slot = raced == null ? created : raced;
        }
        slot.instance = instance;
        Connection current = slot.active;
        if (current != null) {
            if (current.transport.isActive()) {
                return CompletableFuture.completedFuture(current);
            }
            if (slot.active == current) slot.active = null;
            closeConnection(current);
        }
        return singleflightConnect(slot, deadlineNanos);
    }

    private CompletableFuture<Connection> singleflightConnect(final ConnectionSlot slot, final long deadlineNanos) {
        CompletableFuture<Connection> flight = slot.inFlight.get();
        if (flight == null) {
            final CompletableFuture<Connection> created = new CompletableFuture<Connection>();
            if (slot.inFlight.compareAndSet(null, created)) {
                flight = created;
                startConnect(slot, created);
            } else {
                flight = slot.inFlight.get();
            }
        }
        if (flight == null) {
            return failedFuture(new RpcException(RpcErrorCode.NETWORK, "connect in progress"));
        }
        return awaitWithDeadline(flight, deadlineNanos);
    }

    private CompletableFuture<Connection> awaitWithDeadline(CompletableFuture<Connection> flight, long deadlineNanos) {
        if (deadlineNanos == Long.MAX_VALUE) return flight;
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0) {
            return failedFuture(new RpcException(RpcErrorCode.TIMEOUT, "connect wait timeout"));
        }
        final CompletableFuture<Connection> waiter = new CompletableFuture<Connection>();
        flight.whenComplete((connection, failure) -> {
            if (failure == null) waiter.complete(connection);
            else waiter.completeExceptionally(UnaryHooks.unwrap(failure));
        });
        final ScheduledFuture<?> timer = RpcTimers.CLIENT.schedule(
                () -> waiter.completeExceptionally(new RpcException(RpcErrorCode.TIMEOUT, "connect wait timeout")),
                remaining, TimeUnit.NANOSECONDS);
        waiter.whenComplete((connection, failure) -> timer.cancel(false));
        return waiter;
    }

    private void startConnect(final ConnectionSlot slot, final CompletableFuture<Connection> promise) {
        final long now = System.nanoTime();
        if (now < slot.nextAttemptAtNanos) {
            failConnect(slot, promise, new RpcException(RpcErrorCode.NETWORK, "connect backoff"), false);
            return;
        }
        if (openConnections.get() >= maxConnections && !evictIdle()) {
            failConnect(slot, promise, new RpcException(RpcErrorCode.LIMIT, "client connection pool full"), false);
            return;
        }
        final long startNs = System.nanoTime();
        final String service = slot.instance.getServiceKey() == null ? "unknown" : slot.instance.getServiceKey();
        final CompletableFuture<Transport> raw;
        try {
            raw = transportFactory.createClientAsync(slot.instance);
        } catch (RuntimeException e) {
            failConnect(slot, promise, asConnectException(e), true);
            recordConnect(service, startNs, "fail");
            return;
        }
        if (raw == null) {
            failConnect(slot, promise, new RpcException(RpcErrorCode.NETWORK, "transport factory returned null"), true);
            recordConnect(service, startNs, "fail");
            return;
        }
        final AtomicBoolean finished = new AtomicBoolean(false);
        final long timeoutMs = Math.max(1L, connectTimeoutMillis);
        final ScheduledFuture<?> timer = RpcTimers.CLIENT.schedule(() -> {
            if (finished.compareAndSet(false, true)) {
                failConnect(slot, promise, new RpcException(RpcErrorCode.TIMEOUT,
                        "connect timeout after " + timeoutMs + "ms"), true);
                recordConnect(service, startNs, "timeout");
                raw.whenComplete((transport, failure) -> {
                    if (transport != null) closeTransportQuietly(transport);
                });
            }
        }, timeoutMs, TimeUnit.MILLISECONDS);
        raw.whenComplete((transport, failure) -> {
            if (timer != null) timer.cancel(false);
            if (!finished.compareAndSet(false, true)) {
                if (transport != null) closeTransportQuietly(transport);
                return;
            }
            if (failure != null || transport == null) {
                failConnect(slot, promise, asConnectException(failure), true);
                recordConnect(service, startNs, "fail");
                return;
            }
            if (closed || slots.get(slot.address) != slot) {
                closeTransportQuietly(transport);
                failConnect(slot, promise, new RpcException(RpcErrorCode.NETWORK, "instance removed"), false);
                recordConnect(service, startNs, "fail");
                return;
            }
            Connection connection = new Connection(transport, slot.address, service);
            transport.onFrame(frame -> receive(connection, frame));
            transport.onDisconnect(() -> DESERIALIZE_EXECUTOR.execute(() -> handleDisconnect(connection)));
            slot.active = connection;
            slot.attempts.set(0);
            slot.nextAttemptAtNanos = 0L;
            openConnections.incrementAndGet();
            slot.inFlight.compareAndSet(promise, null);
            promise.complete(connection);
            recordConnect(service, startNs, "success");
            updateConnectionsGauge(service);
            if (!transport.isActive()) {
                handleDisconnect(connection);
            }
        });
    }

    private void failConnect(ConnectionSlot slot, CompletableFuture<Connection> promise, RpcException error, boolean backoff) {
        if (backoff) {
            int attempt = slot.attempts.incrementAndGet();
            long base = Math.min(reconnectMaxMillis, reconnectBaseMillis * (1L << Math.min(attempt - 1, 20)));
            long jitter = reconnectJitterMillis > 0 ? ThreadLocalRandom.current().nextLong(reconnectJitterMillis + 1) : 0L;
            slot.nextAttemptAtNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(base + jitter);
        }
        slot.inFlight.compareAndSet(promise, null);
        promise.completeExceptionally(error);
    }

    private static RpcException asConnectException(Throwable failure) {
        Throwable cause = UnaryHooks.unwrap(failure);
        if (cause instanceof RpcException) return (RpcException) cause;
        String message = cause == null ? "connect failed" : cause.getMessage();
        return new RpcException(RpcErrorCode.NETWORK, message == null ? "connect failed" : message, cause);
    }

    private void recordConnect(String service, long startNs, String result) {
        metrics.incrementCounter("rpc_client_connect_total", tags("service", service, "result", result));
        metrics.recordHistogram("rpc_client_connect_duration_seconds", System.nanoTime() - startNs, tags("service", service));
        if ("timeout".equals(result)) {
            metrics.incrementCounter("rpc_client_connect_timeout_total", tags("service", service));
        }
    }

    /** 申请一个 pending 名额；满时按 pendingWaitMillis 决定快速失败或进入有界等待队列。 */
    private CompletableFuture<Void> ensureCapacity(final Connection connection, long deadlineNanos) {
        synchronized (connection.limitLock) {
            if (connection.admitted.get() < maxPending) {
                connection.admitted.incrementAndGet();
                adjustGauge(pendingByService, "rpc_client_pending", connection.serviceKey, +1);
                return CompletableFuture.completedFuture(null);
            }
            if (pendingWaitMillis <= 0) {
                return failedFuture(new RpcException(RpcErrorCode.LIMIT, "client connection pending limit reached"));
            }
            if (connection.waiters.size() >= waitQueueCapacity) {
                return failedFuture(new RpcException(RpcErrorCode.LIMIT, "client connection wait queue full"));
            }
            final Waiter waiter = new Waiter(connection.serviceKey);
            connection.waiters.add(waiter);
            adjustGauge(waitersByService, "rpc_client_waiters", connection.serviceKey, +1);
            long waitBudget = TimeUnit.MILLISECONDS.toNanos(pendingWaitMillis);
            long remaining = deadlineNanos == Long.MAX_VALUE
                    ? waitBudget : Math.min(deadlineNanos - System.nanoTime(), waitBudget);
            if (remaining <= 0) {
                connection.waiters.remove(waiter);
                adjustGauge(waitersByService, "rpc_client_waiters", connection.serviceKey, -1);
                return failedFuture(new RpcException(RpcErrorCode.TIMEOUT, "pending wait timeout"));
            }
            final ScheduledFuture<?> timer = RpcTimers.CLIENT.schedule(() -> {
                boolean removed;
                synchronized (connection.limitLock) {
                    removed = !waiter.granted && connection.waiters.remove(waiter);
                }
                if (removed) {
                    adjustGauge(waitersByService, "rpc_client_waiters", connection.serviceKey, -1);
                    waiter.future.completeExceptionally(new RpcException(RpcErrorCode.TIMEOUT, "pending wait timeout"));
                }
            }, remaining, TimeUnit.NANOSECONDS);
            waiter.future.whenComplete((ignored, failure) -> timer.cancel(false));
            return waiter.future;
        }
    }

    /** 归还 pending 名额，并唤醒等待队列中的下一个请求。 */
    private void release(Connection connection) {
        if (connection == null) return;
        boolean closeNow = false;
        synchronized (connection.limitLock) {
            if (connection.admitted.get() > 0) {
                connection.admitted.decrementAndGet();
                adjustGauge(pendingByService, "rpc_client_pending", connection.serviceKey, -1);
            }
            while (connection.admitted.get() < maxPending && !connection.waiters.isEmpty()) {
                Waiter waiter = connection.waiters.poll();
                if (waiter == null) break;
                if (waiter.future.isDone()) continue;
                waiter.granted = true;
                connection.admitted.incrementAndGet();
                adjustGauge(waitersByService, "rpc_client_waiters", connection.serviceKey, -1);
                adjustGauge(pendingByService, "rpc_client_pending", connection.serviceKey, +1);
                waiter.future.complete(null);
            }
            closeNow = connection.draining && connection.admitted.get() == 0 && connection.outstanding() == 0;
        }
        if (closeNow) {
            closeConnection(connection);
            updateConnectionsGauge(connection.serviceKey);
        }
    }

    private void handleDisconnect(Connection connection) {
        if (connection == null) return;
        ConnectionSlot slot = slots.get(connection.address);
        if (slot != null && slot.active == connection) {
            slot.active = null;
        }
        closeConnection(connection);
        updateConnectionsGauge(connection.serviceKey);
    }

    private void closeConnection(Connection connection) {
        if (connection == null || !connection.closed.compareAndSet(false, true)) return;
        try {
            connection.disconnected();
        } catch (RuntimeException e) {
            log.warn("connection cleanup failed", e);
        }
        closeTransportQuietly(connection.transport);
        int left = openConnections.decrementAndGet();
        if (left < 0) openConnections.set(0);
    }

    private static void closeTransportQuietly(Transport transport) {
        if (transport == null) return;
        try {
            transport.close();
        } catch (RuntimeException e) {
            log.debug("close transport failed", e);
        }
    }

    private void updateConnectionsGauge(String service) {
        String key = service == null ? "unknown" : service;
        int count = 0;
        for (ConnectionSlot slot : slots.values()) {
            Connection connection = slot.active;
            if (connection != null && !connection.closed.get() && key.equals(connection.serviceKey)) count++;
        }
        metrics.setGauge("rpc_client_connections", count, tags("service", key));
    }

    private boolean evictIdle() {
        for (ConnectionSlot slot : slots.values()) {
            Connection idle = slot.active;
            if (idle != null && idle.outstanding() == 0) {
                if (slots.remove(slot.address, slot)) {
                    slot.active = null;
                    closeConnection(idle);
                    updateConnectionsGauge(idle.serviceKey);
                    return true;
                }
            }
        }
        return false;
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

    // ------------------------------------------------------------------ 预热与快照联动

    /**
     * 由注册中心视图变更回调驱动（应在回调线程中快速返回）：
     * 记录 serviceKey 当前地址集合；对仍然存在的地址刷新元数据（权重/版本变化不重建连接）；
     * 对下线地址优雅关闭连接（仅当没有其它 serviceKey 引用该地址）；对新地址异步预热。
     */
    public void onServiceView(String serviceKey, List<InstanceInfo> instances) {
        if (serviceKey == null || serviceKey.isEmpty()) return;
        Set<String> newAddresses = new HashSet<String>();
        if (instances != null) {
            for (InstanceInfo instance : instances) {
                if (instance != null) newAddresses.add(instance.address());
            }
        }
        Set<String> previous = serviceAddresses.put(serviceKey, newAddresses);
        if (instances != null) {
            for (InstanceInfo instance : instances) {
                if (instance == null) continue;
                ConnectionSlot slot = slots.get(instance.address());
                if (slot != null) slot.instance = instance;
            }
        }
        if (previous != null) {
            for (String address : previous) {
                if (!newAddresses.contains(address) && !isAddressReferenced(address)) {
                    retireSlot(address);
                }
            }
        }
        if (instances != null) {
            for (final InstanceInfo instance : instances) {
                if (instance != null) scheduleWarmup(instance);
            }
        }
    }

    private boolean isAddressReferenced(String address) {
        for (Set<String> addresses : serviceAddresses.values()) {
            if (addresses.contains(address)) return true;
        }
        return false;
    }

    private void retireSlot(final String address) {
        final ConnectionSlot slot = slots.remove(address);
        if (slot == null) return;
        final Connection connection = slot.active;
        slot.active = null;
        CompletableFuture<Connection> flight = slot.inFlight.getAndSet(null);
        if (flight != null) {
            flight.completeExceptionally(new RpcException(RpcErrorCode.NETWORK, "instance removed"));
        }
        if (connection == null) return;
        if (connection.outstanding() > 0) {
            connection.draining = true;
            RpcTimers.CLIENT.schedule(() -> {
                closeConnection(connection);
                updateConnectionsGauge(connection.serviceKey);
            }, Math.max(1L, orphanGraceMillis), TimeUnit.MILLISECONDS);
        } else {
            closeConnection(connection);
            updateConnectionsGauge(connection.serviceKey);
        }
    }

    private void scheduleWarmup(final InstanceInfo instance) {
        WARMUP_EXECUTOR.execute(() -> {
            if (closed) return;
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(1L, connectTimeoutMillis));
            acquire(instance, deadline).whenComplete((connection, failure) -> {
                if (failure != null) {
                    log.debug("rpc connection warmup failed for {}: {}",
                            instance.address(), UnaryHooks.unwrap(failure).getMessage());
                }
            });
        });
    }

    /**
     * 预热：对给定实例并发建连（受 concurrency 限制，每个实例受 timeoutMillis 约束）。
     * 失败不影响已有调用，仅计入报告与指标。
     */
    public WarmupReport warmup(Collection<InstanceInfo> instances, int concurrency, long timeoutMillis) {
        if (instances == null || instances.isEmpty()) return new WarmupReport(0, 0, 0);
        final int permits = Math.max(1, concurrency);
        final Semaphore semaphore = new Semaphore(permits);
        final List<InstanceInfo> list = new ArrayList<InstanceInfo>();
        for (InstanceInfo instance : instances) {
            if (instance != null) list.add(instance);
        }
        final List<CompletableFuture<Boolean>> futures = new ArrayList<CompletableFuture<Boolean>>(list.size());
        final long perTry = timeoutMillis > 0 ? timeoutMillis : Math.max(1L, connectTimeoutMillis);
        for (final InstanceInfo instance : list) {
            final CompletableFuture<Boolean> outcome = new CompletableFuture<Boolean>();
            futures.add(outcome);
            try {
                semaphore.acquire();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                outcome.complete(Boolean.FALSE);
                continue;
            }
            final long startNs = System.nanoTime();
            long deadline = startNs + TimeUnit.MILLISECONDS.toNanos(perTry);
            acquire(instance, deadline).whenComplete((connection, failure) -> {
                semaphore.release();
                boolean ok = failure == null && connection != null;
                String service = instance.getServiceKey() == null ? "unknown" : instance.getServiceKey();
                metrics.incrementCounter("rpc_client_warmup_total",
                        tags("service", service, "result", ok ? "success" : "fail"));
                metrics.recordHistogram("rpc_client_warmup_duration_seconds",
                        System.nanoTime() - startNs, tags("service", service));
                if (!ok) {
                    log.debug("rpc warmup failed for {}: {}",
                            instance.address(), UnaryHooks.unwrap(failure).getMessage());
                }
                outcome.complete(ok);
            });
        }
        int succeeded = 0;
        int failed = 0;
        for (CompletableFuture<Boolean> future : futures) {
            try {
                if (Boolean.TRUE.equals(future.get())) succeeded++;
                else failed++;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                failed++;
            } catch (ExecutionException e) {
                failed++;
            }
        }
        return new WarmupReport(list.size(), succeeded, failed);
    }

    private static <T> T awaitFuture(CompletableFuture<T> future) {
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RpcException(RpcErrorCode.NETWORK, "interrupted", e);
        } catch (ExecutionException e) {
            Throwable cause = UnaryHooks.unwrap(e);
            if (cause instanceof RpcException) throw (RpcException) cause;
            if (cause instanceof RuntimeException) throw (RuntimeException) cause;
            throw new RpcException(RpcErrorCode.UNKNOWN, cause == null ? "future failed" : cause.getMessage(), cause);
        }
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
        long deadlineNanos = timeoutMillis > 0
                ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis) : Long.MAX_VALUE;
        final Connection connection;
        try {
            connection = awaitFuture(acquire(instance, deadlineNanos));
            awaitFuture(ensureCapacity(connection, deadlineNanos));
            connection.streams.put(streamId, stream);
        } catch (RuntimeException failed) {
            trace.end(failed);
            throw failed;
        }
        if (timeoutMillis > 0) {
            stream.timer = RpcTimers.CLIENT.schedule(() -> {
                if (connection.streams.remove(streamId, stream)) {
                    release(connection);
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
                release(connection);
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
        long deadlineNanos = timeoutMillis > 0
                ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis) : Long.MAX_VALUE;
        final Connection connection;
        try {
            connection = awaitFuture(acquire(instance, deadlineNanos));
            awaitFuture(ensureCapacity(connection, deadlineNanos));
        } catch (RuntimeException failed) {
            trace.end(failed);
            throw failed;
        }
        final Connection conn = connection;
        final BidiStream<T>[] holder = new BidiStream[1];
        holder[0] = new BidiStream<T>(conn.transport, serializer, responseType, streamId, requestId,
                defaultSerializeType, open.getConsistencyLevel(), streamWriteTimeoutMillis,
                streamRecvQueueSize, streamRecvBufferBytes,
                stream -> { if (conn.bidiStreams.remove(streamId, stream)) release(conn); }, trace);
        conn.bidiStreams.put(streamId, holder[0]);
        created.set(holder[0]);
        BidiStream<T> stream = created.get();
        if (stream == null) {
            release(conn);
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
        send(conn.transport, open, error -> stream.fail(error, false));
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
                    release(connection);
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
        closed = true;
        List<ConnectionSlot> closing = new ArrayList<ConnectionSlot>(slots.values());
        slots.clear();
        for (ConnectionSlot slot : closing) {
            Connection connection = slot.active;
            slot.active = null;
            CompletableFuture<Connection> flight = slot.inFlight.getAndSet(null);
            if (flight != null) {
                flight.completeExceptionally(new RpcException(RpcErrorCode.NETWORK, "client closed"));
            }
            if (connection != null) {
                closeConnection(connection);
            }
        }
        openConnections.set(0);
    }
}

