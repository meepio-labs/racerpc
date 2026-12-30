package com.meepio.middleware.rpc.core;

import com.meepio.middleware.rpc.RpcErrorCode;
import com.meepio.middleware.rpc.RpcException;
import com.meepio.middleware.rpc.protocol.Frame;
import com.meepio.middleware.rpc.protocol.FrameType;
import com.meepio.middleware.rpc.protocol.ProtocolConstants;
import com.meepio.middleware.rpc.protocol.InvocationContext;
import com.meepio.middleware.rpc.serialize.Serializer;
import com.meepio.middleware.rpc.serialize.SerializerFactory;
import com.meepio.middleware.rpc.protocol.SerializeType;
import com.meepio.middleware.rpc.transport.TransportServer;
import com.meepio.middleware.rpc.security.AccessPolicy;
import com.meepio.middleware.rpc.security.AuthRequest;
import com.meepio.middleware.rpc.security.AuthenticationException;
import com.meepio.middleware.rpc.security.Authenticator;
import com.meepio.middleware.rpc.security.Principal;
import com.meepio.middleware.rpc.observation.MetricsProvider;
import com.meepio.middleware.rpc.observation.MetricsRegistry;
import com.meepio.middleware.rpc.observation.TraceIds;
import com.meepio.middleware.rpc.observation.TraceProvider;
import com.meepio.middleware.rpc.observation.TraceSpan;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Method;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CompletableFuture;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * RPC 服务端：接收 Frame → 反序列化 → 反射调用业务实现 → 回写响应。
 * 协议无关：依赖 TransportServer 抽象。
 */
public class RpcServer {

    private static final Logger log = LoggerFactory.getLogger(RpcServer.class);

    private final TransportServer transportServer;
    private final SerializerFactory serializerFactory;
    private final ContextMapper contextMapper;
    private final Set<SerializeType> allowedSerializeTypes;

    private volatile MetricsProvider metrics = new SafeMetrics(MetricsRegistry.get());

    /** 注入指标 Provider（默认走全局 MetricsRegistry）。 */
    public void setMetricsProvider(MetricsProvider metrics) {
        this.metrics = new SafeMetrics(metrics == null ? MetricsRegistry.get() : metrics);
    }

    /** serviceKey -> (methodName#paramDesc -> InvokerEntry) */
    private final Map<String, Map<String, ServiceInvoker>> serviceMap = new java.util.concurrent.ConcurrentHashMap<>();

    private final Map<String, Set<String>> serviceProtocols = new java.util.concurrent.ConcurrentHashMap<>();

    /** Restrict a service to the named inbound listeners, including direct-address calls. */
    public void setServiceProtocols(String serviceKey, Set<String> protocols) {
        if (protocols.isEmpty()) throw new IllegalArgumentException("No protocols for " + serviceKey);
        serviceProtocols.put(serviceKey, Collections.unmodifiableSet(new java.util.HashSet<>(protocols)));
    }

    private boolean acceptsProtocol(String serviceKey, Frame frame) {
        if (serviceKey == null) return false;
        Set<String> allowed = serviceProtocols.get(serviceKey);
        return allowed == null || allowed.contains(frame.getInboundProtocol());
    }

    // Only exported methods receive their own metric series.
    private final Map<String, Integer> methodLimits = new java.util.concurrent.ConcurrentHashMap<>();
    private final Map<String, Integer> serviceLimits = new java.util.concurrent.ConcurrentHashMap<>();
    private final Map<String, Long> serviceTimeouts = new java.util.concurrent.ConcurrentHashMap<>();
    private final Map<String, Long> methodTimeouts = new java.util.concurrent.ConcurrentHashMap<>();
    private final Map<String, Integer> serviceInflight = new HashMap<>(); // guarded by RpcServer
    public static final int DEFAULT_CONNECTION_INFLIGHT = 1024;
    private int maxConnectionInflight = DEFAULT_CONNECTION_INFLIGHT;
    private final Map<Object, Integer> peerInflight = new java.util.IdentityHashMap<>();
    private final Map<String, Integer> connections = new HashMap<>();

    public void setMaxConnectionInflight(int max) {
        if (max <= 0) throw new IllegalArgumentException("max-connection-inflight must be positive");
        maxConnectionInflight = max;
    }

    private synchronized void connectionChange(String protocol, int delta) {
        int current = connections.getOrDefault(protocol, 0) + delta;
        connections.put(protocol, current);
        metrics.setGauge("rpc_server_connections", current, Collections.singletonMap("protocol", protocol));
    }

    private final UnaryHooks hooks = new UnaryHooks();
    private volatile List<UnaryAdmission> admissions = Collections.emptyList();
    private volatile Authenticator authenticator;
    private volatile AccessPolicy accessPolicy = AccessPolicy.ALLOW_ALL;
    private volatile boolean requireAuthentication;
    private volatile boolean warnOnDisabledAuthentication = true;
    private volatile TraceProvider traceProvider;

    public void setAdmissions(List<UnaryAdmission> values) {
        admissions = Collections.unmodifiableList(new java.util.ArrayList<>(values));
    }

    public void setInterceptors(List<UnaryInterceptor> values) { hooks.set(values); }

    /**
     * 注入链路追踪 SPI。设置后 unary 请求会开启 {@code serviceKey#method} Span，
     * 准入拒绝和 handler 异常分别以拒绝原因、业务异常收尾。未设置时只生成并透传
     * traceId/spanId，不产生 Span。
     */
    public void setTraceProvider(TraceProvider traceProvider) {
        this.traceProvider = traceProvider;
    }

    /**
     * 启用调用方身份认证。为 null 时关闭认证（默认）。
     * 认证覆盖 unary 与 streaming 入站，失败分别回 {@code UNAUTHORIZED}/{@code FORBIDDEN}。
     */
    public void setAuthenticator(Authenticator authenticator) {
        this.authenticator = authenticator;
    }

    /** 设置认证通过后的服务/方法级授权策略。未设置时允许任意已认证调用方。 */
    public void setAccessPolicy(AccessPolicy accessPolicy) {
        this.accessPolicy = accessPolicy == null ? AccessPolicy.ALLOW_ALL : accessPolicy;
    }

    /** 当前是否启用了认证。 */
    public boolean isAuthenticationEnabled() {
        return authenticator != null;
    }

    /**
     * 要求启动时必须已配置 {@link Authenticator}。开启后未配置认证会让启动直接失败，
     * 避免把“忘记接入认证”的进程当作正常实例对外提供服务。
     */
    public void setRequireAuthentication(boolean requireAuthentication) {
        this.requireAuthentication = requireAuthentication;
    }

    /** 未配置认证时是否在启动阶段打告警。默认开启。 */
    public void setWarnOnDisabledAuthentication(boolean warnOnDisabledAuthentication) {
        this.warnOnDisabledAuthentication = warnOnDisabledAuthentication;
    }

    private boolean requiresRoute() {
        return !methodLimits.isEmpty() || !serviceLimits.isEmpty() || !admissions.isEmpty()
                || !methodTimeouts.isEmpty() || !serviceTimeouts.isEmpty() || authenticator != null;
    }
    private volatile Map<String, Map<String, MethodLoad>> exportedLoad = java.util.Collections.emptyMap();
    private final MethodLoad unknownLoad = new MethodLoad("unknown", "unknown");
    private static class MethodLoad {
        final String service;
        final String method;
        final String key;
        final Map<String, String> labels;
        int admitted; // guarded by RpcServer
        MethodLoad(String service, String method) {
            this.service = service;
            this.method = method;
            key = service + "#" + method;
            labels = java.util.Collections.unmodifiableMap(tags("service", service, "method", method));
        }
    }

    /** serviceKey -> StreamService（流式服务） */
    private final Map<String, StreamService<?, ?>> streamServiceMap = new HashMap<String, StreamService<?, ?>>();

    /** serviceKey#methodName -> BidiStreamService */
    private final Map<String, BidiStreamService<?, ?>> bidiServiceMap =
            new java.util.concurrent.ConcurrentHashMap<String, BidiStreamService<?, ?>>();
    private final Map<BidiStreamKey, BidiSession> bidiSessions =
            new java.util.concurrent.ConcurrentHashMap<BidiStreamKey, BidiSession>();
    /** 正在执行的 server-streaming 会话，供客户端 STREAM_RST 按连接+streamId 取消。 */
    private final Map<BidiStreamKey, StreamSender> serverStreams =
            new java.util.concurrent.ConcurrentHashMap<BidiStreamKey, StreamSender>();
    public static final int DEFAULT_MAX_BIDI_STREAMS = 256;
    private volatile int maxBidiStreams = DEFAULT_MAX_BIDI_STREAMS;
    public static final int DEFAULT_BIDI_RECV_QUEUE_SIZE = BidiStreamReceiver.DEFAULT_QUEUE_CAPACITY;
    private volatile int bidiRecvQueueSize = DEFAULT_BIDI_RECV_QUEUE_SIZE;
    public static final long DEFAULT_BIDI_RECV_BUFFER_BYTES =
            BidiStreamReceiver.DEFAULT_MAX_QUEUED_BYTES;
    private volatile long bidiRecvBufferBytes = DEFAULT_BIDI_RECV_BUFFER_BYTES;
    private final ThreadPoolExecutor bidiExecutor;

    public RpcServer(TransportServer transportServer, SerializerFactory serializerFactory,
                     ContextMapper contextMapper) {
        this(transportServer, serializerFactory, contextMapper, EnumSet.allOf(SerializeType.class));
    }

    public RpcServer(TransportServer transportServer, SerializerFactory serializerFactory,
                     ContextMapper contextMapper, Set<SerializeType> allowedSerializeTypes) {
        this(transportServer, serializerFactory, contextMapper, allowedSerializeTypes, DEFAULT_QUEUE_CAPACITY);
    }

    public RpcServer(TransportServer transportServer, SerializerFactory serializerFactory,
                     ContextMapper contextMapper, Set<SerializeType> allowedSerializeTypes, int queueCapacity) {
        if (queueCapacity <= 0) throw new IllegalArgumentException("queueCapacity must be positive");
        int workers = Math.max(4, Runtime.getRuntime().availableProcessors() * 2);
        java.util.concurrent.atomic.AtomicInteger index = new java.util.concurrent.atomic.AtomicInteger();
        businessExecutor = new java.util.concurrent.ThreadPoolExecutor(workers, workers, 0, TimeUnit.SECONDS,
                new java.util.concurrent.LinkedBlockingQueue<>(queueCapacity), task -> {
                    Thread thread = new Thread(task, "rpc-server-handle-" + index.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                });
        AtomicInteger bidiIndex = new AtomicInteger();
        bidiExecutor = new ThreadPoolExecutor(0, maxBidiStreams, 60L, TimeUnit.SECONDS,
                new SynchronousQueue<Runnable>(), task -> {
                    Thread thread = new Thread(task, "rpc-server-bidi-" + bidiIndex.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                });
        if (allowedSerializeTypes == null || allowedSerializeTypes.isEmpty()) {
            throw new IllegalArgumentException("rpc.serialize.allowed-types must contain at least one serialization type");
        }
        this.allowedSerializeTypes = EnumSet.copyOf(allowedSerializeTypes);
        this.transportServer = transportServer;
        transportServer.onConnectionChange(this::connectionChange);
        transportServer.onConnectionClosed(this::handleConnectionClosed);
        this.serializerFactory = serializerFactory;
        this.contextMapper = contextMapper;
    }

    /** 暴露服务 */
    public synchronized void export(String serviceKey, Class<?> interfaceClass, Object implementation) {
        Map<String, ServiceInvoker> methods = new HashMap<>(serviceMap.getOrDefault(serviceKey,
                java.util.Collections.emptyMap()));
        Map<String, MethodLoad> loads = new HashMap<>(exportedLoad.getOrDefault(serviceKey, java.util.Collections.emptyMap()));
        for (Method m : interfaceClass.getMethods()) {
            loads.computeIfAbsent(m.getName(), name -> new MethodLoad(serviceKey, name));
            String key = m.getName() + "(" + joinTypes(m.getParameterTypes()) + ")";
            methods.put(key, new ServiceInvoker(implementation, m));
        }
        serviceMap.put(serviceKey, methods);
        Map<String, Map<String, MethodLoad>> routes = new HashMap<>(exportedLoad);
        routes.put(serviceKey, loads);
        exportedLoad = routes;
        log.info("exported service: {}", serviceKey);
    }

    /** 暴露 server-streaming 服务 */
    public synchronized void exportStream(String serviceKey, StreamService<?, ?> service) {
        streamServiceMap.put(serviceKey, service);
        log.info("exported stream service: {}", serviceKey);
    }

    /** 暴露双向流或 client-streaming 服务。路由粒度为服务键 + 方法名。 */
    public synchronized void exportBidiStream(String serviceKey, String methodName,
                                               BidiStreamService<?, ?> service) {
        if (serviceKey == null || serviceKey.trim().isEmpty()
                || methodName == null || methodName.trim().isEmpty()
                || methodName.contains("#") || service == null) {
            throw new IllegalArgumentException("bidi export requires a service key, method name and service");
        }
        bidiServiceMap.put(serviceKey + "#" + methodName, service);
        Map<String, MethodLoad> loads = new HashMap<>(
                exportedLoad.getOrDefault(serviceKey, java.util.Collections.emptyMap()));
        loads.computeIfAbsent(methodName, name -> new MethodLoad(serviceKey, name));
        Map<String, Map<String, MethodLoad>> routes = new HashMap<>(exportedLoad);
        routes.put(serviceKey, loads);
        exportedLoad = routes;
        log.info("exported bidi stream service: {}#{}", serviceKey, methodName);
    }

    /** 入站帧处理器：提交业务线程池执行 handleFrame。供过滤器放行时回调。 */
    public Consumer<Frame> getFrameProcessor() {
        return withAllowedSerializers(this::submit);
    }

    public void start(int port) {
        start(port, null);
    }

    /**
     * 启动服务端，可选注入入站帧过滤器（如限流）。
     * filter 非 null 时，入站帧先经 filter 处理；filter 内部决定是否放行到业务线程池。
     * filter 可通过 sendBackHook 回写拒绝响应。
     */
    public void start(int port, final Consumer<Frame> frameFilter) {
        checkAuthenticationOnStart(port);
        transportServer.bind(port, withAllowedSerializers(frameFilter == null ? this::submit : frameFilter));
        started = true;
        publishReadinessGauge();
        log.info("rpc server started on port {}", transportServer.boundPort());
    }

    /**
     * 未配置认证时的启动兜底。强制模式直接启动失败，默认模式留一条告警，
     * 让“服务在无认证状态下对外可达”这件事在日志里可见。
     */
    private void checkAuthenticationOnStart(int port) {
        if (authenticator != null) {
            return;
        }
        if (requireAuthentication) {
            throw new IllegalStateException("authentication is required but no Authenticator is configured;"
                    + " register an Authenticator or turn require-auth off (rpc.security.require-auth)");
        }
        if (warnOnDisabledAuthentication) {
            log.warn("rpc server starts without authentication: every caller that reaches port {} is accepted;"
                    + " register an Authenticator or enable rpc.security.require-auth to enforce it",
                    transportServer.isActive() ? transportServer.boundPort() : port);
        }
    }

    private Consumer<Frame> withAllowedSerializers(Consumer<Frame> next) {
        return frame -> {
            FrameType type = frame.getFrameType();
            if ((type == FrameType.REQUEST || type == FrameType.STREAM_OPEN) && !allowedSerializeTypes.contains(frame.getSerializeType())) {
                // Reply in the caller's format without decoding any of its request body.
                reject(frame, type == FrameType.REQUEST ? methodLoad(frame.getAttachment(ProtocolConstants.ATTACH_SERVICE_KEY),
                        frame.getAttachment(ProtocolConstants.ATTACH_METHOD_NAME)) : null, RpcErrorCode.SERIALIZE,
                        System.nanoTime(), "provider does not accept " + frame.getSerializeType());
                return;
            }
            next.accept(frame);
        };
    }

    public static final int DEFAULT_QUEUE_CAPACITY = 1024;
    private final java.util.concurrent.ThreadPoolExecutor businessExecutor;

    private synchronized void observeQueue() {
        metrics.setGauge("rpc_server_queue_depth", businessExecutor.getQueue().size(), null);
    }

    public com.meepio.middleware.rpc.transport.TransportServer getTransportServer() {
        return transportServer;
    }

    private void submit(Frame frame) {
        FrameType frameType = frame.getFrameType();
        if (frameType == FrameType.STREAM_DATA || frameType == FrameType.STREAM_CLOSE
                || frameType == FrameType.STREAM_RST) {
            handleBidiFrame(frame);
            return;
        }
        if (frameType != FrameType.REQUEST && frameType != FrameType.STREAM_OPEN) {
            return;
        }
        if (frameType == FrameType.STREAM_OPEN) {
            String service = frame.getAttachment(ProtocolConstants.ATTACH_SERVICE_KEY);
            String methodName = frame.getAttachment(ProtocolConstants.ATTACH_METHOD_NAME);
            BidiStreamService<?, ?> bidiService = lookupBidi(service, methodName);
            if (bidiService != null) {
                submitBidiOpen(frame, service, methodName, bidiService);
                return;
            }
        }
        long arrived = System.nanoTime();
        MethodLoad method = null;
        RpcRequest decoded = null;
        String routeService = null;
        String routeMethod = null;
        if (frame.getFrameType() == FrameType.REQUEST) {
            String service = frame.getAttachment(ProtocolConstants.ATTACH_SERVICE_KEY);
            String name = frame.getAttachment(ProtocolConstants.ATTACH_METHOD_NAME);
            routeService = service;
            routeMethod = name;
            method = methodLoad(service, name);
            if (requiresRoute() && (service == null || name == null)) {
                // Legacy frames only carry the route in the envelope. Decode once, before queueing.
                RpcErrorCode rejection = globalRejection();
                if (rejection != null) {
                    reject(frame, method, rejection, arrived);
                    return;
                }
                try {
                    decoded = serializerFactory.get(frame.getSerializeType()).deserialize(frame.getBody(), RpcRequest.class);
                    if (decoded == null) throw new IllegalArgumentException("empty request");
                    method = methodLoad(decoded.getServiceKey(), decoded.getMethodName());
                    routeService = decoded.getServiceKey();
                    routeMethod = decoded.getMethodName();
                } catch (RuntimeException e) {
                    reject(frame, method, RpcErrorCode.BAD_REQUEST, arrived, "invalid request envelope");
                    return;
                }
            }
        }
        // 认证先于路由命中判断：未知方法也回 UNAUTHORIZED，避免未认证调用方探测方法是否存在。
        if (authenticator != null && routeService != null && routeMethod != null) {
            try {
                authorize(frame, routeService, routeMethod);
            } catch (RpcException rejected) {
                reject(frame, method, rejected.getCode(), arrived, rejected.getMessage());
                return;
            }
        }
        if (method != null && !admissions.isEmpty()) {
            RpcErrorCode global = globalRejection();
            if (global != null) {
                reject(frame, method, global, arrived);
                return;
            }
            if (method == unknownLoad) {
                reject(frame, method, RpcErrorCode.BAD_REQUEST, arrived, "unknown admission route");
                return;
            }
            try {
                for (UnaryAdmission admission : admissions) {
                    admission.check(method.service, method.method, frame.getInboundProtocol(),
                            Collections.unmodifiableMap(frame.getAttachments()));
                }
            } catch (RpcException rejected) {
                reject(frame, method, rejected.getCode(), arrived, rejected.getMessage());
                return;
            } catch (RuntimeException failed) {
                log.warn("Unary admission failed", failed);
                reject(frame, method, RpcErrorCode.UNKNOWN, arrived, "admission failed");
                return;
            }
        }
        dispatch(frame, method, decoded, arrived);
    }

    private void dispatch(Frame frame, MethodLoad method, RpcRequest decoded, long arrived) {
        RpcErrorCode rejection = reserveSlot(method, frame.getInboundConnection());
        if (rejection != null) {
            reject(frame, method, rejection, arrived);
            return;
        }
        long enqueued = System.nanoTime();
        try {
            businessExecutor.execute(() -> {
                try {
                    observeQueue();
                    if (frame.getFrameType() == FrameType.STREAM_OPEN) {
                        handleStreamOpen(frame);
                    } else {
                        metrics.recordHistogram("rpc_server_queue_wait_seconds", System.nanoTime() - enqueued,
                                method.labels);
                        handleUnaryWithTimeout(frame, method, decoded);
                    }
                } finally {
                    releaseSlot(method, frame.getInboundConnection());
                }
            });
            observeQueue();
        } catch (java.util.concurrent.RejectedExecutionException e) {
            releaseSlot(method, frame.getInboundConnection());
            reject(frame, method, RpcErrorCode.LIMIT, arrived);
        }
    }

    private BidiStreamService<?, ?> lookupBidi(String serviceKey, String methodName) {
        if (serviceKey == null || methodName == null) {
            return null;
        }
        return bidiServiceMap.get(serviceKey + "#" + methodName);
    }

    /**
     * 建立 bidi 会话后立即把长阻塞 handler 交给隔离线程池。会话先于 handler 启动注册，
     * 因此紧随 STREAM_OPEN 到达的 STREAM_DATA 不会丢。
     */
    @SuppressWarnings({"rawtypes", "unchecked"})
    private void submitBidiOpen(Frame frame, String serviceKey, String methodName,
                                BidiStreamService service) {
        long arrived = System.nanoTime();
        MethodLoad method = methodLoad(serviceKey, methodName);
        if (frame.getInboundConnection() == null || !"native".equals(frame.getInboundProtocol())) {
            String message = "bidi streaming requires the native RACE transport";
            traceRejectionSpan(serviceKey, methodName, true, RpcErrorCode.BAD_REQUEST, message);
            sendError(frame, method, RpcErrorCode.BAD_REQUEST, message);
            return;
        }
        if (authenticator != null) {
            try {
                authorize(frame, serviceKey, methodName);
            } catch (RpcException rejected) {
                reject(frame, method, rejected.getCode(), arrived, rejected.getMessage());
                return;
            }
        }
        if (!admissions.isEmpty()) {
            RpcErrorCode global = globalRejection();
            if (global != null) {
                reject(frame, method, global, arrived);
                return;
            }
            try {
                for (UnaryAdmission admission : admissions) {
                    admission.check(serviceKey, methodName, frame.getInboundProtocol(),
                            Collections.unmodifiableMap(frame.getAttachments()));
                }
            } catch (RpcException rejected) {
                reject(frame, method, rejected.getCode(), arrived, rejected.getMessage());
                return;
            } catch (RuntimeException failed) {
                log.warn("Bidi admission failed", failed);
                reject(frame, method, RpcErrorCode.UNKNOWN, arrived, "admission failed");
                return;
            }
        }
        RpcErrorCode rejection = reserveSlot(method, frame.getInboundConnection());
        if (rejection != null) {
            reject(frame, method, rejection, arrived);
            return;
        }

        BidiStreamKey key = new BidiStreamKey(frame.getInboundConnection(), frame.getStreamId());
        boolean handedOff = false;
        try {
            com.meepio.middleware.rpc.serialize.Serializer serializer =
                    serializerFactory.get(frame.getSerializeType());
            Object prototype = service.newClientMessage();
            if (prototype == null) {
                throw new IllegalArgumentException("bidi newClientMessage() returned null");
            }
            BidiStreamReceiver receiver = new BidiStreamReceiver(
                    serializer, prototype.getClass(), bidiRecvQueueSize, bidiRecvBufferBytes);
            StreamSender sender = new StreamSender(frame, this::write, serializer,
                    streamWriteTimeoutMillis, maxStreamPendingBytes);
            BidiSession session = new BidiSession(key, frame.getInboundConnection(), method,
                    serializer, receiver, sender);
            if (bidiSessions.putIfAbsent(key, session) != null) {
                String message = "duplicate bidi stream id";
                traceRejectionSpan(serviceKey, methodName, true, RpcErrorCode.BAD_REQUEST, message);
                sendError(frame, method, RpcErrorCode.BAD_REQUEST, message);
                return;
            }
            try {
                bidiExecutor.execute(() -> runBidiSession(session, service, frame));
                handedOff = true;
            } catch (java.util.concurrent.RejectedExecutionException saturated) {
                bidiSessions.remove(key, session);
                String message = "provider bidi stream capacity reached";
                traceRejectionSpan(serviceKey, methodName, true, RpcErrorCode.LIMIT, message);
                sendError(frame, method, RpcErrorCode.LIMIT, message);
            }
        } catch (RuntimeException failed) {
            log.warn("cannot open bidi stream {}#{}", serviceKey, methodName, failed);
            String message = "cannot open bidi stream";
            traceRejectionSpan(serviceKey, methodName, true, RpcErrorCode.BAD_REQUEST, message);
            sendError(frame, method, RpcErrorCode.BAD_REQUEST, message);
        } finally {
            if (!handedOff) {
                releaseSlot(method, frame.getInboundConnection());
            }
        }
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private void runBidiSession(BidiSession session, BidiStreamService service, Frame openFrame) {
        TraceSpan span = null;
        Throwable handlerFailure = null;
        try {
            // RST 可能先于本任务执行。已接受的会话仍需进入 handler，让业务从 receiver 观察到取消，
            // 不能因为 finished 已置位而跳过调用。
            InvocationContext ctx = contextMapper.fromAttachments(openFrame.getAttachments());
            ctx.setTraceId(TraceIds.orNewTraceId(ctx.getTraceId()));
            ctx.setSpanId(TraceIds.orNewSpanId(ctx.getSpanId()));
            InvocationContext.current(ctx);
            RpcRequest request = session.serializer.deserialize(openFrame.getBody(), RpcRequest.class);
            if (request == null) {
                throw new RpcException(RpcErrorCode.BAD_REQUEST, "empty bidi request envelope");
            }
            if (!session.method.service.equals(request.getServiceKey())
                    || !session.method.method.equals(request.getMethodName())) {
                throw new RpcException(RpcErrorCode.BAD_REQUEST,
                        "bidi request route differs from STREAM_OPEN attachment route");
            }
            if (!acceptsProtocol(request.getServiceKey(), openFrame)) {
                throw new RpcException(RpcErrorCode.BAD_REQUEST,
                        "service is not exposed on " + openFrame.getInboundProtocol());
            }
            span = startStreamProviderSpan(session.method.service, session.method.method);
            service.handle(session.receiver, session.sender);
            if (!session.sender.isClosed()) {
                session.sender.close();
            }
        } catch (Throwable failure) {
            handlerFailure = failure;
            if (!session.sender.isClosed()) {
                session.sender.error(failure);
            }
            if (failure instanceof RpcException) {
                log.debug("bidi handler ended with {}, streamId={}",
                        ((RpcException) failure).getCode(), session.key.streamId);
            } else {
                log.warn("bidi handler failed, streamId={}", session.key.streamId, failure);
            }
        } finally {
            InvocationContext.clear();
            finishBidiSession(session);
            endStreamProviderSpan(span, session.sender,
                    handlerFailure != null ? handlerFailure : session.terminalError);
        }
    }

    private void handleBidiFrame(Frame frame) {
        Object connection = frame.getInboundConnection();
        if (connection == null) {
            return;
        }
        BidiSession session = bidiSessions.get(new BidiStreamKey(connection, frame.getStreamId()));
        if (session == null) {
            StreamSender cancelled = serverStreams.remove(new BidiStreamKey(connection, frame.getStreamId()));
            if (cancelled != null) {
                cancelled.cancel(cancelReason(frame));
                log.debug("server stream cancelled by client, streamId={}", frame.getStreamId());
            }
            return;
        }
        if (session.finished.get()) {
            return;
        }
        switch (frame.getFrameType()) {
            case STREAM_DATA:
                if (session.receiver.isInputClosed()) {
                    terminateBidiSession(session, new RpcException(RpcErrorCode.BAD_REQUEST,
                            "STREAM_DATA received after client CloseSend"), true);
                } else {
                    BidiStreamReceiver.OfferResult offered = session.receiver.offer(frame.getBody());
                    if (offered != BidiStreamReceiver.OfferResult.ACCEPTED
                            && offered != BidiStreamReceiver.OfferResult.CLOSED) {
                        String reason = offered == BidiStreamReceiver.OfferResult.BUFFER_FULL
                                ? "bidi receive buffer full" : "bidi receive queue full";
                        terminateBidiSessionAfterDrain(session,
                                new RpcException(RpcErrorCode.LIMIT, reason));
                    }
                }
                break;
            case STREAM_CLOSE:
                session.receiver.endInput();
                break;
            case STREAM_RST:
                terminateBidiSession(session, resetReason(frame), false);
                break;
            default:
                break;
        }
    }

    /** 把对端 RST 的 errorCode/error 还原成异常，业务在 send 时能看到同一原因。 */
    private static RpcException resetReason(Frame frame) {
        return new RpcException(
                RpcErrorCode.fromWire(frame.getAttachment("errorCode")),
                frame.getAttachment("error") == null
                        ? "client reset bidi stream" : frame.getAttachment("error"));
    }

    /** 客户端取消 server-stream 的原因，保留对端附带的 errorCode/error。 */
    private static RpcException cancelReason(Frame frame) {
        String message = frame.getAttachment("error");
        RpcErrorCode code = frame.getAttachment("errorCode") == null
                ? RpcErrorCode.NETWORK : RpcErrorCode.fromWire(frame.getAttachment("errorCode"));
        return new RpcException(code, message == null || message.isEmpty() ? "client cancelled stream" : message);
    }

    private void terminateBidiSession(BidiSession session, RpcException error, boolean notifyClient) {
        session.receiver.fail(error);
        completeBidiTermination(session, error, notifyClient);
    }

    private void terminateBidiSessionAfterDrain(BidiSession session, RpcException error) {
        session.receiver.failAfterDrain(error);
        completeBidiTermination(session, error, true);
    }

    private void completeBidiTermination(BidiSession session, RpcException error, boolean notifyClient) {
        if (session.terminalError == null) {
            session.terminalError = error;
        }
        if (notifyClient) {
            if (!session.sender.isClosed()) {
                session.sender.error(error);
            }
        } else {
            session.sender.abort(error);
        }
        closeBidiSession(session);
    }

    private void closeBidiSession(BidiSession session) {
        if (session.finished.compareAndSet(false, true)) {
            bidiSessions.remove(session.key, session);
        }
    }

    private void finishBidiSession(BidiSession session) {
        closeBidiSession(session);
        if (session.released.compareAndSet(false, true)) {
            releaseSlot(session.method, session.connection);
        }
    }

    private void handleConnectionClosed(Object connection) {
        for (BidiSession session : bidiSessions.values()) {
            if (session.connection == connection) {
                terminateBidiSession(session,
                        new RpcException(RpcErrorCode.NETWORK, "provider connection closed"), false);
            }
        }
        for (Map.Entry<BidiStreamKey, StreamSender> entry : serverStreams.entrySet()) {
            if (entry.getKey().connection == connection
                    && serverStreams.remove(entry.getKey(), entry.getValue())) {
                entry.getValue().cancel(new RpcException(RpcErrorCode.NETWORK, "provider connection closed"));
            }
        }
    }

    private void failAllBidiSessions(String message) {
        for (BidiSession session : bidiSessions.values()) {
            terminateBidiSession(session,
                    new RpcException(RpcErrorCode.NETWORK, message), false);
        }
    }

    private void reject(Frame frame, MethodLoad method, RpcErrorCode code, long arrived) {
        reject(frame, method, code, arrived, code == RpcErrorCode.LIMIT ? "server busy" : "provider draining");
    }

    private void reject(Frame frame, MethodLoad method, RpcErrorCode code, long arrived, String message) {
        if (method != null) {
            if (code == RpcErrorCode.LIMIT) {
                metrics.incrementCounter("rpc_server_overload_rejections_total", method.labels);
            }
            metrics.incrementCounter("rpc_server_admission_rejections_total", tags("service", method.service,
                    "method", method.method, "reason", code.name()));
            metrics.recordHistogram("rpc_server_rejection_seconds", System.nanoTime() - arrived, method.labels);
        }
        traceRejection(frame, method, code, message);
        // 先记录拒绝再写回：客户端观察到 LIMIT 时，对应指标已经可见。
        sendError(frame, method, code, message);
    }

    private MethodLoad methodLoad(String service, String method) {
        Map<String, MethodLoad> methods = exportedLoad.get(service);
        return methods == null ? unknownLoad : methods.getOrDefault(method, unknownLoad);
    }

    /**
     * 认证并授权一次调用，成功后把可信主体写入 attachments 的 {@code caller}，供业务线程上下文读取。
     * 失败抛 {@link RpcException}，由调用方回写拒绝响应。
     */
    private void authorize(Frame frame, String service, String method) {
        Map<String, String> metadata = frame.getAttachments();
        AuthRequest request = new AuthRequest(service, method, frame.getInboundProtocol(),
                metadata.get(ProtocolConstants.ATTACH_CALLER),
                metadata.get(ProtocolConstants.ATTACH_AUTH_TOKEN), metadata);
        Principal principal;
        try {
            principal = authenticator.authenticate(request);
        } catch (AuthenticationException rejected) {
            throw new RpcException(RpcErrorCode.UNAUTHORIZED, rejected.getMessage());
        } catch (RuntimeException failed) {
            log.warn("RPC authentication failed for {}#{}", service, method, failed);
            throw new RpcException(RpcErrorCode.UNAUTHORIZED, "authentication failed");
        }
        if (principal == null) {
            throw new RpcException(RpcErrorCode.UNAUTHORIZED, "authentication rejected");
        }
        AccessPolicy policy = accessPolicy;
        if (policy != null && !policy.isAllowed(principal, request)) {
            throw new RpcException(RpcErrorCode.FORBIDDEN,
                    "caller " + principal.getName() + " cannot invoke " + service + "#" + method);
        }
        Map<String, String> authenticated = new HashMap<String, String>(metadata);
        authenticated.put(ProtocolConstants.ATTACH_CALLER, principal.getName());
        frame.setAttachments(authenticated);
    }

    private RpcErrorCode globalRejection() {
        if (draining) return RpcErrorCode.NETWORK;
        if (maxInflight > 0 && inFlight.get() >= maxInflight) return RpcErrorCode.LIMIT;
        return null;
    }

    private synchronized RpcErrorCode reserveSlot(MethodLoad method, Object peer) {
        RpcErrorCode rejection = globalRejection();
        if (rejection != null) return rejection;
        int peerCount = peerInflight.getOrDefault(peer, 0);
        if (peer != null && peerCount >= maxConnectionInflight) return RpcErrorCode.LIMIT;
        if (method != null && method != unknownLoad) {
            int current = serviceInflight.getOrDefault(method.service, 0);
            Integer serviceLimit = serviceLimits.get(method.service);
            if (serviceLimit != null && current >= serviceLimit) return RpcErrorCode.LIMIT;
            Integer limit = methodLimits.get(method.key);
            if (limit != null && method.admitted >= limit) return RpcErrorCode.LIMIT;
            updateServiceInflight(method, current + 1);
        }
        if (peer != null) peerInflight.put(peer, peerCount + 1);
        metrics.setGauge("rpc_server_inflight", inFlight.incrementAndGet(), null);
        if (method != null) metrics.setGauge("rpc_server_method_inflight", ++method.admitted, method.labels);
        return null;
    }

    private void updateServiceInflight(MethodLoad method, int count) {
        serviceInflight.put(method.service, count);
        metrics.setGauge("rpc_server_service_inflight", count, Collections.singletonMap("service", method.service));
    }

    private synchronized void releaseSlot(MethodLoad method, Object peer) {
        if (peer != null) {
            int remaining = peerInflight.get(peer) - 1;
            if (remaining == 0) peerInflight.remove(peer);
            else peerInflight.put(peer, remaining);
        }
        if (method != null && method != unknownLoad) {
            updateServiceInflight(method, serviceInflight.get(method.service) - 1);
        }
        metrics.setGauge("rpc_server_inflight", inFlight.decrementAndGet(), null);
        if (method != null) metrics.setGauge("rpc_server_method_inflight", --method.admitted, method.labels);
    }

    private void handleUnaryWithTimeout(Frame frame, MethodLoad admitted, RpcRequest decoded) {
        CompletableFuture<Object> outcome = new CompletableFuture<>();
        long timeout = methodTimeouts.getOrDefault(admitted.key,
                serviceTimeouts.getOrDefault(admitted.service, handlerTimeoutMs));
        FutureTask<Void> handler = new FutureTask<>(() -> {
            handleUnary(frame, outcome, admitted, decoded);
            return null;
        });
        ScheduledFuture<?> timer = timeout > 0 ? RpcTimers.SERVER.schedule(() -> {
            if (outcome.completeExceptionally(new RpcException(RpcErrorCode.TIMEOUT, "handler timeout"))) {
                handler.cancel(true);
                sendError(frame, admitted, RpcErrorCode.TIMEOUT, "handler timeout after " + timeout + "ms");
            }
        }, timeout, TimeUnit.MILLISECONDS) : null;
        try {
            handler.run();
        } finally {
            if (timer != null) timer.cancel(false);
        }
    }

    private void handleUnary(Frame frame, CompletableFuture<Object> outcome, MethodLoad admitted, RpcRequest decoded) {
        long start = System.nanoTime();
        MethodLoad route = unknownLoad;
        String result = "success";
        TraceSpan span = null;
        Throwable failure = null;
        try {
            requestsReceived.incrementAndGet();
            InvocationContext ctx = contextMapper.fromAttachments(frame.getAttachments());
            ctx.setTraceId(TraceIds.orNewTraceId(ctx.getTraceId()));
            ctx.setSpanId(TraceIds.orNewSpanId(ctx.getSpanId()));
            InvocationContext.current(ctx);
            Serializer serializer = serializerFactory.get(frame.getSerializeType());
            RpcRequest request = decoded != null ? decoded : serializer.deserialize(frame.getBody(), RpcRequest.class);
            route = methodLoad(request.getServiceKey(), request.getMethodName());
            if (requiresRoute() && route != admitted) {
                throw new RpcException(RpcErrorCode.BAD_REQUEST, "request route differs from admission route");
            }
            if (!acceptsProtocol(request.getServiceKey(), frame)) {
                throw new RpcException(RpcErrorCode.BAD_REQUEST, "service is not exposed on " + frame.getInboundProtocol());
            }
            ServiceInvoker invoker = lookup(request);
            if (invoker == null) {
                throw new RpcException(RpcErrorCode.BAD_REQUEST, "no method " + request.getMethodName() + " on " + request.getServiceKey());
            }
            span = startProviderSpan(route);
            if (hooks.enabled()) {
                hooks.begin(UnaryInterceptor.Stage.PROVIDER, route.service, route.method, frame.getInboundProtocol(),
                        frame.getAttachments(), request.getArguments(), outcome);
            }
            if (outcome.isDone()) { result = "error"; return; }
            Object value = invoker.invoke(request.getArguments());
            byte[] body = serializer.serialize(RpcResponse.success(value));
            ProtocolConstants.checkBodyLength(body.length);
            if (!outcome.complete(value)) {
                result = "error";
                endProviderSpan(span, new RpcException(RpcErrorCode.TIMEOUT, "handler completed after timeout"));
                span = null;
                return;
            }
            recordServerOutcome(route, "success");
            // Span 先收尾再回写：调用方收到响应时 Provider Span 已结束，追踪耗时不含网络写回。
            endProviderSpan(span, null);
            span = null;
            write(frame.response(FrameType.RESPONSE).setBody(body));
        } catch (Throwable t) {
            failure = t;
            result = "error";
            log.error("handle request failed, reqId={}", frame.getRequestId(), t);
            if (outcome.completeExceptionally(t)) {
                // 同样先收尾 Span 再回写错误响应。
                endProviderSpan(span, t);
                span = null;
                sendError(frame, route, RpcErrorCode.fromWire(UnaryHooks.outcome(t)), t.getMessage());
            }
        } finally {
            endProviderSpan(span, failure);
            InvocationContext.clear();
            metrics.incrementCounter("rpc_server_requests_total",
                    tags("service", route.labels.get("service"), "method", route.labels.get("method"), "result", result));
            metrics.recordHistogram("rpc_server_duration_seconds", System.nanoTime() - start, route.labels);
        }
    }

    private void recordServerOutcome(MethodLoad method, String outcome) {
        metrics.incrementCounter("rpc_server_outcomes_total",
                tags("service", method.service, "method", method.method, "outcome", outcome));
    }

    /** 开启 Provider Span；追踪实现抛错时降级为不采集。 */
    private TraceSpan startProviderSpan(MethodLoad method) {
        if (method == null || method == unknownLoad) {
            return null;
        }
        return startProviderSpan(method.service, method.method, null);
    }

    /** 按服务名/方法名开启 Span，用于路由尚未命中的场景。 */
    private TraceSpan startProviderSpan(String service, String method) {
        return startProviderSpan(service, method, null);
    }

    /** 流式 Span 额外标记 streamRole=provider。 */
    private TraceSpan startStreamProviderSpan(String service, String method) {
        return startProviderSpan(service, method, "provider");
    }

    private TraceSpan startProviderSpan(String service, String method, String streamRole) {
        TraceProvider provider = traceProvider;
        if (provider == null || service == null || method == null) {
            return null;
        }
        try {
            TraceSpan span = provider.startSpan(service + "#" + method);
            if (span != null) {
                span.tag("serviceKey", service);
                span.tag("method", method);
                if (streamRole != null) {
                    span.tag("streamRole", streamRole);
                }
            }
            return span;
        } catch (RuntimeException failed) {
            log.warn("trace provider startSpan failed", failed);
            return null;
        }
    }

    /** 结束 Provider Span；handler 异常记入 Span，追踪实现抛错同样被隔离。 */
    private void endProviderSpan(TraceSpan span, Throwable failure) {
        if (span == null) {
            return;
        }
        try {
            if (failure != null) {
                span.record(failure);
            }
            span.close();
        } catch (RuntimeException failed) {
            log.warn("trace provider end span failed", failed);
        }
    }

    /**
     * 结束流式 Provider Span：写 stream 标签与已发送数据帧数量，再按通用逻辑记录异常并关闭。
     * 流式 Span 覆盖 STREAM_OPEN 到 CLOSE/RST/取消/断连，数据帧只计数不逐帧上报。
     */
    private void endStreamProviderSpan(TraceSpan span, StreamSender sender, Throwable failure) {
        if (span == null) {
            return;
        }
        try {
            span.tag("stream", "true");
            span.tag("streamDataFrames", Integer.toString(sender == null ? 0 : sender.getDataFrames()));
        } catch (RuntimeException failed) {
            log.warn("trace provider tag stream span failed", failed);
        }
        endProviderSpan(span, failure);
    }

    /** 客户端取消时以 RST 原因收尾 Span；其余情况保留 handler 异常或对端断连原因。 */
    private static Throwable streamSpanFailure(Throwable handlerFailure, StreamSender sender) {
        if (sender != null && sender.isCancelled()) {
            RpcException cancelReason = sender.getCloseReason();
            if (cancelReason != null) {
                return cancelReason;
            }
        }
        if (handlerFailure != null) {
            return handlerFailure;
        }
        return sender == null ? null : sender.getCloseReason();
    }

    /**
     * 准入拒绝发生在 handler 之前，单独记一个以拒绝原因收尾的 Span。
     * Span 先于拒绝响应写回关闭，调用方收到 UNAUTHORIZED/LIMIT 时 Span 已结束。
     */
    private void traceRejection(Frame frame, MethodLoad method, RpcErrorCode code, String message) {
        if (traceProvider == null) {
            return;
        }
        boolean admittedRoute = method != null && method != unknownLoad;
        String service = admittedRoute ? method.service : frame.getAttachment(ProtocolConstants.ATTACH_SERVICE_KEY);
        String name = admittedRoute ? method.method : frame.getAttachment(ProtocolConstants.ATTACH_METHOD_NAME);
        if (service == null || name == null) {
            return;
        }
        InvocationContext ctx = contextMapper.fromAttachments(frame.getAttachments());
        ctx.setTraceId(TraceIds.orNewTraceId(ctx.getTraceId()));
        ctx.setSpanId(TraceIds.orNewSpanId(ctx.getSpanId()));
        InvocationContext.current(ctx);
        try {
            traceRejectionSpan(service, name, frame.getFrameType() == FrameType.STREAM_OPEN, code, message);
        } finally {
            InvocationContext.clear();
        }
    }

    /** 回写拒绝响应前，用一个以拒绝原因收尾的短 Span 记录本次准入失败。 */
    private void traceRejectionSpan(String service, String method, boolean stream,
                                    RpcErrorCode code, String message) {
        RpcException rejection = new RpcException(code, message);
        if (stream) {
            endStreamProviderSpan(startStreamProviderSpan(service, method), null, rejection);
        } else {
            endProviderSpan(startProviderSpan(service, method), rejection);
        }
    }

    private void sendError(Frame frame, MethodLoad route, RpcErrorCode code, String message) {
        if (frame.getFrameType() == FrameType.STREAM_OPEN) {
            write(StreamSender.resetFrame(frame, code, message));
            return;
        }
        Serializer serializer = serializerFactory.get(frame.getSerializeType());
        if (message != null && message.length() > ProtocolConstants.MAX_BODY_LENGTH) {
            message = "error message exceeds RACE body limit";
        }
        recordServerOutcome(route, code.name());
        byte[] body = serializer.serialize(RpcResponse.error(code.name(), message));
        if (body.length > ProtocolConstants.MAX_BODY_LENGTH) {
            body = serializer.serialize(RpcResponse.error(code.name(), "error message exceeds RACE body limit"));
        }
        write(frame.response(FrameType.RESPONSE).setBody(body));
    }

    private static Map<String, String> tags(String... kv) {
        Map<String, String> m = new LinkedHashMap<String, String>();
        for (int i = 0; i + 1 < kv.length; i += 2) {
            m.put(kv[i], kv[i + 1]);
        }
        return m;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void handleStreamOpen(Frame frame) {
        requestsReceived.incrementAndGet();
        int streamId = frame.getStreamId();
        TraceSpan span = null;
        StreamSender sender = null;
        Throwable handlerFailure = null;
        try {
            InvocationContext ctx = contextMapper.fromAttachments(frame.getAttachments());
            ctx.setTraceId(TraceIds.orNewTraceId(ctx.getTraceId()));
            ctx.setSpanId(TraceIds.orNewSpanId(ctx.getSpanId()));
            InvocationContext.current(ctx);
            SerializeType st = frame.getSerializeType();
            com.meepio.middleware.rpc.serialize.Serializer serializer = serializerFactory.get(st);
            RpcRequest req = serializer.deserialize(frame.getBody(), RpcRequest.class);
            String serviceKey = req.getServiceKey();
            String methodName = req.getMethodName();

            if (authenticator != null) {
                try {
                    authorize(frame, serviceKey, methodName);
                } catch (RpcException rejected) {
                    traceRejectionSpan(serviceKey, methodName, true, rejected.getCode(), rejected.getMessage());
                    sendError(frame, null, rejected.getCode(), rejected.getMessage());
                    return;
                }
                InvocationContext.current(contextMapper.fromAttachments(frame.getAttachments()));
            }
            if (!acceptsProtocol(serviceKey, frame)) {
                String message = "service is not exposed on " + frame.getInboundProtocol();
                traceRejectionSpan(serviceKey, methodName, true, RpcErrorCode.BAD_REQUEST, message);
                sendError(frame, null, RpcErrorCode.BAD_REQUEST, message);
                return;
            }
            StreamService service = streamServiceMap.get(serviceKey);
            if (service == null) {
                String message = "no stream service " + serviceKey;
                traceRejectionSpan(serviceKey, methodName, true, RpcErrorCode.BAD_REQUEST, message);
                sender = new StreamSender(frame, this::write, serializer,
                        streamWriteTimeoutMillis, maxStreamPendingBytes);
                sender.error(new RpcException(RpcErrorCode.BAD_REQUEST, message));
                return;
            }
            span = startStreamProviderSpan(serviceKey, methodName);
            sender = new StreamSender(frame, this::write, serializer,
                    streamWriteTimeoutMillis, maxStreamPendingBytes);
            Object arg = (req.getArguments() != null && req.getArguments().length > 0)
                    ? req.getArguments()[0] : null;
            Object connection = frame.getInboundConnection();
            BidiStreamKey key = connection == null ? null : new BidiStreamKey(connection, streamId);
            if (key != null) {
                serverStreams.put(key, sender);
            }
            try {
                service.handle(arg, sender);
                if (!sender.isClosed()) {
                    sender.close();
                }
            } catch (Exception e) {
                handlerFailure = e;
                sender.error(e);
            } finally {
                if (key != null) {
                    serverStreams.remove(key, sender);
                }
            }
        } catch (Throwable t) {
            handlerFailure = t;
            log.error("handle stream open failed, streamId={}", streamId, t);
        } finally {
            endStreamProviderSpan(span, sender, streamSpanFailure(handlerFailure, sender));
            InvocationContext.clear();
        }
    }

    private void write(Frame resp) {
        write(resp, null);
    }

    /**
     * 写一帧。onDone 非空时报告写结果（成功为 null），流式发送据此感知异步写失败；
     * 传输提供 {@link com.meepio.middleware.rpc.protocol.ReplyChannel} 时优先走它。
     */
    private void write(Frame resp, Consumer<Throwable> onDone) {
        responsesSent.incrementAndGet();
        com.meepio.middleware.rpc.protocol.ReplyChannel channel = resp.getReplyChannel();
        if (channel != null) {
            try {
                channel.write(resp, cause -> {
                    if (cause != null) {
                        responsesSendFailed.incrementAndGet();
                    }
                    if (onDone != null) {
                        onDone.accept(cause);
                    } else if (cause != null) {
                        log.warn("sendBack failed for reqId={}", resp.getRequestId(), cause);
                    }
                });
            } catch (RuntimeException failed) {
                responsesSendFailed.incrementAndGet();
                if (onDone != null) {
                    onDone.accept(failed);
                } else {
                    log.warn("sendBack failed for reqId={}", resp.getRequestId(), failed);
                }
            }
            return;
        }
        // 服务端回写通过 transportServer 的回送通道（由实现层注入）
        Consumer<Frame> writer = sendBackHook != null ? sendBackHook : resp.getReplyWriter();
        if (writer != null) {
            try {
                writer.accept(resp);
                if (onDone != null) {
                    onDone.accept(null);
                }
            } catch (Exception e) {
                responsesSendFailed.incrementAndGet();
                if (onDone != null) {
                    onDone.accept(e);
                } else {
                    log.warn("sendBack failed for reqId={}", resp.getRequestId(), e);
                }
            }
        } else if (onDone != null) {
            onDone.accept(new IllegalStateException("missing request reply channel"));
        }
    }

    // 诊断计数
    private final java.util.concurrent.atomic.AtomicInteger requestsReceived = new java.util.concurrent.atomic.AtomicInteger();
    private final java.util.concurrent.atomic.AtomicInteger responsesSent = new java.util.concurrent.atomic.AtomicInteger();
    private final java.util.concurrent.atomic.AtomicInteger responsesSendFailed = new java.util.concurrent.atomic.AtomicInteger();
    /** 在途请求计数：优雅下线时等待其归零 */
    private final java.util.concurrent.atomic.AtomicInteger inFlight = new java.util.concurrent.atomic.AtomicInteger();
    /** 是否已进入优雅下线（摘流）状态：摘流后拒绝新请求 */
    private volatile boolean draining = false;
    /** 是否成功启动过监听器：用于区分纯 Consumer 应用与已下线的 Provider */
    private volatile boolean started = false;
    /** 背压：inflight 并发上限（批次 6⑨，对齐 Go/Python 默认 1024）。<=0 表示不限。
     *  溢出时新请求回写 "LIMIT: server busy"。 */
    public static final int DEFAULT_MAX_INFLIGHT = 1024;
    private volatile int maxInflight = DEFAULT_MAX_INFLIGHT;
    /** server 侧 handler 超时（毫秒，批次 6⑨，对齐 Go/Python 默认 10s）。
     *  超时回写 "TIMEOUT: handler timeout after Xms"，handler 线程仍跑完（无法强杀），
     *  inflight 在 handler 真正结束时释放（孤儿线程对背压可见）。<=0 不限。 */
    public static final long DEFAULT_HANDLER_TIMEOUT_MS = 10_000L;
    private volatile long handlerTimeoutMs = DEFAULT_HANDLER_TIMEOUT_MS;

    public int getRequestsReceived() { return requestsReceived.get(); }
    public int getResponsesSent() { return responsesSent.get(); }
    public int getResponsesSendFailed() { return responsesSendFailed.get(); }
    public int getInFlight() { return inFlight.get(); }
    public boolean isDraining() { return draining; }
    public int getMaxInflight() { return maxInflight; }

    /** 是否成功启动过监听器。未启动的纯 Consumer 应用健康检查应视为正常。 */
    public boolean hasStarted() { return started; }

    /**
     * Provider 就绪快照，供 K8s readiness 探针与运维接口读取。
     * 判断依据是监听器是否存活、是否已摘流，以及在途请求数。
     */
    public Readiness readiness() {
        boolean listening = transportServer.isActive();
        return new Readiness(listening && !draining, listening, draining,
                listening ? transportServer.boundPort() : -1, inFlight.get());
    }

    private void publishReadinessGauge() {
        metrics.setGauge("rpc_server_ready", readiness().isReady() ? 1 : 0, null);
    }

    /** Stop accepting traffic and let already queued business tasks finish. */
    public void shutdownGracefully() {
        markDraining();
        try { transportServer.shutdownGracefully(); }
        finally {
            failAllBidiSessions("provider shutting down");
            bidiExecutor.shutdown();
            businessExecutor.shutdown();
        }
    }

    /** 设置 Provider 端 inflight 并发上限（<=0 不限）。溢出回 LIMIT: server busy。须在 start 前调用。 */
    public void setMaxInflight(int n) { this.maxInflight = n; }

    /** 启动前设置单实例方法的并发上限。unary 与流式 STREAM_OPEN 共用配额，同名重载共享。 */
    public void setMethodMaxInflight(String serviceKey, String methodName, int max) {
        if (serviceKey == null || serviceKey.trim().isEmpty() || methodName == null
                || methodName.trim().isEmpty() || methodName.contains("#") || max <= 0) {
            throw new IllegalArgumentException("method limit requires a service key, method name and positive max-inflight");
        }
        methodLimits.put(serviceKey + "#" + methodName, max);
    }

    /** 设置服务级并发上限。unary 与流式 STREAM_OPEN 共用配额。 */
    public void setServiceMaxInflight(String service, int max) {
        if (service == null || service.trim().isEmpty() || max <= 0) {
            throw new IllegalArgumentException("service limit requires a service key and positive max-inflight");
        }
        serviceLimits.put(service, max);
    }

    /** Null method sets the service default. Zero explicitly disables that handler timeout. */
    public void setHandlerTimeout(String service, String method, long millis) {
        if (service == null || service.trim().isEmpty() || millis < 0 ||
                (method != null && (method.trim().isEmpty() || method.contains("#")))) {
            throw new IllegalArgumentException("invalid handler timeout rule");
        }
        if (method == null) serviceTimeouts.put(service, millis);
        else methodTimeouts.put(service + "#" + method, millis);
    }

    /** 设置 server 侧 handler 超时（毫秒，<=0 不限）。须在 start 前调用。 */
    public void setHandlerTimeout(long ms) { this.handlerTimeoutMs = ms; }

    /** 流式发送等待出站缓冲可写的默认上限（10s）。 */
    public static final long DEFAULT_STREAM_WRITE_TIMEOUT_MILLIS = StreamSender.DEFAULT_WRITE_TIMEOUT_MILLIS;
    /** 单条流排队等待写出的正文字节默认上限（32 MiB）。 */
    public static final long DEFAULT_MAX_STREAM_PENDING_BYTES = StreamSender.DEFAULT_MAX_PENDING_BYTES;
    private volatile long streamWriteTimeoutMillis = DEFAULT_STREAM_WRITE_TIMEOUT_MILLIS;
    private volatile long maxStreamPendingBytes = DEFAULT_MAX_STREAM_PENDING_BYTES;

    /**
     * 设置流式发送等待出站缓冲可写的最长时间（毫秒）。0 表示不等待，缓冲已满时直接回 LIMIT。
     * 对之后创建的流生效。
     */
    public void setStreamWriteTimeoutMillis(long millis) {
        if (millis < 0) {
            throw new IllegalArgumentException("stream write timeout must not be negative");
        }
        this.streamWriteTimeoutMillis = millis;
    }

    /** 设置单条流已提交但尚未写完的正文字节上限（<=0 关闭该保护）。对之后创建的流生效。 */
    public void setMaxStreamPendingBytes(long bytes) {
        this.maxStreamPendingBytes = bytes;
    }

    public long getStreamWriteTimeoutMillis() { return streamWriteTimeoutMillis; }
    public long getMaxStreamPendingBytes() { return maxStreamPendingBytes; }

    /** 设置同时运行的 bidi handler 线程上限。须在 start 前调用。 */
    public synchronized void setMaxBidiStreams(int max) {
        if (max <= 0 || transportServer.isActive()) {
            throw new IllegalArgumentException("max bidi streams must be positive and configured before start");
        }
        maxBidiStreams = max;
        bidiExecutor.setMaximumPoolSize(max);
    }

    /** 设置 Provider 每条新 bidi 流缓存的未读消息数（默认 64），必须为正数。 */
    public void setBidiRecvQueue(int size) {
        if (size <= 0) {
            throw new IllegalArgumentException("bidi receive queue size must be positive");
        }
        bidiRecvQueueSize = size;
    }

    public int getBidiRecvQueue() {
        return bidiRecvQueueSize;
    }

    /** 设置 Provider 每条新 bidi 流未读消息的缓存字节上限（默认 32 MiB），必须为正数。 */
    public void setBidiRecvBufferBytes(long bytes) {
        if (bytes <= 0) {
            throw new IllegalArgumentException("bidi receive buffer bytes must be positive");
        }
        bidiRecvBufferBytes = bytes;
    }

    public long getBidiRecvBufferBytes() {
        return bidiRecvBufferBytes;
    }

    /** 标记进入摘流状态，在入队前拒绝新请求 */
    public synchronized void markDraining() {
        this.draining = true;
        publishReadinessGauge();
    }

    private volatile Consumer<Frame> sendBackHook;

    /** 由 TransportServer 实现注入回送通道 */
    public void setSendBackHook(Consumer<Frame> hook) {
        this.sendBackHook = hook;
    }

    private ServiceInvoker lookup(RpcRequest request) {
        Map<String, ServiceInvoker> methods = serviceMap.get(request.getServiceKey());
        if (methods == null) {
            return null;
        }
        String methodName = request.getMethodName();
        if (methodName == null) {
            return null;
        }
        String[] parameterTypes = request.getParameterTypeNames();
        // 1) 精确匹配：methodName(Class.getName(),...)，见 ReferInvocationHandler#toTypeNames
        if (parameterTypes != null) {
            ServiceInvoker exact = methods.get(methodName + "(" + joinNames(parameterTypes) + ")");
            if (exact != null) {
                return exact;
            }
        }
        // 2) 回退：仅当方法名唯一时允许（兼容未携带参数类型的跨语言客户端）；多候选不猜测
        ServiceInvoker candidate = null;
        int candidates = 0;
        for (Map.Entry<String, ServiceInvoker> e : methods.entrySet()) {
            if (e.getKey().startsWith(methodName + "(")) {
                candidates++;
                candidate = e.getValue();
            }
        }
        if (candidates == 1) {
            return candidate;
        }
        if (candidates > 1) {
            throw new RpcException(RpcErrorCode.BAD_REQUEST,
                    "ambiguous method '" + methodName + "' on " + request.getServiceKey()
                            + " for parameter types " + (parameterTypes == null ? "[]" : java.util.Arrays.toString(parameterTypes)));
        }
        return null;
    }

    private static String joinNames(String[] names) {
        if (names == null || names.length == 0) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < names.length; i++) {
            if (i > 0) sb.append(',');
            sb.append(names[i] == null ? "" : names[i]);
        }
        return sb.toString();
    }

    private static String joinTypes(Class<?>[] types) {
        if (types == null || types.length == 0) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < types.length; i++) {
            if (i > 0) sb.append(",");
            sb.append(types[i].getName());
        }
        return sb.toString();
    }

    private static final class BidiStreamKey {
        final Object connection;
        final int streamId;

        BidiStreamKey(Object connection, int streamId) {
            this.connection = connection;
            this.streamId = streamId;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(connection) * 31 + streamId;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof BidiStreamKey)) {
                return false;
            }
            BidiStreamKey key = (BidiStreamKey) other;
            return streamId == key.streamId && connection == key.connection;
        }
    }

    @SuppressWarnings("rawtypes")
    private static final class BidiSession {
        final BidiStreamKey key;
        final Object connection;
        final MethodLoad method;
        final com.meepio.middleware.rpc.serialize.Serializer serializer;
        final BidiStreamReceiver receiver;
        final StreamSender sender;
        final AtomicBoolean finished = new AtomicBoolean();
        final AtomicBoolean released = new AtomicBoolean();
        /** 会话被 RST/断连/取消终止的原因，handler 正常返回时用它在 Span 上收尾。 */
        volatile RpcException terminalError;

        BidiSession(BidiStreamKey key, Object connection, MethodLoad method,
                    com.meepio.middleware.rpc.serialize.Serializer serializer,
                    BidiStreamReceiver receiver, StreamSender sender) {
            this.key = key;
            this.connection = connection;
            this.method = method;
            this.serializer = serializer;
            this.receiver = receiver;
            this.sender = sender;
        }
    }

    private static class ServiceInvoker {
        final Object target;
        final Method method;

        ServiceInvoker(Object target, Method method) {
            this.target = target;
            this.method = method;
        }

        Object invoke(Object[] args) throws Exception {
            try {
                return method.invoke(target, args);
            } catch (java.lang.reflect.InvocationTargetException ite) {
                Throwable cause = ite.getCause();
                if (cause instanceof Exception) {
                    throw (Exception) cause;
                }
                throw ite;
            }
        }
    }
}
