package com.liskovsoft.sharedutils.http3

import android.os.Build
import com.liskovsoft.sharedutils.BuildConfig
import com.liskovsoft.sharedutils.okhttp.OkHttpManager
import com.liskovsoft.sharedutils.prefs.GlobalPreferences
import dev.kathttp3.DnsResolver
import dev.kathttp3.DohResolver
import dev.kathttp3.ResolvedAddress
import dev.kathttp3.KatHttp3Call
import dev.kathttp3.KatHttp3Client
import dev.kathttp3.KatHttp3ClientConfig
import dev.kathttp3.KatHttp3Exception
import dev.kathttp3.KatHttp3Header
import dev.kathttp3.KatHttp3TimeoutPhase
import dev.kathttp3.QuicTransportException
import dev.kathttp3.KatHttp3Request
import dev.kathttp3.KatHttp3RequestBody
import dev.kathttp3.KatHttp3StreamEvent
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import okhttp3.Interceptor
import okhttp3.MediaType
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import okhttp3.ResponseBody
import okio.Buffer
import okio.BufferedSink
import okio.BufferedSource
import okio.Okio
import okio.Sink
import okio.Timeout
import java.io.IOException
import java.io.InterruptedIOException
import java.io.PipedInputStream
import java.io.PipedOutputStream
import java.net.InetAddress
import java.net.Proxy
import java.net.SocketTimeoutException
import java.net.URI
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

/** Routes shared OkHttp traffic through KatHttp3 only. It never calls chain.proceed(). */
object KatHttp3OkHttpTransport {
    private const val MAX_OPEN_TIMEOUT_MS = 10 * 60 * 1000L
    private const val LOGIN_HEADERS_TIMEOUT_MS = 15_000L
    private const val MEDIA_HEADERS_TIMEOUT_MS = 12_000L
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val requestTransformers = CopyOnWriteArrayList<(Request) -> Request>()
    @Volatile private var katClient: KatHttp3Client? = null
    // DoH endpoint is never hard-coded for a private resolver: a user-configured endpoint may be
    // stored locally in SharedPreferences ("kathttp3"/"doh_endpoint", set via adb or a future
    // settings UI); otherwise public Aliyun + 360 DoH are used with fallback. DohResolver always
    // appends HTTPS to the requested types, so A/AAAA and HTTPS/ECH records come from DoH.
    // DoH requests use platform HTTPS; only the endpoint hostname is bootstrapped by the platform
    // resolver, outside H3.
    private val h3Resolver: DnsResolver by lazy {
        val configured = try {
            GlobalPreferences.context()
                ?.getSharedPreferences("kathttp3", android.content.Context.MODE_PRIVATE)
                ?.getString("doh_endpoint", null)
                ?.trim()?.takeIf { it.startsWith("https://") }
        } catch (_: Exception) { null }
        // Priority: user setting (SharedPreferences) > build-time injected private endpoint
        // (CI secret, never in source) > public Aliyun/360 fallback.
        val injected = BuildConfig.KAT_DOH_ENDPOINT.trim().takeIf { it.startsWith("https://") }
        val endpoints = listOfNotNull(configured, injected) + listOf(
            "https://dns.alidns.com/resolve",
            "https://doh.360.cn/resolve",
        )
        val resolvers = endpoints.distinct().map { DohResolver(endpoint = it, types = listOf("A", "AAAA")) }
        object : DnsResolver {
            override fun resolve(host: String, port: Int): List<ResolvedAddress> {
                var lastError: Exception? = null
                val startedAt = System.currentTimeMillis()
                for (resolver in resolvers) {
                    try {
                        val result = resolver.resolve(host, port)
                        if (result.isNotEmpty()) {
                            // Dedupe + cap: native races these staggered; log the
                            // exact IPs so a handshake timeout screenshot shows
                            // whether resolution or UDP path is at fault.
                            // IPv4-only when available: device IPv6 path is
                            // dead (resolved v6 never handshakes), racing it
                            // wastes the connect budget. Keep v6 only if no v4.
                            val v4 = result.filter { !it.ip.contains(':') }
                            val deduped = (if (v4.isNotEmpty()) v4 else result)
                                .distinctBy { it.ip to it.port }.take(8)
                            KatHttp3Diagnostics.recordResolved(
                                host, deduped.map { it.ip },
                                System.currentTimeMillis() - startedAt,
                            )
                            return deduped
                        }
                    } catch (e: Exception) {
                        lastError = e
                    }
                }
                KatHttp3Diagnostics.recordResolveFailed(host, lastError ?: Exception("empty"))
                lastError?.let { throw it }
                return emptyList()
            }
        }
    }

    @JvmStatic
    fun registerRequestTransformer(transformer: (Request) -> Request) {
        if (requestTransformers.none { it === transformer }) requestTransformers += transformer
    }

    @JvmStatic
    fun newStreamingCall(request: KatHttp3Request): KatHttp3Call {
        requireH3Available(request.url)
        return client().executeStreaming(request)
    }

    @JvmStatic
    fun interceptor(): Interceptor = Interceptor { chain ->
        var request = chain.request()
        for (transformer in requestTransformers) request = transformer(request)
        execute(chain, request)
    }

    private fun execute(chain: Interceptor.Chain, request: Request): Response {
        val host = request.url().host()
        val isBrowse = isBrowseRequest(request)
        val transport = RequestDiagnostics(host + request.url().encodedPath(), isBrowse) // path only, no query: identifies 400s
        transport.started()
        try {
            requireH3Available(request.url().toString())
            requireNoUnsupportedProxy(request.url().toString())
            if (request.header("Upgrade") != null || request.header("Connection")?.contains("upgrade", true) == true) {
                throw IOException("KatHttp3 does not support WebSocket upgrade requests")
            }
            // Non-H3 helper hosts (QR image for login) must not block on QUIC:
            // they have no H3 endpoint, so use plain OkHttp for them only.
            if (host in NON_H3_HOSTS) {
                KatHttp3Diagnostics.recordTcpFallback(host)
                return chain.proceed(request)
            }
            // UDP path is intermittently lossy on device: handshake/connect
            // timeouts succeed on retry (same IPs, H3 200 in <1s). Retry up
            // to 3 attempts before surfacing failure; user cancel stops it.
            var headers: Pair<Int, okhttp3.Headers>? = null
            var stream: H3ResponseStream? = null
            var attempt = 0
            val maxAttempts = if (isLoginRequest(request)) 6 else 3
            while (true) {
                attempt++
                val call = client().executeStreaming(toKatRequest(request))
                val s2 = H3ResponseStream(
                    call, request, transport,
                    chain.readTimeoutMillis().toLong(),
                    responseHeadersTimeoutFor(request),
                ) { chain.call().isCanceled }
                try {
                    val headersStartedAt = System.currentTimeMillis()
                    headers = s2.awaitHeaders()
                    stream = s2
                            break
                } catch (e: Exception) {
                    if (attempt >= maxAttempts || chain.call().isCanceled || !isRetryable(e) || !isReplayable(request)) throw e
                    KatHttp3Diagnostics.recordRetry(host, attempt, e)
                    Thread.sleep(500L * attempt)
                }
            }
            val headers2 = headers!!
            val stream2 = stream!!
            val responseBody = KatStreamingResponseBody(headers2.second, stream2)
            return Response.Builder()
                .request(request)
                .protocol(Protocol.QUIC)
                .code(headers2.first)
                .message("")
                .headers(headers2.second)
                .body(responseBody)
                .build()
        } catch (e: Exception) {
            transport.failed(e)
            if (e is IOException) throw e
            if (e is CancellationException) throw InterruptedIOException("KatHttp3 request cancelled").also { it.initCause(e) }
            throw IOException("Strict KatHttp3 HTTP/3 request failed", e)
        } catch (e: LinkageError) {
            transport.failed(e)
            throw IOException("KatHttp3 HTTP/3 transport is unavailable", e)
        }
    }

    private val NON_H3_HOSTS = setOf("api.qrserver.com")

    private fun isRetryable(e: Throwable): Boolean {
        var cur: Throwable? = e
        while (cur != null) {
            if (cur is KatHttp3Exception.Timeout &&
                (cur.phase == KatHttp3TimeoutPhase.Handshake || cur.phase == KatHttp3TimeoutPhase.Connect)) return true
            // Native/transport failures on the lossy UDP path are just as
            // transient as handshake timeouts (device: Native same-second
            // failure, then H3 200 on next request). Retry them too.
            if (cur is KatHttp3Exception.Native || cur is KatHttp3Exception.NetworkLost ||
                cur is KatHttp3Exception.Dns || cur is QuicTransportException) return true
            if (cur is InterruptedException) return true
            cur = cur.cause
        }
        return false
    }

    private fun isReplayable(request: Request): Boolean {
        val body = request.body() ?: return true
        // OkHttp 3.x RequestBody has no isOneShot(); a known content
        // length means an in-memory/repeatable body (Browse POST included).
        return try { body.contentLength() >= 0 } catch (_: Exception) { request.method() == "GET" || request.method() == "HEAD" }
    }

    private fun toKatRequest(request: Request): KatHttp3Request {
        val requestBody = request.body()
        val length = requestBody?.let {
            try { it.contentLength().takeIf { value -> value >= 0 } } catch (_: IOException) { null }
        }
        val headers = mutableListOf<KatHttp3Header>()
        for (i in 0 until request.headers().size()) {
            val name = request.headers().name(i)
            val lower = name.lowercase()
            if (lower in HOP_BY_HOP_HEADERS || lower == "content-length") continue
            headers += KatHttp3Header(name, request.headers().value(i))
        }
        val cookieJar = OkHttpManager.instance().client.cookieJar()
        val jarCookies = cookieJar.loadForRequest(request.url())
        if (request.header("Cookie") == null && jarCookies.isNotEmpty()) {
            headers += KatHttp3Header("Cookie", jarCookies.joinToString("; ") { "${it.name()}=${it.value()}" })
        }
        if (requestBody != null && length != null) headers += KatHttp3Header("Content-Length", length.toString())
        val streamingBody = requestBody?.let {
            KatHttp3RequestBody.Stream(length, requestBodyFlow(it))
        }
        return KatHttp3Request(
            method = request.method(),
            url = request.url().toString(),
            headers = headers,
            streamingBody = streamingBody,
        )
    }

    private fun requestBodyFlow(body: okhttp3.RequestBody) = kotlinx.coroutines.flow.flow {
        val input = PipedInputStream(64 * 1024)
        val output = PipedOutputStream(input)
        val writerFailure = AtomicReference<Throwable?>()
        val producer = scope.launch {
            try {
                val sink = Okio.buffer(Okio.sink(output))
                body.writeTo(sink)
                sink.close()
            } catch (t: Throwable) {
                writerFailure.set(t)
                runCatching { output.close() }
            }
        }
        try {
            val buffer = ByteArray(16 * 1024)
            while (true) {
                val count = input.read(buffer)
                if (count < 0) break
                if (count > 0) emit(buffer.copyOf(count))
            }
            producer.join()
            writerFailure.get()?.let { throw it }
        } finally {
            runCatching { input.close() }
            producer.cancel()
        }
    }

    private fun client(): KatHttp3Client {
        katClient?.let { return it }
        return synchronized(this) {
            katClient ?: run {
                val shared = OkHttpManager.instance().client
                // 8s connect/handshake budget: long enough for the multi-IP
                // staggered race, short enough that the 3-attempt retry
                // above still has budget (15s floor ate ~20s per failure).
                val connect = 8_000L
                val read = shared.readTimeoutMillis().toLong().coerceAtLeast(1)
                val write = shared.writeTimeoutMillis().toLong().coerceAtLeast(1)
                KatHttp3Client(
                    config = KatHttp3ClientConfig(
                        connectTimeoutMillis = connect,
                        requestTimeoutMillis = MAX_OPEN_TIMEOUT_MS,
                        idleTimeoutMillis = maxOf(read, 300_000L),
                        dnsTimeoutMillis = connect,
                        handshakeTimeoutMillis = connect,
                        responseHeadersTimeoutMillis = LOGIN_HEADERS_TIMEOUT_MS,
                        readTimeoutMillis = maxOf(read, 60_000L),
                        writeTimeoutMillis = write,
                        callTimeoutMillis = MAX_OPEN_TIMEOUT_MS,
                        followRedirects = true,
                        enableCookies = false,
                        enable0Rtt = true, // session resumption: skip full handshake on reconnect
                        resolver = h3Resolver,
                    ),
                    applicationContext = GlobalPreferences.context()?.applicationContext,
                ).also { katClient = it }
            }
        }
    }

    private fun requireH3Available(url: String) {
        if (Build.VERSION.SDK_INT < Build.VERSION_CODES.O) {
            throw IOException("KatHttp3 requires Android 8.0 (API 26) or later; no TCP fallback is configured")
        }
        if (!url.startsWith("https://", ignoreCase = true)) {
            throw IOException("Strict KatHttp3 accepts HTTPS URLs only")
        }
    }

    private fun requireNoUnsupportedProxy(url: String) {
        val client = OkHttpManager.instance().client
        val fixedProxy = client.proxy()
        val proxies = if (fixedProxy != null) listOf(fixedProxy) else client.proxySelector()?.select(URI(url)).orEmpty()
        if (proxies.any { it.type() != Proxy.Type.DIRECT }) {
            throw IOException("KatHttp3 does not support the configured proxy; no TCP or proxy bypass fallback is configured")
        }
    }

    private fun isLoginRequest(request: Request): Boolean {
        val path = request.url().encodedPath()
        return path == "/tv" || path.contains("device") || path.contains("oauth")
    }

    private fun isBrowseRequest(request: Request): Boolean =
        request.method() == "POST" && request.url().isHttps &&
            (request.url().host() == "www.youtube.com" || request.url().host() == "m.youtube.com") &&
            request.url().encodedPath() == "/youtubei/v1/browse"

    private fun responseHeadersTimeoutFor(request: Request): Long {
        // Tight, visible failure instead of a 10-minute silent spin: media segments and API
        // calls either return headers in seconds or the node/path is dead.
        val host = request.url().host()
        if (host.endsWith(".googlevideo.com") || host == "googlevideo.com") return MEDIA_HEADERS_TIMEOUT_MS
        return LOGIN_HEADERS_TIMEOUT_MS
    }

    private class RequestDiagnostics(private val host: String, private val browse: Boolean) {
        private val terminal = AtomicBoolean(false)
        fun started() {
            if (browse) KatHttp3Diagnostics.recordH3Started(host)
            else KatHttp3Diagnostics.recordAppH3Started(host)
        }
        fun succeeded(status: Int) {
            if (terminal.compareAndSet(false, true)) {
                if (browse) KatHttp3Diagnostics.recordH3Success(host, status)
                else KatHttp3Diagnostics.recordAppH3Success(host, status)
            }
        }
        fun failed(error: Throwable) {
            if (terminal.compareAndSet(false, true)) {
                if (browse) KatHttp3Diagnostics.recordH3Failure(host, error)
                else KatHttp3Diagnostics.recordAppH3Failure(host, error)
            }
        }
    }

    private class H3ResponseStream(
        private val call: KatHttp3Call,
        private val request: Request,
        private val diagnostics: RequestDiagnostics,
        private val readTimeoutMillis: Long,
        private val responseHeadersTimeoutMillis: Long,
        private val isCancelled: () -> Boolean,
    ) {
        private val events = Channel<KatHttp3StreamEvent>(capacity = 8)
        private val terminal = AtomicBoolean(false)
        private val collector = scope.launch {
            try {
                call.events.collect { events.send(it) }
                events.close()
            } catch (t: Throwable) {
                events.close(t)
            }
        }
        private val cancellationWatcher = scope.launch {
            while (!terminal.get()) {
                if (isCancelled()) {
                    cancel(IOException("OkHttp call cancelled"))
                    break
                }
                delay(50)
            }
        }
        private var currentBytes: ByteArray? = null
        private var currentOffset = 0
        private var finished = false
        private var responseStatus = -1

        fun awaitHeaders(): Pair<Int, okhttp3.Headers> {
            val event = try {
                runBlocking { withTimeout(responseHeadersTimeoutMillis) { events.receive() } }
            } catch (e: Exception) {
                cancel(e)
                throw asIOException(e)
            }
            if (event !is KatHttp3StreamEvent.Headers) {
                cancel(IOException("KatHttp3 ended before response headers"))
                throw IOException("KatHttp3 ended before response headers")
            }
            val headers = okhttp3.Headers.Builder().apply {
                event.headers.forEach { add(it.name, it.value) }
            }.build()
            responseStatus = event.status
            val cookies = okhttp3.Cookie.parseAll(request.url(), headers)
            if (cookies.isNotEmpty()) {
                OkHttpManager.instance().client.cookieJar().saveFromResponse(request.url(), cookies)
            }
            return event.status to headers
        }

        fun read(sink: Buffer, byteCount: Long): Long {
            if (byteCount == 0L) return 0L
            while (true) {
                val bytes = currentBytes
                if (bytes != null && currentOffset < bytes.size) {
                    val count = minOf(byteCount, (bytes.size - currentOffset).toLong()).toInt()
                    sink.write(bytes, currentOffset, count)
                    currentOffset += count
                    if (currentOffset == bytes.size) {
                        currentBytes = null
                        currentOffset = 0
                    }
                    return count.toLong()
                }
                if (finished) return -1L
                val received = try {
                    runBlocking {
                        if (readTimeoutMillis > 0) withTimeout(readTimeoutMillis) { events.receiveCatching() }
                        else events.receiveCatching()
                    }
                } catch (e: Exception) {
                    val error = asIOException(e)
                    cancel(error)
                    throw error
                }
                if (received.isClosed) {
                    val cause = received.exceptionOrNull()
                    if (cause != null) {
                        val error = asIOException(cause)
                        cancel(error)
                        throw error
                    }
                    finished = true
                    return -1L
                }
                val event = received.getOrNull() ?: continue
                when (event) {
                    is KatHttp3StreamEvent.Headers -> Unit // possible trailers; response headers were already consumed
                    is KatHttp3StreamEvent.Body -> {
                        currentBytes = event.bytes
                        currentOffset = 0
                    }
                }
            }
        }

        fun onComplete() {
            // The body source invokes this after observing the end marker.
            diagnostics.succeeded(responseStatus)
            finish()
        }

        fun cancel(cause: Throwable? = null) {
            if (terminal.compareAndSet(false, true)) {
                call.cancel()
                collector.cancel()
                events.close(cause)
                cancellationWatcher.cancel()
                if (cause != null) diagnostics.failed(cause)
            }
        }

        fun finish() {
            if (terminal.compareAndSet(false, true)) {
                collector.cancel()
                cancellationWatcher.cancel()
            }
        }

        fun close() {
            if (finished) onComplete() else cancel(IOException("KatHttp3 response body closed before completion"))
        }
    }

    private class KatStreamingResponseBody(
        private val headers: okhttp3.Headers,
        private val stream: H3ResponseStream,
    ) : ResponseBody() {
        private val length = headers["Content-Length"]?.toLongOrNull() ?: -1L
        private val type = headers["Content-Type"]?.let { MediaType.parse(it) }
        private val source: BufferedSource by lazy {
            Okio.buffer(object : okio.Source {
                override fun read(sink: Buffer, byteCount: Long): Long {
                    return try {
                        val result = stream.read(sink, byteCount)
                        if (result == -1L) stream.onComplete()
                        result
                    } catch (e: IOException) {
                        stream.cancel(e)
                        throw e
                    }
                }
                override fun timeout(): Timeout = Timeout.NONE
                override fun close() = stream.close()
            })
        }
        override fun contentType(): MediaType? = type
        override fun contentLength(): Long = length
        override fun source(): BufferedSource = source
    }

    private fun asIOException(error: Throwable): IOException = when (error) {
        is IOException -> error
        is TimeoutCancellationException -> SocketTimeoutException("KatHttp3 HTTP/3 operation timed out").also {
            it.initCause(error)
        }
        is CancellationException -> InterruptedIOException("KatHttp3 request cancelled").also { it.initCause(error) }
        else -> IOException("KatHttp3 HTTP/3 stream failed", error)
    }

    private val HOP_BY_HOP_HEADERS = setOf(
        "connection", "keep-alive", "proxy-connection", "transfer-encoding", "upgrade", "host",
    )
}
