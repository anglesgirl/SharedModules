package com.liskovsoft.sharedutils.http3;

import dev.kathttp3.KatHttp3Exception;
import dev.kathttp3.KatHttp3TimeoutPhase;
import java.text.SimpleDateFormat;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/** Stores Browse load stages and H3 transport outcomes only; it never records headers, query strings, or bodies. */
public final class KatHttp3Diagnostics {
    private static final int MAX_EVENTS = 40;
    private static final ArrayDeque<String> EVENTS = new ArrayDeque<>();
    private static final String PROCESS_SESSION_ID = UUID.randomUUID().toString().substring(0, 8);
    private static long browseCallFactoryEntryCount;
    private static final Map<String, List<String>> LAST_RESOLVED = new LinkedHashMap<>();

    private KatHttp3Diagnostics() { }

    /** Stable for this app process; changes when the process-local event buffer is reset. */
    public static String processSessionId() {
        return PROCESS_SESSION_ID;
    }

    public static synchronized long browseCallFactoryEntryCount() {
        return browseCallFactoryEntryCount;
    }

    public static synchronized void recordBrowsePresenterSectionFocused(int sectionId) {
        add("BrowsePresenter: section focus callback (sectionId=" + sectionId + ")");
    }

    public static synchronized void recordBrowsePresenterRowsLoadRequested(int sectionId, boolean authOnly) {
        add("BrowsePresenter: row load requested (sectionId=" + sectionId + ", authOnly=" + authOnly + ")");
    }

    public static synchronized void recordBrowsePresenterRowsObservableMissing(int sectionId) {
        add("BrowsePresenter: row Observable missing (sectionId=" + sectionId + ")");
    }

    public static synchronized void recordBrowsePresenterRowsObservableSubscribed(int sectionId) {
        add("BrowsePresenter: row Observable subscribe called (sectionId=" + sectionId + ")");
    }

    public static synchronized void recordHomeObservableExecuted() {
        add("YouTubeContentService: Home Observable source executed");
    }

    public static synchronized void recordBrowseServiceHomeInvoked() {
        add("BrowseService2: getHome invoked");
    }

    public static synchronized void recordBrowseServiceBeforeRetrofit(String apiMethod, int sectionType) {
        String safeMethod = "getBrowseResultTV".equals(apiMethod) || "getBrowseResult".equals(apiMethod) ||
                "getContinuationResultTV".equals(apiMethod) ? apiMethod : "unknown Browse API method";
        add("BrowseService2: before Retrofit " + safeMethod + " (sectionType=" + sectionType + ")");
    }

    public static synchronized void recordCallFactoryEntry(String host) {
        browseCallFactoryEntryCount++;
        add("Browse POST entered Retrofit call factory for " + safeHost(host));
    }

    public static synchronized void recordH3Started(String host) {
        add("Browse " + safeHost(host) + ": KatHttp3 route matched; HTTP/3 request started");
    }

    public static synchronized void recordH3Success(String host, int statusCode) {
        add("Browse " + safeHost(host) + ": KatHttp3 HTTP/3 success (h3), HTTP " + statusCode);
    }

    public static synchronized void recordH3Failure(String host, Throwable error) {
        String type = describeFailure(error);
        add("Browse " + safeHost(host) + ": KatHttp3 HTTP/3 failed (" + type + "); no fallback" + resolvedSuffix(host));
    }

    public static synchronized void recordAppH3Started(String host) {
        add("KatHttp3: HTTP/3 request started (" + safeHost(host) + ")");
    }

    public static synchronized void recordAppH3Success(String host, int statusCode) {
        add("KatHttp3: HTTP/3 response complete (" + safeHost(host) + "), HTTP " + statusCode);
    }

    public static synchronized void recordAppH3Failure(String host, Throwable error) {
        String type = describeFailure(error);
        add("KatHttp3: HTTP/3 request failed (" + safeHost(host) + ", " + type + "); no fallback" + resolvedSuffix(host));
    }

    public static synchronized void recordMediaH3Started(String host) {
        add("ExoPlayer KatHttp3: HTTP/3 media request started (" + safeHost(host) + ")");
    }

    public static synchronized void recordMediaH3Success(String host, int statusCode) {
        add("ExoPlayer KatHttp3: HTTP/3 media response complete (" + safeHost(host) + "), HTTP " + statusCode);
    }

    public static synchronized void recordMediaH3Failure(String host, Throwable error) {
        String type = describeFailure(error);
        add("ExoPlayer KatHttp3: HTTP/3 media request failed (" + safeHost(host) + ", " + type + "); no fallback" + resolvedSuffix(host));
    }

    public static synchronized void recordHeadersReceived(String host, int statusCode, long elapsedMs) {
        add("KatHttp3: headers received (" + safeHost(host) + "), HTTP " + statusCode + ", " + elapsedMs + "ms");
    }

    public static synchronized void recordResolved(String host, java.util.List<String> ips, long elapsedMs) {
        LAST_RESOLVED.put(safeHost(host), new ArrayList<>(ips));
        add("KatHttp3: resolved " + safeHost(host) + " -> " + ips + " in " + elapsedMs + "ms");
    }

    /** Pinned summary for the diagnostics header: resolved lines scroll out of the event list. */
    public static synchronized String lastResolvedSummary() {
        if (LAST_RESOLVED.isEmpty()) return "最近解析: (无)";
        StringBuilder sb = new StringBuilder("最近解析:");
        for (Map.Entry<String, List<String>> e : LAST_RESOLVED.entrySet()) {
            sb.append("\n  ").append(e.getKey()).append(" -> ").append(e.getValue());
        }
        return sb.toString();
    }

    private static String resolvedSuffix(String host) {
        List<String> ips = LAST_RESOLVED.get(safeHost(host));
        return ips == null ? " [resolved: none recorded]" : " [resolved: " + ips + "]";
    }

    public static synchronized void recordResolveFailed(String host, Throwable error) {
        add("KatHttp3: resolve failed (" + safeHost(host) + ", " + describeFailure(error) + ")");
    }

    public static synchronized void recordRetry(String host, int attempt, Throwable error) {
        add("KatHttp3: retry " + attempt + " (" + safeHost(host) + ", " + describeFailure(error) + ")");
    }

    public static synchronized void recordTcpFallback(String host) {
        add("KatHttp3: non-H3 host, TCP fallback (" + safeHost(host) + ")");
    }

    public static synchronized void recordPoTokenStage(String stage) {
        add("PoToken: " + stage);
    }

    /** Keeps phase information for timeouts without logging request data or exception messages. */
    public static String describeFailure(Throwable error) {
        if (error == null) return "unknown";
        Throwable current = error;
        while (current != null) {
            if (current instanceof KatHttp3Exception.Timeout) {
                KatHttp3TimeoutPhase phase = ((KatHttp3Exception.Timeout) current).getPhase();
                return "Timeout(" + phase.name() + ")";
            }
            current = current.getCause();
        }
        return error.getClass().getSimpleName();
    }

    public static synchronized List<String> snapshot() {
        return new ArrayList<>(EVENTS);
    }

    private static void add(String message) {
        String time = new SimpleDateFormat("HH:mm:ss", Locale.US).format(new Date());
        EVENTS.addFirst(time + "  " + message);
        while (EVENTS.size() > MAX_EVENTS) EVENTS.removeLast();
    }

    private static String safeHost(String host) {
        if ("m.youtube.com".equals(host) || "www.youtube.com".equals(host)) return host;
        return host == null || host.isEmpty() ? "unknown host" : host;
    }

}
