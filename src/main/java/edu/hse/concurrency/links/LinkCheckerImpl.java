package edu.hse.concurrency.links;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.ThreadFactory;

public class LinkCheckerImpl implements LinkChecker {

    private final PageFetcher fetcher;
    private final ThreadFactory threadFactory;

    public LinkCheckerImpl(PageFetcher fetcher) {
        this(fetcher, Thread.ofVirtual().factory());
    }

    public LinkCheckerImpl(PageFetcher fetcher, ThreadFactory threadFactory) {
        this.fetcher = Objects.requireNonNull(fetcher);
        this.threadFactory = Objects.requireNonNull(threadFactory);
    }

    @Override
    public CheckReport check(CheckRequest request) throws InterruptedException {
        long started = System.nanoTime();
        Objects.requireNonNull(request);
        checkInterrupted();
        if (request.startUris().isEmpty()) {
            return new CheckReport(false, Map.of());
        }

        long deadline = started + request.timeout().toNanos();
        return ScopedValue.where(CheckContext.CHECK_ID, request.checkId())
                .call(() -> traverse(request, deadline));
    }

    private CheckReport traverse(CheckRequest request, long deadline) throws InterruptedException {
        Map<URI, LinkResult> results = new ConcurrentHashMap<>();
        Map<String, Semaphore> hosts = new HashMap<>();
        Semaphore global = new Semaphore(request.maxConcurrentRequests());
        List<URI> frontier = request.startUris();
        Set<URI> visited = new HashSet<>(frontier);
        boolean timedOut = false;

        for (int depth = 0; !frontier.isEmpty(); depth++) {
            checkInterrupted();
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                timedOut = true;
                break;
            }

            int currentDepth = depth;
            Map<URI, Page> pages = new ConcurrentHashMap<>();
            try (var scope = StructuredTaskScope.open(StructuredTaskScope.Joiner.<Void>awaitAll(),
                    config -> config.withThreadFactory(threadFactory).withTimeout(Duration.ofNanos(remaining)))) {
                for (URI uri : frontier) {
                    if (scope.isCancelled() || Thread.currentThread().isInterrupted()
                            || deadline - System.nanoTime() <= 0) {
                        break;
                    }
                    Semaphore host = hosts.computeIfAbsent(uri.getHost(),
                            ignored -> new Semaphore(request.maxRequestsPerHost()));
                    scope.fork(() -> {
                        fetch(uri, currentDepth, deadline, host, global, results, pages);
                        return null;
                    });
                }
                scope.join();
            } catch (StructuredTaskScope.TimeoutException ignored) {
                timedOut = true;
            }

            checkInterrupted();
            if (timedOut || deadline - System.nanoTime() <= 0) {
                timedOut = true;
                break;
            }
            if (depth == request.maxDepth()) {
                break;
            }

            List<URI> next = new ArrayList<>();
            for (var entry : pages.entrySet()) {
                for (URI link : entry.getValue().links()) {
                    checkInterrupted();
                    if (deadline - System.nanoTime() <= 0) {
                        timedOut = true;
                        break;
                    }
                    PageUris.follow(entry.getKey(), link).ifPresent(uri -> {
                        if (visited.add(uri)) {
                            next.add(uri);
                        }
                    });
                }
                if (timedOut) {
                    break;
                }
            }
            if (timedOut) {
                break;
            }
            frontier = next;
        }

        checkInterrupted();
        CheckReport report = new CheckReport(timedOut || deadline - System.nanoTime() <= 0, results);
        checkInterrupted();
        return report;
    }

    private void fetch(URI uri, int depth, long deadline, Semaphore host, Semaphore global,
                       Map<URI, LinkResult> results, Map<URI, Page> pages) throws InterruptedException {
        host.acquire();
        try {
            global.acquire();
            try {
                checkInterrupted();
                if (deadline - System.nanoTime() <= 0) {
                    return;
                }
                try {
                    Page page = fetcher.fetch(uri);
                    if (deadline - System.nanoTime() > 0) {
                        int code = page.statusCode();
                        boolean ok = code >= 200 && code < 300;
                        results.put(uri, new LinkResult(depth,
                                ok ? LinkResult.Status.OK : LinkResult.Status.HTTP_ERROR, code));
                        if (ok) {
                            pages.put(uri, page);
                        }
                    }
                } catch (IOException ignored) {
                    if (deadline - System.nanoTime() > 0) {
                        results.put(uri, new LinkResult(depth, LinkResult.Status.IO_ERROR, null));
                    }
                }
            } finally {
                global.release();
            }
        } finally {
            host.release();
        }
    }

    private static void checkInterrupted() throws InterruptedException {
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }
    }
}
