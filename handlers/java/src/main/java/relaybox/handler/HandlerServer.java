package relaybox.handler;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Serves {@link Handlers} to the worker, on 127.0.0.1 only: nothing authenticates the sender, so it
 * has to be on the same host or in the same Pod.
 */
public final class HandlerServer implements AutoCloseable {
    private static final int MAX_BODY = 1024 * 1024;
    private static final int MAX_THREADS = 64;

    /** Shorter than the time after which the worker gives up on a request. */
    private static final int START_SECONDS = 3;

    private static final int CLOSE_SECONDS = 6;

    private final Handlers handlers;
    private final HttpServer server;
    private final AtomicInteger active = new AtomicInteger();
    private final ExecutorService connections = Executors.newCachedThreadPool();
    private final ExecutorService work =
            new ThreadPoolExecutor(0, MAX_THREADS, 10, TimeUnit.SECONDS, new SynchronousQueue<>());

    private HandlerServer(Handlers handlers, int port) throws IOException {
        this.handlers = handlers;
        InetAddress loopback = InetAddress.getByAddress(new byte[] {127, 0, 0, 1});
        server = HttpServer.create(new InetSocketAddress(loopback, port), 0);
        server.setExecutor(connections);
        server.createContext(Handlers.PATH, this::exchange);
        server.start();
    }

    /** Port 0 picks a free one, see {@link #port()}. */
    public static HandlerServer start(Handlers handlers, int port) throws IOException {
        return new HandlerServer(handlers, port);
    }

    public int port() {
        return server.getAddress().getPort();
    }

    /** Stops accepting requests and waits for those that are running. */
    @Override
    public void close() {
        // stop() waits for the whole time if there is nothing to wait for.
        server.stop(active.get() == 0 ? 0 : CLOSE_SECONDS);
        connections.shutdown();
        work.shutdown();
    }

    private void exchange(HttpExchange exchange) throws IOException {
        active.incrementAndGet();
        try (exchange) {
            exchange.sendResponseHeaders(respond(exchange), -1);
        } finally {
            active.decrementAndGet();
        }
    }

    private int respond(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        if (!path.equals(Handlers.PATH) && !path.equals(Handlers.FALLBACK_PATH)) {
            return 404;
        }
        var headers = exchange.getRequestHeaders();
        // Behind a proxy every request seems to come from this host.
        if (headers.containsKey("Forwarded")
                || headers.containsKey("X-Forwarded-For")
                || headers.containsKey("X-Real-Ip")) {
            return 403;
        }
        if (!exchange.getRequestMethod().equals("POST")) {
            return 405;
        }
        byte[] body = exchange.getRequestBody().readNBytes(MAX_BODY + 1);
        if (body.length > MAX_BODY) {
            return 413;
        }
        return handle(
                path,
                new String(body, StandardCharsets.UTF_8),
                headers.getFirst("Idempotency-Key"),
                headers.getFirst("Relaybox-Failure"));
    }

    /**
     * A connection pool often waits for a dead database for longer than the worker waits for this
     * response. To the worker that would be the fault of the event, so answer 503 in time.
     */
    private int handle(String path, String body, String idempotencyKey, String failure) {
        AtomicBoolean decided = new AtomicBoolean();
        CompletableFuture<Integer> status;
        try {
            status =
                    CompletableFuture.supplyAsync(
                            () ->
                                    handlers.handle(
                                            path,
                                            body,
                                            idempotencyKey,
                                            failure,
                                            () -> decided.compareAndSet(false, true)),
                            work);
        } catch (RejectedExecutionException error) {
            return 503;
        }
        try {
            return status.get(START_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException error) {
            return decided.compareAndSet(false, true) ? 503 : status.join();
        } catch (Exception error) {
            return 500;
        }
    }
}
