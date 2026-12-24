package io.drozda.sandbox.lab;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

/** A service called directly over HTTP, the way systems talk without Kafka. When it hangs, the caller really waits. */
final class DirectService {

    static final int CALLER_PATIENCE_MS = 2000;

    final LabDefinition.ServiceDef def;
    private final HttpServer server;
    private final HttpClient client = HttpClient.newHttpClient();
    private final List<String> received = new ArrayList<>();
    private final CountDownLatch disposed = new CountDownLatch(1);
    private final ExecutorService threads = Executors.newCachedThreadPool(task -> {
        Thread thread = new Thread(task, "lab-service");
        thread.setDaemon(true);
        return thread;
    });
    private volatile boolean hung;

    DirectService(LabDefinition.ServiceDef def) {
        this.def = def;
        try {
            server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        } catch (IOException exception) {
            throw new IllegalStateException("Не запустился сервис " + def.id(), exception);
        }
        server.setExecutor(threads);
        server.createContext("/orders", this::handle);
        server.start();
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            String order = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            if (hung) {
                disposed.await(CALLER_PATIENCE_MS * 2L, TimeUnit.MILLISECONDS);
                return;
            }
            synchronized (received) {
                received.add(order);
            }
            exchange.sendResponseHeaders(204, -1);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    /** Called from the client's side: returns only when the service has answered. */
    void call(String order) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/orders"))
                .timeout(Duration.ofMillis(CALLER_PATIENCE_MS)).POST(HttpRequest.BodyPublishers.ofString(order)).build();
        HttpResponse<Void> response = client.send(request, HttpResponse.BodyHandlers.discarding());
        if (response.statusCode() != 204) throw new IOException("ответ " + response.statusCode());
    }

    void hang(boolean value) {
        hung = value;
    }

    boolean hung() {
        return hung;
    }

    List<String> received() {
        synchronized (received) {
            return List.copyOf(received);
        }
    }

    void dispose() {
        disposed.countDown();
        server.stop(0);
        threads.shutdownNow();
    }
}
