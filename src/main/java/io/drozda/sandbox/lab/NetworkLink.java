package io.drozda.sandbox.lab;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.common.message.FindCoordinatorResponseData;
import org.apache.kafka.common.message.MetadataResponseData;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.requests.AbstractResponse;
import org.apache.kafka.common.requests.FindCoordinatorResponse;
import org.apache.kafka.common.requests.MetadataResponse;
import org.apache.kafka.common.requests.RequestHeader;
import org.apache.kafka.common.requests.RequestUtils;
import org.apache.kafka.common.requests.ResponseHeader;

/**
 * The network cable of one Kafka client. It forwards Kafka frames to the real broker and rewrites broker
 * addresses in metadata, so the client never bypasses it. Pulling the cable is a real connection loss:
 * a consumer cannot say goodbye to its group, and a producer cannot learn that its record was stored.
 */
final class NetworkLink implements AutoCloseable {

    private final Map<String, ServerSocket> listeners = new ConcurrentHashMap<>();
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private final AtomicInteger acksToLose = new AtomicInteger();
    private final AtomicInteger requestsToLose = new AtomicInteger();
    private final Runnable onAckLost;
    private final Runnable onRequestLost;
    private final String upstream;
    private volatile boolean down;
    private volatile boolean closed;
    private volatile long latencyMs;

    NetworkLink(String upstream, Runnable onAckLost, Runnable onRequestLost) {
        this.upstream = upstream;
        this.onAckLost = onAckLost;
        this.onRequestLost = onRequestLost;
    }

    String bootstrap() {
        return "127.0.0.1:" + portFor(upstream);
    }

    void down(boolean value) {
        down = value;
        if (value) dropConnections();
    }

    void loseAcks(int count) {
        acksToLose.set(count);
    }

    void loseRequests(int count) {
        requestsToLose.set(count);
    }

    void latency(long value) {
        latencyMs = value;
    }

    boolean isDown() {
        return down;
    }

    private synchronized int portFor(String broker) {
        return listeners.computeIfAbsent(broker, address -> {
            try {
                ServerSocket server = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
                daemon("lab-link-accept", () -> accept(server, address));
                return server;
            } catch (IOException exception) {
                throw new UncheckedIOException(exception);
            }
        }).getLocalPort();
    }

    private void accept(ServerSocket server, String address) {
        while (!closed) {
            try {
                Socket client = server.accept();
                if (down) {
                    client.close();
                    continue;
                }
                int colon = address.lastIndexOf(':');
                Socket broker;
                try {
                    broker = new Socket(address.substring(0, colon), Integer.parseInt(address.substring(colon + 1)));
                } catch (IOException unreachable) {
                    client.close();
                    continue;
                }
                client.setTcpNoDelay(true);
                broker.setTcpNoDelay(true);
                sockets.add(client);
                sockets.add(broker);
                if (down || closed) dropConnections();
                Map<Integer, RequestHeader> inFlight = new ConcurrentHashMap<>();
                daemon("lab-link-out", () -> pump(client, broker, inFlight, true));
                daemon("lab-link-in", () -> pump(broker, client, inFlight, false));
            } catch (IOException exception) {
                if (server.isClosed()) return;
            }
        }
    }

    private void pump(Socket from, Socket to, Map<Integer, RequestHeader> inFlight, boolean request) {
        try (from; to) {
            DataInputStream input = new DataInputStream(new BufferedInputStream(from.getInputStream()));
            DataOutputStream output = new DataOutputStream(new BufferedOutputStream(to.getOutputStream()));
            while (true) {
                byte[] frame = new byte[input.readInt()];
                input.readFully(frame);
                if (request) {
                    RequestHeader header = RequestHeader.parse(ByteBuffer.wrap(frame));
                    if (header.apiKey() == ApiKeys.PRODUCE
                            && requestsToLose.getAndUpdate(left -> Math.max(0, left - 1)) > 0) {
                        // The client has finished writing by now; give it time to call an acks=0 send done.
                        Thread.sleep(150);
                        onRequestLost.run();
                        return;
                    }
                    inFlight.put(header.correlationId(), header);
                    if (latencyMs > 0) Thread.sleep(latencyMs);
                } else {
                    RequestHeader header = inFlight.remove(ByteBuffer.wrap(frame).getInt());
                    if (header != null && header.apiKey() == ApiKeys.PRODUCE
                            && acksToLose.getAndUpdate(left -> Math.max(0, left - 1)) > 0) {
                        onAckLost.run();
                        return;
                    }
                    frame = rewriteAddresses(frame, header);
                }
                output.writeInt(frame.length);
                output.write(frame);
                output.flush();
            }
        } catch (IOException disconnected) {
            // Either side closed the connection: closing both sockets is exactly what a cable does.
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            sockets.remove(from);
            sockets.remove(to);
        }
    }

    private byte[] rewriteAddresses(byte[] frame, RequestHeader request) {
        if (request == null || (request.apiKey() != ApiKeys.METADATA && request.apiKey() != ApiKeys.FIND_COORDINATOR)) {
            return frame;
        }
        short version = request.apiVersion();
        short headerVersion = request.apiKey().responseHeaderVersion(version);
        ByteBuffer buffer = ByteBuffer.wrap(frame);
        ResponseHeader header = ResponseHeader.parse(buffer, headerVersion);
        AbstractResponse response = AbstractResponse.parseResponse(request.apiKey(), buffer, version);
        if (response instanceof MetadataResponse metadata) {
            for (MetadataResponseData.MetadataResponseBroker broker : metadata.data().brokers()) {
                int port = portFor(broker.host() + ":" + broker.port());
                broker.setHost("127.0.0.1").setPort(port);
            }
        } else if (response instanceof FindCoordinatorResponse coordinator) {
            FindCoordinatorResponseData data = coordinator.data();
            if (!data.host().isEmpty()) {
                int port = portFor(data.host() + ":" + data.port());
                data.setHost("127.0.0.1").setPort(port);
            }
            data.coordinators().stream().filter(item -> !item.host().isEmpty()).forEach(item -> {
                int port = portFor(item.host() + ":" + item.port());
                item.setHost("127.0.0.1").setPort(port);
            });
        }
        ByteBuffer out = RequestUtils.serialize(header.data(), headerVersion, response.data(), version);
        byte[] bytes = new byte[out.remaining()];
        out.get(bytes);
        return bytes;
    }

    private void dropConnections() {
        sockets.forEach(socket -> {
            try {
                socket.close();
            } catch (IOException ignored) {
                // already closed
            }
        });
    }

    private static void daemon(String name, Runnable body) {
        Thread thread = new Thread(body, name);
        thread.setDaemon(true);
        thread.start();
    }

    @Override
    public void close() {
        closed = true;
        listeners.values().forEach(server -> {
            try {
                server.close();
            } catch (IOException ignored) {
                // already closed
            }
        });
        dropConnections();
    }
}
