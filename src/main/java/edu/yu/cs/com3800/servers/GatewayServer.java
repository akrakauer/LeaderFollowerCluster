package edu.yu.cs.com3800.servers;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import edu.yu.cs.com3800.LoggingServer;
import edu.yu.cs.com3800.Message;
import edu.yu.cs.com3800.Util;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.logging.Logger;

public class GatewayServer extends Thread implements LoggingServer {
        private final HttpServer server;
        private final ConcurrentHashMap<Integer, byte[]> cachedResponses = new ConcurrentHashMap<>();
        private InetAddress leaderAddress;
        private int leaderPort;
        private final GatewayPeerServerImpl gateway;
        private final Logger logger;

    public GatewayServer(int httpPort, int peerPort, long peerEpoch, Long serverID,
                         ConcurrentHashMap<Long, InetSocketAddress> peerIDtoAddress, int numberOfObservers)
            throws IOException {
        if (httpPort < 0 || peerPort < 0 || peerEpoch < 0 || serverID == null || peerIDtoAddress == null || numberOfObservers < 0) {
            throw new IllegalArgumentException();
        }
        this.logger = this.initializeLogging(GatewayServer.class.getCanonicalName() + "-on-httpPort-" + httpPort);
        this.gateway = new GatewayPeerServerImpl(peerPort, peerEpoch, serverID, peerIDtoAddress, serverID, numberOfObservers);
        this.server = HttpServer.create(new InetSocketAddress(httpPort), 0);
        this.server.setExecutor(Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors()));
        this.server.createContext("/compileandrun", new RequestHandler());
    }

    public void shutdown() {
        this.server.stop(0);
        this.gateway.shutdown();
        this.interrupt();
    }

    @Override
    public void run() {
        this.logger.info("Starting GatewayServer");
        this.gateway.start();
        try {
            PeerServerImpl.latch.await();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        this.logger.info("leader chosen");
        InetSocketAddress address = this.gateway.getPeerByID(this.gateway.getCurrentLeader().getProposedLeaderID());
        this.leaderAddress = address.getAddress();
        this.leaderPort = address.getPort();
        this.logger.info("Starting http server");
        this.server.start();
    }

    private class RequestHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            logger.info("Request received from client");
            if (!exchange.getRequestMethod().equals("POST")) {
                exchange.sendResponseHeaders(405, -1);
                exchange.getResponseHeaders().add("Cached-Response", "false");
            } else if (!exchange.getRequestHeaders().getFirst("Content-Type").equals("text/x-java-source")) {
                exchange.sendResponseHeaders(400, -1);
                exchange.getResponseHeaders().add("Cached-Response", "false");
            } else {
                byte[] requestByteArray = Util.readAllBytesFromNetwork(exchange.getRequestBody());
                int hashCode = Arrays.hashCode(requestByteArray);
                OutputStream responseOutputStream = exchange.getResponseBody();
                if (cachedResponses.containsKey(hashCode)) {
                    logger.info("Response found in cache");
                    byte[] response = cachedResponses.get(hashCode);
                    exchange.sendResponseHeaders(200, response.length);
                    exchange.getResponseHeaders().add("Cached-Response", "true");
                    responseOutputStream.write(response);
                    logger.info("Response sent back to client from cache");
                } else {
                    logger.info("Sending request to leader");
                    exchange.getResponseHeaders().add("Cached-Response", "false");
                    //send request to leader over tcp
                    Socket socket = new Socket(leaderAddress, leaderPort + 2);
                    Message m = new Message(Message.MessageType.WORK, requestByteArray, gateway.getAddress().getAddress().getHostAddress(),
                            gateway.getUdpPort() + 2, leaderAddress.getHostAddress(), leaderPort);
                    OutputStream out = socket.getOutputStream();
                    out.write(m.getNetworkPayload());
                    logger.info("Request sent to leader");
                    InputStream in = socket.getInputStream();
                    Message receivedResponse = new Message(Util.readAllBytesFromNetwork(in));
                    Message response = new Message(receivedResponse.getMessageType(), receivedResponse.getMessageContents(),
                            receivedResponse.getReceiverHost(), receivedResponse.getReceiverPort(), exchange.getRemoteAddress().getAddress().getHostAddress(),
                            exchange.getRemoteAddress().getPort(), receivedResponse.getRequestID(), receivedResponse.getErrorOccurred());
                    byte[] responseBytes = response.getMessageContents();
                    if (response.getErrorOccurred()) {
                        exchange.sendResponseHeaders(400, responseBytes.length);
                    } else {
                        cachedResponses.put(hashCode, responseBytes);
                        exchange.sendResponseHeaders(200, responseBytes.length);
                    }
                    responseOutputStream.write(responseBytes);
                    logger.info("Response received from leader sent to client");
                    socket.close();
                    out.close();
                    in.close();
                }
                responseOutputStream.close();
            }
            exchange.close();
        }
    }
}