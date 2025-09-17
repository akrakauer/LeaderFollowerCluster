package edu.yu.cs.com3800.servers;

import edu.yu.cs.com3800.*;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.logging.Logger;

public class RoundRobinLeader extends Thread implements LoggingServer {
    private final List<InetSocketAddress> addresses;
    private final ServerSocket serverSocket;
    private final ExecutorService threadPool = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors() * 4);
    private int workerIndexCounter = 0;
    private long requestID = 0;
    private final Logger logger;

    public RoundRobinLeader(Map<Long, InetSocketAddress> peerIDtoAddress, int tcpPort) throws IOException {
        if (peerIDtoAddress == null || tcpPort < 0 || tcpPort > 65535) {
            throw new IllegalArgumentException();
        }
        this.addresses = new ArrayList<>(peerIDtoAddress.values());
        this.serverSocket = new ServerSocket(tcpPort);
        try {
            this.logger = initializeLogging(RoundRobinLeader.class.getCanonicalName() + "-on-tcpPort-" + tcpPort);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void run() {
        this.logger.info("Starting RoundRobinLeader");
        while (!this.isInterrupted()) {
            Socket senderSocket;
            try {
                senderSocket = this.serverSocket.accept();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
            InetSocketAddress address = this.addresses.get(this.workerIndexCounter++ % this.addresses.size());
            threadPool.submit(() -> {
                InputStream senderIn;
                OutputStream senderOut;
                try {
                    senderIn = senderSocket.getInputStream();
                    senderOut = senderSocket.getOutputStream();
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
                byte[] messageBytes = Util.readAllBytesFromNetwork(senderIn);
                Message currentMessage = new Message(messageBytes);
                currentMessage = new Message(currentMessage.getMessageType(), currentMessage.getMessageContents(),
                        currentMessage.getReceiverHost(), currentMessage.getReceiverPort(), address.getAddress().getHostAddress(),
                        address.getPort(), currentMessage.getRequestID(), currentMessage.getErrorOccurred());
                if (currentMessage.getMessageType() == Message.MessageType.WORK) {
                    logger.info("Received work from gateway " + currentMessage.getSenderHost() + ":" + currentMessage.getSenderPort());
                    logger.info("Sending work to worker " + address.getAddress() + ":" + (address.getPort() + 2));
                    //send to follower through tcp on new thread
                    Socket socket;
                    InputStream in;
                    OutputStream out;
                    try {
                        socket = new Socket(address.getAddress(), address.getPort() + 2);
                        out = socket.getOutputStream();
                        out.write(currentMessage.getNetworkPayload());
                        in = socket.getInputStream();
                    } catch (IOException e) {
                        logger.severe("Error occurred while sending work to worker\n" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    byte[] response = Util.readAllBytesFromNetwork(in);
                    Message receivedResponse = new Message(response);
                    logger.info("Received completed work from worker " + currentMessage.getSenderHost() + ":" + currentMessage.getSenderPort());
                    if (receivedResponse.getMessageType() == Message.MessageType.COMPLETED_WORK) {
                        InetAddress clientAddress = senderSocket.getInetAddress();
                        int clientPort = senderSocket.getPort();
                        Message responseMessage = new Message(Message.MessageType.COMPLETED_WORK, receivedResponse.getMessageContents(),
                                receivedResponse.getReceiverHost(), receivedResponse.getReceiverPort(), clientAddress.getHostAddress(),
                                clientPort, receivedResponse.getRequestID(), receivedResponse.getErrorOccurred());
                        logger.info("Sending completed work back to gateway " + clientAddress + ":" + clientPort);
                        try {
                            senderOut.write(responseMessage.getNetworkPayload());
                        } catch (IOException e) {
                            logger.info("Error writing to output\n" + e.getMessage());
                            throw new RuntimeException(e);
                        }
                    }
                    try {
                        senderIn.close();
                        senderOut.close();
                        in.close();
                        out.close();
                        socket.close();
                        senderSocket.close();
                    } catch (IOException e) {
                        logger.info("Error occurred while closing resources\n" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                }
            });
        }
        this.threadPool.shutdown();
        this.logger.info("Shutting down RoundRobinLeader");
    }
}