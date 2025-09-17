package edu.yu.cs.com3800.servers;

import edu.yu.cs.com3800.*;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.logging.Logger;

public class JavaRunnerFollower extends Thread implements LoggingServer {
    private final Logger logger;
    private final ServerSocket socket;
    private final JavaRunner runner;

    public JavaRunnerFollower(int tcpPort) {
        if (tcpPort < 0 || tcpPort > 65535) {
            throw new IllegalArgumentException();
        }
        try {
            this.logger = initializeLogging(JavaRunnerFollower.class.getCanonicalName() + "-on-tcpPort-" + tcpPort);
            this.socket = new ServerSocket(tcpPort);
            this.runner = new JavaRunner();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void run() {
        this.logger.info("Starting JavaRunnerFollower");
        while (!this.isInterrupted()) {
            Socket sender;
            InputStream in;
            OutputStream out;
            try {
                sender = this.socket.accept();
                in = sender.getInputStream();
                out = sender.getOutputStream();
            } catch (IOException e) {
                logger.severe("Error occurred while getting input/output streams from sender socket");
                throw new RuntimeException(e);
            }
            byte[] messageBytes = Util.readAllBytesFromNetwork(in);
            Message currentMessage = new Message(messageBytes);
            if (currentMessage.getMessageType() == Message.MessageType.WORK) {
                this.logger.info("Received work from leader " + currentMessage.getSenderHost() + ":" + currentMessage.getSenderPort());
                byte[] contents = currentMessage.getMessageContents();
                String response;
                boolean errorOccurred = false;
                try {
                    response = this.runner.compileAndRun(new ByteArrayInputStream(contents));
                } catch (Exception e) {
                    response = Util.getStackTrace(e);
                    errorOccurred = true;
                }
                byte[] responseBytes = response.getBytes();
                Message responseMessage = new Message(Message.MessageType.COMPLETED_WORK, responseBytes,
                        currentMessage.getReceiverHost(), currentMessage.getReceiverPort(), currentMessage.getSenderHost(),
                        currentMessage.getSenderPort(), currentMessage.getRequestID(), errorOccurred);
                this.logger.info("Sending completed work back to leader " + currentMessage.getSenderHost() + ":" + currentMessage.getSenderPort());
                try {
                    out.write(responseMessage.getNetworkPayload());
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }
            try {
                in.close();
                out.close();
                sender.close();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
        this.logger.info("Shutting down JavaRunnerFollower");
    }
}