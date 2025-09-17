package edu.yu.cs.com3800.servers;

import edu.yu.cs.com3800.*;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.logging.Logger;


public class PeerServerImpl extends Thread implements PeerServer, LoggingServer {
    private final InetSocketAddress myAddress;
    private final int udpPort;
    private ServerState state;
    private volatile boolean shutdown;
    private final LinkedBlockingQueue<Message> outgoingMessages;
    private final LinkedBlockingQueue<Message> incomingMessages;
    private final Long serverID;
    private final long peerEpoch;
    private volatile Vote currentLeader = null;
    private final Map<Long,InetSocketAddress> peerIDtoAddress;
    private final Logger logger;
    private UDPMessageSender senderWorker;
    private UDPMessageReceiver receiverWorker;
    private JavaRunnerFollower followerThread;
    private RoundRobinLeader leaderThread;
    private final int numberOfObservers;
    protected static final CountDownLatch latch = new CountDownLatch(1);
    private final Long gatewayID;

    public PeerServerImpl(int udpPort, long peerEpoch, Long serverID, Map<Long, InetSocketAddress>
            peerIDtoAddress, Long gatewayID, int numberOfObservers) throws IOException {
        if (udpPort < 0 || peerEpoch < 0 || serverID == null || peerIDtoAddress == null || gatewayID == null || numberOfObservers < 0) {
            throw new IllegalArgumentException();
        }
        this.udpPort = udpPort;
        this.peerEpoch = peerEpoch;
        this.serverID = serverID;
        this.myAddress = new InetSocketAddress("localhost", this.udpPort);
        this.peerIDtoAddress = peerIDtoAddress;
        this.state = ServerState.LOOKING;
        this.logger = this.initializeLogging(PeerServerImpl.class.getCanonicalName() + "-on-" + this.serverID + "-on-port-" + this.udpPort);
        this.outgoingMessages = new LinkedBlockingQueue<>();
        this.incomingMessages = new LinkedBlockingQueue<>();
        this.numberOfObservers = numberOfObservers;
        this.gatewayID = gatewayID;
    }

    @Override
    public void shutdown() {
        this.shutdown = true;
        this.senderWorker.shutdown();
        this.receiverWorker.shutdown();
        if (this.leaderThread != null) {
            this.leaderThread.interrupt();
        }
        if (this.followerThread != null) {
            this.followerThread.interrupt();
        }
    }

    @Override
    public void setCurrentLeader(Vote v) throws IOException {
        this.currentLeader = v;
    }

    @Override
    public Vote getCurrentLeader() {
        return this.currentLeader;
    }

    @Override
    public void sendMessage(Message.MessageType type, byte[] messageContents, InetSocketAddress target) throws IllegalArgumentException {
        if (type == null || messageContents == null || target == null || !this.peerIDtoAddress.containsValue(target)) {
            throw new IllegalArgumentException();
        }
        Message newMessage = new Message(type, messageContents, this.myAddress.getHostString(), this.udpPort, target.getHostString(), target.getPort());
        this.outgoingMessages.offer(newMessage);
    }

    @Override
    public void sendBroadcast(Message.MessageType type, byte[] messageContents) {
        for (InetSocketAddress i : this.peerIDtoAddress.values()) {
            if (!i.equals(this.myAddress)) {
                this.sendMessage(type, messageContents, i);
            }
        }
    }

    @Override
    public ServerState getPeerState() {
        return this.state;
    }

    @Override
    public void setPeerState(ServerState newState) {
        this.state = newState;
    }

    @Override
    public Long getServerId() {
        return this.serverID;
    }

    @Override
    public long getPeerEpoch() {
        return this.peerEpoch;
    }

    @Override
    public InetSocketAddress getAddress() {
        return this.myAddress;
    }

    @Override
    public int getUdpPort() {
        return this.udpPort;
    }

    @Override
    public InetSocketAddress getPeerByID(long peerId) {
        return this.peerIDtoAddress.get(peerId);
    }

    @Override
    public int getQuorumSize() {
        return (this.peerIDtoAddress.keySet().size() - this.numberOfObservers + 1) / 2;
    }

    @Override
    public void run() {
        this.logger.info("Starting PeerServerImpl");
        //step 1: create and run thread that sends broadcast messages
        this.senderWorker = new UDPMessageSender(this.outgoingMessages, this.udpPort);
        Util.startAsDaemon(this.senderWorker, "Sender Thread");
        //step 2: create and run thread that listens for messages sent to this server
        try {
            this.receiverWorker = new UDPMessageReceiver(this.incomingMessages, this.myAddress, this.udpPort, this);
        } catch (IOException e) {
            throw new RuntimeException();
        }
        Util.startAsDaemon(this.receiverWorker, "Receiver Thread");
        //create but don't start leader thread
        this.leaderThread = null;
        //create but don't start follower thread
        this.followerThread = null;
        //step 3: main server loop
        try {
            while (!this.shutdown) {
                switch (getPeerState()) {
                    case LOOKING:
                    //for observer, if not during election, do nothing
                    case OBSERVER:
                        if (this.getPeerState().getChar() == 'O' || this.currentLeader == null) {
                            //check leader and follower threads are null, if not then interrupt
                            if (this.leaderThread != null) {
                                this.leaderThread.interrupt();
                                this.leaderThread = null;
                            }
                            if (this.followerThread != null) {
                                this.followerThread.interrupt();
                                this.followerThread = null;
                            }
                            //start leader election, set leader to the election winner
                            LeaderElection leaderElection = new LeaderElection(this, this.incomingMessages, this.logger);
                            this.setCurrentLeader(leaderElection.lookForLeader());
                            if (this.getPeerState().getChar() == 'B') {
                                latch.countDown();
                            }
                        }
                        break;
                    case LEADING:
                        //check if not null, start RoundRobinLeader thread
                        if (this.followerThread != null) {
                            this.followerThread.interrupt();
                            this.followerThread = null;
                        }
                        if (this.leaderThread != null) {
                            break;
                        }
                        Map<Long, InetSocketAddress> workerIds = new HashMap<>(this.peerIDtoAddress);
                        workerIds.remove(this.serverID);
                        workerIds.remove(this.gatewayID);
                        this.leaderThread = new RoundRobinLeader(workerIds, this.udpPort + 2);
                        Util.startAsDaemon(this.leaderThread, "Leader Thread");
                        break;
                    case FOLLOWING:
                        //check if not null, then start JavaRunnerFollower thread
                        if (this.leaderThread != null) {
                            this.leaderThread.interrupt();
                            this.leaderThread = null;
                        }
                        if (this.followerThread != null) {
                            break;
                        }
                        this.followerThread = new JavaRunnerFollower(this.udpPort + 2);
                        Util.startAsDaemon(this.followerThread, "Follower Thread");
                        break;
                }
            }
        }
        catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
