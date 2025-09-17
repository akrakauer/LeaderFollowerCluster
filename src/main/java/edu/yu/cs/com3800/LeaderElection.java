package edu.yu.cs.com3800;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

/**We are implementing a simplified version of the election algorithm. For the complete version which covers all possible scenarios, see https://github.com/apache/zookeeper/blob/90f8d835e065ea12dddd8ed9ca20872a4412c78a/zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/FastLeaderElection.java#L913
 */
public class LeaderElection {
    /**
     * time to wait once we believe we've reached the end of leader election.
     */
    private final static int finalizeWait = 3200;
    private final Logger logger;
    private final PeerServer server;
    private final LinkedBlockingQueue<Message> incomingMessages;
    private final Map<Long, ElectionNotification> votes = new HashMap<>();

    /**
     * Upper bound on the amount of time between two consecutive notification checks.
     * This impacts the amount of time to get the system up again after long partitions. Currently 30 seconds.
     */
    private final static int maxNotificationInterval = 30000;
    private long proposedEpoch;
    private long proposedLeader;

    public LeaderElection(PeerServer server, LinkedBlockingQueue<Message> incomingMessages, Logger logger) {
        if (server == null || incomingMessages == null || logger == null) {
            throw new IllegalArgumentException();
        }
        this.logger = logger;
        this.server = server;
        this.incomingMessages = incomingMessages;
        this.proposedLeader = server.getServerId();
        this.proposedEpoch = server.getPeerEpoch();
    }

    public static byte[] buildMsgContent(ElectionNotification notification) {
        ByteBuffer buffer = ByteBuffer.allocate(26);
        buffer.putLong(notification.getProposedLeaderID());
        buffer.putChar(notification.getState().getChar());
        buffer.putLong(notification.getSenderID());
        buffer.putLong(notification.getPeerEpoch());
        return buffer.array();
    }

    public static ElectionNotification getNotificationFromMessage(Message received) {
        ByteBuffer msgBytes = ByteBuffer.wrap(received.getMessageContents());
        return new ElectionNotification(msgBytes.getLong(), PeerServer.ServerState.getServerState(msgBytes.getChar()), msgBytes.getLong(), msgBytes.getLong());
    }

    /**
     * Note that the logic in the comments below does NOT cover every last "technical" detail you will need to address to implement the election algorithm.
     * How you store all the relevant state, etc., are details you will need to work out.
     * @return the elected leader
     */
    public synchronized Vote lookForLeader() {
        try {
            //send initial notifications to get things started
            sendNotifications();
            long backoffWait = 200;
            Thread.sleep(backoffWait);
            //Loop in which we exchange notifications with other servers until we find a leader
            while(true){
                //Remove next notification from queue
                Message message = this.incomingMessages.poll(Math.min(backoffWait, maxNotificationInterval), TimeUnit.MILLISECONDS);
                //If no notifications received...
                if (message == null) {
                    //...resend notifications to prompt a reply from others
                    this.sendNotifications();
                    //...use exponential back-off when notifications not received but no longer than maxNotificationInterval...
                    backoffWait *= 2;
                //If we did get a message...
                } else {
                    ElectionNotification notification = getNotificationFromMessage(message);
                    //...if it's for an earlier epoch, or from an observer, ignore it.
                    if (notification.getPeerEpoch() < this.proposedEpoch || notification.getState().getChar() == 'B') {
                        continue;
                    }
                    //...if the received message has a vote for a leader which supersedes mine, change my vote (and send notifications to all other voters about my new vote).
                    else if (this.supersedesCurrentVote(notification.getProposedLeaderID(), notification.getPeerEpoch())) {
                        this.proposedLeader = notification.getProposedLeaderID();
                        this.proposedEpoch = notification.getPeerEpoch();
                        this.sendNotifications();
                        this.votes.put(this.server.getServerId(), notification);
                    }
                    //(Be sure to keep track of the votes I received and who I received them from.)
                    this.votes.put(notification.getSenderID(), notification);
                    //If I have enough votes to declare my currently proposed leader as the leader...
                    if (!this.haveEnoughVotes(this.votes, notification)) {
                        continue;
                    }
                    Thread.sleep(finalizeWait);
                    //...do a last check to see if there are any new votes for a higher ranked possible leader. If there are, continue in my election "while" loop.
                    if (this.incomingMessages.peek() == null) {
                        continue;
                    }
                    //If there are no new relevant message from the reception queue, set my own state to either LEADING or FOLLOWING and RETURN the elected leader.
                    return this.acceptElectionWinner(notification);
                }
            }
        }
        catch (Exception e) {
            this.logger.log(Level.SEVERE,"Exception occurred during election; election canceled",e);
        }
        return null;
    }

    private void sendNotifications() {
        ElectionNotification notification = new ElectionNotification(this.proposedLeader, this.server.getPeerState(), this.server.getServerId(), this.proposedEpoch);
        this.server.sendBroadcast(Message.MessageType.ELECTION, buildMsgContent(notification));
    }

    private Vote acceptElectionWinner(ElectionNotification n) {
        //set my state to either LEADING or FOLLOWING
        if (n.getProposedLeaderID() == this.server.getServerId()) {
            this.server.setPeerState(PeerServer.ServerState.LEADING);
            this.logger.info("Server " + this.server.getServerId() + " set as leader");
        } else {
            if (this.server.getPeerState() != PeerServer.ServerState.OBSERVER) {
                this.server.setPeerState(PeerServer.ServerState.FOLLOWING);
                this.logger.info("Server " + this.server.getServerId() + " set as follower");
            }
        }
        //clear out the incoming queue before returning
        this.incomingMessages.clear();
        return n;
    }

    /*
     * We return true if one of the following two cases hold:
     * 1- New epoch is higher
     * 2- New epoch is the same as current epoch, but server id is higher.
     */
    protected boolean supersedesCurrentVote(long newId, long newEpoch) {
        return (newEpoch > this.proposedEpoch) || ((newEpoch == this.proposedEpoch) && (newId > this.proposedLeader));
    }

    /**
     * Termination predicate. Given a set of votes, determines if we have sufficient support for the proposal to declare the end of the election round.
     * Who voted for who isn't relevant, we only care that each server has one current vote.
     */
    protected boolean haveEnoughVotes(Map<Long, ElectionNotification> votes, Vote proposal) {
        //is the number of votes for the proposal > the size of my peer server’s quorum?
        int votesForProposal = 0;
        for (ElectionNotification e : votes.values()) {
            if (proposal.getProposedLeaderID() == e.getProposedLeaderID()) {
                votesForProposal++;
            }
        }
        return votesForProposal > this.server.getQuorumSize();
    }
}