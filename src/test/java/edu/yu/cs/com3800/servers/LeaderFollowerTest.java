package edu.yu.cs.com3800.servers;

import edu.yu.cs.com3800.*;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.concurrent.ConcurrentHashMap;

public class LeaderFollowerTest {
    private String validClass = "package edu.yu.cs.fall2019.com3800.stage1;\n\npublic class HelloWorld\n{\n    public String run()\n    {\n        return \"Hello world!\";\n    }\n}\n";

    private int[] ports = {8010, 8020, 8030, 8040, 8050, 8060, 8070, 8080, 8090};
    private int leaderPort = this.ports[this.ports.length - 1];
    private int myPort = 9999;
    private InetSocketAddress myAddress = new InetSocketAddress("localhost", this.myPort);
    private ArrayList<PeerServer> servers;
    private GatewayServer gateway;
    private ArrayList<ClientImpl> clients;

    private void printLeaders() {
        for (PeerServer server : this.servers) {
            Vote leader = server.getCurrentLeader();
            if (leader != null) {
                System.out.println("Server on port " + server.getAddress().getPort() + " whose ID is " + server.getServerId() + " has the following ID as its leader: " + leader.getProposedLeaderID() + " and its state is " + server.getPeerState().name());
            }
        }
    }

    private void stopServers() throws InterruptedException {
        for (PeerServer server : this.servers) {
            server.shutdown();
        }
        this.gateway.shutdown();
        Thread.sleep(20000);
    }

    private void createClients() {
        this.clients = new ArrayList<>(this.ports.length);
        for (int i = 0; i < this.ports.length; i++) {
            this.clients.add(new ClientImpl("localhost", 8888));
        }
    }

    private void printResponses() throws Exception {
        String completeResponse = "";
        for (int i = 0; i < this.ports.length; i++) {
            System.out.println(this.clients.get(i).getResponse());
        }
    }

    private void createServers() throws IOException {
        //create IDs and addresses
        HashMap<Long, InetSocketAddress> peerIDtoAddress = new HashMap<>(9);
        for (int i = 0; i < this.ports.length; i++) {
            peerIDtoAddress.put(Integer.valueOf(i).longValue(), new InetSocketAddress("localhost", this.ports[i]));
        }
        //create servers
        this.servers = new ArrayList<>(3);
        ArrayList<Long> ids = new ArrayList<>(peerIDtoAddress.keySet());
        int size = ids.size();
        for (int i = 0; i < size; i++) {
            Long id = ids.get(i);
            InetSocketAddress address = peerIDtoAddress.get(id);
            if (i != size - 1) {
                PeerServerImpl server = new PeerServerImpl(address.getPort(), 0, id, peerIDtoAddress, 8L, 1);
                this.servers.add(server);
                server.start();
            } else {
                gateway = new GatewayServer(8888, address.getPort(), 0, id, new ConcurrentHashMap<>(peerIDtoAddress), 1);
                gateway.start();
            }
        }
    }

    @Test
    public void demoTest() throws Exception{
        //step 2: create servers
        createServers();
        //step2.1: wait for servers to get started
        try {
            Thread.sleep(5000);
        }
        catch (InterruptedException e) {
        }
        printLeaders();
        createClients();
        //step 3: since we know who will win the election, send requests to the leader, this.leaderPort
        for (int i = 0; i < this.ports.length; i++) {
            this.clients.get(i).sendCompileAndRunRequest(this.validClass.replace("world!", "world! from code version " + i));
        }
        //step 4: validate responses from leader
        printResponses();
        //step 5: stop servers
        stopServers();
    }

    @Test
    public void oneRequestTest() throws Exception{
        //step 2: create servers
        createServers();
        //step2.1: wait for servers to get started
        try {
            Thread.sleep(5000);
        }
        catch (InterruptedException e) {
        }
        printLeaders();
        HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .build();
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:8888/compileandrun"))
                .header("Content-Type", "text/x-java-source")
                .POST(HttpRequest.BodyPublishers.ofString(this.validClass.replace("world!", "world! from code version 0")))
                .build();
        HttpResponse<String> response;
        Thread.sleep(5000);
        try {
            response = client.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (InterruptedException e) {
            throw new IOException();
        }
        //step 4: validate responses from leader
        System.out.println("Response code: " + response.statusCode() + "\n" + response.body());
        //step 5: stop servers
        stopServers();
    }

    private static class ClientImpl {
        final private String url;
        final private HttpClient client;
        private HttpResponse<String> response = null;

        public ClientImpl(String hostName, int hostPort) {
            if (hostName == null) {
                throw new IllegalArgumentException("hostName cannot be null");
            }
            if (hostPort < 0 || hostPort > 65535) {
                throw new IllegalArgumentException("hostPort cannot be negative or greater than 65535");
            }
            this.url = "http://" + hostName + ":" + hostPort + "/compileandrun";
            this.client = HttpClient.newBuilder()
                    .version(HttpClient.Version.HTTP_1_1)
                    .build();
        }

        public void sendCompileAndRunRequest(String src) throws IOException {
            if (src == null) {
                throw new IllegalArgumentException();
            }
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(this.url))
                    .header("Content-Type", "text/x-java-source")
                    .POST(HttpRequest.BodyPublishers.ofString(src))
                    .build();
            try {
                response = this.client.send(request, HttpResponse.BodyHandlers.ofString());
            } catch (InterruptedException e) {
                throw new IOException();
            }
        }

        public String getResponse() throws IOException {
            if (response == null) {
                throw new IOException();
            } else {
                return "Response code: " + response.statusCode() + "\n" + response.body();
            }
        }
    }
}