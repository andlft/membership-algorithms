package main.java.membership;

import peersim.config.Configuration;
import peersim.core.CommonState;
import peersim.core.Control;
import peersim.core.Fallible;
import peersim.core.Network;
import peersim.core.Node;
import peersim.edsim.EDProtocol;
import peersim.edsim.EDSimulator;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.Serializable;
import java.nio.file.*;
import java.util.*;

public class GossipFD implements EDProtocol{
    // Constants
    static final int LIVE = 0;
    static final int SUSPECT = 1;
    static final int BROKEN = 2;
    static final int PING = 3;
    static final int PING_REQ = 4;
    static final int ACK = 5;
    static final int ACK_RELAY = 6;
    static final int GOSSIP = 7;
    static final int TICK = 8;
    static final int MESSAGE = 9;
    static final int TIMEOUT = 10;

    private final String prefix;
    private final long gossipInterval;
    private final long minDelay;
    private final long maxDelay;
    private final double lossProbability;
    final long heartbeatTimeout;
    
    // Membership list
    Map<Long, Member> membership = new HashMap<Long, Member>();

    // Vars
    long selfId = -1L;
    private long heartbeat;

    // Classes
    static class Metrics {
        long sentMessages;
        long membershipEntriesSent;
        long falseBrokenDeclarations;
    }
    final Metrics metrics = new Metrics();

    static class Member implements Serializable {
        int status;
        long heartbeat;
        long updatedAt;

        Member(int status, long heartbeat, long updatedAt) {
            this.status = status;
            this.heartbeat = heartbeat;
            this.updatedAt = updatedAt;
        }
    }

    static class Message implements Serializable {
        final long from;
        final Map<Long, Member> membership;

        Message(long from, Map<Long, Member> membership) {
            this.from = from;
            this.membership = new HashMap<Long, Member>();
            for (Map.Entry<Long, Member> entry : membership.entrySet()) {
                Member member = entry.getValue();
                this.membership.put(entry.getKey(), new Member(member.status, member.heartbeat, member.updatedAt));
            }
        }
    }

    static class Event implements Serializable {
        final int type;
        final Message message;

        Event(int type, Message message) {
            this.type = type;
            this.message = message;
        }
    }

    // Bootstrap
    void bootstrap(Node node, int pid, List<Long> peers) {
        if (selfId < 0) {
            selfId = node.getID();
            heartbeat = 0;
            membership.put(selfId, new Member(LIVE, heartbeat, CommonState.getTime()));
        }
        for (long peer : peers) {
            if (peer != selfId) {
                rememberLive(peer);
            }
        }
        // Start tick at a random time in gossipInterval, to avoid starting all nodes at the same time.
        EDSimulator.add(Math.floorMod(CommonState.r.nextLong(), gossipInterval + 1),
                new Event(TICK, null), node, pid);
    }

    public static class BootstrapControl implements Control {
        private final int pid;

        public BootstrapControl(String prefix) {
            pid = Configuration.getPid(prefix + ".protocol");
        }

        @Override
        public boolean execute() {
            // Create a copy of a list with all node IDs for each node and shuffle it.
            List<Long> allIds = new ArrayList<Long>();
            for (int i = 0; i < Network.size(); i++) {
                allIds.add(Network.get(i).getID());
            }
            for (int i = 0; i < Network.size(); i++) {
                Node node = Network.get(i);
                List<Long> shuffled = new ArrayList<Long>(allIds);
                Collections.shuffle(shuffled, CommonState.r);
                List<Long> peers = new ArrayList<Long>();
                for (long id : shuffled) {
                    if (id != node.getID()) {
                        peers.add(id);
                    }
                }
                ((GossipFD) node.getProtocol(pid)).bootstrap(node, pid, peers);
            }
            return false;
        }
    }


    // Failure
    public static class FailureControl implements Control {
        private final int count;

        public FailureControl(String prefix) {
            count = Configuration.getInt(prefix + ".count");
        }

        @Override
        public boolean execute() {
            List<Node> candidates = new ArrayList<Node>();
            for (int i = 0; i < Network.size(); i++) {
                if (Network.get(i).isUp()) {
                    candidates.add(Network.get(i));
                }
            }
            Collections.shuffle(candidates, CommonState.r);
            int failures = Math.min(count, candidates.size());
            for (int i = 0; i < failures; i++) {
                Node failed = candidates.get(i);
                failed.setFailState(Fallible.DOWN);
            }
            return false;
        }
    }

    // Observer
    public static class MetricsObserver implements Control {
        private final int pid;
        private final Path out;
        private boolean headerWritten;

        public MetricsObserver(String prefix) {
            pid = Configuration.getPid(prefix + ".protocol");
            String configured = Configuration.getString(prefix + ".out", "results/out.csv");
            out = Paths.get(configured);
        }

        @Override
        public boolean execute() {
            try {
                // Create dir if it doesn't exist.
                Files.createDirectories(out.toAbsolutePath().getParent());
                boolean writeHeader = !headerWritten && (!Files.exists(out) || Files.size(out) == 0
                        || CommonState.getTime() == 0);
                StandardOpenOption mode = CommonState.getTime() == 0
                        ? StandardOpenOption.TRUNCATE_EXISTING
                        : StandardOpenOption.APPEND;
                PrintWriter writer = new PrintWriter(Files.newBufferedWriter(out, StandardOpenOption.CREATE, mode));
                // Add csv header if first row.
                if (writeHeader) {
                    writer.println("time,algorithm,live_coverage,broken_detection_coverage,"
                            + "sent_messages,membership_entries_sent,false_broken_declarations,"
                            + "false_broken_rate");
                    headerWritten = true;
                }

                // Add row with stats.
                writer.println(row());
                writer.close();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
            return false;
        }

        String row() {
            Set<Long> live = new HashSet<Long>();
            Set<Long> broken = new HashSet<Long>();
            for (int i = 0; i < Network.size(); i++) {
                if (Network.get(i).isUp()) {
                    live.add(Network.get(i).getID());
                } else {
                    broken.add(Network.get(i).getID());
                }
            }

            long liveHits = 0;
            long livePossible = 0;
            long falseBrokenNow = 0;
            long brokenConfirmedHits = 0;
            long brokenConfirmedPossible = 0;
            Metrics totals = new Metrics();

            for (int i = 0; i < Network.size(); i++) {
                Node node = Network.get(i);
                GossipFD protocol = (GossipFD) node.getProtocol(pid);
                totals.sentMessages += protocol.metrics.sentMessages;
                totals.membershipEntriesSent += protocol.metrics.membershipEntriesSent;
                totals.falseBrokenDeclarations += protocol.metrics.falseBrokenDeclarations;
                if (node.isUp()) {
                    Set<Long> known = new HashSet<Long>();
                    for (Map.Entry<Long, Member> entry : protocol.membership.entrySet()) {
                        if (entry.getValue().status == LIVE && entry.getKey() != protocol.selfId) {
                            known.add(entry.getKey());
                        }
                    }
                    for (long id : live) {
                        if (id != node.getID()) {
                            livePossible++;
                            Member state = protocol.membership.get(id);
                            if (state != null && state.status == BROKEN) {
                                falseBrokenNow++;
                            }
                            if (known.contains(id)) {
                                liveHits++;
                            }
                        }
                    }
                    for (long id : broken) {
                        brokenConfirmedPossible++;
                        Member state = protocol.membership.get(id);
                        if (state != null && state.status == BROKEN) {
                            brokenConfirmedHits++;
                        }
                    }
                }
            }

            double coverage = livePossible == 0 ? 1.0 : (double) liveHits / livePossible;
            double brokenCoverage = brokenConfirmedPossible == 0 ? 0.0 : (double) brokenConfirmedHits / brokenConfirmedPossible;
            double falseBrokenRate = livePossible == 0 ? 0.0 : 100.0 * falseBrokenNow / livePossible;

            return String.format(Locale.US, "%d,gossip_fd,%.6f,%.6f,%d,%d,%d,%.6f",
                    CommonState.getTime(), coverage, brokenCoverage, totals.sentMessages,
                    totals.membershipEntriesSent, totals.falseBrokenDeclarations, falseBrokenRate);
        }
    }


    // Methods
    public GossipFD(String prefix) {
        // Public constructor.
        this.prefix = prefix;
        gossipInterval = Configuration.getLong(prefix + ".gossip_interval", 1000);
        minDelay = Configuration.getLong(prefix + ".message_delay_min", 10);
        maxDelay = Configuration.getLong(prefix + ".message_delay_max", 80);
        lossProbability = Configuration.getDouble(prefix + ".loss_probability", 0.0);
        heartbeatTimeout = Configuration.getLong(prefix + ".heartbeat_timeout", 20000);
    }

    private GossipFD(GossipFD source) {
        // Private constructor used by clone method.
        prefix = source.prefix;
        gossipInterval = source.gossipInterval;
        minDelay = source.minDelay;
        maxDelay = source.maxDelay;
        lossProbability = source.lossProbability;
        heartbeatTimeout = source.heartbeatTimeout;
    }

    @Override
    public Object clone() {
        // Peersim uses this method to create new nodes.
        return new GossipFD(this);
    }

    void rememberLive(long peer) {
        Member current = membership.get(peer);
        if (current == null) {
            membership.put(peer, new Member(LIVE, 0L, CommonState.getTime()));
        } else {
            current.status = LIVE;
            current.updatedAt = CommonState.getTime();
        }
    }

    Node findNode(long id) {
        for (int i = 0; i < Network.size(); i++) {
            Node node = Network.get(i);
            if (node.getID() == id) {
                return node;
            }
        }
        return null;
    }
    
    void send(int pid, long targetId, Message message) {
        // Send a message to another node in network with a random delay
        // between minDelay and maxDelay.
        // There is chance of lossProbability for the message to not be sent.
        metrics.sentMessages++;
        metrics.membershipEntriesSent += message.membership.size();
        Node target = findNode(targetId);
        if (target == null || !target.isUp() || CommonState.r.nextDouble() < lossProbability) {
            return;
        }
        long delay = minDelay;
        if (maxDelay > minDelay) {
            delay = delay + Math.floorMod(CommonState.r.nextLong(), maxDelay - minDelay + 1);
        }
        EDSimulator.add(delay, new Event(MESSAGE, message), target, pid);
    }

    boolean isNewer(Member newer, Member older) {
        // Whether the new member state should replace the old one.
        if (older == null) {
            // There is no current state.
            return true;
        }
        if (newer.heartbeat != older.heartbeat) {
            // The heartbeat of the new state is more recent.
            return newer.heartbeat > older.heartbeat;
        }
        // Same heartbeat, but status has been updated.
        return newer.status == BROKEN && older.status != BROKEN;
    }

    void mergeMembership(Map<Long, Member> incoming) {
        // Merge the list received from one of the other nodes with the local list.
        for (Map.Entry<Long, Member> entry : incoming.entrySet()) {
            if (entry.getKey() == selfId) {
                // Do not update self.
                continue;
            }
            Member current = membership.get(entry.getKey());
            if (isNewer(entry.getValue(), current)) {
                Member update = entry.getValue();
                if (current == null) {
                    membership.put(entry.getKey(), new Member(update.status, update.heartbeat, CommonState.getTime()));
                } else {
                    current.status = update.status;
                    current.heartbeat = update.heartbeat;
                    current.updatedAt = CommonState.getTime();
                }
            }
        }
    }

    Long randomKnownLive() {
        List<Long> candidates = new ArrayList<Long>();
        // Get members that are LIVE.
        for (Map.Entry<Long, Member> entry : membership.entrySet()) {
            if (entry.getKey() != selfId && entry.getValue().status == LIVE) {
                candidates.add(entry.getKey());
            }
        }
        if (candidates.isEmpty()) {
            return null;
        }
        // Return random member from candidates list.
        return candidates.get(CommonState.r.nextInt(candidates.size()));
    }

    @Override
    public void processEvent(Node node, int pid, Object event) {
        if (!node.isUp()) {
            return;
        }
        if (selfId < 0) {
            selfId = node.getID();
            heartbeat = 0;
            membership.put(selfId, new Member(LIVE, heartbeat, CommonState.getTime()));
        }

        Event ev = (Event) event;
        if (ev.type == TICK) {
            // Increase own heartbeat value.
            heartbeat++;
            Member self = membership.get(selfId);
            self.status = LIVE;
            self.heartbeat = heartbeat;
            self.updatedAt = CommonState.getTime();

            // Check peer heartbeats, change status to BROKEN if heartbeatTimeout has expired.
            long now = CommonState.getTime();
            for (Long peer : new ArrayList<Long>(membership.keySet())) {
                if (peer == selfId) {
                    continue;
                }
                Member state = membership.get(peer);
                if (state != null && state.status == LIVE && now - state.updatedAt >= heartbeatTimeout) {
                    state.status = BROKEN;
                    state.updatedAt = now;
                    Node targetNode = findNode(peer);
                    if (targetNode != null && targetNode.isUp()) {
                        metrics.falseBrokenDeclarations++;
                    }
                }
            }

            // Choose a node and send the local list to it.
            Long target = randomKnownLive();
            if (target != null) {
                Map<Long, Member> table = new HashMap<Long, Member>(membership);
                table.put(selfId, new Member(LIVE, heartbeat, CommonState.getTime()));
                send(pid, target, new Message(selfId, table));
            }
            EDSimulator.add(gossipInterval, new Event(TICK, null), node, pid);
        } else if (ev.type == MESSAGE) {
            rememberLive(ev.message.from);
            mergeMembership(ev.message.membership);
            rememberLive(ev.message.from);
        }
    }
}
