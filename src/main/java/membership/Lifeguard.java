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

public class Lifeguard implements EDProtocol {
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
    final long pingTimeout;
    final long suspectTimeout;
    private final int membershipUpdateLimit;

    // Lists
    final Map<Long, Member> membership = new HashMap<Long, Member>();
    final Map<Long, Long> pendingPings = new HashMap<Long, Long>();
    final Map<Long, Long> relayOrigins = new HashMap<Long, Long>();
    final Set<Long> indirectPending = new HashSet<Long>();
    final Map<Long, Long> suspicionDeadlines = new HashMap<Long, Long>();

    // Vars
    long selfId = -1L;
    private long incarnation;
    long nextProbeId;
    private int localHealth;

    // Classes
    static class Metrics {
        long sentMessages;
        long membershipEntriesSent;
        long falseSuspicions;
        long falseBrokenDeclarations;
    }
    final Metrics metrics = new Metrics();

    static class Member implements Serializable {
        int status;
        long incarnation;
        long updatedAt;

        Member(int status, long incarnation, long updatedAt) {
            this.status = status;
            this.incarnation = incarnation;
            this.updatedAt = updatedAt;
        }
    }

    static class Message implements Serializable {
        final int type;
        final long from;
        final long target;
        final long probeId;
        final Map<Long, Member> membership;

        Message(int type, long from, long target, long probeId, Map<Long, Member> membership) {
            this.type = type;
            this.from = from;
            this.target = target;
            this.probeId = probeId;
            this.membership = new HashMap<Long, Member>();
            for (Map.Entry<Long, Member> entry : membership.entrySet()) {
                Member member = entry.getValue();
                this.membership.put(entry.getKey(), new Member(member.status, member.incarnation, member.updatedAt));
            }
        }
    }

    static class Event implements Serializable {
        final int type;
        final Message message;
        final long probeId;

        Event(int type, Message message, long probeId) {
            this.type = type;
            this.message = message;
            this.probeId = probeId;
        }
    }

    // Bootstrap
    void bootstrap(Node node, int pid, List<Long> peers) {
        if (selfId < 0) {
            selfId = node.getID();
            incarnation = 0L;
            membership.put(selfId, new Member(LIVE, incarnation, CommonState.getTime()));
        }
        for (long peer : peers) {
            if (peer != selfId) {
                rememberLive(peer);
            }
        }
        // Start tick at a random time in gossipInterval, to avoid starting all nodes at the same time.
        EDSimulator.add(Math.floorMod(CommonState.r.nextLong(), gossipInterval + 1),
                new Event(TICK, null, -1L), node, pid);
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
                ((Lifeguard) node.getProtocol(pid)).bootstrap(node, pid, peers);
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
                            + "sent_messages,membership_entries_sent,false_suspicions,false_broken_declarations,"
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
                Lifeguard protocol = (Lifeguard) node.getProtocol(pid);
                totals.sentMessages += protocol.metrics.sentMessages;
                totals.membershipEntriesSent += protocol.metrics.membershipEntriesSent;
                totals.falseSuspicions += protocol.metrics.falseSuspicions;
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

            return String.format(Locale.US, "%d,lifeguard,%.6f,%.6f,%d,%d,%d,%d,%.6f",
                    CommonState.getTime(), coverage, brokenCoverage, totals.sentMessages,
                    totals.membershipEntriesSent, totals.falseSuspicions, totals.falseBrokenDeclarations,
                    falseBrokenRate);
        }
    }    

    // Methods
    public Lifeguard(String prefix) {
        // Public constructor.
        this.prefix = prefix;
        gossipInterval = Configuration.getLong(prefix + ".gossip_interval", 1000);
        minDelay = Configuration.getLong(prefix + ".message_delay_min", 10);
        maxDelay = Configuration.getLong(prefix + ".message_delay_max", 80);
        lossProbability = Configuration.getDouble(prefix + ".loss_probability", 0.0);
        pingTimeout = Configuration.getLong(prefix + ".ping_timeout", 260);
        suspectTimeout = Configuration.getLong(prefix + ".suspect_timeout", 5000);
        membershipUpdateLimit = Configuration.getInt(prefix + ".membership_update_limit", 16);
    }

    private Lifeguard(Lifeguard source) {
        // Private constructor used by clone method.
        prefix = source.prefix;
        gossipInterval = source.gossipInterval;
        minDelay = source.minDelay;
        maxDelay = source.maxDelay;
        lossProbability = source.lossProbability;
        pingTimeout = source.pingTimeout;
        suspectTimeout = source.suspectTimeout;
        membershipUpdateLimit = source.membershipUpdateLimit;
    }

    @Override
    public Object clone() {
        return new Lifeguard(this);
    }
 
    void rememberLive(long peer) {
        Member current = membership.get(peer);
        if (current == null) {
            membership.put(peer, new Member(LIVE, 0L, CommonState.getTime()));
        } else {
            current.status = LIVE;
            current.updatedAt = CommonState.getTime();
        }
        suspicionDeadlines.remove(peer);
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
        EDSimulator.add(delay, new Event(MESSAGE, message, -1L), target, pid);
    }

    boolean isNewer(Member newer, Member older) {
        if (older == null) {
            return true;
        }
        if (newer.incarnation != older.incarnation) {
            return newer.incarnation > older.incarnation;
        }
        int newerRank = newer.status == BROKEN ? 2 : newer.status == SUSPECT ? 1 : 0;
        int olderRank = older.status == BROKEN ? 2 : older.status == SUSPECT ? 1 : 0;
        return newerRank > olderRank;
    }

    void mergeMembership(Map<Long, Member> incoming) {
        long now = CommonState.getTime();
        for (Map.Entry<Long, Member> entry : incoming.entrySet()) {
            if (entry.getKey() == selfId) {
                Member update = entry.getValue();
                if (update.status != LIVE && update.incarnation >= incarnation) {
                    incarnation = update.incarnation + 1;
                    Member self = membership.get(selfId);
                    self.status = LIVE;
                    self.incarnation = incarnation;
                    self.updatedAt = now;
                }
                continue;
            }
            Member current = membership.get(entry.getKey());
            if (isNewer(entry.getValue(), current)) {
                Member update = entry.getValue();
                if (current == null) {
                    membership.put(entry.getKey(), new Member(update.status, update.incarnation, now));
                } else {
                    current.status = update.status;
                    current.incarnation = update.incarnation;
                    current.updatedAt = now;
                }
            }
        }
    }

    Map<Long, Member> getLocalInfo() {
        Map<Long, Member> digest = new HashMap<Long, Member>();
        List<Long> keys = new ArrayList<Long>(membership.keySet());
        Collections.shuffle(keys, CommonState.r);
        int actualLimit = Math.min(membershipUpdateLimit, keys.size());

        for (long key : keys) {
            if (digest.size() >= actualLimit) {
                break;
            }
            Member state = membership.get(key);
            if (key != selfId && state != null && state.status != LIVE) {
                digest.put(key, state);
            }
        }
        for (long key : keys) {
            if (digest.size() >= actualLimit) {
                break;
            }
            if (!digest.containsKey(key)) {
                digest.put(key, membership.get(key));
            }
        }
        digest.put(selfId, new Member(LIVE, incarnation, CommonState.getTime()));
        return digest;
    }

    List<Long> livePeers(long peer) {
        List<Long> result = new ArrayList<Long>();
        for (Map.Entry<Long, Member> entry : membership.entrySet()) {
            long id = entry.getKey();
            if (id != selfId && id != peer && entry.getValue().status == LIVE) {
                result.add(id);
            }
        }
        return result;
    }

    void purgeSuspicions() {
        long now = CommonState.getTime();
        for (Map.Entry<Long, Member> entry : new ArrayList<Map.Entry<Long, Member>>(membership.entrySet())) {
            Member state = entry.getValue();
            long deadline = suspicionDeadlines.containsKey(entry.getKey())
                    ? suspicionDeadlines.get(entry.getKey())
                    : state.updatedAt + suspectTimeout;
            if (state.status == SUSPECT && now >= deadline) {
                Node target = findNode(entry.getKey());
                if (target != null && target.isUp()) {
                    metrics.falseBrokenDeclarations++;
                }
                state.status = BROKEN;
                state.updatedAt = now;
                suspicionDeadlines.remove(entry.getKey());
            }
        }
    }

    void suspect(long peer, long timeout) {
        Member old = membership.get(peer);
        if (old == null || old.status == LIVE) {
            if (old == null) {
                membership.put(peer, new Member(SUSPECT, 0L, CommonState.getTime()));
            } else {
                old.status = SUSPECT;
                old.updatedAt = CommonState.getTime();
            }
            suspicionDeadlines.put(peer, CommonState.getTime() + timeout);
            Node target = findNode(peer);
            if (target != null && target.isUp()) {
                metrics.falseSuspicions++;
            }
        }
    }

    Long randomKnownLive() {
        List<Long> candidates = new ArrayList<Long>();
        for (Map.Entry<Long, Member> entry : membership.entrySet()) {
            if (entry.getKey() != selfId && entry.getValue().status == LIVE) {
                candidates.add(entry.getKey());
            }
        }
        if (candidates.isEmpty()) {
            return null;
        }
        return candidates.get(CommonState.r.nextInt(candidates.size()));
    }

    @Override
    public void processEvent(Node node, int pid, Object event) {
        if (!node.isUp()) {
            return;
        }
        if (selfId < 0) {
            selfId = node.getID();
            incarnation = 0L;
            membership.put(selfId, new Member(LIVE, incarnation, CommonState.getTime()));
        }

        Event ev = (Event) event;
        if (ev.type == TICK) {
            // Mark nodes as BROKEN if suspicion timeout expired.
            purgeSuspicions();

            // Choose a random peer and send a PING message.
            Long target = randomKnownLive();
            if (target != null) {
                long probeId = ++nextProbeId;
                pendingPings.put(probeId, target);
                send(pid, target, new Message(PING, selfId, target, probeId, getLocalInfo()));
                // Lifeguard increases the timeout depending on local health.
                long timeout = Math.max(1L, pingTimeout) * (1L + Math.min(localHealth, 8));
                EDSimulator.add(timeout, new Event(TIMEOUT, null, probeId), node, pid);
            }

            // Add a TICK event for self.
            EDSimulator.add(gossipInterval, new Event(TICK, null, -1L), node, pid);
        } else if (ev.type == MESSAGE) {
            // Received a message from another node.
            rememberLive(ev.message.from);
            mergeMembership(ev.message.membership);

            if (ev.message.type == PING) {
                // A node checks that the current node is LIVE.
                send(pid, ev.message.from,
                        new Message(ACK, selfId, ev.message.from, ev.message.probeId, getLocalInfo()));
            } else if (ev.message.type == PING_REQ) {
                // A node wants to check another node.
                relayOrigins.put(ev.message.probeId, ev.message.from);
                send(pid, ev.message.target,
                        new Message(PING, selfId, ev.message.target, ev.message.probeId, getLocalInfo()));
            } else if (ev.message.type == ACK) {
                // A node responded to a PING request.
                pendingPings.remove(ev.message.probeId);
                indirectPending.remove(ev.message.probeId);
                // A node has responded, decrement localHealth.
                localHealth = Math.max(0, localHealth - 1);
                Long origin = relayOrigins.remove(ev.message.probeId);
                if (origin != null) {
                    send(pid, origin,
                            new Message(ACK_RELAY, selfId, ev.message.from, ev.message.probeId, getLocalInfo()));
                }
            } else if (ev.message.type == ACK_RELAY) {
                // An indirect check has been succesful.
                pendingPings.remove(ev.message.probeId);
                indirectPending.remove(ev.message.probeId);
                // Mark the node that was reacheck indirectly as LiVE.
                rememberLive(ev.message.target);
                // A node has responded, decrement localHealth.
                localHealth = Math.max(0, localHealth - 1);
            }
        } else if (ev.type == TIMEOUT) {
            Long target = pendingPings.remove(ev.probeId);
            if (target == null) {
                return;
            }

            // Increment localHealth if a timeout has been reached.
            localHealth = Math.min(8, localHealth + 1);

            if (!indirectPending.remove(ev.probeId)) {
                // Attempt to reach a node by sending PING_REQ requests
                // to other nodes.
                pendingPings.put(ev.probeId, target);
                indirectPending.add(ev.probeId);
                List<Long> candidates = livePeers(target);
                Collections.shuffle(candidates, CommonState.r);
                // Increase the number of probe messages if the localHealth is bad.
                int probeCount = Math.min(3 + Math.min(localHealth, 3), candidates.size());
                for (int i = 0; i < probeCount; i++) {
                    long helper = candidates.get(i);
                    send(pid, helper,
                            new Message(PING_REQ, selfId, target, ev.probeId, getLocalInfo()));
                }
                // Add a timeout event for self.
                // Increase the timeout depending on localHealth.
                long timeout = Math.max(1L, pingTimeout) * (1L + Math.min(localHealth, 8));
                EDSimulator.add(timeout, new Event(TIMEOUT, null, ev.probeId), node, pid);
                return;
            }

            // Set node as suspect if it did not respond to indirect pings.
            // Adjust suspicion timeout depending on localHealth.
            suspect(target, suspectTimeout * (1L + Math.min(localHealth, 8)));
        }
    }
}

