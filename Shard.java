import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

public class Shard {
    private record QueuedEntry(LogEntry entry, long deliverAtMillis) {}

    private final int shardId;
    private final Node leader;
    private final List<Node> replicas;
    private final List<BlockingQueue<QueuedEntry>> replicaQueues;
    private final List<Thread> replicatorThreads;
    private final ExecutorService writeExecutor;
    private final List<LogEntry> wal = Collections.synchronizedList(new ArrayList<>());
    private final AtomicLong seqGen = new AtomicLong(0);
    private final AtomicLong writeCount = new AtomicLong(0);

    private volatile boolean running = true;
    private volatile long delayMs = 0;
    private volatile double dropRate = 0.0;
    private volatile double dupRate = 0.0;
    private volatile boolean disableDedup = false;
    private volatile long workNanos = 100_000L; // 100µs simulated write cost

    public Shard(int shardId, int replicaCount) {
        this.shardId = shardId;
        this.leader = new Node("shard" + shardId + "-leader");
        this.replicas = new ArrayList<>();
        this.replicaQueues = new ArrayList<>();
        this.replicatorThreads = new ArrayList<>();
        this.writeExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "shard-" + shardId + "-writer");
            t.setDaemon(true);
            return t;
        });

        for (int i = 0; i < replicaCount; i++) {
            Node replica = new Node("shard" + shardId + "-replica" + i);
            BlockingQueue<QueuedEntry> queue = new LinkedBlockingQueue<>();
            replicas.add(replica);
            replicaQueues.add(queue);

            Thread t = new Thread(() -> runReplicator(replica, queue), "shard-" + shardId + "-rep-" + i);
            t.setDaemon(true);
            t.start();
            replicatorThreads.add(t);
        }
    }

    public void incr(String key, long delta) {
        try {
            writeExecutor.submit(() -> {
                busyWaitNanos(workNanos);
                long seq = seqGen.incrementAndGet();
                LogEntry entry = new LogEntry(seq, key, delta);
                leader.apply(entry, false);
                wal.add(entry);
                writeCount.incrementAndGet();

                long deliverAt = System.currentTimeMillis() + delayMs;
                QueuedEntry qe = new QueuedEntry(entry, deliverAt);
                for (BlockingQueue<QueuedEntry> q : replicaQueues) {
                    q.offer(qe);
                }
            }).get();
        } catch (Exception e) {
            throw new RuntimeException("Write failed on shard " + shardId, e);
        }
    }

    private void runReplicator(Node replica, BlockingQueue<QueuedEntry> queue) {
        while (running) {
            try {
                QueuedEntry qe = queue.take();
                long waitMs = qe.deliverAtMillis() - System.currentTimeMillis();
                if (waitMs > 0) {
                    Thread.sleep(waitMs);
                }
                if (!replica.isAlive()) {
                    continue;
                }
                ThreadLocalRandom rand = ThreadLocalRandom.current();
                if (dropRate > 0 && rand.nextDouble() < dropRate) {
                    continue;
                }
                replica.apply(qe.entry(), disableDedup);
                if (dupRate > 0 && rand.nextDouble() < dupRate) {
                    replica.apply(qe.entry(), disableDedup);
                }
            } catch (InterruptedException e) {
                if (!running) break;
            }
        }
    }

    public void syncFromLeader() {
        List<LogEntry> snapshot;
        synchronized (wal) {
            snapshot = new ArrayList<>(wal);
        }
        for (Node replica : replicas) {
            if (!replica.isAlive()) continue;
            for (LogEntry entry : snapshot) {
                if (!replica.hasApplied(entry.seq())) {
                    replica.apply(entry, disableDedup);
                }
            }
        }
    }

    private static void busyWaitNanos(long nanos) {
        if (nanos <= 0) return;
        long end = System.nanoTime() + nanos;
        while (System.nanoTime() < end) {
            Thread.onSpinWait();
        }
    }

    public Node getLeader() {
        return leader;
    }

    public List<Node> getReplicas() {
        return replicas;
    }

    public Node getRandomAliveReplica() {
        List<Node> alive = new ArrayList<>();
        for (Node r : replicas) {
            if (r.isAlive()) alive.add(r);
        }
        if (alive.isEmpty()) return leader;
        return alive.get(ThreadLocalRandom.current().nextInt(alive.size()));
    }

    public long getWriteCount() {
        return writeCount.get();
    }

    public void setDelayMs(long delayMs) {
        this.delayMs = delayMs;
    }

    public void setDropRate(double dropRate) {
        this.dropRate = dropRate;
    }

    public void setDupRate(double dupRate) {
        this.dupRate = dupRate;
    }

    public void setDisableDedup(boolean disableDedup) {
        this.disableDedup = disableDedup;
    }

    public void setWorkNanos(long workNanos) {
        this.workNanos = workNanos;
    }

    public void shutdown() {
        running = false;
        writeExecutor.shutdownNow();
        for (Thread t : replicatorThreads) {
            t.interrupt();
        }
    }
}
