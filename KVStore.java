import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;

public class KVStore {
    public static final int SHARD_COUNT = 4;
    public static final int REPLICA_COUNT = 2;
    public static final int HOT_SUBKEYS = 4;

    private final List<Shard> shards = new ArrayList<>();
    private final Set<String> hotKeys = ConcurrentHashMap.newKeySet();
    private volatile boolean hotSplit = false;

    public KVStore() {
        for (int i = 0; i < SHARD_COUNT; i++) {
            shards.add(new Shard(i, REPLICA_COUNT));
        }
    }

    private Shard shardFor(String key) {
        int idx = Math.floorMod(key.hashCode(), SHARD_COUNT);
        return shards.get(idx);
    }

    public void incr(String key, long delta) {
        String actualKey = key;
        if (hotSplit && hotKeys.contains(key)) {
            int sub = ThreadLocalRandom.current().nextInt(HOT_SUBKEYS);
            actualKey = key + "#" + sub;
        }
        shardFor(actualKey).incr(actualKey, delta);
    }

    public long get(String key) {
        return get(key, false);
    }

    public long get(String key, boolean fromLeader) {
        if (hotSplit && hotKeys.contains(key)) {
            long sum = readRaw(key, fromLeader);
            for (int i = 0; i < HOT_SUBKEYS; i++) {
                sum += readRaw(key + "#" + i, fromLeader);
            }
            return sum;
        }
        return readRaw(key, fromLeader);
    }

    private long readRaw(String rawKey, boolean fromLeader) {
        Shard shard = shardFor(rawKey);
        Node node = fromLeader ? shard.getLeader() : shard.getRandomAliveReplica();
        return node.get(rawKey);
    }

    public List<Map.Entry<String, Long>> topN(int n) {
        return topN(n, false, -1);
    }

    public List<Map.Entry<String, Long>> topNFromLeader(int n) {
        return topN(n, true, -1);
    }

    public List<Map.Entry<String, Long>> topNFromReplica(int n, int replicaIndex) {
        return topN(n, false, replicaIndex);
    }

    private List<Map.Entry<String, Long>> topN(int n, boolean fromLeader, int replicaIndex) {
        Map<String, Long> merged = new HashMap<>();
        for (Shard shard : shards) {
            Node node;
            if (fromLeader) {
                node = shard.getLeader();
            } else if (replicaIndex >= 0) {
                node = shard.getReplicas().get(replicaIndex);
            } else {
                node = shard.getRandomAliveReplica();
            }
            for (Map.Entry<String, Long> e : node.snapshot().entrySet()) {
                String logicalKey = stripSubkey(e.getKey());
                merged.merge(logicalKey, e.getValue(), Long::sum);
            }
        }
        return merged.entrySet().stream()
                .sorted((a, b) -> {
                    int cmp = Long.compare(b.getValue(), a.getValue());
                    return cmp != 0 ? cmp : a.getKey().compareTo(b.getKey());
                })
                .limit(n)
                .toList();
    }

    private static String stripSubkey(String rawKey) {
        int idx = rawKey.indexOf('#');
        return idx >= 0 ? rawKey.substring(0, idx) : rawKey;
    }

    public boolean allReplicasConsistent() {
        for (Shard shard : shards) {
            Map<String, Long> leaderMap = shard.getLeader().snapshot();
            for (Node replica : shard.getReplicas()) {
                if (!leaderMap.equals(replica.snapshot())) {
                    return false;
                }
            }
        }
        return true;
    }

    public void syncAllFromLeader() {
        for (Shard shard : shards) {
            shard.syncFromLeader();
        }
    }

    public long[] getShardWriteCounts() {
        long[] counts = new long[SHARD_COUNT];
        for (int i = 0; i < SHARD_COUNT; i++) {
            counts[i] = shards.get(i).getWriteCount();
        }
        return counts;
    }

    public List<Shard> getShards() {
        return shards;
    }

    public void addHotKey(String key) {
        hotKeys.add(key);
    }

    public void setHotSplit(boolean hotSplit) {
        this.hotSplit = hotSplit;
    }

    public void setDelayMs(long delayMs) {
        shards.forEach(s -> s.setDelayMs(delayMs));
    }

    public void setDropRate(double dropRate) {
        shards.forEach(s -> s.setDropRate(dropRate));
    }

    public void setDupRate(double dupRate) {
        shards.forEach(s -> s.setDupRate(dupRate));
    }

    public void setDisableDedup(boolean disableDedup) {
        shards.forEach(s -> s.setDisableDedup(disableDedup));
    }

    public void setWorkNanos(long workNanos) {
        shards.forEach(s -> s.setWorkNanos(workNanos));
    }

    public void shutdown() {
        shards.forEach(Shard::shutdown);
    }
}
