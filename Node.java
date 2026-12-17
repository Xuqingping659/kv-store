import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class Node {
    private final String id;
    private volatile boolean alive = true;
    private final ConcurrentHashMap<String, Long> data = new ConcurrentHashMap<>();
    private final Set<Long> appliedSeqs = ConcurrentHashMap.newKeySet();

    public Node(String id) {
        this.id = id;
    }

    public String getId() {
        return id;
    }

    public boolean isAlive() {
        return alive;
    }

    public void kill() {
        this.alive = false;
    }

    public void restart() {
        this.alive = true;
    }

    public boolean hasApplied(long seq) {
        return appliedSeqs.contains(seq);
    }

    public boolean apply(LogEntry entry, boolean disableDedup) {
        if (!alive) {
            return false;
        }
        if (!disableDedup) {
            if (!appliedSeqs.add(entry.seq())) {
                return false;
            }
            data.merge(entry.key(), entry.delta(), Long::sum);
            return true;
        }
        data.merge(entry.key(), entry.delta(), Long::sum);
        appliedSeqs.add(entry.seq());
        return true;
    }

    public long get(String key) {
        return data.getOrDefault(key, 0L);
    }

    public Map<String, Long> snapshot() {
        return new HashMap<>(data);
    }
}
