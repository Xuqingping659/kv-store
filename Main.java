import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;

public class Main {
    public static void main(String[] args) throws Exception {
        String target = args.length > 0 ? args[0].toUpperCase() : "ALL";
        switch (target) {
            case "E1" -> runE1();
            case "E2" -> runE2();
            case "E3" -> runE3();
            case "E4" -> runE4();
            case "E5" -> runE5();
            case "ALL" -> {
                runE1();
                System.out.println();
                runE2();
                System.out.println();
                runE3();
                System.out.println();
                runE4();
                System.out.println();
                runE5();
            }
            default -> System.out.println("用法: java Main [E1|E2|E3|E4|E5|ALL]");
        }
    }

    private static void runE1() throws Exception {
        System.out.println("================ E1: 异步复制与最终一致性 ================");
        System.out.println("【预测】复制延迟设为 500ms。写入期间立即从副本读取 Top-5，将读到旧排名（落后于 Leader）；");
        System.out.println("       停止写入并等待复制完成后，所有副本与 Leader 状态完全一致。");

        KVStore store = new KVStore();
        store.setWorkNanos(0);
        store.setDelayMs(500);

        System.out.println("\n【运行与故障注入】注入 delayMs=500ms，先写入初始分数并等待同步，再写入第二批加分...");
        for (int i = 1; i <= 10; i++) {
            store.incr("player" + i, i * 10L);
        }
        Thread.sleep(700);

        // 第二批写入：让 player1~3 反超成为前三名
        store.incr("player1", 500);
        store.incr("player2", 450);
        store.incr("player3", 400);

        List<Map.Entry<String, Long>> leaderDuring = store.topNFromLeader(5);
        List<Map.Entry<String, Long>> replicaDuring = store.topNFromReplica(5, 0);

        System.out.println("\n【实际结果】");
        System.out.println("  写入刚完成时 Leader  Top-5: " + formatTopN(leaderDuring));
        System.out.println("  写入刚完成时 Replica Top-5: " + formatTopN(replicaDuring));
        System.out.println("  此时副本是否落后(读到旧值): " + !leaderDuring.equals(replicaDuring));

        Thread.sleep(700);
        List<Map.Entry<String, Long>> leaderAfter = store.topNFromLeader(5);
        List<Map.Entry<String, Long>> replicaAfter = store.topNFromReplica(5, 0);
        System.out.println("  停写等待 700ms 后 Leader  Top-5: " + formatTopN(leaderAfter));
        System.out.println("  停写等待 700ms 后 Replica Top-5: " + formatTopN(replicaAfter));
        System.out.println("  所有分片的所有副本是否与 Leader 一致: " + store.allReplicasConsistent());

        System.out.println("\n【解释】");
        System.out.println("  - 违反了强一致性(线性一致): 客户端在写入 ACK 后立即读副本，看到了更新前的旧排名。");
        System.out.println("  - 最终一致性仍然成立: 停止写入后经过复制延迟窗口，所有副本自动收敛到与 Leader 一致。");
        System.out.println("  - 取舍: Leader 写本地即返回 ACK，用短暂陈旧读换取低写延迟和高吞吐，符合游戏排行榜场景。");
        store.shutdown();
    }

    private static void runE2() throws Exception {
        System.out.println("================ E2: 热点分片对比 ================");
        System.out.println("【预测】80% 写入集中在 3 个热门玩家。关闭 hotSplit 时，热门玩家所在分片写入量高度倾斜、");
        System.out.println("       单线程执行器排队严重、总耗时较长；开启 hotSplit 后，写入均匀分散到 4 个分片，总耗时显著下降。");

        int totalWrites = 4000;
        int threads = 8;

        System.out.println("\n【运行与故障注入】构造 80% 热点倾斜负载 (" + totalWrites + " 次写入, " + threads + " 并发线程)...");
        long[] countsOff;
        long timeOff;
        long top1ScoreOff;
        {
            KVStore store = new KVStore();
            store.setHotSplit(false);
            store.addHotKey("hotA");
            store.addHotKey("hotB");
            store.addHotKey("hotC");
            timeOff = runHotWorkload(store, totalWrites, threads);
            countsOff = store.getShardWriteCounts();
            top1ScoreOff = store.topNFromLeader(1).get(0).getValue();
            store.shutdown();
        }

        long[] countsOn;
        long timeOn;
        long top1ScoreOn;
        {
            KVStore store = new KVStore();
            store.setHotSplit(true);
            store.addHotKey("hotA");
            store.addHotKey("hotB");
            store.addHotKey("hotC");
            timeOn = runHotWorkload(store, totalWrites, threads);
            countsOn = store.getShardWriteCounts();
            top1ScoreOn = store.topNFromLeader(1).get(0).getValue();
            store.shutdown();
        }

        System.out.println("\n【实际结果】");
        System.out.println("  hotSplit=false -> 各分片写入量: " + Arrays.toString(countsOff)
                + ", 总耗时: " + timeOff + " ms, Top-1 分数: " + top1ScoreOff);
        System.out.println("  hotSplit=true  -> 各分片写入量: " + Arrays.toString(countsOn)
                + ", 总耗时: " + timeOn + " ms, Top-1 分数: " + top1ScoreOn);
        System.out.printf("  加速比: %.2fx%n", (double) timeOff / Math.max(1, timeOn));

        System.out.println("\n【解释】");
        System.out.println("  - 未拆分时，普通哈希分片无法缓解单 key 热点，热门玩家所在分片成为瓶颈。");
        System.out.println("  - 开启热点拆分后，hotA/B/C 被拆为 #0..3 均匀落到 4 个分片，并行处理使吞吐显著提升。");
        System.out.println("  - 取舍: 读路径(get / topN)需要跨分片拉取并合并所有子 key 求和，以增加读复杂度换取写扩展性。");
    }

    private static long runHotWorkload(KVStore store, int totalWrites, int threads) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch latch = new CountDownLatch(threads);
        int perThread = totalWrites / threads;

        long start = System.nanoTime();
        for (int t = 0; t < threads; t++) {
            pool.submit(() -> {
                try {
                    ThreadLocalRandom rand = ThreadLocalRandom.current();
                    for (int i = 0; i < perThread; i++) {
                        double p = rand.nextDouble();
                        String key;
                        if (p < 0.60) {
                            key = "hotA";
                        } else if (p < 0.75) {
                            key = "hotB";
                        } else if (p < 0.80) {
                            key = "hotC";
                        } else {
                            key = "user" + rand.nextInt(20);
                        }
                        store.incr(key, 1);
                    }
                } finally {
                    latch.countDown();
                }
            });
        }
        latch.await();
        long elapsedMs = (System.nanoTime() - start) / 1_000_000L;
        pool.shutdownNow();
        return elapsedMs;
    }

    private static void runE3() throws Exception {
        System.out.println("================ E3: 故障注入与去重检查 ================");
        System.out.println("【预测】");
        System.out.println("  Part A (正常去重): 注入丢包(20%)、重复投递(30%)、杀掉副本1再重启，同步前副本数据落后，");
        System.out.println("         调用 syncFromLeader() 后所有副本与 Leader 完全一致。");
        System.out.println("  Part B (关闭去重): 设 disableDedup=true 重跑，重复投递导致累加被重复执行，");
        System.out.println("         副本分数偏大，与 Leader 永久不一致。");

        System.out.println("\n【运行与故障注入】");
        // Part A: 正常去重
        KVStore storeA = new KVStore();
        storeA.setWorkNanos(0);
        storeA.setDelayMs(30);
        storeA.setDropRate(0.2);
        storeA.setDupRate(0.3);
        storeA.setDisableDedup(false);

        runFaultyWrites(storeA);
        long leaderScoreA = storeA.get("alice", true);
        long rep1BeforeA = storeA.getShards().stream().mapToLong(s -> s.getReplicas().get(1).get("alice")).sum();
        storeA.syncAllFromLeader();
        long rep0AfterA = storeA.getShards().stream().mapToLong(s -> s.getReplicas().get(0).get("alice")).sum();
        long rep1AfterA = storeA.getShards().stream().mapToLong(s -> s.getReplicas().get(1).get("alice")).sum();
        boolean consistentA = storeA.allReplicasConsistent();
        storeA.shutdown();

        // Part B: 关闭去重
        KVStore storeB = new KVStore();
        storeB.setWorkNanos(0);
        storeB.setDelayMs(30);
        storeB.setDropRate(0.2);
        storeB.setDupRate(0.3);
        storeB.setDisableDedup(true);

        runFaultyWrites(storeB);
        long leaderScoreB = storeB.get("alice", true);
        storeB.syncAllFromLeader();
        long rep0AfterB = storeB.getShards().stream().mapToLong(s -> s.getReplicas().get(0).get("alice")).sum();
        long rep1AfterB = storeB.getShards().stream().mapToLong(s -> s.getReplicas().get(1).get("alice")).sum();
        boolean consistentB = storeB.allReplicasConsistent();
        storeB.shutdown();

        System.out.println("\n【实际结果】");
        System.out.println("  Part A (disableDedup=false):");
        System.out.println("    同步前 -> Leader(alice)=" + leaderScoreA + ", Replica1(alice)=" + rep1BeforeA);
        System.out.println("    同步后 -> Leader(alice)=" + leaderScoreA + ", Replica0(alice)=" + rep0AfterA
                + ", Replica1(alice)=" + rep1AfterA + ", 全部一致=" + consistentA);
        System.out.println("  Part B (disableDedup=true):");
        System.out.println("    同步后 -> Leader(alice)=" + leaderScoreB + ", Replica0(alice)=" + rep0AfterB
                + ", Replica1(alice)=" + rep1AfterB + ", 全部一致=" + consistentB);

        System.out.println("\n【解释】");
        System.out.println("  - Part A 仍然正确: 累加操作本身不幂等，但副本通过 seq 集合去重保证每条日志至多应用一次，");
        System.out.println("    配合 syncFromLeader 补齐丢包和宕机期间遗漏的日志，最终一致性成立。");
        System.out.println("  - Part B 违反了最终一致性: 删掉去重检查后，重复投递的 delta 被多次累加，副本分数虚高，");
        System.out.println("    且无法通过补齐恢复，导致副本与 Leader 永久发散。");
    }

    private static void runFaultyWrites(KVStore store) throws Exception {
        for (int i = 0; i < 50; i++) {
            store.incr("alice", 10);
            store.incr("bob", 5);
        }
        // 杀掉所有分片的 Replica 1
        store.getShards().forEach(s -> s.getReplicas().get(1).kill());
        for (int i = 0; i < 50; i++) {
            store.incr("alice", 10);
            store.incr("bob", 5);
        }
        Thread.sleep(150);
        // 重启 Replica 1
        store.getShards().forEach(s -> s.getReplicas().get(1).restart());
    }

    private static void runE4() throws Exception {
        System.out.println("================ E4: 时钟回拨对照（物理时间戳 LWW vs 逻辑 seq） ================");
        System.out.println("【预测】先写入 +100（物理时间 t=1000s），随后发生 60s 时钟回拨，再写入 +50（物理时间 t=940s）。");
        System.out.println("       物理时间戳 LWW 对照组会因 t2 < t1 丢弃第二次写入；本系统仅依赖逻辑递增 seq，最终准确得到 150。");

        System.out.println("\n【运行与故障注入】注入 60s NTP 时钟回拨（t1=1000s -> t2=940s）...");
        // 对照组：基于物理时间戳的 LWW 覆盖写模型
        long lwwTs = -1;
        long lwwVal = 0;
        long t1 = 1000L;
        long t2 = 940L; // 时钟回拨 60 秒
        if (t1 >= lwwTs) { lwwTs = t1; lwwVal = 100; }
        if (t2 >= lwwTs) { lwwTs = t2; lwwVal = 150; } // 被回拨时间戳拒绝

        // 本系统：分片 Leader 分配逻辑 seq，不依赖物理时钟
        KVStore store = new KVStore();
        store.setWorkNanos(0);
        store.setDelayMs(20);
        store.incr("clock_player", 100);
        store.incr("clock_player", 50);
        Thread.sleep(100);
        long leaderVal = store.get("clock_player", true);
        long rep0Val = store.getShards().stream().mapToLong(s -> s.getReplicas().get(0).get("clock_player")).sum();
        boolean consistent = store.allReplicasConsistent();
        store.shutdown();

        System.out.println("\n【实际结果】");
        System.out.println("  对照组 (物理时钟 LWW) -> 最终分数: " + lwwVal + " (期望 150，第二次写入被丢弃)");
        System.out.println("  本系统 (逻辑 seq 累加) -> Leader=" + leaderVal + ", Replica0=" + rep0Val
                + ", 全部一致=" + consistent);

        System.out.println("\n【解释】");
        System.out.println("  - 物理时钟存在漂移与 NTP 回拨，按物理时间戳排序会导致新写入被旧值覆盖。");
        System.out.println("  - 本系统由分片 Leader 使用 AtomicLong 分配逻辑递增 seq，彻底避免时钟回拨影响。");
    }

    private static void runE5() throws Exception {
        System.out.println("================ E5: Leader 已 ACK 未复制即宕机（W=1 丢数据边界） ================");
        System.out.println("【预测】复制延迟设为 500ms。向 charlie 写入 5 次 +10 均立即返回 ACK（Leader=50）；");
        System.out.println("       若在日志送达副本前 Leader 突然宕机，两个副本本地均为 0，已确认的 50 分永久丢失。");

        System.out.println("\n【运行与故障注入】delayMs=500ms，写入 5 次 +10 拿到 ACK 后立即停止复制模拟 Leader 宕机...");
        KVStore store = new KVStore();
        store.setWorkNanos(0);
        store.setDelayMs(500);

        int ackCount = 0;
        for (int i = 0; i < 5; i++) {
            store.incr("charlie", 10);
            ackCount++;
        }
        long leaderBeforeCrash = store.get("charlie", true);
        // 在 500ms 延迟日志送达前模拟 Leader 宕机（停止复制线程）
        store.shutdown();
        long rep0AfterCrash = store.getShards().stream().mapToLong(s -> s.getReplicas().get(0).get("charlie")).sum();
        long rep1AfterCrash = store.getShards().stream().mapToLong(s -> s.getReplicas().get(1).get("charlie")).sum();

        System.out.println("\n【实际结果】");
        System.out.println("  客户端已收到 ACK 次数: " + ackCount + " (写入前 Leader(charlie)=" + leaderBeforeCrash + ")");
        System.out.println("  Leader 宕机后副本状态: Replica0(charlie)=" + rep0AfterCrash
                + ", Replica1(charlie)=" + rep1AfterCrash);
        System.out.println("  已确认写入丢失量: " + (leaderBeforeCrash - Math.max(rep0AfterCrash, rep1AfterCrash)) + " 分");

        System.out.println("\n【解释】");
        System.out.println("  - 违反单点容错持久性: W=1 异步主写仅保证 Leader 本地写入即 ACK，未复制到副本前宕机必丢数据。");
        System.out.println("  - 设计取舍: 游戏排行榜可容忍极小概率丢失几百毫秒加分，以换取低写延迟；金融记账则应改用同步多数派。");
    }

    private static String formatTopN(List<Map.Entry<String, Long>> list) {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < list.size(); i++) {
            if (i > 0) sb.append(", ");
            sb.append(list.get(i).getKey()).append("=").append(list.get(i).getValue());
        }
        return sb.append("]").toString();
    }
}
