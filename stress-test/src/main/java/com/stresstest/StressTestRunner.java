package com.stresstest;

import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.stream.LongStream;

/**
 * LiveStream Pro 压力测试工具
 *
 * 纯Java 17实现, 无外部依赖
 * 编译: javac -d out src/main/java/com/stresstest/StressTestRunner.java
 * 运行: java -cp out com.stresstest.StressTestRunner [场景] [并发数] [总请求数] [baseUrl]
 *
 * 场景:
 *   login   - 登录接口压测
 *   room    - 获取直播间列表
 *   comment - 发弹幕(需要Token)
 *   gift    - 送礼物(需要Token, 测乐观锁/分布式锁)
 *   mixed   - 混合(70%读 + 20%弹幕 + 10%送礼)
 *
 * JUC考点:
 * - CyclicBarrier: 所有线程就绪后同时开始, 模拟真实并发冲击
 * - CountDownLatch: 等待所有请求完成
 * - LongAdder: 高并发计数器(比AtomicLong竞争少)
 * - ConcurrentLinkedQueue: 无锁收集延迟数据
 * - ThreadPoolExecutor: 控制并发线程数
 */
public class StressTestRunner {

    // HttpClient(Java 11+): 支持HTTP/2, 异步, 复用连接池
    private static final HttpClient HTTP_CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .version(HttpClient.Version.HTTP_1_1)
            .executor(Executors.newFixedThreadPool(50))  // Java 17兼容, 不用虚拟线程
            .build();

    // LongAdder: 高并发写比AtomicLong少CAS竞争
    private final LongAdder successCount = new LongAdder();
    private final LongAdder failCount    = new LongAdder();
    private final LongAdder totalCount   = new LongAdder();

    // 收集每次请求延迟(ms)
    private final ConcurrentLinkedQueue<Long> latencies = new ConcurrentLinkedQueue<>();

    private final String baseUrl;
    private final int    concurrency;
    private final int    totalReqs;
    private final String scenario;
    private volatile String authToken;

    public StressTestRunner(String scenario, int concurrency, int totalReqs, String baseUrl) {
        this.scenario    = scenario;
        this.concurrency = concurrency;
        this.totalReqs   = totalReqs;
        this.baseUrl     = baseUrl;
    }

    public static void main(String[] args) throws Exception {
        String scenario    = args.length > 0 ? args[0] : "mixed";
        int concurrency    = args.length > 1 ? Integer.parseInt(args[1]) : 100;
        int totalReqs      = args.length > 2 ? Integer.parseInt(args[2]) : 10000;
        String baseUrl     = args.length > 3 ? args[3] : "http://localhost:8080/api";

        printBanner(scenario, concurrency, totalReqs, baseUrl);
        new StressTestRunner(scenario, concurrency, totalReqs, baseUrl).run();
    }

    public void run() throws Exception {
        warmUp();
        long start = System.currentTimeMillis();
        runConcurrentTest();
        printStats(System.currentTimeMillis() - start);
    }

    // ── 预热: 注册+登录获取Token ──────────────────────────────────
    private void warmUp() {
        System.out.println("\n[预热] 获取测试Token...");
        try {
            post("/auth/register",
                    "{\"username\":\"stress_tester\",\"password\":\"pass123456\","
                    + "\"nickname\":\"压测Bot\",\"email\":\"stress@test.com\"}",
                    null);
        } catch (Exception ignored) { /* 用户已存在 */ }

        try {
            String resp = post("/auth/login",
                    "{\"username\":\"stress_tester\",\"password\":\"pass123456\"}", null);
            authToken = extractJson(resp, "accessToken");
            if (authToken != null) {
                System.out.println("[预热] Token获取成功: " + authToken.substring(0, 20) + "...");
            } else {
                System.out.println("[预热] Token获取失败, 仅测试无需认证的接口");
            }
        } catch (Exception e) {
            System.err.println("[预热] 登录失败: " + e.getMessage());
        }
    }

    // ── 并发压测核心 ──────────────────────────────────────────────
    /**
     * 面试考点:
     * CyclicBarrier(concurrency+1): 等所有线程+主线程都就绪才出发
     * barrierAction: 最后一个到达的线程执行(这里只是打印)
     * CountDownLatch: 等所有请求完成后统计
     */
    private void runConcurrentTest() throws Exception {
        ExecutorService pool = new ThreadPoolExecutor(
                concurrency, concurrency,
                0L, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(),
                r -> { Thread t = new Thread(r); t.setName("stress-" + t.getId()); return t; });

        CyclicBarrier startGate = new CyclicBarrier(concurrency + 1,
                () -> System.out.println("[压测] 所有线程就绪, 开始冲击!"));
        CountDownLatch doneLatch = new CountDownLatch(totalReqs);

        // 分配每个线程的请求数
        int perThread = totalReqs / concurrency;
        int remainder = totalReqs % concurrency;

        for (int t = 0; t < concurrency; t++) {
            final int threadId = t;
            final int myReqs   = perThread + (t < remainder ? 1 : 0);
            pool.submit(() -> {
                try {
                    startGate.await(10, TimeUnit.SECONDS);  // 等待所有线程就绪
                } catch (Exception e) {
                    return;
                }
                for (int i = 0; i < myReqs; i++) {
                    executeRequest(threadId, i);
                    doneLatch.countDown();
                }
            });
        }

        startGate.await(10, TimeUnit.SECONDS);  // 主线程到达, 触发所有线程同时出发

        boolean finished = doneLatch.await(5, TimeUnit.MINUTES);
        if (!finished) System.out.println("[警告] 超时未完成全部请求");
        pool.shutdownNow();
    }

    // ── 执行单次请求 ──────────────────────────────────────────────
    private void executeRequest(int threadId, int reqIdx) {
        long start = System.nanoTime();
        try {
            switch (scenario) {
                case "login"   -> doLogin();
                case "room"    -> doGetRooms();
                case "comment" -> doComment(threadId, reqIdx);
                case "gift"    -> doGift(threadId, reqIdx);
                default        -> doMixed(threadId, reqIdx);
            }
            successCount.increment();
        } catch (Exception e) {
            failCount.increment();
        } finally {
            latencies.offer((System.nanoTime() - start) / 1_000_000L);
            totalCount.increment();
            long n = totalCount.sum();
            if (n % 1000 == 0) {
                System.out.printf("[进度] %d/%d  成功率=%.1f%%\n",
                        n, totalReqs, 100.0 * successCount.sum() / n);
            }
        }
    }

    // ── 场景实现 ──────────────────────────────────────────────────
    private void doLogin()                       throws Exception { post("/auth/login", "{\"username\":\"streamer1\",\"password\":\"password123\"}", null); }
    private void doGetRooms()                    throws Exception { get("/rooms/list?page=1&size=20", null); }
    private void doComment(int tid, int rid)     throws Exception { post("/comments/send", "{\"roomId\":1,\"content\":\"压测弹幕" + tid + "-" + rid + "\"}", authToken); }
    private void doGift(int tid, int rid)        throws Exception {
        String key = "stress-" + tid + "-" + rid + "-" + System.nanoTime();
        post("/gifts/send", "{\"roomId\":1,\"giftId\":1,\"count\":1,\"idempotentKey\":\"" + key + "\"}", authToken);
    }
    private void doMixed(int tid, int rid) throws Exception {
        int r = (tid * 31 + rid) % 100;
        if      (r < 70) doGetRooms();
        else if (r < 90) doComment(tid, rid);
        else             doGift(tid, rid);
    }

    // ── HTTP工具 ──────────────────────────────────────────────────
    private String get(String path, String token) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .timeout(Duration.ofSeconds(10)).GET();
        if (token != null) b.header("Authorization", "Bearer " + token);
        HttpResponse<String> resp = HTTP_CLIENT.send(b.build(), HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() >= 400) throw new IOException("HTTP " + resp.statusCode());
        return resp.body();
    }

    private String post(String path, String body, String token) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + path))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        if (token != null) b.header("Authorization", "Bearer " + token);
        HttpResponse<String> resp = HTTP_CLIENT.send(b.build(), HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() >= 400) throw new IOException("HTTP " + resp.statusCode());
        return resp.body();
    }

    /** 极简JSON字段提取 (不依赖Jackson) */
    private String extractJson(String json, String field) {
        String needle = "\"" + field + "\":\"";
        int s = json.indexOf(needle);
        if (s < 0) return null;
        s += needle.length();
        int e = json.indexOf("\"", s);
        return e < 0 ? null : json.substring(s, e);
    }

    // ── 统计输出 ──────────────────────────────────────────────────
    private void printStats(long durationMs) {
        long succ  = successCount.sum();
        long fail  = failCount.sum();
        long total = succ + fail;
        long[] lat = latencies.stream().mapToLong(Long::longValue).sorted().toArray();

        System.out.println("\n" + "=".repeat(60));
        System.out.printf("总请求   : %d\n", total);
        System.out.printf("成功     : %d (%.2f%%)\n", succ,  100.0 * succ  / Math.max(1, total));
        System.out.printf("失败     : %d (%.2f%%)\n", fail, 100.0 * fail / Math.max(1, total));
        System.out.printf("耗时     : %d ms\n", durationMs);
        System.out.printf("QPS      : %.1f req/s\n", 1000.0 * total / Math.max(1, durationMs));
        if (lat.length > 0) {
            System.out.printf("延迟 p50 : %d ms\n", pct(lat, 50));
            System.out.printf("延迟 p90 : %d ms\n", pct(lat, 90));
            System.out.printf("延迟 p95 : %d ms\n", pct(lat, 95));
            System.out.printf("延迟 p99 : %d ms\n", pct(lat, 99));
            System.out.printf("延迟 max : %d ms\n", lat[lat.length - 1]);
            System.out.printf("延迟 avg : %.1f ms\n", LongStream.of(lat).average().orElse(0));
        }
        System.out.println("=".repeat(60));
        printHistogram(lat);
    }

    private long pct(long[] sorted, int p) {
        int idx = (int) Math.ceil(p / 100.0 * sorted.length) - 1;
        return sorted[Math.max(0, Math.min(idx, sorted.length - 1))];
    }

    private void printHistogram(long[] lat) {
        if (lat.length == 0) return;
        long[] buckets  = {10, 50, 100, 200, 500, 1000, 2000, Long.MAX_VALUE};
        String[] labels = {"<10ms","<50ms","<100ms","<200ms","<500ms","<1s","<2s","≥2s"};
        long[] cnt = new long[buckets.length];
        for (long l : lat)
            for (int i = 0; i < buckets.length; i++)
                if (l < buckets[i]) { cnt[i]++; break; }

        System.out.println("\n延迟分布:");
        long max = LongStream.of(cnt).max().orElse(1);
        for (int i = 0; i < labels.length; i++) {
            int bar = (int)(40.0 * cnt[i] / max);
            System.out.printf("  %-7s |%-40s| %d\n", labels[i], "#".repeat(bar), cnt[i]);
        }
    }

    private static void printBanner(String sc, int c, int n, String url) {
        System.out.println("=".repeat(60));
        System.out.println("LiveStream Pro  压力测试工具");
        System.out.println("场景=" + sc + "  并发=" + c + "  总请求=" + n);
        System.out.println("目标=" + url);
        System.out.println("=".repeat(60));
    }
}
