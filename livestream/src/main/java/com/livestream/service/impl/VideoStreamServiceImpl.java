package com.livestream.service.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 视频流服务 (SSE模拟)
 *
 * 面试考点:
 * 1. SSE vs WebSocket:
 *    - SSE: HTTP/1.1单向推送, text/event-stream, 自动重连, 实现简单
 *    - WebSocket: 全双工, 需要协议升级, 更灵活
 *    - 视频推送选SSE: 服务端单向推, 无需客户端发数据
 *
 * 2. CopyOnWriteArrayList: 读多写少的线程安全列表
 *    - 读操作: 直接读, 无锁, 性能高
 *    - 写操作: 复制整个数组, 开销大
 *    - 适合: 连接注册/注销(写少) + 广播遍历(读多)
 *
 * 3. AtomicBoolean保证清理只执行一次 (防止onCompletion/onTimeout/onError同时触发)
 *
 * 4. 长连接Tomcat线程占用: 每个SSE连接阻塞一个Tomcat线程
 *    生产优化: 使用Netty/Reactor模型(非阻塞IO), 单线程处理数千连接
 *
 * 注: 真实HLS流: 视频编码→切片(TS文件)→m3u8索引→CDN→客户端拉取
 *     本项目用SSE模拟chunk推送, 演示长连接管理
 */
@Slf4j
@Service
public class VideoStreamServiceImpl {

    @Value("${livestream.video.chunk-interval-ms:100}")
    private long chunkIntervalMs;

    @Value("${livestream.video.chunk-size-kb:64}")
    private int chunkSizeKb;

    /** 活跃的SSE连接: roomId -> 连接列表 */
    private final ConcurrentHashMap<Long, CopyOnWriteArrayList<SseEmitter>> roomEmitters
            = new ConcurrentHashMap<>();

    private final AtomicLong totalConnections = new AtomicLong(0);
    private final AtomicLong totalBytesSent = new AtomicLong(0);

    private final ExecutorService videoStreamExecutor;

    @Autowired
    public VideoStreamServiceImpl(@Qualifier("videoStreamExecutor") ExecutorService videoStreamExecutor) {
        this.videoStreamExecutor = videoStreamExecutor;
    }

    /**
     * 创建SSE连接
     * 面试: SseEmitter的timeout设多少?
     * - 0: 永不超时(需要心跳机制检测死连接)
     * - 设置具体值: 到期后Spring自动complete, 客户端EventSource自动重连
     */
    public SseEmitter subscribeStream(Long roomId, Long userId) {
        SseEmitter emitter = new SseEmitter(30 * 60 * 1000L);  // 30分钟
        totalConnections.incrementAndGet();

        // AtomicBoolean确保清理逻辑只执行一次
        // 面试: 为什么需要? onCompletion和onTimeout可能同时触发
        AtomicBoolean cleaned = new AtomicBoolean(false);
        Runnable cleanup = () -> {
            if (cleaned.compareAndSet(false, true)) {
                removeEmitter(roomId, emitter);
                totalConnections.decrementAndGet();
                log.debug("[SSE] 连接关闭: roomId={}, userId={}, remaining={}",
                        roomId, userId, totalConnections.get());
            }
        };

        emitter.onCompletion(cleanup);
        emitter.onTimeout(cleanup);
        emitter.onError(e -> cleanup.run());

        // 注册连接
        roomEmitters.computeIfAbsent(roomId, k -> new CopyOnWriteArrayList<>()).add(emitter);

        // 发送连接确认事件
        try {
            emitter.send(SseEmitter.event()
                    .name("connected")
                    .data(Map.of("roomId", roomId, "message", "视频流连接成功",
                            "chunkIntervalMs", chunkIntervalMs)));
        } catch (IOException e) {
            cleanup.run();
            return emitter;
        }

        // 异步推送视频块
        videoStreamExecutor.submit(() -> streamVideo(roomId, userId, emitter));

        log.info("[SSE] 新连接: roomId={}, userId={}, total={}",
                roomId, userId, totalConnections.get());
        return emitter;
    }

    /**
     * 模拟视频块推送
     * 面试: 真实视频流流程?
     * 推流端: OBS → RTMP → 流媒体服务器(SRS/ZLMediaKit)
     * 拉流端: 流媒体服务器 → HLS切片(TS+m3u8) → CDN → 浏览器/播放器
     */
    private void streamVideo(Long roomId, Long userId, SseEmitter emitter) {
        long chunkSeq = 0;
        Random rng = new Random();

        while (!Thread.currentThread().isInterrupted()) {
            try {
                byte[] chunk = generateVideoChunk(chunkSeq, rng);

                emitter.send(SseEmitter.event()
                        .name("chunk")
                        .id(String.valueOf(chunkSeq))
                        .data(Map.of(
                                "seq", chunkSeq,
                                "size", chunk.length,
                                "pts", System.currentTimeMillis(),
                                // 实际生产不会Base64, 这里仅模拟
                                "data", Base64.getEncoder().encodeToString(chunk)
                        )));

                totalBytesSent.addAndGet(chunk.length);
                chunkSeq++;

                // 每100个chunk发一次心跳, 防止连接被中间件(nginx/lb)因空闲超时断开
                if (chunkSeq % 100 == 0) {
                    emitter.send(SseEmitter.event().name("heartbeat")
                            .data(Map.of("ts", System.currentTimeMillis())));
                }

                Thread.sleep(chunkIntervalMs);

            } catch (IOException e) {
                // 客户端断开 (正常情况)
                log.debug("[SSE] 客户端断开: roomId={}, userId={}", roomId, userId);
                break;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();  // 恢复中断标志
                break;
            }
        }
    }

    /**
     * 广播事件给直播间所有SSE连接 (如礼物特效通知)
     */
    public void broadcastEvent(Long roomId, String eventName, Object data) {
        CopyOnWriteArrayList<SseEmitter> emitters = roomEmitters.get(roomId);
        if (emitters == null || emitters.isEmpty()) return;

        // 收集失效连接, 遍历后统一移除
        List<SseEmitter> dead = new ArrayList<>();
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().name(eventName).data(data));
            } catch (IOException e) {
                dead.add(emitter);
            }
        }
        if (!dead.isEmpty()) emitters.removeAll(dead);
    }

    public Map<String, Object> getStats() {
        int totalEmitters = roomEmitters.values().stream().mapToInt(List::size).sum();
        return Map.of(
                "activeRooms", roomEmitters.size(),
                "totalConnections", totalConnections.get(),
                "activeEmitters", totalEmitters,
                "totalBytesSentMB", totalBytesSent.get() / (1024 * 1024)
        );
    }

    private void removeEmitter(Long roomId, SseEmitter emitter) {
        roomEmitters.compute(roomId, (k, list) -> {
            if (list == null) return null;
            list.remove(emitter);
            return list.isEmpty() ? null : list;  // 空列表直接从Map移除
        });
    }

    private byte[] generateVideoChunk(long seq, Random rng) {
        // 模拟视频切片数据 (真实是H.264/H.265编码的NALU)
        byte[] data = new byte[Math.min(chunkSizeKb * 1024, 4096)]; // 压测时限制大小
        rng.nextBytes(data);
        return data;
    }
}
