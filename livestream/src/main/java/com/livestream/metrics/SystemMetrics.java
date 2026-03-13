package com.livestream.metrics;

import com.livestream.concurrent.RoomCapacityManager;
import com.livestream.concurrent.StreamStateManager;
import com.livestream.service.impl.CommentServiceImpl;
import com.livestream.service.impl.VideoStreamServiceImpl;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;

/**
 * 自定义Prometheus指标
 *
 * 面试考点:
 * 1. Micrometer: 统一的度量API, 支持多种后端(Prometheus/Datadog/InfluxDB)
 * 2. Gauge: 瞬时值, 如当前在线人数/队列大小
 * 3. Counter: 单调递增计数, 如总请求数
 * 4. Timer: 延迟分布, 如接口响应时间
 * 5. 可观测性三大支柱: Metrics(指标) + Logging(日志) + Tracing(链路追踪)
 *
 * 访问: GET /actuator/prometheus 查看所有指标
 */
@Component
@RequiredArgsConstructor
public class SystemMetrics {

    private final MeterRegistry meterRegistry;
    private final RoomCapacityManager capacityManager;
    private final StreamStateManager stateManager;
    private final CommentServiceImpl commentService;
    private final VideoStreamServiceImpl videoStreamService;

    @PostConstruct
    public void registerMetrics() {
        // 活跃直播间数
        Gauge.builder("livestream.rooms.live.count",
                        stateManager, StreamStateManager::getTotalLiveRooms)
                .description("当前直播中的房间数")
                .register(meterRegistry);

        // 弹幕缓冲队列大小
        Gauge.builder("livestream.comment.buffer.size",
                        commentService, CommentServiceImpl::getBufferSize)
                .description("弹幕缓冲队列待写入数量")
                .register(meterRegistry);

        // SSE活跃连接数
        Gauge.builder("livestream.sse.connections",
                        videoStreamService,
                        svc -> ((Number) svc.getStats().get("totalConnections")).doubleValue())
                .description("SSE活跃视频流连接数")
                .register(meterRegistry);

        // 活跃直播间数(内存管理器)
        Gauge.builder("livestream.room.capacity.active",
                        capacityManager, RoomCapacityManager::getActiveRoomCount)
                .description("内存中维护容量的直播间数")
                .register(meterRegistry);
    }
}
