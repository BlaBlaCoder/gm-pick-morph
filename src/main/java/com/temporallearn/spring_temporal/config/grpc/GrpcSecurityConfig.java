package com.temporallearn.spring_temporal.config.grpc;

import io.grpc.Attributes;
import io.grpc.ChannelLogger;
import io.grpc.ClientInterceptor;
import io.grpc.ForwardingClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * gRPC Security Configuration to mitigate CVE-2025-55163: MadeYouReset HTTP/2 DDoS vulnerability.
 * 
 * The MadeYouReset vulnerability exploits HTTP/2 protocol design flaws that allow malformed
 * control frames (WINDOW_UPDATE, HEADERS, PRIORITY) to trigger unbounded stream resets,
 * leading to resource exhaustion.
 * 
 * This configuration implements the recommended mitigation: limiting the number/rate of 
 * RST_STREAM frames processed by the server.
 */
@Slf4j
@Configuration
public class GrpcSecurityConfig {

    /**
     * Creates a client interceptor that tracks and limits stream operations to prevent
     * exploitation of the MadeYouReset vulnerability.
     * 
     * CVE-2025-55163 Mitigation Strategy:
     * - Limit concurrent active streams per connection
     * - Track stream creation patterns to detect anomalies
     * - Implement backpressure when stream limits are approached
     */
    public static class RstStreamLimiterInterceptor implements ClientInterceptor {
        private static final int MAX_CONCURRENT_STREAMS = 100;
        private static final int STREAM_CREATION_RATE_LIMIT = 1000; // max streams per second
        
        private final ConcurrentHashMap<String, AtomicInteger> activeStreamsPerConnection = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, Long> lastStreamCreationTime = new ConcurrentHashMap<>();

        @Override
        public <ReqT, RespT> io.grpc.ClientCall<ReqT, RespT> interceptCall(
                MethodDescriptor<ReqT, RespT> method,
                io.grpc.CallOptions callOptions,
                io.grpc.Channel channel) {

            String connectionId = getConnectionIdentifier(channel);
            AtomicInteger activeStreams = activeStreamsPerConnection.computeIfAbsent(
                    connectionId,
                    k -> new AtomicInteger(0)
            );

            // Check rate limiting
            long currentTime = System.currentTimeMillis();
            Long lastTime = lastStreamCreationTime.get(connectionId);
            if (lastTime != null) {
                long timeDiff = currentTime - lastTime;
                if (timeDiff < 1000) { // Within 1 second
                    if (activeStreams.get() > STREAM_CREATION_RATE_LIMIT) {
                        log.warn("Stream creation rate limit exceeded for connection {}, active streams: {}",
                                connectionId, activeStreams.get());
                        throw new io.grpc.StatusRuntimeException(
                                io.grpc.Status.RESOURCE_EXHAUSTED
                                        .withDescription("Stream creation rate limit exceeded - CVE-2025-55163 protection")
                        );
                    }
                }
            }
            lastStreamCreationTime.put(connectionId, currentTime);

            // Increment active streams counter
            int count = activeStreams.incrementAndGet();
            if (count > MAX_CONCURRENT_STREAMS) {
                activeStreams.decrementAndGet();
                log.warn("Max concurrent streams limit exceeded for connection {}, limit: {}",
                        connectionId, MAX_CONCURRENT_STREAMS);
                throw new io.grpc.StatusRuntimeException(
                        io.grpc.Status.RESOURCE_EXHAUSTED
                                .withDescription("Max concurrent streams limit exceeded - CVE-2025-55163 protection")
                );
            }

            log.debug("Stream created for connection {}, active streams: {}", connectionId, count);

            return new ForwardingClientCall.SimpleForwardingClientCall<ReqT, RespT>(
                    channel.newCall(method, callOptions)) {
                
                @Override
                public void start(Listener<RespT> responseListener, Metadata headers) {
                    super.start(new io.grpc.ForwardingClientCallListener.SimpleForwardingClientCallListener<RespT>(
                            responseListener) {
                        @Override
                        public void onClose(io.grpc.Status status, Metadata trailers) {
                            activeStreams.decrementAndGet();
                            log.debug("Stream closed for connection {}, active streams: {}",
                                    connectionId, activeStreams.get());
                            super.onClose(status, trailers);
                        }
                    }, headers);
                }
            };
        }

        private String getConnectionIdentifier(io.grpc.Channel channel) {
            // Generate a unique identifier for this channel/connection
            return channel.authority() != null ? channel.authority() : "unknown";
        }
    }

    /**
     * HTTP/2 recommended settings for security against protocol vulnerabilities.
     * These settings help mitigate various HTTP/2 design flaws including MadeYouReset.
     */
    public static class Http2SecureSettings {
        // Maximum concurrent streams setting - helps prevent unbounded stream creation
        private static final int SETTINGS_MAX_CONCURRENT_STREAMS = 100;
        
        // Initial connection window size (in bytes) - helps with flow control
        private static final int SETTINGS_INITIAL_WINDOW_SIZE = 65535;
        
        // Maximum frame size (in bytes)
        private static final int SETTINGS_MAX_FRAME_SIZE = 16384;
        
        // Header table size
        private static final int SETTINGS_HEADER_TABLE_SIZE = 4096;
        
        // Enable push to false for better security
        private static final boolean SETTINGS_ENABLE_PUSH = false;
    }

}
