package com.pedidos360.analytics.config;

import com.pedidos360.analytics.websocket.AnalyticsWebSocketHandler;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;

@Configuration
@EnableWebSocket
public class WebSocketConfig implements WebSocketConfigurer {

    private final AnalyticsWebSocketHandler analyticsWebSocketHandler;

    public WebSocketConfig(AnalyticsWebSocketHandler analyticsWebSocketHandler) {
        this.analyticsWebSocketHandler = analyticsWebSocketHandler;
    }

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        registry.addHandler(analyticsWebSocketHandler, "/ws/analytics")
                .setAllowedOriginPatterns("*");
    }
}
