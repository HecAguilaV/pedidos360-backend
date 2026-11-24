package com.pedidos360.analytics.websocket;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pedidos360.analytics.model.AnalyticsMetricsSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

@Component
public class AnalyticsWebSocketHandler extends TextWebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(AnalyticsWebSocketHandler.class);

    private final Set<WebSocketSession> sessions = ConcurrentHashMap.newKeySet();
    private final ObjectMapper objectMapper;
    private volatile Supplier<AnalyticsMetricsSnapshot> snapshotSupplier;

    public AnalyticsWebSocketHandler(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public void setSnapshotSupplier(Supplier<AnalyticsMetricsSnapshot> snapshotSupplier) {
        this.snapshotSupplier = snapshotSupplier;
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        sessions.add(session);
        log.debug("WebSocket analytics session connected: {}", session.getId());
        if (snapshotSupplier != null) {
            sendToSession(session, snapshotSupplier.get());
        }
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        sessions.remove(session);
    }

    public void broadcast(AnalyticsMetricsSnapshot snapshot) {
        if (sessions.isEmpty()) {
            return;
        }
        String payload;
        try {
            payload = objectMapper.writeValueAsString(snapshot);
        } catch (Exception ex) {
            log.warn("Could not serialize analytics snapshot: {}", ex.getMessage());
            return;
        }
        TextMessage message = new TextMessage(payload);
        for (WebSocketSession session : sessions) {
            if (!session.isOpen()) {
                sessions.remove(session);
                continue;
            }
            sendText(session, message);
        }
    }

    private void sendToSession(WebSocketSession session, AnalyticsMetricsSnapshot snapshot) {
        try {
            sendText(session, new TextMessage(objectMapper.writeValueAsString(snapshot)));
        } catch (Exception ex) {
            log.debug("Failed initial WebSocket snapshot push: {}", ex.getMessage());
        }
    }

    private void sendText(WebSocketSession session, TextMessage message) {
        try {
            synchronized (session) {
                if (session.isOpen()) {
                    session.sendMessage(message);
                }
            }
        } catch (IOException ex) {
            sessions.remove(session);
        }
    }

    public int getActiveConnections() {
        return sessions.size();
    }
}
