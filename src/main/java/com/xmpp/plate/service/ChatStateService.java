package com.xmpp.plate.service;

import com.xmpp.plate.config.XmppConnectionManager;
import com.xmpp.plate.dto.ChatStateRequest;
import org.jivesoftware.smack.tcp.XMPPTCPConnection;
import org.jivesoftware.smackx.chatstates.ChatStateManager;
import org.jxmpp.jid.EntityBareJid;
import org.jxmpp.jid.impl.JidCreate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;

import jakarta.annotation.PreDestroy;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Service for handling chat states (typing indicators)
 * Implements debouncing for PAUSED state
 */
@Service
public class ChatStateService {

    @Autowired
    private VehicleService vehicleService;

    @Autowired
    private XmppConnectionManager connectionManager;

    @Autowired
    private SimpMessagingTemplate messagingTemplate;

    @Value("${xmpp.domain}")
    private String xmppDomain;

    @Value("${typing.indicator.debounce.seconds:3}")
    private int debounceSeconds;

    // Debounce scheduler
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);

    // Track pending debounce tasks: plateNumber_chatWithPlate -> ScheduledFuture
    private final Map<String, java.util.concurrent.ScheduledFuture<?>> pendingTasks = new ConcurrentHashMap<>();

    /**
     * Updates chat state with debouncing for COMPOSING->PAUSED transition
     */
    @Async
    public void updateChatState(ChatStateRequest request) {
        try {
            // Validate both vehicles exist
            vehicleService.getVehicle(request.getPlateNumber());
            vehicleService.getVehicle(request.getChatWithPlate());

            String key = request.getPlateNumber() + "_" + request.getChatWithPlate();

            // Handle COMPOSING state
            if ("COMPOSING".equals(request.getState())) {
                // Cancel any pending PAUSED task
                java.util.concurrent.ScheduledFuture<?> pendingTask = pendingTasks.get(key);
                if (pendingTask != null && !pendingTask.isDone()) {
                    pendingTask.cancel(false);
                }

                // Send COMPOSING state immediately
                sendChatState(request);

                // Schedule PAUSED state after debounce period
                java.util.concurrent.ScheduledFuture<?> task = scheduler.schedule(() -> {
                    ChatStateRequest pausedRequest = ChatStateRequest.builder()
                            .plateNumber(request.getPlateNumber())
                            .chatWithPlate(request.getChatWithPlate())
                            .state("PAUSED")
                            .build();
                    sendChatState(pausedRequest);
                }, debounceSeconds, TimeUnit.SECONDS);

                pendingTasks.put(key, task);

            } else {
                // For other states (ACTIVE, PAUSED, INACTIVE, GONE), send immediately
                sendChatState(request);

                // Cancel any pending tasks
                java.util.concurrent.ScheduledFuture<?> pendingTask = pendingTasks.get(key);
                if (pendingTask != null && !pendingTask.isDone()) {
                    pendingTask.cancel(false);
                    pendingTasks.remove(key);
                }
            }

        } catch (Exception e) {
            // Silently ignore chat state errors
        }
    }

    /**
     * Sends chat state via XMPP
     */
    private void sendChatState(ChatStateRequest request) {
        try {
            // Get XMPP password
            String password = vehicleService.getXmppPassword(request.getPlateNumber());

            // Get XMPP connection
            XMPPTCPConnection connection = connectionManager.getConnection(
                request.getPlateNumber(), 
                password
            );

            // Create recipient JID
            EntityBareJid recipientJid = JidCreate.entityBareFrom(
                request.getChatWithPlate() + "@" + xmppDomain
            );

            // Get chat state manager
            ChatStateManager chatStateManager = ChatStateManager.getInstance(connection);

            // Map and send chat state
            org.jivesoftware.smackx.chatstates.ChatState xmppState = 
                mapToXmppChatState(request.getState());

            if (xmppState != null) {
                // Create a message with chat state
                org.jivesoftware.smack.packet.Message message = 
                    connection.getStanzaFactory()
                        .buildMessageStanza()
                        .to(recipientJid)
                        .build();
                
                // Set chat state on the message
                message.addExtension(new org.jivesoftware.smackx.chatstates.packet.ChatStateExtension(xmppState));
                
                // Send the message with chat state
                connection.sendStanza(message);
            }

            // Broadcast via WebSocket
            messagingTemplate.convertAndSend(
                "/topic/chat-state/" + request.getChatWithPlate(),
                request
            );

        } catch (Exception e) {
            // Silently ignore send errors
        }
    }

    /**
     * Maps string state to XMPP ChatState enum
     */
    private org.jivesoftware.smackx.chatstates.ChatState mapToXmppChatState(String state) {
        return switch (state) {
            case "ACTIVE" -> org.jivesoftware.smackx.chatstates.ChatState.active;
            case "COMPOSING" -> org.jivesoftware.smackx.chatstates.ChatState.composing;
            case "PAUSED" -> org.jivesoftware.smackx.chatstates.ChatState.paused;
            case "INACTIVE" -> org.jivesoftware.smackx.chatstates.ChatState.inactive;
            case "GONE" -> org.jivesoftware.smackx.chatstates.ChatState.gone;
            default -> null;
        };
    }

    /**
     * Cleanup method called on application shutdown
     * Cancels all pending tasks and shuts down the scheduler
     */
    @PreDestroy
    public void cleanup() {
        // Cancel all pending tasks
        pendingTasks.values().forEach(task -> {
            if (!task.isDone()) {
                task.cancel(false);
            }
        });
        pendingTasks.clear();
        
        // Shutdown scheduler
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
