package com.xmpp.plate.controller;

import com.xmpp.plate.dto.ChatStateRequest;
import com.xmpp.plate.service.ChatStateService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Controller;

/**
 * WebSocket controller for chat state (typing indicator) events
 */
@Controller
public class ChatStateWebSocketController {

    @Autowired
    private ChatStateService chatStateService;

    /**
     * Handles incoming chat state updates from WebSocket clients
     * Endpoint: /app/chat-state
     */
    @MessageMapping("/chat-state")
    public void handleChatState(@Payload ChatStateRequest request) {
        chatStateService.updateChatState(request);
    }
}
