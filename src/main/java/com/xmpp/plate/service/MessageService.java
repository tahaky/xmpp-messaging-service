package com.xmpp.plate.service;

import com.xmpp.plate.config.XmppConnectionManager;
import com.xmpp.plate.dto.MessageRequest;
import com.xmpp.plate.dto.MessageResponse;
import com.xmpp.plate.dto.SpamAnalyserRequest;
import com.xmpp.plate.entity.Message;
import com.xmpp.plate.exception.MessageNotFoundException;
import com.xmpp.plate.exception.VehicleNotFoundException;
import com.xmpp.plate.exception.XmppOperationException;
import com.xmpp.plate.feign.SpamAnalyserService;
import com.xmpp.plate.repository.MessageRepository;
import lombok.extern.slf4j.Slf4j;
import org.jivesoftware.smack.chat2.Chat;
import org.jivesoftware.smack.chat2.ChatManager;
import org.jivesoftware.smack.packet.MessageBuilder;
import org.jivesoftware.smack.tcp.XMPPTCPConnection;
import org.jxmpp.jid.EntityBareJid;
import org.jxmpp.jid.impl.JidCreate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Service for handling message operations
 */
@Service
@Slf4j
public class MessageService {

    @Autowired
    private MessageRepository messageRepository;

    @Autowired
    private VehicleService vehicleService;

    @Autowired
    private XmppConnectionManager connectionManager;

    @Autowired
    private SimpMessagingTemplate messagingTemplate;

    @Autowired
    private SpamAnalyserService spamAnalyserService;

    @Value("${xmpp.domain}")
    private String xmppDomain;

    /**
     * Sends a message from one vehicle to another
     */
    @Transactional
    public MessageResponse sendMessage(MessageRequest request) {
        log.info("Sending message from {} to {}", request.getFromPlateNumber(), request.getToPlateNumber());

        try {
            // Validate sender exists
            vehicleService.getVehicle(request.getFromPlateNumber());

            // Validate recipient exists
            vehicleService.getVehicle(request.getToPlateNumber());

            // Get XMPP password for sender
            String password = vehicleService.getXmppPassword(request.getFromPlateNumber());

            // Get or create XMPP connection
            XMPPTCPConnection connection = connectionManager.getConnection(
                    request.getFromPlateNumber(),
                    password
            );

            // Create recipient JID
            EntityBareJid recipientJid = JidCreate.entityBareFrom(
                    request.getToPlateNumber() + "@" + xmppDomain
            );

            // Get chat manager and create chat
            ChatManager chatManager = ChatManager.getInstanceFor(connection);
            Chat chat = chatManager.chatWith(recipientJid);

            SpamAnalyserRequest spamAnalyserRequest = SpamAnalyserRequest.builder()
                    .text(request.getMessageContent())
                    .build();

            if (spamAnalyserService.predictSpam(spamAnalyserRequest).isOffensive()) {
                request.setMessageContent("BLOCKED!");
            }

            // Create and send XMPP message
            org.jivesoftware.smack.packet.Message xmppMessage = MessageBuilder.buildMessage()
                    .to(recipientJid)
                    .setBody(request.getMessageContent())
                    .build();

            chat.send(xmppMessage);

            // Save message to database
            Message message = Message.builder()
                    .fromPlateNumber(request.getFromPlateNumber())
                    .toPlateNumber(request.getToPlateNumber())
                    .messageContent(request.getMessageContent())
                    .messageType(request.getMessageType())
                    .timestamp(LocalDateTime.now())
                    .isDelivered(true)
                    .deliveredAt(LocalDateTime.now())
                    .xmppMessageId(xmppMessage.getStanzaId())
                    .build();

            message = messageRepository.save(message);

            log.info("Message sent successfully from {} to {}", request.getFromPlateNumber(), request.getToPlateNumber());

            // Broadcast via WebSocket
            MessageResponse response = mapToResponse(message);
            messagingTemplate.convertAndSend(
                    "/topic/messages/" + request.getToPlateNumber(),
                    response
            );

            return response;

        } catch (VehicleNotFoundException e) {
            throw e;
        } catch (Exception e) {
            log.error("Failed to send message", e);
            throw new XmppOperationException("Failed to send message: " + e.getMessage(), e);
        }
    }

    /**
     * Gets message history for a plate number
     */
    public List<MessageResponse> getMessageHistory(String plateNumber) {
        log.info("Getting message history for plate: {}", plateNumber);

        // Validate vehicle exists
        vehicleService.getVehicle(plateNumber);

        List<Message> messages = messageRepository
                .findByFromPlateNumberOrToPlateNumberOrderByTimestampDesc(plateNumber, plateNumber);

        return messages.stream()
                .map(this::mapToResponse)
                .collect(Collectors.toList());
    }

    /**
     * Gets conversation between two plates
     */
    public List<MessageResponse> getConversation(String plate1, String plate2) {
        log.info("Getting conversation between {} and {}", plate1, plate2);

        List<Message> messages = messageRepository
                .findByFromPlateNumberAndToPlateNumberOrToPlateNumberAndFromPlateNumberOrderByTimestampAsc(
                        plate1, plate2, plate1, plate2
                );

        return messages.stream()
                .map(this::mapToResponse)
                .collect(Collectors.toList());
    }

    /**
     * Marks a message as read
     */
    @Transactional
    public void markAsRead(Long messageId) {
        Message message = messageRepository.findById(messageId)
                .orElseThrow(() -> new MessageNotFoundException("Message with id " + messageId + " not found"));

        message.setIsRead(true);
        message.setReadAt(LocalDateTime.now());
        messageRepository.save(message);

        log.info("Message {} marked as read", messageId);
    }

    /**
     * Gets unread message count
     */
    public long getUnreadCount(String plateNumber) {
        return messageRepository.countByToPlateNumberAndIsReadFalse(plateNumber);
    }

    /**
     * Forwards an existing message to a new recipient
     */
    @Transactional
    public MessageResponse forwardMessage(Long messageId, String fromPlateNumber, String toPlateNumber) {
        log.info("Forwarding message {} from {} to {}", messageId, fromPlateNumber, toPlateNumber);

        try {
            // Get the original message
            Message originalMessage = messageRepository.findById(messageId)
                    .orElseThrow(() -> new MessageNotFoundException("Message with id " + messageId + " not found"));

            // Validate sender exists
            vehicleService.getVehicle(fromPlateNumber);

            // Validate recipient exists
            vehicleService.getVehicle(toPlateNumber);

            // Get XMPP password for sender
            String password = vehicleService.getXmppPassword(fromPlateNumber);

            // Get or create XMPP connection
            XMPPTCPConnection connection = connectionManager.getConnection(
                    fromPlateNumber,
                    password
            );

            // Create recipient JID
            EntityBareJid recipientJid = JidCreate.entityBareFrom(
                    toPlateNumber + "@" + xmppDomain
            );

            // Get chat manager and create chat
            ChatManager chatManager = ChatManager.getInstanceFor(connection);
            Chat chat = chatManager.chatWith(recipientJid);

            // Create and send XMPP message with original content
            org.jivesoftware.smack.packet.Message xmppMessage = MessageBuilder.buildMessage()
                    .to(recipientJid)
                    .setBody(originalMessage.getMessageContent())
                    .build();

            chat.send(xmppMessage);

            // Save forwarded message to database
            Message forwardedMessage = Message.builder()
                    .fromPlateNumber(fromPlateNumber)
                    .toPlateNumber(toPlateNumber)
                    .messageContent(originalMessage.getMessageContent())
                    .messageType(originalMessage.getMessageType())
                    .timestamp(LocalDateTime.now())
                    .isDelivered(true)
                    .deliveredAt(LocalDateTime.now())
                    .xmppMessageId(xmppMessage.getStanzaId())
                    .forwardedFromMessageId(messageId)
                    .build();

            forwardedMessage = messageRepository.save(forwardedMessage);

            log.info("Message {} forwarded successfully from {} to {}", messageId, fromPlateNumber, toPlateNumber);

            // Broadcast via WebSocket
            MessageResponse response = mapToResponse(forwardedMessage);
            messagingTemplate.convertAndSend(
                    "/topic/messages/" + toPlateNumber,
                    response
            );

            return response;

        } catch (VehicleNotFoundException e) {
            throw e;
        } catch (Exception e) {
            log.error("Failed to forward message {}", messageId, e);
            throw new XmppOperationException("Failed to forward message: " + e.getMessage(), e);
        }
    }

    private MessageResponse mapToResponse(Message message) {
        return MessageResponse.builder()
                .id(message.getId())
                .fromPlateNumber(message.getFromPlateNumber())
                .toPlateNumber(message.getToPlateNumber())
                .messageContent(message.getMessageContent())
                .messageType(message.getMessageType())
                .timestamp(message.getTimestamp())
                .isDelivered(message.getIsDelivered())
                .isRead(message.getIsRead())
                .deliveredAt(message.getDeliveredAt())
                .readAt(message.getReadAt())
                .forwardedFromMessageId(message.getForwardedFromMessageId())
                .build();
    }
}
