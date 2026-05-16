package com.xmpp.plate.service;

import com.xmpp.plate.config.XmppConnectionManager;
import com.xmpp.plate.dto.MessageEvent;
import com.xmpp.plate.dto.SpamAnalyserRequest;
import com.xmpp.plate.entity.Message;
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
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

/**
 * Service for consuming messages from Kafka and forwarding to OpenFire.
 *
 * Akış (Pipeline):
 *   1. plate-messages       → processRawMessage  → spam kontrolü
 *      - Spam ise       → chat.spam.messages'a yayımla
 *      - Temiz ise      → chat.clean.messages'a yayımla
 *
 *   2. chat.clean.messages  → deliverCleanMessage → XMPP gönder (orijinal içerik) + DB(isDelivered=true) + WebSocket
 *   3. chat.spam.messages   → deliverSpamMessage  → XMPP gönder ("BLOCKED!")       + DB(isDelivered=true) + WebSocket
 */
@Service
@Slf4j
public class KafkaConsumerService {

    @Autowired
    private MessageRepository messageRepository;

    @Autowired
    private VehicleService vehicleService;

    @Autowired
    private XmppConnectionManager connectionManager;

    @Autowired
    private SimpMessagingTemplate messagingTemplate;


    @Value("${xmpp.domain}")
    private String xmppDomain;

    @Value("${kafka.topic.messages.clean}")
    private String cleanTopic;

    @Value("${kafka.topic.messages.spam}")
    private String spamTopic;


    @KafkaListener(topics = "${kafka.topic.messages.spam}", groupId = "${spring.kafka.consumer.group-id}-spam")
    public void deliverSpamMessage(MessageEvent messageEvent) {
        log.info("Delivering spam-blocked message: from={} to={} messageId={}",
                messageEvent.getFromPlateNumber(), messageEvent.getToPlateNumber(), messageEvent.getMessageId());

        try {
            String password = vehicleService.getXmppPassword(messageEvent.getFromPlateNumber());

            XMPPTCPConnection connection = connectionManager.getConnection(
                    messageEvent.getFromPlateNumber(),
                    password
            );

            EntityBareJid recipientJid = JidCreate.entityBareFrom(
                    messageEvent.getToPlateNumber() + "@" + xmppDomain
            );

            ChatManager chatManager = ChatManager.getInstanceFor(connection);
            Chat chat = chatManager.chatWith(recipientJid);

            org.jivesoftware.smack.packet.Message xmppMessage = MessageBuilder.buildMessage()
                    .to(recipientJid)
                    .setBody(messageEvent.getMessageContent())
                    .build();

            chat.send(xmppMessage);

            Message message = Message.builder()
                    .messageId(messageEvent.getMessageId())
                    .fromPlateNumber(messageEvent.getFromPlateNumber())
                    .toPlateNumber(messageEvent.getToPlateNumber())
                    .messageContent(messageEvent.getMessageContent())
                    .messageType(messageEvent.getMessageType())
                    .timestamp(LocalDateTime.now())
                    .isDelivered(true)
                    .deliveredAt(LocalDateTime.now())
                    .xmppMessageId(xmppMessage.getStanzaId())
                    .build();

            message = messageRepository.save(message);

            log.warn("Spam message delivered as BLOCKED: from={} to={}",
                    messageEvent.getFromPlateNumber(), messageEvent.getToPlateNumber());

            messagingTemplate.convertAndSend(
                    "/topic/messages/" + messageEvent.getToPlateNumber(),
                    message
            );

        } catch (Exception e) {
            log.error("Failed to deliver spam message via XMPP: from={} to={} error={}",
                    messageEvent.getFromPlateNumber(),
                    messageEvent.getToPlateNumber(),
                    e.getMessage(), e);
            throw new RuntimeException("Failed to deliver spam message", e);
        }
    }


    @KafkaListener(topics = "${kafka.topic.messages.clean}", groupId = "${spring.kafka.consumer.group-id}-clean")
    public void deliverCleanMessage(MessageEvent messageEvent) {
        log.info("Delivering clean message: from={} to={} messageId={}",
                messageEvent.getFromPlateNumber(), messageEvent.getToPlateNumber(), messageEvent.getMessageId());

        try {
            String password = vehicleService.getXmppPassword(messageEvent.getFromPlateNumber());

            XMPPTCPConnection connection = connectionManager.getConnection(
                    messageEvent.getFromPlateNumber(),
                    password
            );

            EntityBareJid recipientJid = JidCreate.entityBareFrom(
                    messageEvent.getToPlateNumber() + "@" + xmppDomain
            );

            ChatManager chatManager = ChatManager.getInstanceFor(connection);
            Chat chat = chatManager.chatWith(recipientJid);

            org.jivesoftware.smack.packet.Message xmppMessage = MessageBuilder.buildMessage()
                    .to(recipientJid)
                    .setBody(messageEvent.getMessageContent())
                    .build();

            chat.send(xmppMessage);

            Message message = Message.builder()
                    .messageId(messageEvent.getMessageId())
                    .fromPlateNumber(messageEvent.getFromPlateNumber())
                    .toPlateNumber(messageEvent.getToPlateNumber())
                    .messageContent(messageEvent.getMessageContent())
                    .messageType(messageEvent.getMessageType())
                    .timestamp(LocalDateTime.now())
                    .isDelivered(true)
                    .deliveredAt(LocalDateTime.now())
                    .xmppMessageId(xmppMessage.getStanzaId())
                    .build();

            message = messageRepository.save(message);

            log.info("Message delivered via XMPP: from={} to={}",
                    messageEvent.getFromPlateNumber(), messageEvent.getToPlateNumber());

            messagingTemplate.convertAndSend(
                    "/topic/messages/" + messageEvent.getToPlateNumber(),
                    message
            );

        } catch (Exception e) {
            log.error("Failed to deliver message via XMPP: from={} to={} error={}",
                    messageEvent.getFromPlateNumber(),
                    messageEvent.getToPlateNumber(),
                    e.getMessage(), e);
            throw new RuntimeException("Failed to deliver clean message", e);
        }
    }
}
