package com.songrant.kafka.producer;

import com.songrant.kafka.model.Message;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
@RequiredArgsConstructor
public class KafkaMessageProducer {

    private final KafkaTemplate<String, Message> kafkaTemplate;

    @Value("${kafka.topics.message-topic}")
    private String messageTopic;

    public void sendMessage(Message message) {
        log.info("Producing message: {}", message);
        
        CompletableFuture<SendResult<String, Message>> future = 
            kafkaTemplate.send(messageTopic, message.getId(), message);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Message sent successfully: {} with offset: {}", 
                    message.getId(), 
                    result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send message: {}", message.getId(), ex);
            }
        });
    }

    public void sendMessageSync(Message message) {
        try {
            log.info("Producing message synchronously: {}", message);
            SendResult<String, Message> result = 
                kafkaTemplate.send(messageTopic, message.getId(), message).get();
            log.info("Message sent synchronously: {} with offset: {}", 
                message.getId(), 
                result.getRecordMetadata().offset());
        } catch (Exception e) {
            log.error("Failed to send message synchronously: {}", message.getId(), e);
            throw new RuntimeException("Failed to send message", e);
        }
    }

}

