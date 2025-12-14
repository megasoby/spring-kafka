package com.songrant.kafka.controller;

import com.songrant.kafka.model.Message;
import com.songrant.kafka.producer.KafkaMessageProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.UUID;

@Slf4j
@RestController
@RequestMapping("/api/kafka")
@RequiredArgsConstructor
public class KafkaController {

    private final KafkaMessageProducer kafkaMessageProducer;

    @PostMapping("/send")
    public ResponseEntity<String> sendMessage(@RequestBody MessageRequest request) {
        log.info("Received request to send message: {}", request);
        
        Message message = Message.builder()
                .id(UUID.randomUUID().toString())
                .content(request.getContent())
                .sender(request.getSender())
                .type(request.getType() != null ? request.getType() : "DEFAULT")
                .timestamp(LocalDateTime.now())
                .build();
        
        kafkaMessageProducer.sendMessage(message);
        
        return ResponseEntity.ok("Message sent successfully: " + message.getId());
    }

    @PostMapping("/send-sync")
    public ResponseEntity<String> sendMessageSync(@RequestBody MessageRequest request) {
        log.info("Received request to send message synchronously: {}", request);
        
        Message message = Message.builder()
                .id(UUID.randomUUID().toString())
                .content(request.getContent())
                .sender(request.getSender())
                .type(request.getType() != null ? request.getType() : "DEFAULT")
                .timestamp(LocalDateTime.now())
                .build();
        
        try {
            kafkaMessageProducer.sendMessageSync(message);
            return ResponseEntity.ok("Message sent synchronously: " + message.getId());
        } catch (Exception e) {
            log.error("Failed to send message synchronously", e);
            return ResponseEntity.internalServerError()
                    .body("Failed to send message: " + e.getMessage());
        }
    }

    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("Kafka Producer/Consumer is running!");
    }

    // Inner class for request body
    public static class MessageRequest {
        private String content;
        private String sender;
        private String type;

        // Getters and Setters
        public String getContent() {
            return content;
        }

        public void setContent(String content) {
            this.content = content;
        }

        public String getSender() {
            return sender;
        }

        public void setSender(String sender) {
            this.sender = sender;
        }

        public String getType() {
            return type;
        }

        public void setType(String type) {
            this.type = type;
        }
    }

}

