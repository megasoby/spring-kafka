package com.songrant.kafka.consumer;

import com.songrant.kafka.model.Message;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class KafkaMessageConsumer {

    @KafkaListener(
        topics = "${kafka.topics.message-topic}",
        groupId = "${spring.kafka.consumer.group-id}",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeMessage(
            @Payload Message message,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment
    ) {
        log.info("==================== MESSAGE CONSUMED ====================");
        log.info("Partition: {}", partition);
        log.info("Offset: {}", offset);
        log.info("Message ID: {}", message.getId());
        log.info("Content: {}", message.getContent());
        log.info("Sender: {}", message.getSender());
        log.info("Type: {}", message.getType());
        log.info("Timestamp: {}", message.getTimestamp());
        log.info("==========================================================");

        try {
            // 실제 비즈니스 로직 처리
            processMessage(message);
            
            // 메시지 처리 완료 후 수동 commit
            acknowledgment.acknowledge();
            log.info("Message acknowledged successfully: {}", message.getId());
            
        } catch (Exception e) {
            log.error("Error processing message: {}", message.getId(), e);
            // 에러 발생 시 acknowledge 하지 않음 (재처리)
        }
    }

    private void processMessage(Message message) {
        // 여기에 실제 비즈니스 로직 구현
        log.info("Processing message: {}", message.getId());
        
        // 시뮬레이션: 처리 시간
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        
        log.info("Message processed successfully: {}", message.getId());
    }

}

