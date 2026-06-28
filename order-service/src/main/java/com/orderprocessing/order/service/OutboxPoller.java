package com.orderprocessing.order.service;

import com.orderprocessing.common.event.KafkaTopics;
import com.orderprocessing.order.entity.OutboxEvent;
import com.orderprocessing.order.repository.OutboxEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Component
public class OutboxPoller {

    private static final Logger log = LoggerFactory.getLogger(OutboxPoller.class);

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    public OutboxPoller(OutboxEventRepository outboxEventRepository, KafkaTemplate<String, String> kafkaTemplate) {
        this.outboxEventRepository = outboxEventRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    @Scheduled(fixedDelay = 500)
    @Transactional
    public void pollAndPublish() {
        List<OutboxEvent> pendingEvents = outboxEventRepository.findByPublishedFalseOrderByCreatedAtAsc();

        if (pendingEvents.isEmpty()) {
            return;
        }

        log.debug("Found {} pending outbox events to publish", pendingEvents.size());

        for (OutboxEvent event : pendingEvents) {
            String topic = getTopicForEvent(event.getEventType());
            try {
                kafkaTemplate.send(topic, event.getAggregateId(), event.getPayload()).get();
                
                event.setPublished(true);
                outboxEventRepository.save(event);
                
                log.info("Successfully published outbox event {} of type {} to topic {}", 
                        event.getId(), event.getEventType(), topic);
            } catch (Exception e) {
                log.error("Failed to publish outbox event {} of type {} to Kafka. Will retry on next poll.", 
                        event.getId(), event.getEventType(), e);
                break;
            }
        }
    }

    private String getTopicForEvent(String eventType) {
        if ("OrderCreatedEvent".equals(eventType)) {
            return KafkaTopics.ORDER_EVENTS;
        }
        return KafkaTopics.ORDER_EVENTS;
    }
}
