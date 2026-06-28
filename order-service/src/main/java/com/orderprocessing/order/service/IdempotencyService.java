package com.orderprocessing.order.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.UUID;

@Service
public class IdempotencyService {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyService.class);

    private final StringRedisTemplate redisTemplate;

    public IdempotencyService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public boolean isUnique(String consumerGroup, UUID eventId) {
        if (eventId == null) {
            log.warn("Null event ID received, skipping idempotency check.");
            return true;
        }
        String key = "idempotency:" + consumerGroup + ":" + eventId.toString();
        Boolean success = redisTemplate.opsForValue().setIfAbsent(key, "PROCESSED", Duration.ofHours(24));
        boolean unique = success != null && success;
        
        if (!unique) {
            log.warn("Duplicate message detected! Key: {} has already been processed.", key);
        } else {
            log.debug("Message with key {} is unique and marked as processing.", key);
        }
        
        return unique;
    }
}
