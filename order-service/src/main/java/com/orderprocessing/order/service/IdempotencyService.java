package com.orderprocessing.order.service;
import org.slf4j.Logger;import org.slf4j.LoggerFactory;import org.springframework.data.redis.core.StringRedisTemplate;import org.springframework.stereotype.Service;import java.time.Duration;import java.util.UUID;
@Service public class IdempotencyService {
 private static final Logger log=LoggerFactory.getLogger(IdempotencyService.class);private final StringRedisTemplate redis;
 public IdempotencyService(StringRedisTemplate redis){this.redis=redis;}
 public boolean isUnique(String group,UUID id){if(id==null)throw new IllegalArgumentException("Event ID is required");Boolean claimed=redis.opsForValue().setIfAbsent(key(group,id),"PROCESSED",Duration.ofHours(24));boolean unique=Boolean.TRUE.equals(claimed);if(!unique)log.warn("Duplicate event ignored: {}",key(group,id));return unique;}
 public void forget(String group,UUID id){if(id!=null)redis.delete(key(group,id));}
 private String key(String group,UUID id){return "idempotency:"+group+":"+id;}
}
