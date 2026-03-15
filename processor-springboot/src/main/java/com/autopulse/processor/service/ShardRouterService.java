package com.autopulse.processor.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class ShardRouterService {
    private final int shardCount;

    public ShardRouterService(@Value("${autopulse.sharding.shards}") int shardCount) {
        this.shardCount = shardCount;
    }

    public String shardFor(String tenantId, String deviceId, String region) {
        String routingKey = tenantId + ":" + deviceId + ":" + region;
        int index = Math.floorMod(routingKey.hashCode(), shardCount);
        return "shard-" + index;
    }
}
