package binary.stack.datastore.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import lombok.Data;

@Component
@Data
public class RedisDsConfig {
    
    @Value("${CACHE_EVICTION_POLICY:LRU}")
    private  String cacheEvictionPolicy;

    @Value("${CACHE_SYNC_STRATEGY:UPDATE}")
    private String cacheSyncStrategy;

    @Value("${CACHE_STORE_MODE:LOCALCACHE_REDIS}")
    private String CacheStoreMode;

    @Value("${CACHE_STORE_MISS:TRUE}")
    private String cacheStoreMiss;

    @Value("${CACHE_PROVIDER:REDISSON}")
    private String cacheProvider;

    @Value("${CACHE_RECON_STRATEGY:LOAD}")
    private String reconnectionStrategy;

    @Value("${SESS_TO_SUBS_CACHE_NAME:StackSessionSubsMapStore}")
    private String sessionToSubsCacheName;

    @Value("${SUBS_TO_SESS_CACHE_NAME:StackSubsSessionListStore}")
    private String subsToSessionCacheName;

    @Value("${CACHE_SIZE:100000}")
    private int cacheSize;

    @Value("${CACHE_MAX_IDLE:0}")
    private int maxIdle;

    @Value("${CACHE_TTL:0}")
    private int ttl;

    @Value("${REDIS_YML_PATH:redis.yml}")
    private String redisYmlPath;

}
