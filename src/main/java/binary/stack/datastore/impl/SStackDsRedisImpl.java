package binary.stack.datastore.impl;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import binary.stack.datastore.SStackDatastore;
import binary.stack.datastore.config.RedisDsConfig;
import binary.stack.datastore.config.SessionModel;
import lombok.extern.flogger.Flogger;
import tmt.generic.cache.LocalCache;
import tmt.generic.cache.LocalCacheImpl;

@Service
@Flogger
@ConditionalOnProperty(value = "stack.datastore.enabled", havingValue = "true")
public class SStackDsRedisImpl implements SStackDatastore {

    // key is SessionId, Value is SubscriberId
    private static LocalCacheImpl<String, String> sessionToSubscriberCache = new LocalCacheImpl<>();

    // Key is SubscriberId, Value is List<SessionModel> associated with the Key
    private static LocalCacheImpl<String, Object> subsSessionListCache = new LocalCacheImpl<>();

    private binary.stack.datastore.config.RedisDsConfig redisDsConfig;

    @SuppressWarnings("rawtypes")
    private boolean initLocalCacheDS(LocalCacheImpl cacheImplObj, String cacheName) {
        boolean isCacheInit = false;

        try {
            isCacheInit = cacheImplObj.intilize(redisDsConfig.getRedisYmlPath(),
                    cacheName,
                    LocalCache.CacheStoreMode.valueOf(redisDsConfig.getCacheStoreMode()),
                    redisDsConfig.getCacheSize(),
                    redisDsConfig.getTtl(),
                    redisDsConfig.getMaxIdle(),
                    LocalCache.CacheEvictionPolicy.valueOf(redisDsConfig.getCacheEvictionPolicy()),
                    LocalCache.CacheSyncSrtategy.valueOf(redisDsConfig.getCacheSyncStrategy()),
                    LocalCache.CacheStoreMiss.valueOf(redisDsConfig.getCacheStoreMiss()),
                    LocalCache.CacheProvider.valueOf(redisDsConfig.getCacheProvider()),
                    LocalCache.ReconnectionStrategy.valueOf(redisDsConfig.getReconnectionStrategy()));

            log.atWarning().log("Initialiazing Data Store:%s ", cacheName);

        } catch (Exception e) {
            log.atSevere().log("Exception occured while Initializing Cache:%s with CacheName:%s ", cacheImplObj, cacheName);
            log.atSevere().log("Message:%s Cause:%s Trace:%s", e.getMessage(), e.getCause(), e.getStackTrace());
            return isCacheInit;
        }
        return isCacheInit;
    }

    @Autowired
    public SStackDsRedisImpl(RedisDsConfig redisCacheConfig) {
        this.redisDsConfig = redisCacheConfig;
        initLocalCacheDS(sessionToSubscriberCache, redisCacheConfig.getSessionToSubsCacheName());
       // not required MMC 24-03-2026  initLocalCacheDS(subsSessionListCache, redisCacheConfig.getSubsToSessionCacheName());
        log.atWarning().log("Cache Initializations completed");
    }

    @Override
    public boolean mapSessionWithSubscriber(String sessionId, String subscriberId) {
        try {
            if (!sessionToSubscriberCache.addData(sessionId, subscriberId)) {
                log.atSevere().log("SID: %s subscriberId: %s mapSessionWithSubscriber failed ", sessionId, subscriberId);
                return false;
            }
            log.atFine().log("SID: %s subscriberId: %s mapSessionWithSubscriber success", sessionId, subscriberId);
            return true;
        } catch (Exception e) {
            log.atSevere().log("SID: %s subscriberId: %s mapSessionWithSubscriber Failed Exception: %s", sessionId, subscriberId,
                    e.getMessage());
            return false;
        }

    }

    @Override
    public boolean attachSessionToSubscriber(String subscriberId, String sessionId) {

        try {
            boolean shouldUpdate = true;
            AtomicBoolean isSessionPresent = new AtomicBoolean(false);

            @SuppressWarnings("unchecked")
            List<SessionModel> sessionList = (List<SessionModel>) fetchSessionListOfSubscriber(subscriberId);
            if (sessionList == null) {
                sessionList = new ArrayList<SessionModel>();
                shouldUpdate = false;
            }

            // check if session is already present
            sessionList.stream().filter(s -> s.getSessionId().equalsIgnoreCase(sessionId))
                    .findAny()
                    .ifPresentOrElse(s -> isSessionPresent.set(true), () -> isSessionPresent.set(false));

            if (isSessionPresent.get()) {
                log.atWarning().log("SID:%s is already present in List, not Appendin it.", sessionId);
                return true;
            }

            SessionModel s = new SessionModel();
            s.setSessionId(sessionId);
            s.setStartTimeEpocSec(Instant.now().getEpochSecond());

            sessionList.add(s);

            log.atInfo().log("SID:%s adding session to list. subsId:%s", sessionId, subscriberId);

            return (shouldUpdate) ? (subsSessionListCache.updateData(subscriberId, sessionList))
                    : (subsSessionListCache.addData(subscriberId, sessionList));
        } catch (Exception e) {
            log.atSevere().log("SID: %s attachSessionToSubscriber Failed Exception: %s", sessionId, e.getMessage());
            return false;
        }

    }

    @Override
    public boolean detachSessionFromSubscriber(String sessionId, String subscriberId) {
        @SuppressWarnings("unchecked")
        List<SessionModel> sessionList = (List<SessionModel>) fetchSessionListOfSubscriber(subscriberId);

        try {
            if (sessionList == null || sessionList.isEmpty()) {
                log.atWarning().log("SID:%s No sesisons in List for SubsId: %s Cannot DetachSession.", sessionId, subscriberId);
                return false;
            } else {
                // remove passed session if it exists
                sessionList.removeIf(s -> s.getSessionId().equalsIgnoreCase(sessionId));

                log.atWarning().log("SID:%s removing session from list. subsId:%s", sessionId, subscriberId);

                // collect all sessions which are present from 3 days
                // needs a logic to check it they are active ???
                List<SessionModel> expiredSessions = sessionList
                        .stream().filter(s -> Duration
                                .between(Instant.now(), Instant.ofEpochSecond(s.getStartTimeEpocSec())).abs()
                                .toDaysPart() > 3)
                        .collect(Collectors.toList());

                if (!expiredSessions.isEmpty()) {
                    log.atSevere().log("Found :%s Expired Sessions for Subscriber:%s ", expiredSessions.size(), subscriberId);
                    log.atSevere().log("Expired Sessions :%s ", expiredSessions);
                    // should i remove expired sessions ?

                }

                boolean res = false;
                if (sessionList.isEmpty())
                    res = subsSessionListCache.deleteData(subscriberId);
                else
                    res = subsSessionListCache.updateData(subscriberId, sessionList);

                return res;
            }

        } catch (Exception e) {
            log.atSevere().log("SID: %s subscriberId: %s detachSessionFromSubscriber Failed Exception: %s", sessionId,
                    subscriberId,
                    e.getMessage());
            return false;
        }

    }

    @Override
    public boolean removeSession(String sessionId) {

        try {
            if (!sessionToSubscriberCache.deleteData(sessionId)) {
                log.atSevere().log("SID: %s removeSession failed ", sessionId);
                return false;
            }
            log.atFine().log("SID: %s removeSession success", sessionId);
            return true;
        } catch (Exception e) {
            log.atSevere().log("SID: %s removeSession Failed Exception: %s", sessionId, e.getMessage());
            return false;
        }
    }

    @Override
    public Object fetchSessionListOfSubscriber(String subscriberId) {

        try {
            return subsSessionListCache.getData(subscriberId);

        } catch (Exception e) {
            log.atWarning().log("SubsId: %s fetch sessionsList Failed Exception: %s", subscriberId, e.getMessage());
            return null;
        }

    }

    @Override
    public String fetchSubscriptionIdOfSession(String sessionId) {
        try {
            return sessionToSubscriberCache.getData(sessionId);
        } catch (Exception e) {
            log.atSevere().log("SID: %s fetch subsId Failed Exception: %s", sessionId, e.getMessage());
            return null;
        }
    }

}
