package binary.stack.datastore.impl;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import binary.stack.datastore.SStackDatastore;
import lombok.extern.flogger.Flogger;

@Service
@Flogger
@ConditionalOnProperty(value = "stack.datastore.enabled", havingValue = "false")
/*
 * Created a False Implementation which does nothing to keep Jar in Running State when Datastore is disabled and flow is not disturbed
 */
public class NoOpDataStore implements SStackDatastore {
    @Override
    public boolean mapSessionWithSubscriber(String sessionId, String subscriberId) {
        return false;
    }

    @Override
    public boolean attachSessionToSubscriber(String subscriberId, String sessionId) {
        return false;
    }

    @Override
    public boolean detachSessionFromSubscriber(String sessionId, String subscriberId) {
        return false;
    }

    @Override
    public boolean removeSession(String sessionId) {
        return false;
    }

    @Override
    public Object fetchSessionListOfSubscriber(String subscriberId) {
        return null;
    }

    @Override
    public String fetchSubscriptionIdOfSession(String sessionId) {
        return null;
    }
}
