package binary.stack.datastore;

import org.springframework.stereotype.Service;

@Service
public interface SStackDatastore {

    /**
     * key - SessionId , Value - subscriberId
     * insert subcriberId for a particular Session
     */
    public boolean mapSessionWithSubscriber(String sessionId, String subscriberId);

    /**
     * Appends a session to List of Session associated with the Subcriber
     */
    public boolean attachSessionToSubscriber(String subscriberId, String sessionId);

    /**
     * removes a Session from the List of Sessions associated with the Subscriber
     */
    public boolean detachSessionFromSubscriber(String sessionId, String subscriberId);

    /**
     * Removes a Session from the datastore,
     * call removeSessionForSubscriber() if needed to also remove session
     * from the List associated with the Subscriber
     */
    public boolean removeSession(String sessionId);

    /**
     * Fetch and return List of Session Object for a Subscriber
     */
    public Object fetchSessionListOfSubscriber(String subscriberId);

    /**
     * Fetches SubscriptionId for a given sessionId
     * @param sessionId
     * @return
     */
    public String fetchSubscriptionIdOfSession(String sessionId);

}