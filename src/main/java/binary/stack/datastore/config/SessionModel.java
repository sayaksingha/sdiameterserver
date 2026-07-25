package binary.stack.datastore.config;

public class SessionModel {

    public String sessionId;

    public long startTimeEpocSec;
    

    public String getSessionId() {
        return sessionId;
    }

    public void setSessionId(String sessionId) {
        this.sessionId = sessionId;
    }

    public long getStartTimeEpocSec() {
        return startTimeEpocSec;
    }

    public void setStartTimeEpocSec(long startTimeEpocSec) {
        this.startTimeEpocSec = startTimeEpocSec;
    }

    
}
