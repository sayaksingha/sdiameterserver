package binary.stack.service;

import java.util.Map;

import org.springframework.stereotype.Service;

@Service
public interface MessageSender {
    
    void sendMessage(Map<String, Object> messageMap);
}
