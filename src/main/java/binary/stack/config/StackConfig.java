package binary.stack.config;


import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.Data;

@Data
@Service("stackConfig")
public class StackConfig {
    
    public static ObjectMapper objectMapper;

    @Autowired
    public StackConfig(ObjectMapper objectMapper){
        StackConfig.objectMapper = objectMapper;
    }

    @Value("${stack.kafka.consume.event.id}")
    private String kafkaGroupId;

	@Value("${stack.kafka.consume.topic:STACK_GW_POP}")
    private String kafkaConsumerTopic;

    @Value("${stack.kafka.topic:NCHF_PC}")
    private String kafkaProduceTopic;

    @Value("${stack.conv.algo:BASE64}")
    private String convAlgo;

    @Value("${stack.supported.appid:16777238}")
    private int supportedAppId;

    @Value("${stack.socket.port:3879}")
    private int socketPort;

    @Value("${stack.origin.host:10.0.6.86}")
    private String originHost;

    @Value("${stack.origin.ip:10.0.6.86}")
    private String originIp;

    @Value("${stack.origin.realm:tayana.in}")
    private String originRealm;

    @Value("${stack.socket.primary.host:10.0.6.90}")
    private String primaryHost;

    @Value("${stack.socket.secondary.host:10.0.6.90}")
    private String secondaryHost;

    // 0 Disabled, 1 Enabled
    @Value("${stack.route.secondary.host:0}")
    private int routeToSecondaryHost;

    @Value("${stack.kafka.onlineOffline.enabled:0}")
    private int enableKafkaSwicth;

    @Value("${stack.server.socket.threads:10}")
    private int socketThreads;

    @Value("${stack.server.consumer.threads:15}")
    private int consumerThreads;

    @Value("${stack.peg.diff.secs:1}")
    private int pegDiffSecs;

    @Value("${stack.server.subsIdType:0}")
    private int subsIdType;

    @Value("${stack.transaction.timeout.ms:10000}")
    private long transactionTimeoutMs;

}
