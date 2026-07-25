package binary.stack.service;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import binary.stack.util.StackContext;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.tomcat.util.buf.HexUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import binary.stack.config.StackConfig;
import lombok.extern.flogger.Flogger;
import org.apache.commons.lang3.math.NumberUtils;

@Service
@Flogger
@ConditionalOnProperty(value = "stack.messagesender", havingValue = "Kafka")
public class KafkaMessageSender implements MessageSender {

    @Autowired
    private StackConfig config;

    @Value("${stack.push.partitions:1}")
    private Integer totalPartitions;

    private final KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    public KafkaMessageSender(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendMessage(String topic, String key, String message) {

        kafkaTemplate.send(topic, key, message);

    }

    /**
     * SId, Message, topic, key, totalPartitions
     * @param sessionId
     * @param message
     * @param topic
     * @param key
     * @param totalPartitions
     */
    public void sendMessage(String sessionId, String message, String topic, String key, Integer totalPartitions){

        if(NumberUtils.isDigits(key)){
            Integer partition = totalPartitions == 1 ? 0 : StackContext.extractDigits(2,key) % totalPartitions;

            kafkaTemplate.send(createRecord(sessionId, message, topic, key, partition));
        }else{
            // key does exist but is not containing numbers (UserName)
            kafkaTemplate.send(topic, key, message);
        }

    }

    @Override
    public void sendMessage(Map<String, Object> messageMap) {
        if (messageMap == null) {
            log.atSevere().log("message received to publish in producer is null. unable to send.");
            return;
        }
        String message = (String) messageMap.get("message");
        String topic = config.getKafkaProduceTopic();
        String key = (String) messageMap.get("key");
        String sessionId = (String) messageMap.get("sessionId");
        if (key == null || key.isBlank()) {
            log.atWarning().log("SID:%s subsId as key not passed, hence sending messgae from KafkaProducer to topic :%s and message:%s",
                    topic, message);
            sendMessage(sessionId, message,topic, null, totalPartitions);

            return;
        }

        log.atInfo().log("sending messgae from KafkaProducer to Key:%s topic :%s and message:%s", key, topic, message);
        sendMessage(sessionId, message, topic, key, totalPartitions);
    }

    ProducerRecord<String, String> createRecord(String sessionId, String message, String topic, String key, Integer partition){

        List<Header> headers = List.of(new RecordHeader("sessionId", sessionId.getBytes(StandardCharsets.UTF_8)));

        ProducerRecord<String, String> record = new ProducerRecord<>(topic, partition, null, key, message, headers);

        log.atInfo().log("SID:%s Record Value being sent is %s ", record.value());

        return record;
    }

}
