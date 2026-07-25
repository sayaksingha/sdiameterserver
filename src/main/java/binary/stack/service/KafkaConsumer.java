
package binary.stack.service;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.databind.ObjectMapper;

import binary.stack.config.StackConfig;
import lombok.extern.flogger.Flogger;

@Service
@Flogger
public class KafkaConsumer {

    private final ExecutorService executorService;

    @Autowired
    ObjectMapper mapper;

    //@Value("#{'${stack.kafka.consume.topic:STACK_GW_POP}'.split(',')}")
    //private String[] topics;

    @Autowired
    public KafkaConsumer(StackConfig config) {

        executorService = Executors.newFixedThreadPool(config.getConsumerThreads());
        log.atWarning().log("Kafka Consumer Class initialized with ExecutorThreads %s ", config.getConsumerThreads());
    }

//    /**
//     * Consumer to receive a message from topics for a groupId and submit it to an
//     * ExecutorService
//     *
//     * @param message
//     * @param topicName
//     */
//    @KafkaListener(id = "${stack.kafka.consume.event.id:NCHF_PC}", topics = "#{'${stack.kafka.consume.topic:STACK_GW_POP}'.split(',')}", concurrency = "${stack.kafka.consumer.concurrency:10}")
//    public void DiameterKafkaConsumer(String message, @Header(KafkaHeaders.RECEIVED_PARTITION) Integer partition, @Header(KafkaHeaders.OFFSET) Integer offset,
//                                      @Header(KafkaHeaders.RECEIVED_TOPIC) String topicName, @Header(KafkaHeaders.RECEIVED_TIMESTAMP) Long receivedTimeStamp, @Header(name = "sessionId", required = false) String sessionId) {
//
//        log.atFine().log("Received Message: %s", message);
//        long s = System.currentTimeMillis();
//        log.atSevere().log("SID: %s Consumer Rcvd Message with RTime:%s on Topic: %s on P:O::%s:%s ",sessionId, receivedTimeStamp, topicName, partition, offset);
//
//        try {
//
//            KafkaExecutorRunnable runnableTask = new KafkaExecutorRunnable(message, System.currentTimeMillis());
//
//            executorService.execute(runnableTask);
//            log.atSevere().log("SID: %s Submitted to Tpool. P:O::%s:%s", sessionId, partition, offset);
//        } catch (Exception e) {
//            log.atInfo().log(
//                    "Exception occurred while submitting kafka message to Executor with Message: %s Cause: %s and Trace: %s ",
//                    e.getMessage(), e.getCause(), e.getStackTrace());
//        }
//
//    }

    @KafkaListener(
            groupId = "${stack.kafka.consume.event.id:NCHF_PC}",
            topics = "#{'${stack.kafka.consume.topic:STACK_GW_POP}'.split(',')}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onMessage(ConsumerRecord<String, String> record, @Header(KafkaHeaders.RECEIVED_PARTITION) Integer partition, @Header(KafkaHeaders.OFFSET) Long offset,
                          @Header(KafkaHeaders.RECEIVED_TOPIC) String topicName, @Header(KafkaHeaders.RECEIVED_TIMESTAMP) Long receivedTimeStamp, @Header(name = "sessionId", required = false) String sessionId) {

        long s = System.currentTimeMillis();
        log.atSevere().log("SID: %s Consumer Rcvd Message", sessionId);
        //log.atSevere().log("SID: %s Consumer Rcvd Message with RTime:%s on Topic: %s on P:O::%s:%s ",sessionId, receivedTimeStamp, topicName, partition, offset);


        try {
            KafkaExecutorRunnable runnableTask = new KafkaExecutorRunnable(record.value(), System.currentTimeMillis());
            executorService.execute(runnableTask);

            String KATime = Instant.ofEpochMilli(receivedTimeStamp)
                    .atZone(ZoneId.systemDefault())
                    .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS"));

            String CRTime  = Instant.ofEpochMilli(s)
                    .atZone(ZoneId.systemDefault())
                    .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS"));
            long t = s - receivedTimeStamp;

            if(t>= 6) log.atSevere().log("SID: %s Consumer R & Submitted Message with CRTime:%s KATime:%s on Topic: %s on P:O::%s:%s N/w Lag:%s ",sessionId,CRTime ,KATime, topicName, partition, offset, t);
            log.atSevere().log("SID: %s Submitted to Tpool. P:O::%s:%s", sessionId, partition, offset);
        } catch (Exception e) {
            log.atInfo().log(
                    "Exception occurred while submitting kafka message to Executor with Message: %s Cause: %s and Trace: %s ",
                    e.getMessage(), e.getCause(), e.getStackTrace());
        }

    }

}