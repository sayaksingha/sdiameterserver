package binary.stack.util;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Service;

import binary.stack.config.StackConfig;
import lombok.extern.flogger.Flogger;
import lombok.extern.slf4j.Slf4j;

@Service
@Flogger
public class KafkaOnlineOffline {

    private KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

    @Autowired
    private StackConfig config;

    public void swicthKafka() {

        Thread thread = new Thread(() -> {

            while (true) {

                try {
                    String consumerId = config.getKafkaGroupId();
                    log.atFine().log("Consumer ID: %s ", consumerId);
                    kafkaListenerEndpointRegistry = StackContext.getKafkaListenerEndpointRegistry();
                    MessageListenerContainer container = kafkaListenerEndpointRegistry.getListenerContainer(consumerId);
                    log.atFine().log("Container : %s ", container);
                    log.atFine().log("Socket Map:%s", SocketUtil.socketMap);
                    // SocketUtil.socketMap.isEmpty() ? container.stop() : (!container.isRunning() ?
                    // container.start(): (log.atFine().log("container is already running")));

                    if (SocketUtil.socketMap.isEmpty()) {
                        // make Kafka Down
                        log.atWarning().log("Map is Empty ShuttingDown Kafka Consumer : %s ", SocketUtil.socketMap);

                        container.stop();

                    } else {

                        if (container!= null && !container.isRunning()) {
                            // consumer is not running, starting it
                            container.start();
                            log.atWarning().log("Kafka Consumer not running, started it : %s ", container);
                        }

                    }

                    Thread.sleep(500);

                } catch (InterruptedException e) {
                    log.atSevere().log("InteruptedException Message:%s Cause:%s Trace:%s ", e.getMessage(), e.getCause(),
                            e.getStackTrace());
                } catch (Exception e) {
                    log.atSevere().log("Exception Message:%s Cause:%s Trace:%s ", e.getMessage(), e.getCause(),
                            e.getStackTrace());
                }

            }

        });

        thread.start();

    }
}
