package binary.stack.util;

import org.springframework.context.ApplicationContext;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

import binary.stack.config.StackConfig;
import lombok.extern.flogger.Flogger;

@Flogger
public class StackContext {

    private static KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

//    public static KafkaListenerEndpointRegistry getKafkaListenerEndpointRegistry() {
//        return kafkaListenerEndpointRegistry;
//    }
//
//    public static void setKafkaListenerEndpointRegistry(KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry) {
//        StackContext.kafkaListenerEndpointRegistry = kafkaListenerEndpointRegistry;
//    }

    public static StackConfig config;

    public static StackUtil stackUtil;

    public static GenericUtil genericUtil;

    public static TransactionTracker transactionTracker;

    public static TransactionTracker getTransactionTracker() {
        return transactionTracker;
    }

    public static void setTransactionTracker(TransactionTracker transactionTracker) {
        StackContext.transactionTracker = transactionTracker;
    }

    public static StackUtil getStackUtil() {
        return stackUtil;
    }

    public static void setStackUtil(StackUtil stackUtil) {
        StackContext.stackUtil = stackUtil;
    }

    public static StackConfig getConfig() {
        return StackContext.config;
    }

    public static void setConfig(StackConfig config) {
        StackContext.config = config;
    }

    public static void createContext(ApplicationContext applicationContext) {

        StackConfig stackConfig = (StackConfig) applicationContext.getBean("stackConfig");
        StackUtil util = (StackUtil) applicationContext.getBean("stackUtil");
        GenericUtil genUtil = (GenericUtil) applicationContext.getBean(GenericUtil.class);
        TransactionTracker txTracker = applicationContext.getBean(TransactionTracker.class);

        setStackUtil(util);
        setConfig(stackConfig);
        setGenericUtil(genUtil);
        setTransactionTracker(txTracker);
        
        StackContext.kafkaListenerEndpointRegistry = applicationContext.getBean(KafkaListenerEndpointRegistry.class);
        if (stackConfig != null) {

            StackContext.config = stackConfig;
            log.atInfo().log("STACK CONFIG :%s ", StackContext.getConfig());
        } else {

            log.atInfo().log("Stack config is null");
        }

    }

    public static GenericUtil getGenericUtil() {
        return genericUtil;
    }

    public static void setGenericUtil(GenericUtil genericUtil) {
        StackContext.genericUtil = genericUtil;
    }

    public  static Integer extractDigits(int numOfDigits, String key){
        String k = "00" ;
        log.atInfo().log("TBR Key:%s ", key);
        if(numOfDigits >= 1) {k = key.substring(key.length() - numOfDigits);}

        return  Integer.parseInt(k);
    }
}
