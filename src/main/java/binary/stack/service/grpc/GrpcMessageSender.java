package binary.stack.service.grpc;

import java.util.Map;

import javax.annotation.PreDestroy;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import lombok.extern.flogger.Flogger;


import com.grpc.binary.stack.grpcServiceGrpc;
import com.grpc.binary.stack.grpcServiceGrpc.grpcServiceStub;

import binary.stack.service.MessageSender;

import com.grpc.binary.stack.UnidirectionalRequest;
import com.grpc.binary.stack.UnidirectionalResponse;

@Service
@Flogger
@ConditionalOnProperty(value = "stack.messagesender", havingValue = "Grpc")
public class GrpcMessageSender implements MessageSender{

    
    
    // private final ManagedChannel channel;

    // private final grpcServiceGrpc.grpcServiceBlockingStub stub ;

    // public GrpcMessageSender(){
    //     this.channel = ManagedChannelBuilder.forAddress(host, port)
    //     .usePlaintext()
    //     .build();

    //     this.stub = grpcServiceGrpc.newBlockingStub(channel);
    // }

    // @Value("${grpc.server.host}")
    private String host;

    // @Value("${grpc.server.port}")
    private int port;

    private ManagedChannel channel;
    private grpcServiceStub stub;
    // private grpcServiceGrpc.grpcServiceBlockingStub stub;


    // @PostConstruct
    // public void init() {
    //     this.channel = ManagedChannelBuilder.forAddress(host, port)
    //             .usePlaintext()
    //             .build();
    //     this.stub = grpcServiceGrpc.newBlockingStub(channel);
    //     log.atInfo().log("gRPC ManagedChannel initialized for host: {} and port: {}", host, port);
    // }

    public GrpcMessageSender(@Value("${grpc.server.host}") String host, @Value("${grpc.client.port}") int port) {
        this.host = host;
        this.port = port;
        this.channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
        // this.stub = grpcServiceGrpc.newBlockingStub(channel);
        this.stub = grpcServiceGrpc.newStub(channel);
        log.atWarning().log("gRPC ManagedChannel initialized for host: %s and port: %s", host, port);
    }
    
/**
 * to send request to grpc sever
 * @param message
 */
    public void sendRequest(String message){
        // ManagedChannel channel = ManagedChannelBuilder.forAddress(host, port)
        //         .usePlaintext()
        //         .build();

        // // For blocking stub

        // grpcServiceGrpc.grpcServiceBlockingStub stub = grpcServiceGrpc.newBlockingStub(channel);

        // UnidirectionalRequest request = UnidirectionalRequest.newBuilder()
        //         .setUnirequest(message)
        //         .build();

        
        // long startTime = System.currentTimeMillis();
       
        // UnidirectionalResponse response = stub.sendGrpcUniRequest(request);

        // long endTime = System.currentTimeMillis();

        // long timeTaken = endTime - startTime;

        // System.out.println("Received response: " + response.getUniresponse());
        // System.out.println("Time taken for response: " + timeTaken + " ms");

        // For non-blocking stub
        // grpcServiceGrpc.grpcServiceBlockingStub stub = grpcServiceGrpc.newStub(channel);
        try{
        UnidirectionalRequest request = UnidirectionalRequest.newBuilder()
                .setUnirequest(message)
                .build();

        log.atWarning().log("Request to GRPC server: %s",request.getUnirequest());

        stub.sendGrpcUniRequest(request, new StreamObserver<UnidirectionalResponse>() {
            @Override
            public void onNext(UnidirectionalResponse response) {
                log.atInfo().log("Response from server: %s",response.getUniresponse());
            }

            // @Override
            // public void onError(Throwable t) {
            //     log.atInfo().log("Error: {}" , t.getMessage());
            // }

            @Override
            public void onError(Throwable t) {
                if (t instanceof io.grpc.StatusRuntimeException) {
                    io.grpc.StatusRuntimeException statusException = (io.grpc.StatusRuntimeException) t;
                    io.grpc.Status.Code statusCode = statusException.getStatus().getCode();

                    switch (statusCode) {
                        case UNAVAILABLE:{
                            log.atSevere().log("Server is unavailable. Please check if the server is running or network connectivity.");
                            // Retry logic or alerting can be added here.
                            // log.atInfo().log("Retrying request...");
                            // try {
                            //     Thread.sleep(3000); // Wait for 3 seconds before retrying
                            //     sendRequest("Your message here"); // Retry sending the request
                            // } catch (InterruptedException e) {
                            //     log.atSevere().log("Retry interrupted: {}", e.getMessage());
                            // }
                            break;
                        }

                        case INVALID_ARGUMENT:
                            log.atSevere().log("Invalid argument provided: %s", statusException.getMessage());
                            break;

                        case DEADLINE_EXCEEDED:
                            log.atSevere().log("Deadline exceeded for the request. Consider increasing the timeout.");
                            break;

                        case NOT_FOUND:
                            log.atSevere().log("Requested resource not found: %s", statusException.getMessage());
                            break;

                        case PERMISSION_DENIED:
                            log.atSevere().log("Permission denied: %s", statusException.getMessage());
                            break;

                        case UNIMPLEMENTED:
                            log.atSevere().log("Method not implemented on the server: %s", statusException.getMessage());
                            break;

                        case INTERNAL:
                            log.atSevere().log("Internal server error: %s", statusException.getMessage());
                            break;

                        case RESOURCE_EXHAUSTED:
                            log.atSevere().log("Resource exhausted: %s", statusException.getMessage());
                            break;

                        case UNKNOWN:
                        default:
                            log.atSevere().log("An unknown error occurred: %s", statusException.getMessage());
                            break;
                    }
                } else if (t instanceof IllegalArgumentException) {
                    log.atSevere().log("Illegal argument exception occurred: %s", t.getMessage());
                } else if (t instanceof IllegalStateException) {
                    log.atSevere().log("Illegal state exception occurred: %s", t.getMessage());
                } else {
                    log.atSevere().log("An unexpected error occurred: %s", t.getMessage());
                }
            }


            @Override
            public void onCompleted() {
                log.atInfo().log("Request Processed successfully");
            }
        });
        } catch (Exception e) {
            log.atSevere().log("Exception occurred: %s", e.getMessage());
        }

        log.atInfo().log("Main thread state after gRPC call: %s", Thread.currentThread().getState());
        log.atInfo().log("Is main thread alive? %s", Thread.currentThread().isAlive());

       
        //     Thread.sleep(5000);
        // } catch (InterruptedException e) {
        //     // TODO Auto-generated catch block
        //     e.printStackTrace();
        // }

        // channel.shutdown();
    }

    @Override
    public void sendMessage(Map<String, Object> messageMap) {
        String actualMessage = (String) messageMap.get("message");
        sendRequest(actualMessage);
    }

    @PreDestroy
    public void shutdownChannel() {
        if (channel != null && !channel.isShutdown()) {
            channel.shutdown();
            log.atInfo().log("gRPC channel shut down.");
        }
    }
    
}
