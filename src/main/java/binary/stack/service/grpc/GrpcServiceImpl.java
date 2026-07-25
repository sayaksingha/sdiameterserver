package binary.stack.service.grpc;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import com.grpc.binary.stack.UnidirectionalRequest;
import com.grpc.binary.stack.UnidirectionalResponse;
import com.grpc.binary.stack.grpcServiceGrpc;

import binary.stack.service.KafkaExecutorRunnable;
import io.grpc.stub.StreamObserver;
import lombok.extern.flogger.Flogger;

@Service
@Flogger
@ConditionalOnProperty(value = "stack.messagesender", havingValue = "Grpc")
public class GrpcServiceImpl extends grpcServiceGrpc.grpcServiceImplBase {

    private final ExecutorService executorService = Executors.newFixedThreadPool(15);

    @Override
    public void sendGrpcUniRequest(UnidirectionalRequest request,
            StreamObserver<UnidirectionalResponse> responseObserver) {

        try {

            String message = request.getUnirequest();
            log.atInfo().log("Received response from GRPC: %s", message);

            if (message == null || message.isEmpty()) {
                throw new IllegalArgumentException("Request message cannot be null or empty");
            }
            try {
                KafkaExecutorRunnable runnableTask = new KafkaExecutorRunnable(message, System.currentTimeMillis());
                executorService.execute(runnableTask);

                UnidirectionalResponse response = UnidirectionalResponse.newBuilder()
                        .setUniresponse("1")
                        .build();
                responseObserver.onNext(response);
                responseObserver.onCompleted();

            } catch (Exception e) {
                log.atSevere().log(
                        " Exception occured while submiting kafka message to Executor with Message: %s Cause: %s and Trace: %s ",
                        e.getMessage(), e.getCause(), e.getStackTrace());
            }

        } catch (IllegalArgumentException e) {
            log.atSevere().log("Error processing response: %s", e.getMessage());
            responseObserver.onError(io.grpc.Status.INVALID_ARGUMENT
                    .withDescription(e.getMessage())
                    .asRuntimeException());
        } catch (Exception e) {
            log.atSevere().log("Unexpected error occurred: %s", e.getMessage());
            responseObserver.onError(io.grpc.Status.INTERNAL
                    .withDescription("An unexpected error occurred.")
                    .withCause(e)
                    .asRuntimeException());
        }
    }
}
