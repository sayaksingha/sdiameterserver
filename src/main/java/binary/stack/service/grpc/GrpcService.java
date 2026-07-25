package binary.stack.service.grpc;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import lombok.extern.flogger.Flogger;

@Service
@Flogger
@ConditionalOnProperty(value = "stack.messagesender", havingValue = "Grpc")
public class GrpcService {

    private Server grpcServer;

    @Value("${grpc.server.port}")
    private int port;

    private final GrpcServiceImpl grpcServiceImpl;

    public GrpcService(GrpcServiceImpl grpcServiceImpl) {
        this.grpcServiceImpl = grpcServiceImpl;
    }

    @PostConstruct
	public void startGrpcServer() {
		try {
			grpcServer = ServerBuilder.forPort(port)
					.addService(grpcServiceImpl)
					.build()
					.start();

			log.atWarning().log("gRPC Server started, listening on port: %s", port);

			Runtime.getRuntime().addShutdownHook(new Thread(() -> {
				System.out.println("Shutting down gRPC server...");
				stopGrpcServer();
			}));

			// grpcServer.awaitTermination();
			log.atInfo().log("After Strating server ");

		} catch (Exception e) {
			throw new RuntimeException("Failed to start gRPC server: %s", e);
		}
	}


    @PreDestroy
    public void stopGrpcServer() {
        if (grpcServer != null) {
            grpcServer.shutdown();
            log.atInfo().log("gRPC Server stopped.");
        }
    }
}


