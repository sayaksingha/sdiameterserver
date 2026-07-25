package binary.stack.service;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.*;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import binary.stack.config.StackConfig;
import lombok.extern.flogger.Flogger;

@Service
@Flogger
public class TransportSocket {

    @Autowired
    private DiameterServer diameterServer;

    @Autowired
    private StackConfig config;

    public TransportSocket() {
    }

    public void initSocket() {

        ServerSocket serverSocket = null;
        try {

            log.atSevere().log("SOCKET PORT IS :%s ", config.getSocketPort());

            serverSocket = new ServerSocket(config.getSocketPort());
            System.out.println("Server is listening on port " + config.getSocketPort());

            while (true) {

                try {
                    Socket clientSocket = serverSocket.accept();
                    log.atInfo().log("New client connected: %s port :%s ", clientSocket.getInetAddress(),
                            clientSocket.getPort());

                    CompletableFuture.runAsync(() -> {
                        try{
                            diameterServer.handleClient(clientSocket);
                        } catch (Exception e) {
                            log.atSevere().log("Client handler crashed with Message:%s Cause:%s Trace:%s ", e.getMessage(), e.getCause(), e.getStackTrace());
                            try {
                                clientSocket.close();
                            } catch (Exception closeEx) {
                                log.atWarning().log("Failed to close socket with Message:%s Cause:%s Trace:%s", closeEx.getMessage(), closeEx.getCause(), closeEx.getStackTrace());
                            }
                        }

                    });

                } catch (Exception e) {
                    log.atSevere().log("Exception occurred in initSocket with message:%s cause:%s and Trace:%s",
                            e.getMessage(),
                            e.getCause(), e.getStackTrace());

                }
            }
        } catch (IOException e) {
            log.atSevere().log("IO Exception occurred in TransportSocket with message:%s cause:%s and Trace:%s",
                    e.getMessage(),
                    e.getCause(), e.getStackTrace());
        } catch (Exception e) {
            log.atSevere().log("Exception occurred in TransportSocket with message:%s cause:%s and Trace:%s",
                    e.getMessage(),
                    e.getCause(), e.getStackTrace());
        } finally {
            try {
                if (serverSocket != null)
                    serverSocket.close();

            } catch (IOException e) {
                log.atSevere().log(
                        "IO Exception occurred while closing Socket in Finally Block with message:%s cause:%s and Trace:%s",
                        e.getMessage(), e.getCause(), e.getStackTrace());
            }
            catch (Exception e) {
                log.atSevere().log(
                        "Exception occurred while closing Socket in Finally Block with message:%s cause:%s and Trace:%s",
                        e.getMessage(), e.getCause(), e.getStackTrace());
            }
        }
    }

}
