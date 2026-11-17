package binary.stack.service;

import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.List;

import org.springframework.stereotype.Service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.NullNode;

import binary.stack.config.StackConfig;
import binary.stack.util.GenericUtil;
import static binary.stack.util.SocketUtil.socketMap;
import binary.stack.util.StackContext;
import binary.stack.util.StackUtil;
import binary.stack.util.TransactionTracker;
import lombok.extern.flogger.Flogger;

@Service
@Flogger
public class KafkaExecutorRunnable implements Runnable {

    private static final int resultCodeAvp = 268;
    private static final int SESSION_ID_AVP = 263;
    private static final int CC_REQ_TYPE = 416;
    private static final int CC_REQ_NUM = 415;

    // indexes to fetch from decoded List
    private static final int VERSION = 0;
    private static final int LENGTH = 1;
    private static final int FLAGS = 2;
    private static final int COMMAND_CODE = 3;
    private static final int APP_ID = 4;
    private static final int HOP_BY_HOP_ID = 5;
    private static final int END_TO_END_ID = 6;

    private String message;

    private ObjectMapper objectMapper;

    private StackConfig config;

    private StackUtil util;

    private GenericUtil genUtil;

    private TransactionTracker transactionTracker;

    private long sTime;

    public KafkaExecutorRunnable(String message, long sTime) {
        this.message = message;
        this.sTime = sTime;
        this.objectMapper = StackConfig.objectMapper;
        this.config = StackContext.getConfig();
        this.util = StackContext.getStackUtil();
        this.genUtil = StackContext.getGenericUtil();
        this.transactionTracker = StackContext.getTransactionTracker();
    }

    public KafkaExecutorRunnable() {

    }

    public ByteBuffer buildHeader(int avpLength, int endToEndId, int hopByHopId) {

        int totalLength = 20 + avpLength;
        ByteBuffer buffer = ByteBuffer.allocate(totalLength);
        buffer.put((byte) 1); // Version
        buffer.put((byte) ((totalLength >> 16) & 0xFF));
        buffer.put((byte) ((totalLength >> 8) & 0xFF));
        buffer.put((byte) (totalLength & 0xFF));
        buffer.putInt(272); // Command Code for 3GPP Gx
        buffer.putInt(16777238); // Application ID (Gx)
        buffer.putInt(hopByHopId); // Hop-by-Hop ID
        buffer.putInt(endToEndId); // End-to-End ID

        return buffer;
    }

    public static byte[] hexStringToByteArray(String s) {
        int len = s.length();
        byte[] data = new byte[len / 2];
        for (int i = 0; i < len; i += 2) {
            data[i / 2] = (byte) ((Character.digit(s.charAt(i), 16) << 4)
                    + Character.digit(s.charAt(i + 1), 16));
        }
        return data;
    }

    public static byte[] base64ToByteArray(String base64String) {
        return Base64.getDecoder().decode(base64String);
    }

    @Override
    public void run() {
        // process CCA / RAR
        /*
         * {"reqTime":epochSeconds,"respKafkaTopic":"topic","payloadData":""}
         */

        long tpickedat = System.currentTimeMillis();
        log.atInfo().log("received message in Runnable :%s ", message);

        int reqType = -1;
        int reqNum = -1;
        try {
            JsonNode rootNode = objectMapper.readTree(message);

            JsonNode payload = rootNode.findPath("Payload-Data");
            String hostAddr = rootNode.findPath("Host-Addr").asText(config.getPrimaryHost());
            log.atInfo().log("HOST Address fetched from RSP is : %s ", hostAddr);
            log.atFine().log("SOCKET MAP is : %s", socketMap);
            // String sessionId = rootNode.findPath("Session-Id")
            // .asText(rootNode.findPath("sessionId").asText(rootNode.findPath("SessionId").asText()));

            String sessionId = null;

            JsonNode sNode = rootNode.findPath("sessionId");
            if (sNode.isMissingNode()) {
                sNode = rootNode.findPath("Session-Id");

                if (sNode.isMissingNode()) {
                    sNode = rootNode.findPath("SessionId");
                }
            }

            if (!sNode.isMissingNode()) {
                sessionId = sNode.asText();
            }
            long reqTime = rootNode.findPath("Req-Time").asLong();

            if (payload == null || payload instanceof NullNode) {
                log.atSevere().log("Payload Received is NULL, returning");
                return;
            } else {
                String payloadStr = payload.asText();

                if (payloadStr == null || payloadStr.isEmpty() || payloadStr.length() == 0) {
                    log.atSevere().log("Payload received is Blank / Empty, returning");
                    return;
                } else {

                    byte[] ccaBytes = null;
                    switch (StackContext.config.getConvAlgo()) {
                        case "BASE64": {
                            ccaBytes = base64ToByteArray(payloadStr);

                        }
                            break;

                        case "HEX": {
                            ccaBytes = hexStringToByteArray(payloadStr);
                        }
                            break;
                        default: {
                            log.atSevere().log("Cannot use :%s for Decoding Payload.", config.getConvAlgo());
                        }
                            break;
                    }

                    List<Integer> decoded = util.decodeHeader(ccaBytes);
                    transactionTracker.complete(decoded.get(HOP_BY_HOP_ID));
                    List<byte[]> resC = util.extractAVPData(ccaBytes, resultCodeAvp);
                    int resultCode = -1;
                    if (!resC.isEmpty()) {
                        byte[] resCode = resC.get(0);
                        resultCode = ByteBuffer.wrap(resCode).getInt();
                    }

                    int flags = decoded.get(FLAGS);
                    int commandCode = decoded.get(COMMAND_CODE);
                    int appId = decoded.get(APP_ID);

                    List<byte[]> ccreqT = util.extractAVPData(ccaBytes, CC_REQ_TYPE);
                    if (!ccreqT.isEmpty()) {
                        byte[] reqT = ccreqT.get(0);
                        reqType = util.byteArrytoInt(reqT);
                    }

                    List<byte[]> ccreqN = util.extractAVPData(ccaBytes, CC_REQ_NUM);
                    if (!ccreqT.isEmpty()) {
                        byte[] reqN = ccreqN.get(0);
                        reqNum = util.byteArrytoInt(reqN);
                    }

                    log.atInfo().log("SID:%s Encoded Packet with CommandCode:%s HH:%s EE:%s ", sessionId,
                            commandCode, decoded.get(HOP_BY_HOP_ID), decoded.get(END_TO_END_ID));
                    long cEndTime = System.currentTimeMillis();
                    long cRTT = System.currentTimeMillis() - sTime;

                    log.atWarning().log(
                            "SID:%s sending response from stack with flags: %s HH:%s EE:%s commandCode: %s, ReqType: %s ReqNum: %s ",
                            sessionId, flags, decoded.get(HOP_BY_HOP_ID), decoded.get(END_TO_END_ID), commandCode, reqType, reqNum);

                    genUtil.publishResponseEvent(appId, commandCode, resultCode, cRTT, flags);

                    Socket socket = null;

                    // fetch primary Socket
                    socket = socketMap.get(hostAddr);

                    try {

                        // primary socket is either null / closed and secondary routing is enabled
                        if (socket != null && socket.isClosed()) {

                            // fetch secondary socket
                            socket = socketMap.get(config.getSecondaryHost());

                            // secondary socket is either null / closed (Drop Request, Try to close Kafka
                            // Consumer)
                            if (socket != null && socket.isClosed()) {
                                log.atSevere().log(
                                        "Secondary Host is also down while trying to outStream on socket. Dropping the Packet.",
                                        socket);
                                // add logic to Make KafkaConsumer Offline
                                return;

                            } else {
                                log.atFine().log("sending outstream on socket of Secondary Host:%s",
                                        config.getSecondaryHost());
                            }
                        } else {
                            if (socket != null && !socket.isClosed()) {
                                // primary socket is not null and not closed
                                log.atInfo().log("SID: %s Using Primary Host :%s ", sessionId, socket.getInetAddress());

                                try {

                                    OutputStream out = socket.getOutputStream();
                                    out.write(ccaBytes);
                                    out.flush();
                                    log.atSevere().log("SID: %s sent RSP to N/W to: %s  c:RTT: %s s:RTT:%s t:RTT: %s",
                                            sessionId, socket.getInetAddress(), cRTT,
                                            (System.currentTimeMillis() - cEndTime),
                                            (System.currentTimeMillis() - sTime));
                                } catch (IOException e) {
                                    log.atSevere().log(
                                            "SID:%s IoException occurred while writing to socket with message:%s cause:%s Trace:%s ",
                                            sessionId,
                                            e.getMessage(), e.getCause(), e.getStackTrace());
                                }
                                return;

                            } else if (socket == null) {
                                if (config.getPrimaryHost() != null && !config.getPrimaryHost().isEmpty()) {
                                    socket = socketMap.get(config.getPrimaryHost());
                                    try {
                                        log.atInfo().log("SID: %s Using Configured Primary Host :%s ", sessionId,
                                                socket.getInetAddress());

                                        OutputStream out = socket.getOutputStream();
                                        out.write(ccaBytes);
                                        out.flush();

                                        log.atSevere().log(
                                                "SID: %s HH:%s EE:%s sent RSP to N/W to : %s c:RTT: %s s:RTT:%s t:RTT: %s",
                                                sessionId, decoded.get(HOP_BY_HOP_ID), decoded.get(END_TO_END_ID), socket.getInetAddress(), cRTT,
                                                (System.currentTimeMillis() - cEndTime),
                                                (System.currentTimeMillis() - sTime));
                                    } catch (IOException e) {
                                        log.atSevere().log(
                                                "SID:%s IoException occurred while writing to configured Primary socket, Will try if Secondary Host is Enabled with message:%s cause:%s Trace:%s ",
                                                sessionId,
                                                e.getMessage(), e.getCause(), e.getStackTrace());
                                    }
                                    return;
                                } else if (config.getRouteToSecondaryHost() == 1) {

                                    socket = socketMap.get(config.getSecondaryHost());
                                    try {
                                        log.atInfo().log("SID: %s Using Secondary Host :%s ", sessionId,
                                                socket.getInetAddress());

                                        OutputStream out = socket.getOutputStream();
                                        out.write(ccaBytes);
                                        out.flush();

                                        log.atSevere().log(
                                                "SID: %s HH:%s EE:%s sent RSP to N/W to : %s c:RTT: %s s:RTT:%s t:RTT: %s",
                                                sessionId, decoded.get(HOP_BY_HOP_ID), decoded.get(END_TO_END_ID), socket.getInetAddress(), cRTT,
                                                (System.currentTimeMillis() - cEndTime),
                                                (System.currentTimeMillis() - sTime));
                                    } catch (IOException e) {
                                        log.atSevere().log(
                                                "SID:%s IoException occurred while writing to Secondary socket, Failed to Route. with message:%s cause:%s Trace:%s ",
                                                sessionId,
                                                e.getMessage(), e.getCause(), e.getStackTrace());
                                    }
                                    return;

                                } else {
                                    log.atSevere().log(
                                            "SID:%s PrimaryHost is down & Secondary host is not Enabled while trying to outStream on socket. Dropping the Packet.",
                                            sessionId,
                                            socket);
                                    return;
                                }

                            }
                            if (socket == null) {
                                log.atSevere().log(
                                        "SID:%s HH:%s EE:%s PrimaryHost is down & Secondary host is not Enabled while trying to outStream on socket. Dropping the Packet.", sessionId,
                                        decoded.get(HOP_BY_HOP_ID), decoded.get(END_TO_END_ID), socket);
                            }
                            return;

                        }
                    } catch (Exception e) {
                        log.atSevere().log("SID:%s HH%s EE:%s Failed to Route Packet, Socket is :%s for host:%s in Map:%s ",
                                sessionId, decoded.get(HOP_BY_HOP_ID), decoded.get(END_TO_END_ID), socket, hostAddr, socketMap);
                        return;
                    }
                    if (socket == null) {
                        log.atSevere().log(
                                "SID:%s PrimaryHost is down & Secondary host is not Enabled while trying to outStream on socket. Dropping the Packet.", sessionId
                        );
                    }
                    return;

                }
            }

        } catch (JsonProcessingException e) {
            log.atSevere().log("JsonProcessing Exception occurred in Kafka Runnable with message:%s cause:%s Trace:%s  for JSON :%s ",
                    e.getMessage(), e.getCause(), e.getStackTrace(), message);
        } catch (NullPointerException n) {
            log.atSevere().log("NullPointerException occurred in Kafka Runnable with message:%s cause:%s Trace:%s for JSON :%s",
                    n.getMessage(), n.getCause(), n.getStackTrace(), message);
        } catch (Exception e) {
            log.atSevere().log("Exception occurred in Kafka Runnable with message:%s cause:%s Trace:%s for JSON :%s ",
                    e.getMessage(),
                    e.getCause(), e.getStackTrace(), message);
        }
    }

}
