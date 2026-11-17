package binary.stack.service;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.net.UnknownHostException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.commons.codec.binary.Hex;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import binary.stack.config.StackConfig;
import binary.stack.datastore.SStackDatastore;
import binary.stack.util.GenericUtil;
import binary.stack.util.MetricTags;
import binary.stack.util.SocketUtil;
import binary.stack.util.StackUtil;
import binary.stack.util.TransactionTracker;
import lombok.extern.flogger.Flogger;

@Service
@Flogger
public class DiameterServer {
    private static final int DIAMETER_VERSION = 1;

    @Autowired
    private MessageSender messageSender;

    @Autowired
    private SStackDatastore stackDS;

    @Autowired
    private StackUtil util;

    @Autowired
    private GenericUtil genUtil;

    @Autowired
    private TransactionTracker transactionTracker;

    private static final int SESSION_ID_AVP = 263;
    private static final int SUBSCRIPTION_ID = 443;
    private static final int CC_REQ_TYPE = 416;
    private static final int CC_REQ_NUM = 415;
    private static final int SERVICE_NUM = 0;
    private static final int IMSI = 1;
    private static final int USER_NAME = 3;

    // indexes to fetch from decoded List
    private static final int VERSION = 0;
    private static final int LENGTH = 1;
    private static final int FLAGS = 2;
    private static final int COMMAND_CODE = 3;
    private static final int APP_ID = 4;
    private static final int HOP_BY_HOP_ID = 5;
    private static final int END_TO_END_ID = 6;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private StackConfig config;

    private ExecutorService reqHandler;


    @Autowired
    public DiameterServer(StackConfig config) {
        reqHandler = Executors.newFixedThreadPool(config.getSocketThreads());
    }

    /**
     * 
     * @param message
     * @return true if passed message is a DWR (Device-WatchDog-Request)
     * 
     */
    private boolean isDWR(byte[] message) {
        // Check Diameter version
        if (message.length < 20 || message[0] != DIAMETER_VERSION) {
            return false;
        }

        // Extract Command-Code and Flags
        int commandCode = ((message[5] & 0xFF) << 16) | ((message[6] & 0xFF) << 8) | (message[7] & 0xFF);
        boolean isRequest = (message[4] & 0x80) != 0;

        // DWR has Command-Code = 280 and is a request
        return commandCode == 280 && isRequest;
    }

    /**
     * for a given hopbyHopId and endToEndId , forms a DWA(Device-Watch-Dog-Answer)
     * 
     * @return byte[] of DWA
     */
    public byte[] encodeDWA(int hopByHopId, int endToEndId) {

        List<byte[]> avps = new ArrayList<>();

        avps.add(encodeAVP(264, config.getOriginHost().getBytes()));

        // Add Origin-Realm AVP
        avps.add(encodeAVP(296, config.getOriginRealm().getBytes()));
        avps.add(encodeAVP(268, ByteBuffer.allocate(4).putInt(2001).array()));

        int totalLength = 20; // Header size
        for (byte[] avp : avps) {
            totalLength += avp.length;
        }

        // Create Diameter header
        ByteBuffer buffer = ByteBuffer.allocate(totalLength);
        buffer.put((byte) 1); // Version
        buffer.put((byte) ((totalLength >> 16) & 0xFF));
        buffer.put((byte) ((totalLength >> 8) & 0xFF));
        buffer.put((byte) (totalLength & 0xFF));
        buffer.putInt(280); // Command Code for CER/CEA
        buffer.putInt(0); // Application ID (Base Protocol)
        buffer.putInt(hopByHopId); // Hop-by-Hop ID (should match CER request)
        buffer.putInt(endToEndId); // End-to-End ID (should match CER request)

        // Add AVPs
        for (byte[] avp : avps) {
            buffer.put(avp);
        }

        return buffer.array();
    }

    /**
     * Handles Messages of Type CER / DWR or any other Diameter Message
     * 
     * @param message
     * @param socket
     * 
     */
    void handleMessage(byte[] message, Socket socket) {

        long st = System.currentTimeMillis();
        if (!isCER(message)) {
            log.atInfo().log("Received a non-CER message with :%s bytes", message.length);

            // implement logic to push to Kafka if CCA / RAA

            if (isDWR(message)) {
                log.atInfo().log("Received DWR");
                genUtil.stats.event(MetricTags.DWR_EVENT);
                genUtil.stats.incConc(MetricTags.DWR_REQUEST);
                long s_time = Instant.now().toEpochMilli();
                int hopByHopId = ByteBuffer.wrap(message, 12, 4).getInt();
                int endToEndId = ByteBuffer.wrap(message, 16, 4).getInt();
                byte[] dwa = encodeDWA(hopByHopId, endToEndId);

                log.atFine().log("Socket Obj is :%s ", socket.hashCode());
                try {

                    OutputStream out = socket.getOutputStream();
                    out.write(dwa);
                    out.flush();
                    log.atFine().log("Socket is closed 8:%s", socket.isClosed());
                } catch (IOException e) {
                    log.atSevere().log("IO Exception occurred while replying DWA");
                    log.atSevere().log("Message:%s Cause:%s Trace:%s ", e.getMessage(), e.getCause(),
                            e.getStackTrace());

                }
                log.atInfo().log("Sent DWA.");
                genUtil.stats.event(MetricTags.DWA_EVENT);
                genUtil.stats.decConc(MetricTags.DWR_REQUEST);
                genUtil.stats.observe((Instant.now().toEpochMilli() - s_time), TimeUnit.MILLISECONDS,
                        genUtil.getTag(MetricTags.DWR_REQUEST[1], MetricTags.DWR_RESPONSE[0]));
                return;

            }

            // extract header and decide if CCR or RAA
            List<Integer> decoded = util.decodeHeader(message);
            log.atInfo().log("decoded %s", decoded);
            int commandCode = decoded.get(COMMAND_CODE);
            int flags = decoded.get(FLAGS);
            int hh = decoded.get(HOP_BY_HOP_ID);
            int ee = decoded.get(END_TO_END_ID);
            int appId = decoded.get(APP_ID);

            log.atInfo().log("commandCode %s", commandCode);
            // fetch session Id
            String sessionId = "";
            String subscriptionId = "";
            String hostAddr = makeClientId(socket);
            int reqType = -1;
            int reqNum = -1;
            try {
                log.atInfo().log("extrart SID");
                byte[] avpData = util.extractAVPData(message, SESSION_ID_AVP).get(0);
                sessionId = new String(avpData, StandardCharsets.UTF_8);
                log.atInfo().log("sessionId %s", sessionId);
                List<byte[]> subsIdAvps = util.extractAVPData(message, SUBSCRIPTION_ID);
                log.atInfo().log("subsId AVP arr : %s", subsIdAvps);

                List<byte[]> ccreqT = util.extractAVPData(message, CC_REQ_TYPE);
                if (!ccreqT.isEmpty()) {
                    byte[] reqT = ccreqT.get(0);
                    reqType = util.byteArrytoInt(reqT);
                }

                List<byte[]> ccreqN = util.extractAVPData(message, CC_REQ_NUM);
                if (!ccreqN.isEmpty()) {
                    byte[] reqN = ccreqN.get(0);
                    reqNum = util.byteArrytoInt(reqN);
                }

                // byte[] reqT = util.extractAVPData(message, CC_REQ_TYPE).get(0);
                // reqType = util.byteArrytoInt(reqT);
                // byte[] reqN = util.extractAVPData(message, CC_REQ_NUM).get(0);
                // reqNum = util.byteArrytoInt(reqN);
                byte[] subsId = null;
                for (int i = 0; i < subsIdAvps.size(); i++) {

                    byte[] curr = subsIdAvps.get(i);
                    if (curr.length == 4) {
                        int subsType = util.byteArrytoInt(curr);

                        // pick one of SERVICE_NUM, IMSI or USER_NAME based on config
                        switch (config.getSubsIdType()){
                            case SERVICE_NUM:{
                                subsId = subsIdAvps.get(1);
                                log.atFine().log("ServiceNum extracted Hex is :%s ",Hex.encodeHexString(subsId));
                            }break;
                            case IMSI:{
                                subsId = subsIdAvps.get(3);
                                log.atFine().log("IMSI extracted Hex is :%s ",Hex.encodeHexString(subsId));
                            }break;
                            case USER_NAME:{
                                subsId = subsIdAvps.get(5);
                                log.atFine().log("UserName extracted Hex is :%s ",Hex.encodeHexString(subsId));
                            }
                            default:{
                                subsId = subsIdAvps.get(1);
                                log.atFine().log("ServiceNum extracted Hex is :%s ",Hex.encodeHexString(subsId));
                            }
                        }
                        /* Temporarily commented to test  above new block of code for UserName case when Subscription-Id-Type is 3
                        if (subsType == 0) {
                            if (i % 2 == 0) {
                                subsId = subsIdAvps.get(i + 1);
                                log.atInfo().log("Index :%s Val:%s ", i, subsId);
                                break;
                            } else {
                                subsId = subsIdAvps.get(i - 1);
                                log.atInfo().log("Index :%s Val:%s ", i, subsId);
                                break;
                            }
                        }
                        */
                    }

                }
                if (subsId == null) {
                    log.atWarning().log("SID:%s SubsId not found in Request.", sessionId);
                    subsId = subsIdAvps.get(1);
                    log.atFine().log("ServiceNum extracted Hex is :%s ",Hex.encodeHexString(subsId));
                } else {
                    subscriptionId = new String(subsId, StandardCharsets.UTF_8);
                    if(log.atInfo().isEnabled()) log.atInfo().log("Subscription Id used as key is : %s ", subscriptionId);
                }

                log.atInfo().log("subsId :%s ", subscriptionId);

            } catch (RuntimeException r) {
                log.atInfo().log("runtimeError message:%s cause:%s trace:%s.", r.getMessage(), r.getCause(),
                        r.getStackTrace());
            } catch (Exception e) {
                log.atInfo().log("Exception message:%s cause:%s trace:%s.", e.getMessage(), e.getCause(),
                        e.getStackTrace());
            }

            log.atWarning().log("SID:%s Received CCR with Flag: %s CommandCode: %s ReqType: %s ReqNum: %s HH:%s EE:%s ", sessionId,
                    flags, commandCode, reqType, reqNum, hh, ee);

            ObjectNode rootNode = objectMapper.createObjectNode();
            rootNode.putPOJO("Req-Time", Instant.now().getEpochSecond());
            rootNode.putPOJO("Resp-Kafka-Topic", config.getKafkaConsumerTopic());
            rootNode.putPOJO("Host-Addr", hostAddr);
            rootNode.putPOJO("sessionId", sessionId);

            String bytesStr = null;

            switch (config.getConvAlgo()) {
                case "BASE64": {
                    log.atFine().log("SID:%s Converting to Base64", sessionId);
                    bytesStr = byteArrayToBase64(message);

                }
                    break;

                case "HEX": {
                    log.atInfo().log("SID:%s Converting to Hex", sessionId);
                    bytesStr = bytesToHex(message);
                }
                    break;
                default: {
                    log.atSevere().log("Cannot use :%s for Encoding Payload.", config.getConvAlgo());
                }
                    break;
            }
            // bytesToHex(message);

            rootNode.putPOJO("Payload-Data", bytesStr);
            rootNode.putPOJO("Message-Type", "JSON");
            String actualMessage = null;
            try {
                actualMessage = objectMapper.writeValueAsString(rootNode);
            } catch (JsonProcessingException e) {
                log.atSevere().log(
                        "JsonProcessing Exception occurred in DiameterServer handleMessage with message:%s cause:%s Trace:%s ",
                        e.getMessage(), e.getCause(), e.getStackTrace());
            }

            Map<String, Object> reqMap = new HashMap<>();

            reqMap.put("sessionId", sessionId);
            reqMap.put("message", actualMessage);
            log.atFine().log("SID:%s Request String formed to be pushed into Kafka is : %s", sessionId, actualMessage);

            switch (reqType) {
                case 1: {
                    stackDS.attachSessionToSubscriber(subscriptionId, sessionId);
                    stackDS.mapSessionWithSubscriber(sessionId, subscriptionId);
                    log.atInfo().log("SID:%s mapped session to subscriber :%s ", sessionId, subscriptionId);
                }
                    break;
                case 2: {
                    if (subscriptionId == null || subscriptionId.isBlank()) {
                        log.atWarning().log("SID:%s subsId not found in Packet, fetching from DS.", sessionId);
                        subscriptionId = stackDS.fetchSubscriptionIdOfSession(sessionId);
                    }
                    if (subscriptionId == null) {
                        log.atWarning().log("SID:%s SubsId not found.", sessionId);
                    }
                }
                    break;
                case 3: {
                    if (subscriptionId == null || subscriptionId.isBlank()) {
                        log.atWarning().log("SID:%s subsId not found in Packet, fetching from DS.", sessionId);
                        subscriptionId = stackDS.fetchSubscriptionIdOfSession(sessionId);
                    }
                    if (subscriptionId == null) {
                        log.atWarning().log("SID:%s SubsId not found.", sessionId);
                    }
                    stackDS.detachSessionFromSubscriber(sessionId, subscriptionId);
                    stackDS.removeSession(sessionId);
                    log.atWarning().log("SID:%s Removed session from DS.", sessionId);
                }
                    break;
                case 4: {
                    log.atInfo().log("CC-RequestType is 4, Ignoring REDIS operations.");
                }
                    break;
                default:
                    log.atWarning().log("SID:%s UNKNOWN  CC-Request-Type :%s Ignoring REDIS operations", sessionId,
                            reqType);
                    break;
            }

            reqMap.put("key", subscriptionId);
            reqMap.put("sessionId", sessionId);
            log.atSevere().log("SID:%s KEY used is :%s ",sessionId, reqMap.get("key"));
            genUtil.publishRequestEvent(appId, commandCode, flags);

            long cRTT = System.currentTimeMillis() - st;
            long ps = System.currentTimeMillis();
            transactionTracker.track(hh, sessionId);
            messageSender.sendMessage(reqMap);
            long pRTT = System.currentTimeMillis() - ps;
            log.atWarning().log("SID:%s CommandCode: %s HH:%s EE:%s published REQ to Kafka with cRTT:%s ms pRTT:%s ms tRTT:%s ", sessionId, commandCode, hh, ee, cRTT, pRTT, (System.currentTimeMillis() - st));

        } else {
            log.atInfo().log("Received CER.");
            genUtil.stats.event(MetricTags.CER_EVENT);
            genUtil.stats.incConc(MetricTags.CER_REQUEST);
            long s_time = Instant.now().toEpochMilli();

            int hopByHopId = ByteBuffer.wrap(message, 12, 4).getInt();
            int endToEndId = ByteBuffer.wrap(message, 16, 4).getInt();

            byte[] responseBytes = encodeCEA(hopByHopId, endToEndId);

            log.atFine().log("Socket Obj is :%s ", socket.hashCode());
            try {
                OutputStream out = socket.getOutputStream();
                out.write(responseBytes);
                out.flush();
                log.atFine().log("Socket is closed 8:%s", socket.isClosed());
            } catch (IOException e) {
                log.atSevere().log("IO Exception occurred while replying CEA");
                log.atSevere().log("Message:%s Cause:%s Trace:%s ", e.getMessage(), e.getCause(), e.getStackTrace());
            }
            log.atInfo().log("Sent CEA.");
            genUtil.stats.event(MetricTags.CEA_EVENT);
            genUtil.stats.decConc(MetricTags.CER_REQUEST);
            genUtil.stats.observe((Instant.now().toEpochMilli() - s_time), TimeUnit.MILLISECONDS,
                    genUtil.getTag(MetricTags.CER_REQUEST[1], MetricTags.CER_RESPONSE[0]));
            String clientId = makeClientId(socket);
            log.atSevere().log("ClientId formed is :%s ", clientId);
            SocketUtil.socketMap.put(clientId, socket);
            log.atFine().log("Socket is closed 4:%s", socket.isClosed());
        }

    }

    public String makeClientId(Socket socket) {
        return socket.getInetAddress().toString();
    }

    public void handleClient(Socket socket) {
        try {
            InputStream in = socket.getInputStream();
            byte[] headerBuffer = new byte[20]; // Diameter header size

            while (true) {
                // Step 1: Read the fixed-length header
                int bytesRead = readFully(in, headerBuffer, 20);

                if (bytesRead == -1) {
                    log.atSevere().log("Client disconnected gracefully from socket IP: %s Port: %s",
                            socket.getInetAddress(), socket.getPort());

                    // when client disconnects remove the Entry from the map
                    SocketUtil.socketMap.remove(makeClientId(socket));
                    break;
                }

                // Step 2: Extract the message length from the header
                int messageLength = ((headerBuffer[1] & 0xFF) << 16) |
                        ((headerBuffer[2] & 0xFF) << 8) |
                        (headerBuffer[3] & 0xFF);

                if (messageLength < 20) {
                    log.atSevere().log("Invalid Diameter message length: %s", messageLength);
                    break; // Malformed message
                }

                log.atFine().log("Diameter message length: %s", messageLength);

                // Step 3: Read the rest of the message based on the extracted length
                byte[] messageBuffer = new byte[messageLength - 20]; // Remaining payload
                bytesRead = readFully(in, messageBuffer, messageLength - 20);

                if (bytesRead == -1) {
                    log.atSevere().log("Client disconnected before full message was received.");
                    // when client disconnects remove the Entry from the map
                    SocketUtil.socketMap.remove(makeClientId(socket));
                    break;
                }

                // Step 4: Process the complete message
                byte[] completeMessage = new byte[messageLength];
                System.arraycopy(headerBuffer, 0, completeMessage, 0, 20);
                System.arraycopy(messageBuffer, 0, completeMessage, 20, messageLength - 20);

                reqHandler.submit(() -> handleMessage(completeMessage, socket));
                Arrays.fill(headerBuffer, (byte) 0);

            }

        } catch (IOException e) {
            log.atSevere().log("IO Exception occurred while handling client with Message:%s Cause:%s Trace:%s ", e.getMessage(), e.getCause(), e.getStackTrace());
        } catch (Exception e) {
            log.atSevere().log("Unexpected exception while handling client with Message:%s Cause:%s Trace:%s ", e.getMessage(), e.getCause(), e.getStackTrace());
        } finally {
            try {
                if (socket != null && !socket.isClosed()) {
                    socket.close();
                    log.atSevere().log("Socket closed successfully");
                    SocketUtil.socketMap.remove(makeClientId(socket));
                }
            } catch (IOException ex) {
                log.atSevere().log("Error while closing socket with Message:%s Cause:%s Trace:%s ", ex.getMessage(), ex.getCause(), ex.getStackTrace());
                SocketUtil.socketMap.remove(makeClientId(socket));
            }
        }
    }

    /**
     * Reads length number of bytes into the buffer from the inputStream (in)
     * 
     * @param in
     * @param buffer
     * @param length
     * @return
     * @throws IOException
     */
    private int readFully(InputStream in, byte[] buffer, int length) throws IOException {
        int totalBytesRead = 0;

        while (totalBytesRead < length) {
            int bytesRead = in.read(buffer, totalBytesRead, length - totalBytesRead);

            if (bytesRead == -1) {
                return -1; // End of stream
            }

            totalBytesRead += bytesRead;
        }

        return totalBytesRead;
    }

    public byte[] encodeCEA(int hopByHopId, int endToEndId) {
        List<byte[]> avps = new ArrayList<>();

        // Add Origin-Host AVP
        avps.add(encodeAVP(264, config.getOriginHost().getBytes()));

        // Add Origin-Realm AVP
        avps.add(encodeAVP(296, config.getOriginRealm().getBytes()));

        // Add Host-IP-Address AVP
        InetAddress ip;
        try {
            ByteBuffer buff = ByteBuffer.allocate(6);
            ip = InetAddress.getByName(config.getOriginIp());

            buff.put((byte) 0);
            buff.put((byte) 1); // append IP Adress Family before actual IP Address
            buff.put(ip.getAddress());

            avps.add(encodeAVP(257, buff.array()));
        } catch (UnknownHostException e) {
            log.atSevere().log(
                    "unknownHost Exception occurred while encoding CEA for endToEndId:%s with Message:%s Cause:%s Trace:%s ",
                    endToEndId, e.getMessage(), e.getCause(), e.getStackTrace());
        } catch (Exception e) {
            log.atSevere().log(
                    "Exception occurred while encoding CEA for endToEndId:%s with Message:%s Cause:%s Trace:%s ",
                    endToEndId, e.getMessage(), e.getCause(), e.getStackTrace());
        }

        // Add Vendor-Id AVP
        avps.add(encodeAVP(266, ByteBuffer.allocate(4).putInt(10415).array())); // 3GPP Vendor ID

        avps.add(encodeAVP(265, ByteBuffer.allocate(4).putInt(10415).array())); // 3GPP Vendor ID
        // Add Product-Name AVP
        avps.add(encodeAVP(269, "Java Diameter Server".getBytes()));

        // Add Auth-Application-Id AVP

        avps.add(encodeAVP(258, ByteBuffer.allocate(4).putInt(config.getSupportedAppId()).array()));

        // avps.add(encodeAVP(258, ByteBuffer.allocate(4).putInt(16777238).array())); //
        // Base Protocol ID

        // Add Result-Code AVP (2001 = DIAMETER_SUCCESS)
        avps.add(encodeAVP(268, ByteBuffer.allocate(4).putInt(2001).array()));

        avps.add(encodeAVP(267, ByteBuffer.allocate(4).putInt(1).array()));
        // Calculate total length
        int totalLength = 20; // Header size
        for (byte[] avp : avps) {
            totalLength += avp.length;
        }

        // Create Diameter header
        ByteBuffer buffer = ByteBuffer.allocate(totalLength);
        buffer.put((byte) 1); // Version
        buffer.put((byte) ((totalLength >> 16) & 0xFF));
        buffer.put((byte) ((totalLength >> 8) & 0xFF));
        buffer.put((byte) (totalLength & 0xFF));
        buffer.putInt(257); // Command Code for CER/CEA
        buffer.putInt(0); // Application ID (Base Protocol)
        buffer.putInt(hopByHopId); // Hop-by-Hop ID (should match CER request)
        buffer.putInt(endToEndId); // End-to-End ID (should match CER request)

        // Add AVPs
        for (byte[] avp : avps) {
            buffer.put(avp);
        }

        return buffer.array();
    }

    private static byte[] encodeAVP(int avpCode, byte[] value) {
        int length = 8 + value.length; // 8 bytes for AVP header
        int padding = (4 - (length % 4)) % 4;
        ByteBuffer buffer = ByteBuffer.allocate(length + padding);
        buffer.putInt(avpCode); // AVP Code
        buffer.put((byte) 0x40); // Mandatory flag
        buffer.put((byte) 0); // Reserved
        buffer.putShort((short) length); // Length
        buffer.put(value); // Value
        return buffer.array();
    }

    private boolean isCER(byte[] message) {
        // Check Diameter version
        if (message.length < 20 || message[0] != DIAMETER_VERSION) {
            return false;
        }

        // Extract Command-Code and Flags
        int commandCode = ((message[5] & 0xFF) << 16) | ((message[6] & 0xFF) << 8) | (message[7] & 0xFF);
        boolean isRequest = (message[4] & 0x80) != 0;

        // CER has Command-Code = 257 and is a request
        return commandCode == 257 && isRequest;
    }

    public static String bytesToHex(byte[] bytes) {
        return Hex.encodeHexString(bytes);
    }

    public static String byteArrayToBase64(byte[] byteArray) {
        log.atWarning().log("Received byteArr of size %s to encode to BASE64", byteArray.length);
        return Base64.getEncoder().encodeToString(byteArray);
    }

}