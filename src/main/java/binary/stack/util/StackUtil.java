package binary.stack.util;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import binary.stack.config.StackConfig;
import lombok.extern.flogger.Flogger;

@Service
@Flogger
public class StackUtil {

    @Autowired
    private StackConfig config;

    public boolean validateHost(String hostname, String IPAddr) {
        String configHostname = config.getPrimaryHost();
        return configHostname.equalsIgnoreCase(hostname);

    }

    /**
     * Returns a List where indexes
     * 0- version,
     * 1- length,
     * 2- flags,
     * 3- commandCode,
     * 4- ApplicationId,
     * 5- HopByHopId,
     * 6- EndToEndId
     * @param reqBytes
     * @return
     */
    public List<Integer> decodeHeader(byte[] reqBytes) {

        if (reqBytes.length < 20) {
            log.atSevere().log("Cannot decode Header, Length of Header is less than 20 Bytes.");
            return null;
        }
        ByteBuffer buffer = ByteBuffer.wrap(reqBytes);

        // Decode fields
        byte version = buffer.get(); // 1 byte
        int length = ((buffer.get() & 0xFF) << 16) | ((buffer.get() & 0xFF) << 8) | (buffer.get() & 0xFF);
        int flags = buffer.get() & 0xFF; // 1 byte
        int commandCode = ((buffer.get() & 0xFF) << 16) | ((buffer.get() & 0xFF) << 8) | (buffer.get() & 0xFF);
        int applicationId = buffer.getInt(); // 4 bytes
        int hopByHopId = buffer.getInt(); // 4 bytes
        int endToEndId = buffer.getInt();

        log.atInfo().log("Version: " + version);
        log.atInfo().log("Length: " + length);
        log.atInfo().log("Flag: " + flags);
        log.atInfo().log("Command Code: " + commandCode);
        log.atInfo().log("Application ID: " + applicationId);
        log.atInfo().log("Hop-by-Hop ID: " + hopByHopId);
        log.atInfo().log("End-to-End ID: " + endToEndId);

        List<Integer> headerValues = new ArrayList<Integer>();

        headerValues.add((int) version);
        headerValues.add(length);
        headerValues.add(flags);
        headerValues.add(commandCode);
        headerValues.add(applicationId);
        headerValues.add(hopByHopId);
        headerValues.add(endToEndId);

        return headerValues;
    }

    public List<byte[]> extractAVPData(byte[] reqBytes, int targetAVPCode) {

        List<byte[]> avpDataList = new ArrayList<>();
        List<byte[]> actualDataList = new ArrayList<>();

        if (reqBytes == null || reqBytes.length < 20) {
            log.atInfo().log("Header must be at least 20 bytes long");
            return null;
        }

        byte[] messageBody = new byte[reqBytes.length - 20];
        System.arraycopy(reqBytes, 20, messageBody, 0, reqBytes.length - 20);

        ByteBuffer buffer = ByteBuffer.wrap(messageBody);

        while (buffer.remaining() >= 8) {

            int avpCode = buffer.getInt();
            log.atFine().log("avpcode : %s ", avpCode);
            byte flag = buffer.get();
            log.atFine().log("Flag:%s", flag);
            int length = ((buffer.get() & 0xFF) << 16) | ((buffer.get() & 0xFF) << 8) | (buffer.get() & 0xFF);

            log.atInfo().log("AVP Code: " + avpCode + ", Flag: " + flag + ", Length: " + length + ", Remaining: "
                    + buffer.remaining());

            if (length < 8 || length > buffer.remaining() + 8) {
                log.atInfo().log("Invalid AVP length or malformed message body.");
                return null;
            }

            if (avpCode == targetAVPCode) {
                byte[] avpData = new byte[length - 8];
                buffer.get(avpData);

                log.atInfo().log("SID: %s ", Arrays.toString(avpData));

                // for (byte b : avpData) {
                // System.out.printf("%02X ", b);
                // }

                log.atInfo().log("Target AVP code found in the message body.");

                avpDataList.add(avpData);

                log.atFine().log("New Buffer Position: %s", buffer.position());
                if (avpCode == 443) {

                    List<byte[]> extractedData = extractData(avpData);
                    if (extractedData != null) {
                        actualDataList.addAll(extractedData);
                    }
                }
                // return avpDataList;

            } else {

                int skipLength = length - 8;

                log.atFine().log("SkipLength%s", skipLength);
                if (skipLength < 0 || skipLength > buffer.remaining()) {
                    log.atInfo().log("Invalid skip length: " + skipLength);
                    return null;
                }
                log.atFine().log("old Buffer Position Bfr Skip: %s", buffer.position());
                log.atInfo().log("Skipped length: " + skipLength);

                buffer.position(buffer.position() + skipLength);
                log.atFine().log("New Buffer Position: %s", buffer.position());
            }
            int paddingLen = 0;

            if (length % 4 != 0) {
                paddingLen = 4 - (length % 4);
                log.atFine().log("Padding: " + paddingLen + "buffer.position " + buffer.position() + "Bufferremaing: "
                        + buffer.remaining());

                if (paddingLen > 0 && paddingLen <= buffer.remaining()) {

                    try {

                        int newPos = (buffer.position() + paddingLen);
                        log.atFine().log("newPos: %s", newPos);
                        buffer.position(newPos);
                    } catch (Exception e) {
                        log.atSevere().log("Error while setting buffer position : %s ", buffer);
                        break;
                    }

                    log.atFine().log("New Buffer Position after Padding: %s", buffer.position());

                } else {

                    log.atFine().log("Insufficient buffer remaining for padding: " + buffer.remaining());
                }
            }

            log.atFine().log("Buffer position after skipping: " + buffer.position());
            log.atFine().log("Remaining buffer bytes: " + buffer.remaining());

        }

        // return avpDataList;
        return actualDataList.isEmpty() ? avpDataList : actualDataList;
    }

    public static List<byte[]> extractData(byte[] avpData) {
        List<byte[]> actualDataList = new ArrayList<>();

        ByteBuffer buffer = ByteBuffer.wrap(avpData);

        while (buffer.remaining() >= 8) {

            int avpCode = buffer.getInt();
            byte flag = buffer.get();
            int length = ((buffer.get() & 0xFF) << 16) | ((buffer.get() & 0xFF) << 8) | (buffer.get() & 0xFF);

            log.atInfo().log("AVP Code: " + avpCode + ", Flag: " + flag + ", Length: " + length + ", Remaining: "
                    + buffer.remaining());

            if (length < 8 || length > buffer.remaining() + 8) {
                log.atWarning().log("Invalid AVP length or malformed message body.");
                return null;
            }

            byte[] actData = new byte[length - 8];
            buffer.get(actData);

            actualDataList.add(actData);

            int paddingLen = 0;

            if (length % 4 != 0) {
                paddingLen = 4 - (length % 4);
                log.atFine().log("Padding: " + paddingLen);

                if (paddingLen > 0 && paddingLen <= buffer.remaining()) {
                    buffer.position(buffer.position() + paddingLen);
                } else {
                    log.atFine().log("Insufficient buffer remaining for padding: %s", buffer.remaining());
                }
            }

            log.atFine().log("Buffer position after skipping: %s", buffer.position());
            log.atFine().log("Remaining buffer bytes: %s", buffer.remaining());
        }

        return actualDataList;
    }

    public int byteArrytoInt(byte[] bArr) {
        return ByteBuffer.wrap(bArr).getInt();
    }

}
