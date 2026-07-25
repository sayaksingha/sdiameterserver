package binary.stack.util;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.stereotype.Service;

import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.flogger.Flogger;
import tmt.metric.Stats;

@Service
@Component
@Flogger
public class GenericUtil {

    private MeterRegistry REGISTRY;

    public Stats stats;
    private static final int DIAMETER_SUCCESS = 2001;
    private static final int GX_APPID = 16777238;
    private static final int SY_APPID = 16777302;
    private static final int RC_APPID = 14;
    private static final int RX_APPID = 16777236;
    private static final int GY_APPID = 4;
    private static final int CCR = 272;
    private static final int AAR = 265;
    private static final int SLR = 8388635;
    private static final int SNR = 8388636;
    private static final int ASR = 274;
    private static final int STR = 275;
    private static final int RAR = 258;
    private static final Map<String, String[]> stackRspMap = new HashMap<>();
    private static final Map<String, String[]> failureMap = new HashMap<>();

    // { "request", "GX-CCR-REQ", "ResultCode", "2001" };

    @Value("${tmt.stack.Stat.type:SStackGy}")
    public String statType;

    @Value("${tmt.stack.Stat.namespace:SStackGy}")
    public String statNameSpace;

    @Value("${tmt.stack.Stat.subtype:SStackGy}")
    public String subType;

    private String[] getFailureTag(String requestType, int resultCode) {

        String key = requestType + "_" + resultCode;
        String[] failureTag = failureMap.get(key);

        if (failureTag == null) {
            failureTag = new String[] { "request", requestType, "ResultCode", String.valueOf(resultCode) };
            failureMap.put(key, failureTag);
        }
        return failureTag;

    }

    @Autowired
    public GenericUtil(MeterRegistry REGISTRY) {
        try {
            this.REGISTRY = REGISTRY;
            log.atInfo().log("Registry is: " + REGISTRY);
            this.stats = new Stats(REGISTRY, statType, statNameSpace, subType);
            log.atInfo().log("stats Initilized successfully: " + this.stats);
        } catch (Exception e) {
            log.atSevere().log("Exception in GenericUtil Constructor with M:%s C:%s T:%s ", e.getMessage(), e.getCause(), e.getStackTrace());
        }
    }

    public String[] getTag(String req, String rsp) {
        String key = req + "_" + rsp;
        String[] responseTag = stackRspMap.get(key);
        if (responseTag == null) {
            responseTag = new String[] { "request",
                    req, "response", rsp };
            stackRspMap.put(key, responseTag);
        }
        return responseTag;
    }

    public void publishRequestEvent(int appId, int commandCode, int flag) {
        // if flag & 0x10(16 in Dec) == 16 , it is Tbit REQ

        // record T-bit Event
        boolean tbit = (16 == (flag & 0x10));
        switch (appId) {
            case SY_APPID: {
                // SY
                switch (commandCode) {
                    case SLR: {
                        // SLR
                        if (tbit) {
                            stats.event(MetricTags.SY_SLR_tBit_EVENT);
                            stats.incConc(MetricTags.SY_SLR_tBit_REQ);
                        } else {
                            stats.event(MetricTags.SY_SLR_EVENT);
                            stats.incConc(MetricTags.SY_SLR_REQ);
                        }

                    }
                        break;
                    case SNR: {
                        // SNR
                        stats.event(MetricTags.SY_SNR_EVENT);
                        stats.incConc(MetricTags.SY_SNR_REQ);
                    }
                        break;
                    case STR: {
                        // STR
                        if (tbit) {
                            stats.event(MetricTags.SY_STR_tBit_EVENT);
                            stats.incConc(MetricTags.SY_STR_tBit_REQ);
                        } else {
                            stats.event(MetricTags.SY_STR_EVENT);
                            stats.incConc(MetricTags.SY_STR_REQ);
                        }
                    }
                        break;
                    default: {
                        log.atWarning().log("Unknown SY CommandCode : %s while Pushing REQ Metric", commandCode);
                    }
                }
            }
                break;
            case GX_APPID: {
                // GX
                switch (commandCode) {
                    case CCR: {
                        // CCR
                        if (tbit) {
                            stats.event(MetricTags.GX_CCR_tBit_EVENT);
                            stats.incConc(MetricTags.GX_CCR_tBit_REQ);
                        } else {
                            stats.event(MetricTags.GX_CCR_EVENT);
                            stats.incConc(MetricTags.GX_CCR_REQ);
                        }
                    }
                        break;
                    case RAR: {
                        // RAR
                        stats.event(MetricTags.GX_RAR_EVENT);
                        stats.incConc(MetricTags.GX_RAR_REQ);
                    }
                        break;
                    default: {
                        log.atWarning().log("Unknown GX CommandCode : %s while Pushing REQ Metric", commandCode);
                    }
                }
            }
                break;
            case GY_APPID: {
                // GY
                switch (commandCode) {
                    case CCR: {
                        // CCR
                        if (tbit) {
                            stats.event(MetricTags.GY_CCR_tBit_EVENT);
                            stats.incConc(MetricTags.GY_CCR_tBit_REQ);
                        } else {
                            stats.event(MetricTags.GY_CCR_EVENT);
                            stats.incConc(MetricTags.GY_CCR_REQ);
                        }
                    }
                        break;
                    case RAR: {
                        // RAR
                        stats.event(MetricTags.GY_RAR_EVENT);
                        stats.incConc(MetricTags.GY_RAR_REQ);
                    }
                        break;
                    case ASR: {
                        // ASR
                        if (tbit) {
                            stats.event(MetricTags.GY_ASR_tBit_EVENT);
                            stats.incConc(MetricTags.GY_ASR_tBit_REQ);
                        } else {
                            stats.event(MetricTags.GY_ASR_EVENT);
                            stats.incConc(MetricTags.GY_ASR_REQ);
                        }
                    }
                        break;
                    default: {
                        log.atWarning().log("Unknown GY CommandCode : %s while Pushing REQ Metric", commandCode);
                    }
                }
            }
                break;
            case RC_APPID: {
                // RC
                switch (commandCode) {
                    case CCR: {
                        // CCR
                        if (tbit) {
                            stats.event(MetricTags.RC_CCR_tBit_EVENT);
                            stats.incConc(MetricTags.RC_CCR_tBit_REQ);
                        } else {
                            stats.event(MetricTags.RC_CCR_EVENT);
                            stats.incConc(MetricTags.RC_CCR_REQ);
                        }
                    }
                        break;
                }
            }
                break;
            case RX_APPID:{
                switch(commandCode){
                    case AAR:{
                        if (tbit) {
                            stats.event(MetricTags.RX_AAR_tBit_EVENT);
                            stats.incConc(MetricTags.RX_AAR_tBit_REQ);
                        } else {
                            stats.event(MetricTags.RX_AAR_EVENT);
                            stats.incConc(MetricTags.RX_AAR_REQ);
                        }
                    }break;
                    case STR :{
                        if (tbit) {
                            stats.event(MetricTags.RX_STR_tBit_EVENT);
                            stats.incConc(MetricTags.RX_STR_tBit_REQ);
                        } else {
                            stats.event(MetricTags.RX_STR_EVENT);
                            stats.incConc(MetricTags.RX_STR_REQ);
                        }
                    }break;
                }
            }
            default: {
                log.atWarning().log("Unknown ApplicationId: %s while Pushing REQ Metric", appId);
            }
        }

    }

    public void publishResponseEvent(int appId, int commandCode, int resultCode, long rtt, int flag) {
        boolean tbit = (16 == (flag & 0x10));
        switch (appId) {
            case SY_APPID: {
                // SY
                switch (commandCode) {
                    case SLR: {
                        // SLA
                        stats.event(MetricTags.SY_SLA_EVENT);

                        if (tbit) {
                            stats.decConc(MetricTags.SY_SLR_tBit_REQ);
                            String tags[] = (resultCode != DIAMETER_SUCCESS)
                                    ? getFailureTag(MetricTags.SY_SLR_tBit_REQ[1], resultCode)
                                    : MetricTags.SY_SLA_tBit_RESP;
                            stats.observe(rtt, TimeUnit.MILLISECONDS, tags);
                        } else {
                            stats.decConc(MetricTags.SY_SLR_REQ);
                            String tags[] = (resultCode != DIAMETER_SUCCESS)
                                    ? getFailureTag(MetricTags.SY_SLR_tBit_REQ[1], resultCode)
                                    : MetricTags.SY_SLA_tBit_RESP;
                            stats.observe(rtt, TimeUnit.MILLISECONDS, tags);
                        }

                    }
                        break;
                    case SNR: {
                        // SNA
                        stats.event(MetricTags.SY_SNA_EVENT);
                        stats.decConc(MetricTags.SY_SNR_REQ);
                        String tags[] = (resultCode != DIAMETER_SUCCESS)
                                ? getFailureTag(MetricTags.SY_SNR_REQ[1], resultCode)
                                : MetricTags.SY_SNA_RESP;
                        stats.observe(rtt, TimeUnit.MILLISECONDS, tags);
                    }
                        break;
                    case STR: {
                        // STA
                        stats.event(MetricTags.SY_STA_EVENT);
                        if (tbit) {
                            stats.decConc(MetricTags.SY_STR_tBit_REQ);
                            String tags[] = (resultCode != DIAMETER_SUCCESS)
                                    ? getFailureTag(MetricTags.SY_STR_tBit_REQ[1], resultCode)
                                    : MetricTags.SY_STA_tBit_RESP;
                            stats.observe(rtt, TimeUnit.MILLISECONDS, tags);
                        } else {
                            stats.decConc(MetricTags.SY_STR_REQ);
                            String tags[] = (resultCode != DIAMETER_SUCCESS)
                                    ? getFailureTag(MetricTags.SY_STR_REQ[1], resultCode)
                                    : MetricTags.SY_STA_RESP;
                            stats.observe(rtt, TimeUnit.MILLISECONDS, tags);
                        }

                    }
                        break;
                    default: {
                        log.atWarning().log("Unknown SY CommandCode : %s while Pushing RESP Metric", commandCode);
                    }
                }
            }
                break;
            case GX_APPID: {
                // GX
                switch (commandCode) {
                    case CCR: {
                        // CCA
                        stats.event(MetricTags.GX_CCA_EVENT);
                        if (tbit) {
                            stats.decConc(MetricTags.GX_CCR_tBit_REQ);
                            String tags[] = (resultCode != DIAMETER_SUCCESS)
                                    ? getFailureTag(MetricTags.GX_CCR_tBit_REQ[1], resultCode)
                                    : MetricTags.GX_CCA_tBit_RESP;
                            stats.observe(rtt, TimeUnit.MILLISECONDS, tags);

                        } else {
                            stats.decConc(MetricTags.GX_CCR_REQ);
                            String tags[] = (resultCode != DIAMETER_SUCCESS)
                                    ? getFailureTag(MetricTags.GX_CCR_REQ[1], resultCode)
                                    : MetricTags.GX_CCA_RESP;
                            stats.observe(rtt, TimeUnit.MILLISECONDS, tags);
                        }

                    }
                        break;
                    case RAR: {
                        // RAA
                        stats.event(MetricTags.GX_RAA_EVENT);
                        stats.decConc(MetricTags.GX_RAR_REQ);
                        String tags[] = (resultCode != DIAMETER_SUCCESS)
                                ? getFailureTag(MetricTags.GX_RAR_REQ[1], resultCode)
                                : MetricTags.GX_RAA_RESP;
                        stats.observe(rtt, TimeUnit.MILLISECONDS, tags);
                    }
                        break;
                    default: {
                        log.atWarning().log("Unknown GX CommandCode : %s while Pushing RESP Metric", commandCode);
                    }
                }
            }
                break;
            case GY_APPID: {
                // GY
                switch (commandCode) {
                    case CCR: {
                        // CCA
                        stats.event(MetricTags.GY_CCA_EVENT);
                        if (tbit) {
                            stats.decConc(MetricTags.GY_CCR_tBit_REQ);
                            String tags[] = (resultCode != DIAMETER_SUCCESS)
                                    ? getFailureTag(MetricTags.GY_CCR_tBit_REQ[1], resultCode)
                                    : MetricTags.GY_CCA_tBit_RESP;
                            stats.observe(rtt, TimeUnit.MILLISECONDS, tags);

                        } else {
                            stats.decConc(MetricTags.GY_CCR_REQ);
                            String tags[] = (resultCode != DIAMETER_SUCCESS)
                                    ? getFailureTag(MetricTags.GY_CCR_REQ[1], resultCode)
                                    : MetricTags.GY_CCA_RESP;
                            stats.observe(rtt, TimeUnit.MILLISECONDS, tags);
                        }

                    }
                        break;
                    case RAR: {
                        // RAA
                        stats.event(MetricTags.GY_RAA_EVENT);
                        stats.decConc(MetricTags.GY_RAR_REQ);
                        String tags[] = (resultCode != DIAMETER_SUCCESS)
                                ? getFailureTag(MetricTags.GY_RAR_REQ[1], resultCode)
                                : MetricTags.GY_RAA_RESP;
                        stats.observe(rtt, TimeUnit.MILLISECONDS, tags);
                    }
                        break;
                    case ASR: {
                        // ASA
                        stats.event(MetricTags.GY_ASA_EVENT);
                        String tags[] = null;
                        if (tbit) {
                            stats.decConc(MetricTags.GY_ASR_tBit_REQ);
                            tags = (resultCode != DIAMETER_SUCCESS)
                                    ? getFailureTag(MetricTags.GY_ASR_tBit_REQ[1], resultCode)
                                    : MetricTags.GY_ASA_tBit_RESP;
                        } else {
                            stats.decConc(MetricTags.GY_ASR_REQ);
                            tags = (resultCode != DIAMETER_SUCCESS)
                                    ? getFailureTag(MetricTags.GY_ASR_REQ[1], resultCode)
                                    : MetricTags.GY_ASA_RESP;

                        }
                        stats.observe(rtt, TimeUnit.MILLISECONDS, tags);
                    }
                        break;
                    default: {
                        log.atWarning().log("Unknown GY CommandCode : %s while Pushing RESP Metric", commandCode);
                    }
                }
            }
                break;
            case RC_APPID: {
                // RC
                switch (commandCode) {
                    case CCR: {
                        // CCA
                        stats.event(MetricTags.RC_CCA_EVENT);
                        if (tbit) {
                            stats.decConc(MetricTags.RC_CCR_tBit_REQ);
                            String tags[] = (resultCode != DIAMETER_SUCCESS)
                                    ? getFailureTag(MetricTags.RC_CCR_tBit_REQ[1], resultCode)
                                    : MetricTags.RC_CCA_tBit_RESP;
                            stats.observe(rtt, TimeUnit.MILLISECONDS, tags);
                        } else {
                            stats.decConc(MetricTags.RC_CCR_REQ);
                            String tags[] = (resultCode != DIAMETER_SUCCESS)
                                    ? getFailureTag(MetricTags.RC_CCR_REQ[1], resultCode)
                                    : MetricTags.RC_CCA_RESP;
                            stats.observe(rtt, TimeUnit.MILLISECONDS, tags);
                        }

                    }
                        break;
                }
            }
                break;
            case RX_APPID:{
                switch(commandCode){
                    case AAR:{
                        if (tbit) {
                            stats.event(MetricTags.RX_AAR_tBit_EVENT);
                            stats.incConc(MetricTags.RX_AAR_tBit_REQ);
                        } else {
                            stats.event(MetricTags.RX_AAR_EVENT);
                            stats.incConc(MetricTags.RX_AAR_REQ);
                        }
                    }break;
                    case STR :{
                        if (tbit) {
                            stats.event(MetricTags.RX_STR_tBit_EVENT);
                            stats.incConc(MetricTags.RX_STR_tBit_REQ);
                        } else {
                            stats.event(MetricTags.RX_STR_EVENT);
                            stats.incConc(MetricTags.RX_STR_REQ);
                        }
                    }break;
                }
            }
            default: {
                log.atWarning().log("Unknown ApplicationId: %s while Pushing RSP Metric", appId);
            }
        }
    }

}
