package binary.stack.util;

import java.net.Socket;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import binary.stack.config.StackConfig;
import lombok.extern.flogger.Flogger;
import lombok.extern.slf4j.Slf4j;

@Service
@Flogger
public class SocketUtil {

    public static StackConfig config;

    @Autowired
    public SocketUtil(StackConfig config) {
        SocketUtil.config = config;
    }

    // HostName is the key , Socket object is the Value
    // this Map gets updated for each Reconnection from a particular host
    public static Map<String, Socket> socketMap = new HashMap<String, Socket>();

    public static AtomicInteger CCR_NW_RCV;
    public static AtomicInteger CCR_PUSH;
    public static AtomicInteger CCA_POP;
    public static AtomicInteger CCA_NW_RSP;
    public static AtomicInteger RAR_NW_SNT;
    public static AtomicInteger RAR_POP;
    public static AtomicInteger RAA_PUSH;
    public static AtomicInteger RAA_NW_RSP;
    public static AtomicInteger DWR_RCV;
    public static AtomicInteger DWA_RSP;

    static Instant lastCCRnW = null;
    static Instant lastCCRpush = null;
    static Instant lastCCApop = null;
    static Instant lastCCAnW = null;
    static Instant lastRARpop = null;
    static Instant lastRARnW = null;
    static Instant lastRAAnW = null;
    static Instant lastRAAPush = null;

    // CCR
    public static int incrNwCCR() {

        if (CCR_NW_RCV == null) {
            log.atInfo().log("Init Nw ccr");
            CCR_NW_RCV = new AtomicInteger(0);
            lastCCRnW = Instant.now();
        }
        int c = CCR_NW_RCV.incrementAndGet();
        log.atInfo().log("C : %s", c);
        if (Duration.between(Instant.now(), lastCCRnW).abs().toSeconds() > config.getPegDiffSecs()) {
            log.atWarning().log("CCR Received from Network :%s ", c);
            lastCCRnW = Instant.now();
            CCR_NW_RCV.set(0);

        }
        return c;
    }

    public static int getNwCCR() {
        return CCR_NW_RCV.get();
    }

    public static int incrPushCCR() {
        if (CCR_PUSH == null) {
            CCR_PUSH = new AtomicInteger(0);
            lastCCRpush = Instant.now();
        }
        int c = CCR_PUSH.incrementAndGet();

        if (Duration.between(Instant.now(), lastCCRpush).abs().toSeconds() > config.getPegDiffSecs()) {
            log.atWarning().log("CCR Pushed to Kafka :%s ", c);
            lastCCRpush = Instant.now();
            CCR_PUSH.set(0);

        }
        return c;

    }

    public static int getPushCCR() {
        return CCR_PUSH.get();
    }

    // CCA

    public static int incrPopCCA() {

        if (CCA_POP == null) {
            CCA_POP = new AtomicInteger(0);
            lastCCApop = Instant.now();
        }
        int c = CCA_POP.incrementAndGet();

        if (Duration.between(Instant.now(), lastCCApop).abs().toSeconds() > config.getPegDiffSecs()) {
            log.atWarning().log("CCR Pushed to Kafka :%s ", c);
            lastCCApop = Instant.now();
            CCA_POP.set(0);

        }
        return c;
    }

    public static int getCCApop() {
        return CCA_POP.get();
    }

    public static int incrRspCCA() {

        if (CCA_NW_RSP == null) {
            CCA_NW_RSP = new AtomicInteger(0);
            lastCCAnW = Instant.now();
        }
        int c = CCA_NW_RSP.incrementAndGet();

        if (Duration.between(Instant.now(), lastCCAnW).abs().toSeconds() > config.getPegDiffSecs()) {
            log.atWarning().log("CCA from Kafka :%s ", c);
            lastCCAnW = Instant.now();
            CCA_NW_RSP.set(0);

        }
        return c;
    }

    public static int getRspCCA() {
        return CCA_NW_RSP.get();
    }

    // RAR
    public static int incrPopRAR() {

        if (RAR_POP == null) {
            RAR_POP = new AtomicInteger(0);
            lastRARpop = Instant.now();
        }
        int c = RAR_POP.incrementAndGet();

        if (Duration.between(Instant.now(), lastRARpop).abs().toSeconds() > config.getPegDiffSecs()) {
            log.atWarning().log("RAR Poped from REDIS is :%s ", c);
            lastRARpop = Instant.now();
            RAR_POP.set(0);

        }
        return c;
    }

    public static int getRARpop() {
        return RAR_POP.get();
    }

    public static int incrNwRAR() {

        if (RAR_NW_SNT == null) {
            RAR_NW_SNT = new AtomicInteger(0);
            lastRARnW = Instant.now();
        }
        int c = RAR_NW_SNT.incrementAndGet();

        if (Duration.between(Instant.now(), lastRARnW).abs().toSeconds() > config.getPegDiffSecs()) {
            log.atWarning().log("RAR sent out to Nw :%s ", c);
            lastRARnW = Instant.now();
            RAR_NW_SNT.set(0);

        }
        return c;
    }

    public static int getNwRAR() {
        return RAR_NW_SNT.get();
    }

    // RAA
    public static int incrPushRAA() {

        if (RAA_PUSH == null) {
            RAA_PUSH = new AtomicInteger(0);
            lastRAAPush = Instant.now();
        }
        int c = RAA_PUSH.incrementAndGet();

        if (Duration.between(Instant.now(), lastRAAPush).abs().toSeconds() > config.getPegDiffSecs()) {
            log.atWarning().log("RAA pushed to REDIS is :%s ", c);
            lastRAAPush = Instant.now();
            RAA_PUSH.set(0);

        }
        return c;
    }

    public static int getRAApush() {
        return RAA_PUSH.get();
    }

    public static int incrNwRAA() {

        if (RAA_NW_RSP == null) {
            RAA_NW_RSP = new AtomicInteger(0);
            lastRAAnW = Instant.now();
        }
        int c = RAA_NW_RSP.incrementAndGet();

        if (Duration.between(Instant.now(), lastRAAnW).abs().toSeconds() > config.getPegDiffSecs()) {
            log.atWarning().log("RAA received from Nw :%s ", c);
            lastRAAnW = Instant.now();
            RAA_NW_RSP.set(0);

        }
        return c;
    }

    public static int getNwRAA() {
        return RAA_NW_RSP.get();
    }

}
