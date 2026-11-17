package binary.stack.util;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import binary.stack.config.StackConfig;
import lombok.extern.flogger.Flogger;

/**
 * Tracks Diameter requests relayed to Kafka by Hop-by-Hop ID so a request
 * whose Answer never comes back is detected and dropped instead of sitting
 * untracked forever.
 */
@Service
@Flogger
public class TransactionTracker {

    private record PendingTransaction(String sessionId, long startTimeMs) {
    }

    // Keyed by Hop-by-Hop ID alone; peers are expected to use disjoint ID
    // ranges, so a cross-peer collision here would mis-complete a transaction.
    private final Map<Integer, PendingTransaction> pending = new ConcurrentHashMap<>();

    private final StackConfig config;

    private final ScheduledExecutorService sweeper = Executors.newSingleThreadScheduledExecutor();

    @Autowired
    public TransactionTracker(StackConfig config) {
        this.config = config;
        sweeper.scheduleWithFixedDelay(this::sweepExpired, 1, 1, TimeUnit.SECONDS);
    }

    public void track(int hopByHopId, String sessionId) {
        pending.put(hopByHopId, new PendingTransaction(sessionId, System.currentTimeMillis()));
    }

    public void complete(int hopByHopId) {
        PendingTransaction tx = pending.remove(hopByHopId);
        if (tx == null) {
            log.atWarning().log("HH:%s Answer received for an unknown or already-handled/timed-out transaction.",
                    hopByHopId);
        } else {
            log.atInfo().log("SID:%s HH:%s Transaction completed in %s ms", tx.sessionId(), hopByHopId,
                    System.currentTimeMillis() - tx.startTimeMs());
        }
    }

    private void sweepExpired() {
        long timeoutMs = config.getTransactionTimeoutMs();
        long now = System.currentTimeMillis();

        pending.entrySet().removeIf(entry -> {
            boolean expired = (now - entry.getValue().startTimeMs()) >= timeoutMs;
            if (expired) {
                log.atSevere().log("SID:%s HH:%s Transaction timed out after %s ms with no Answer. Dropping.",
                        entry.getValue().sessionId(), entry.getKey(), timeoutMs);
            }
            return expired;
        });
    }
}
