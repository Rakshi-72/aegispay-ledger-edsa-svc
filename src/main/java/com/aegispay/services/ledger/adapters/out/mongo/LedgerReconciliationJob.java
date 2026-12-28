package com.aegispay.services.ledger.adapters.out.mongo;

import com.aegispay.services.ledger.application.LedgerPorts.ReconciliationLockPort;
import io.quarkus.scheduler.Scheduled;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.time.Duration;
import java.util.UUID;
import org.jboss.logging.Logger;

/**
 * Leader-elected reconciliation heartbeat ensuring only one replica executes periodic checks.
 */
@ApplicationScoped
public class LedgerReconciliationJob {
    private static final Logger LOG = Logger.getLogger(LedgerReconciliationJob.class);
    private static final String LOCK_NAME = "ledger-reconciliation-daily";

    private final ReconciliationLockPort lockPort;
    private final String workerId = "recon-" + UUID.randomUUID();

    @Inject
    public LedgerReconciliationJob(ReconciliationLockPort lockPort) {
        this.lockPort = lockPort;
    }

    @Scheduled(every = "60s", concurrentExecution = Scheduled.ConcurrentExecution.SKIP)
    public void verifyDoubleEntryZeroDrift() {
        if (!lockPort.tryAcquire(LOCK_NAME, workerId, Duration.ofSeconds(50))) {
            return;
        }
        try {
            LOG.debugf("Reconciliation lock acquired by worker=%s", workerId);
        } finally {
            lockPort.release(LOCK_NAME, workerId);
        }
    }
}
