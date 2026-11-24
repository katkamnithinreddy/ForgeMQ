package com.forgeMQ.forgeMQ.Service;


import java.time.LocalDateTime;
import java.util.List;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import com.forgeMQ.forgeMQ.Entity.ConsumerMessageAttempt;
import com.forgeMQ.forgeMQ.Entity.ProcessingStatus;
import com.forgeMQ.forgeMQ.Repository.ConsumerMessageAttemptRepository;

@Component
public class LeaseRecoveryScheduler {

    private final ConsumerMessageAttemptRepository attemptRepository;
    public LeaseRecoveryScheduler(ConsumerMessageAttemptRepository attemptRepository) {
        this.attemptRepository = attemptRepository;
    }

    @Scheduled(fixedDelay = 5000)
    @Transactional
    public void recoverExpiredMessages() {

        LocalDateTime now = LocalDateTime.now();

        List<ConsumerMessageAttempt> expiredAttempts =
                attemptRepository.findExpiredLeases(
                        ProcessingStatus.PROCESSING,
                        now
                );

        for (ConsumerMessageAttempt attempt : expiredAttempts) {

            attempt.setStatus(ProcessingStatus.READY_FOR_RETRY);
            attempt.setLeaseUntil(null);
            attempt.setNextRetryAt(now);

            attemptRepository.save(attempt);
        }
    }
}