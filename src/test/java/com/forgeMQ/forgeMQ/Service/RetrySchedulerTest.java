package com.forgeMQ.forgeMQ.Service;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.time.LocalDateTime;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import com.forgeMQ.forgeMQ.Entity.ConsumerMessageAttempt;
import com.forgeMQ.forgeMQ.Entity.ProcessingStatus;
import com.forgeMQ.forgeMQ.Repository.ConsumerMessageAttemptRepository;

@ExtendWith(MockitoExtension.class)
class RetrySchedulerTest {

    @Mock
    private ConsumerMessageAttemptRepository attemptRepository;

    @InjectMocks
    private RetryScheduler retryScheduler;

    // 1. Eligible retry attempts should become READY_FOR_RETRY
    @Test
    void shouldMoveEligibleAttemptsToReadyForRetry() {

        ConsumerMessageAttempt attempt = mock(ConsumerMessageAttempt.class);

        when(attemptRepository.findByStatusAndNextRetryAtLessThanEqual(
                eq(ProcessingStatus.RETRYING), any(LocalDateTime.class)))
                .thenReturn(List.of(attempt));

        retryScheduler.processRetryScheduler();

        verify(attempt).setStatus(ProcessingStatus.READY_FOR_RETRY);

        verify(attemptRepository).save(attempt);
    }

    // 2. No eligible attempts should result in no updates
    @Test
    void shouldNotUpdateWhenNoRetryAttemptsAreEligible() {

        when(attemptRepository.findByStatusAndNextRetryAtLessThanEqual(
                eq(ProcessingStatus.RETRYING), any(LocalDateTime.class)))
                .thenReturn(List.of());

        retryScheduler.processRetryScheduler();

        verify(attemptRepository, never()).save(any());
    }

    // 3. Multiple eligible attempts should all be updated
    @Test
    void shouldUpdateAllEligibleRetryAttempts() {

        ConsumerMessageAttempt attempt1 = mock(ConsumerMessageAttempt.class);
        ConsumerMessageAttempt attempt2 = mock(ConsumerMessageAttempt.class);
        ConsumerMessageAttempt attempt3 = mock(ConsumerMessageAttempt.class);

        when(attemptRepository.findByStatusAndNextRetryAtLessThanEqual(
                eq(ProcessingStatus.RETRYING), any(LocalDateTime.class)))
                .thenReturn(List.of(attempt1, attempt2, attempt3));

        retryScheduler.processRetryScheduler();

        verify(attempt1).setStatus(ProcessingStatus.READY_FOR_RETRY);
        verify(attempt2).setStatus(ProcessingStatus.READY_FOR_RETRY);
        verify(attempt3).setStatus(ProcessingStatus.READY_FOR_RETRY);

        verify(attemptRepository, times(3)).save(any(ConsumerMessageAttempt.class));
    }

    // 4. Verify repository is queried using RETRYING status and current time
    @Test
    void shouldFetchRetryingAttemptsUsingCurrentTime() {

        when(attemptRepository.findByStatusAndNextRetryAtLessThanEqual(
                eq(ProcessingStatus.RETRYING), any(LocalDateTime.class)))
                .thenReturn(List.of());

        LocalDateTime beforeExecution = LocalDateTime.now();

        retryScheduler.processRetryScheduler();

        LocalDateTime afterExecution = LocalDateTime.now();

        ArgumentCaptor<LocalDateTime> timeCaptor =
                ArgumentCaptor.forClass(LocalDateTime.class);

        verify(attemptRepository).findByStatusAndNextRetryAtLessThanEqual(
                eq(ProcessingStatus.RETRYING), timeCaptor.capture());

        LocalDateTime queryTime = timeCaptor.getValue();

        assertFalse(queryTime.isBefore(beforeExecution));
        assertFalse(queryTime.isAfter(afterExecution));
    }

    // 5. Verify every eligible attempt is saved
    @Test
    void shouldSaveEachAttemptAfterChangingItsStatus() {

        ConsumerMessageAttempt attempt1 = mock(ConsumerMessageAttempt.class);
        ConsumerMessageAttempt attempt2 = mock(ConsumerMessageAttempt.class);

        when(attemptRepository.findByStatusAndNextRetryAtLessThanEqual(
                eq(ProcessingStatus.RETRYING), any(LocalDateTime.class)))
                .thenReturn(List.of(attempt1, attempt2));

        retryScheduler.processRetryScheduler();

        var order = inOrder(attemptRepository, attempt1, attempt2);

        order.verify(attempt1).setStatus(ProcessingStatus.READY_FOR_RETRY);
        order.verify(attemptRepository).save(attempt1);

        order.verify(attempt2).setStatus(ProcessingStatus.READY_FOR_RETRY);
        order.verify(attemptRepository).save(attempt2);
    }
}
