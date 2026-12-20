package com.rlnkoo.frauddetectionservice.service;

import com.rlnkoo.frauddetectionservice.client.AccountServiceClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class FraudDetectionServiceTest {

    private static final String COUNTER = "fraud:velocity123";
    private static final String AVERAGE = "fraud:avg_amount123";

    @Mock AccountServiceClient accounts;
    @Mock KafkaTemplate<String, Object> kafka;
    @Mock RedisTemplate<String, String> redis;
    @Mock ValueOperations<String, String> values;
    @InjectMocks FraudDetectionService service;

    @BeforeEach
    void configureChecks() {
        ReflectionTestUtils.setField(service, "maxTransactionsPerMinute", 5);
        ReflectionTestUtils.setField(service, "suspiciousAmountMultiplier", 5.0);
        ReflectionTestUtils.setField(service, "maxBalancePercentage", 0.9);
        when(redis.opsForValue()).thenReturn(values);
        when(accounts.getBalance("123")).thenReturn(new BigDecimal("1000"));
    }

    @Test
    void firstTransferStartsMinuteWindowAndInitializesAverage() {
        when(values.increment(COUNTER)).thenReturn(1L);

        check("25.50");

        verify(redis).expire(COUNTER, 60L, TimeUnit.SECONDS);
        verify(values).set(AVERAGE, "25.50");
        verifyClean();
    }

    @Test
    void acceptsTransferExactlyAtAllThreeLimitsWithoutExtendingWindow() {
        when(values.increment(COUNTER)).thenReturn(5L);
        when(values.get(AVERAGE)).thenReturn("180");

        check("900");

        verify(redis, never()).expire(COUNTER, 60L, TimeUnit.SECONDS);
        verify(values).set(AVERAGE, "540.00");
        verifyClean();
    }

    @Test
    void sixthTransferRequiresVerificationBeforeUpdatingAverage() {
        when(values.increment(COUNTER)).thenReturn(6L);

        check("10");

        verify(values, never()).set(eq(AVERAGE), anyString());
        verifyChallenge("10", "Velocity limit exceeded");
    }

    @Test
    void checksAgainstPreviousAverageAndRoundsNewAverageHalfUp() {
        when(values.increment(COUNTER)).thenReturn(2L);
        when(values.get(AVERAGE)).thenReturn("100");

        check("500.01");

        verify(values).set(AVERAGE, "300.01");
        verifyChallenge("500.01", "Unusual transaction amount");
    }

    @Test
    void requiresVerificationOneCentAboveBalanceLimit() {
        when(values.increment(COUNTER)).thenReturn(1L);

        check("900.01");

        verifyChallenge("900.01", "90% of account balance");
    }

    private void check(String amount) {
        service.checkTransaction(Map.of("transactionId", "tx", "senderAccountNumber", "123",
                "amount", new BigDecimal(amount)));
    }

    private void verifyClean() {
        Map<String, Object> result = new HashMap<>();
        result.put("transactionId", "tx");
        result.put("isFraud", false);
        result.put("reason", null);
        verify(kafka).send("fraud.check.clean", "tx", result);
        verifyNoMoreInteractions(kafka);
    }

    private void verifyChallenge(String amount, String reason) {
        verify(kafka).send(eq("verification.required"), eq("tx"), argThat(event ->
                event instanceof Map<?, ?> data
                        && "tx".equals(data.get("transactionId"))
                        && "123".equals(data.get("accountNumber"))
                        && new BigDecimal(amount).equals(data.get("amount"))
                        && data.get("reason") instanceof String message && message.contains(reason)));
        verifyNoMoreInteractions(kafka);
    }
}
