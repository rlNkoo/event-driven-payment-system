package com.rlnkoo.transactionservice.service;

import com.rlnkoo.transactionservice.entity.Transaction;
import com.rlnkoo.transactionservice.entity.TransactionStatus;
import com.rlnkoo.transactionservice.repository.TransactionRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class TransactionEventConsumerTest {

    @Mock TransactionRepository repository;
    @Mock RedisTemplate<String, String> redis;
    @Mock ValueOperations<String, String> values;
    @Mock KafkaTemplate<String, Object> kafka;
    @Mock TransactionService service;
    @InjectMocks TransactionEventConsumer consumer;

    @Test
    void pendingTransferPublishesTheSameSixDigitOtpStoredForFiveMinutes() {
        Transaction transaction = Transaction.builder().id("tx").status(TransactionStatus.PROCESSING).build();
        when(repository.findById("tx")).thenReturn(Optional.of(transaction));
        when(redis.opsForValue()).thenReturn(values);

        consumer.consumeVerificationRequired(Map.of("transactionId", "tx", "accountNumber", "123",
                "amount", 200, "reason", "Unusual amount"));

        var otp = ArgumentCaptor.forClass(String.class);
        verify(values).set(eq("verification:otptx"), otp.capture(), eq(5L), eq(TimeUnit.MINUTES));
        assertThat(otp.getValue()).matches("[0-9]{6}");
        assertThat(transaction.getStatus()).isEqualTo(TransactionStatus.PENDING_VERIFICATION);
        verify(repository).save(transaction);
        verify(kafka).send("transaction.otp.generated", "tx", Map.of(
                "transactionId", "tx", "accountNumber", "123", "amount", 200,
                "reason", "Unusual amount", "otp", otp.getValue()));
    }

    @Test
    void missingTransactionDoesNotGenerateOtp() {
        when(repository.findById("tx")).thenReturn(Optional.empty());

        consumer.consumeVerificationRequired(Map.of("transactionId", "tx", "accountNumber", "123",
                "amount", 200, "reason", "Unusual amount"));

        verify(repository).findById("tx");
        verify(repository, never()).save(any());
        verifyNoInteractions(redis, kafka);
    }
}
