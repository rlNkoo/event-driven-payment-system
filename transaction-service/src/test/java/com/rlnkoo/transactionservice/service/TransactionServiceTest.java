package com.rlnkoo.transactionservice.service;

import com.rlnkoo.transactionservice.client.AccountServiceClient;
import com.rlnkoo.transactionservice.dto.TransferRequest;
import com.rlnkoo.transactionservice.entity.Transaction;
import com.rlnkoo.transactionservice.entity.TransactionStatus;
import com.rlnkoo.transactionservice.entity.TransactionType;
import com.rlnkoo.transactionservice.event.TransactionCompletedEvent;
import com.rlnkoo.transactionservice.event.TransactionInitiatedEvent;
import com.rlnkoo.transactionservice.repository.TransactionRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.util.Map;
import java.util.Optional;

import static com.rlnkoo.transactionservice.entity.TransactionStatus.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class TransactionServiceTest {

    private static final BigDecimal AMOUNT = new BigDecimal("37.50");
    private static final String OTP_KEY = "verification:otptx";

    @Mock TransactionRepository repository;
    @Mock AccountServiceClient accounts;
    @Mock KafkaTemplate<String, Object> kafka;
    @Mock RedisTemplate<String, String> redis;
    @Mock ValueOperations<String, String> values;
    @Captor ArgumentCaptor<Map<String, Object>> event;
    @InjectMocks TransactionService service;

    @Test
    void debitsSenderBeforeSavingAndPublishingTransferForFraudCheck() {
        when(repository.save(any(Transaction.class))).thenAnswer(invocation -> {
            Transaction transaction = invocation.getArgument(0);
            transaction.setId("tx");
            return transaction;
        });

        var response = service.transfer(new TransferRequest("123", "456", AMOUNT, "Rent"));

        assertThat(response.getStatus()).isEqualTo(PROCESSING);
        assertThat(response.getType()).isEqualTo(TransactionType.TRANSFER);
        assertThat(response.getReferenceNumber()).isNotBlank();
        var order = inOrder(accounts, repository, kafka);
        order.verify(accounts).deductBalance("123", AMOUNT);
        order.verify(repository).save(any(Transaction.class));
        order.verify(kafka).send("transaction.initiated", "tx",
                new TransactionInitiatedEvent("tx", "123", "456", AMOUNT, "Rent"));
        verifyNoMoreInteractions(kafka);
    }

    @Test
    void failedDebitStopsTransferBeforeSavingOrPublishing() {
        when(accounts.deductBalance("123", AMOUNT)).thenThrow(new RuntimeException("Insufficient balance"));

        assertThatThrownBy(() -> service.transfer(new TransferRequest("123", "456", AMOUNT, "Rent")))
                .isInstanceOf(RuntimeException.class).hasMessage("Insufficient balance");

        verifyNoInteractions(repository, kafka);
    }

    @Test
    void cleanResultCompletesProcessingTransfer() {
        Transaction transaction = existingTransaction(PROCESSING);

        service.processCleanResult("tx");

        verifyCompleted(transaction);
    }

    @ParameterizedTest
    @EnumSource(value = TransactionStatus.class, mode = EnumSource.Mode.EXCLUDE, names = "PROCESSING")
    void ignoresCleanResultOutsideProcessing(TransactionStatus status) {
        Transaction transaction = existingTransaction(status);

        service.processCleanResult("tx");

        assertThat(transaction.getStatus()).isEqualTo(status);
        verify(repository, never()).save(any());
        verifyNoInteractions(kafka, accounts);
    }

    @Test
    void validOtpIsDeletedAndTransferCompletesWithoutRefund() {
        Transaction transaction = awaitingVerification("123456");

        var response = service.verifyOTP("tx", "123456");

        assertThat(response.getStatus()).isEqualTo(COMPLETED);
        verify(redis).delete(OTP_KEY);
        verifyCompleted(transaction);
    }

    @Test
    void expiredOtpRefundsSenderWithoutBlockingAccount() {
        Transaction transaction = awaitingVerification(null);

        var response = service.verifyOTP("tx", "123456");

        assertThat(response.getStatus()).isEqualTo(FLAGGED);
        verifyRefund(transaction, "OTP expired");
        verifyNoMoreInteractions(kafka);
    }

    @Test
    void wrongOtpIsDeletedAndTriggersAccountBlockAndRefund() {
        Transaction transaction = awaitingVerification("123456");

        var response = service.verifyOTP("tx", "999999");

        assertThat(response.getStatus()).isEqualTo(FLAGGED);
        verify(redis).delete(OTP_KEY);
        verify(kafka).send(eq("fraud.detected"), eq("123"), event.capture());
        assertThat(event.getValue()).containsEntry("transactionId", "tx").containsEntry("accountNumber", "123");
        verifyRefund(transaction, "Wrong OTP");
        verifyNoMoreInteractions(kafka);
    }

    private Transaction existingTransaction(TransactionStatus status) {
        Transaction transaction = Transaction.builder().id("tx").status(status)
                .senderAccountNumber("123").receiverAccountNumber("456")
                .amount(AMOUNT).description("Rent").type(TransactionType.TRANSFER).build();
        when(repository.findById("tx")).thenReturn(Optional.of(transaction));
        return transaction;
    }

    private Transaction awaitingVerification(String storedOtp) {
        when(redis.opsForValue()).thenReturn(values);
        when(values.get(OTP_KEY)).thenReturn(storedOtp);
        return existingTransaction(PENDING_VERIFICATION);
    }

    private void verifyCompleted(Transaction transaction) {
        assertThat(transaction.getStatus()).isEqualTo(COMPLETED);
        assertThat(transaction.getCompletedAt()).isNotNull();
        verify(repository).save(transaction);
        verify(kafka).send("transaction.completed", "tx",
                new TransactionCompletedEvent("tx", "123", "456", AMOUNT, "Rent"));
        verifyNoMoreInteractions(kafka);
        verifyNoInteractions(accounts);
    }

    private void verifyRefund(Transaction transaction, String reason) {
        verify(accounts).creditBalance("123", AMOUNT);
        verify(repository).save(transaction);
        assertThat(transaction.getFailureReason()).contains(reason);
        verify(kafka).send(eq("transaction.refunded"), eq("tx"), event.capture());
        assertThat(event.getValue()).containsEntry("transactionId", "tx")
                .containsEntry("senderAccountNumber", "123").containsEntry("amount", AMOUNT);
        assertThat(event.getValue().get("reason")).asString().contains(reason);
    }
}
