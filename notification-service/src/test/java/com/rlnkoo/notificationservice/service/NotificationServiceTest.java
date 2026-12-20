package com.rlnkoo.notificationservice.service;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class NotificationServiceTest {

    private final NotificationService service = new NotificationService();
    private final Logger logger = (Logger) LoggerFactory.getLogger(NotificationService.class);
    private final ListAppender<ILoggingEvent> alerts = new ListAppender<>();

    @BeforeEach
    void captureAlerts() {
        alerts.start();
        logger.addAppender(alerts);
    }

    @AfterEach
    void stopCapturingAlerts() {
        logger.detachAppender(alerts);
        alerts.stop();
    }

    @Test
    void completedTransferDebitsSenderAndCreditsReceiverInSeparateAlerts() {
        service.consumeTransactionCompleted(Map.of(
                "senderAccountNumber", "123", "receiverAccountNumber", "456",
                "amount", new BigDecimal("25.50")));

        assertThat(messages()).containsSubsequence(
                "Account: 123", "Subject: DEBIT ALERT", "Message: 25.50 debited from account 123",
                "Account: 456", "Subject: CREDIT ALERT", "Message: 25.50 credited to account 456");
    }

    @Test
    void verificationAlertIncludesReasonCodeAndExpiry() {
        service.consumeOtpGenerated(Map.of(
                "accountNumber", "123", "transactionId", "tx", "amount", 200,
                "otp", "654321", "reason", "Unusual amount"));

        assertThat(messages()).contains("Account: 123", "Subject: TRANSACTION VERIFICATION REQUIRED")
                .anySatisfy(message -> assertThat(message).contains("Unusual amount", "654321", "5 minutes"));
    }

    @Test
    void refundAlertExplainsCancellationAndIdentifiesCreditedAccount() {
        service.consumeTransactionRefunded(Map.of(
                "senderAccountNumber", "123", "amount", 200, "reason", "OTP expired"));

        assertThat(messages()).contains("Account: 123", "Subject: REFUND PROCESSED")
                .anySatisfy(message -> assertThat(message).contains("OTP expired", "200 has been refunded to account 123"));
    }

    @Test
    void fraudAlertExplainsWhyAccountWasBlocked() {
        service.consumeFraudDetected(Map.of("accountNumber", "123", "reason", "Wrong OTP"));

        assertThat(messages()).contains("Account: 123", "Subject: SUSPICIOUS ACTIVITY DETECTED")
                .anySatisfy(message -> assertThat(message).contains("123 has been blocked", "Wrong OTP"));
    }

    private List<String> messages() {
        return alerts.list.stream().map(ILoggingEvent::getFormattedMessage).toList();
    }
}
