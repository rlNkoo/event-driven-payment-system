package com.rlnkoo.paymentservice.service;

import com.razorpay.Order;
import com.razorpay.OrderClient;
import com.razorpay.RazorpayClient;
import com.razorpay.RazorpayException;
import com.rlnkoo.paymentservice.dto.CreatePaymentRequest;
import com.rlnkoo.paymentservice.entity.Payment;
import com.rlnkoo.paymentservice.entity.PaymentStatus;
import com.rlnkoo.paymentservice.repository.PaymentRepository;
import org.json.JSONObject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class PaymentServiceTest {

    private static final BigDecimal AMOUNT = new BigDecimal("12.34");

    @Mock PaymentRepository repository;
    @Mock KafkaTemplate<String, Object> kafka;
    @Mock OrderClient orders;
    @InjectMocks PaymentService service;

    @Test
    void createsOrderInCentsAndStoresOriginalAmountInDollars() throws RazorpayException {
        var request = new CreatePaymentRequest("123", AMOUNT, "Deposit");
        when(orders.create(any())).thenReturn(new Order(new JSONObject().put("id", "order1")));
        when(repository.save(any(Payment.class))).thenAnswer(invocation -> {
            Payment payment = invocation.getArgument(0);
            payment.setId("p1");
            return payment;
        });

        try (var clients = mockConstruction(RazorpayClient.class, (client, context) -> client.orders = orders)) {
            var response = service.createPaymentOrder(request);

            var order = ArgumentCaptor.forClass(JSONObject.class);
            verify(orders).create(order.capture());
            assertThat(order.getValue().getInt("amount")).isEqualTo(1234);
            assertThat(order.getValue().getString("currency")).isEqualTo("USD");
            assertThat(response.getPaymentId()).isEqualTo("p1");
            assertThat(response.getRazorpayOrderId()).isEqualTo("order1");
            assertThat(response.getAmount()).isEqualByComparingTo(AMOUNT);
            assertThat(response.getStatus()).isEqualTo("CREATED");
            verifyNoInteractions(kafka);
        }
    }

    @Test
    void capturedPaymentRecordsProviderIdAndPublishesCompletion() {
        Payment payment = existingPayment();

        service.handleWebhook(webhook("payment.captured"));

        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.COMPLETED);
        assertThat(payment.getRazorpayPaymentId()).isEqualTo("pay1");
        verify(repository).save(payment);
        verify(kafka).send("payment.completed", "p1", Map.of(
                "paymentId", "p1", "accountNumber", "123", "amount", AMOUNT, "razorpayPaymentId", "pay1"));
        verifyNoMoreInteractions(kafka);
    }

    @Test
    void failedPaymentPublishesFailureWithReason() {
        Payment payment = existingPayment();

        service.handleWebhook(webhook("payment.failed"));

        assertThat(payment.getStatus()).isEqualTo(PaymentStatus.FAILED);
        verify(repository).save(payment);
        verify(kafka).send("payment.failed", "p1", Map.of(
                "paymentId", "p1", "accountNumber", "123", "amount", AMOUNT,
                "reason", "Payment failed via Razorpay"));
        verifyNoMoreInteractions(kafka);
    }

    @ParameterizedTest
    @ValueSource(strings = {"payment.captured", "payment.failed"})
    void unknownOrderDoesNotChangePaymentsOrPublishEvents(String event) {
        when(repository.findByRazorpayOrderId("order1")).thenReturn(Optional.empty());

        service.handleWebhook(webhook(event));

        verify(repository).findByRazorpayOrderId("order1");
        verify(repository, never()).save(any());
        verifyNoInteractions(kafka);
    }

    @Test
    void ignoresUnrelatedWebhook() {
        service.handleWebhook(webhook("payment.authorized"));

        verifyNoInteractions(repository, kafka);
    }

    private Payment existingPayment() {
        Payment payment = Payment.builder().id("p1").accountNumber("123").amount(AMOUNT)
                .razorpayOrderId("order1").status(PaymentStatus.CREATED).build();
        when(repository.findByRazorpayOrderId("order1")).thenReturn(Optional.of(payment));
        return payment;
    }

    private Map<String, Object> webhook(String event) {
        var entity = Map.of("order_id", "order1", "id", "pay1");
        return Map.of("event", event, "payload", Map.of("payment", Map.of("entity", entity)));
    }
}
