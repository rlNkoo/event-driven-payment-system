package com.rlnkoo.accountservice.service;

import com.rlnkoo.accountservice.dto.CreateAccountRequest;
import com.rlnkoo.accountservice.entity.Account;
import com.rlnkoo.accountservice.entity.AccountStatus;
import com.rlnkoo.accountservice.entity.AccountType;
import com.rlnkoo.accountservice.repository.AccountRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.returnsFirstArg;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class AccountServiceTest {

    @Mock AccountRepository repository;
    @InjectMocks AccountService service;

    @ParameterizedTest
    @CsvSource({"SAVINGS, 100000", "CURRENT, 500000", "FIXED_DEPOSIT, 500000"})
    void opensActiveAccountWithDepositAndTypeSpecificLimit(AccountType type, BigDecimal limit) {
        var request = new CreateAccountRequest("Anna", "anna@example.com", "123456789",
                type, new BigDecimal("125.50"));
        when(repository.save(any(Account.class))).thenAnswer(returnsFirstArg());

        var response = service.createAccount(request);

        assertThat(response.getAccountNumber()).matches("[0-9]{12}");
        assertThat(response.getAccountType()).isEqualTo(type);
        assertThat(response.getStatus()).isEqualTo(AccountStatus.ACTIVE);
        assertThat(response.getBalance()).isEqualByComparingTo("125.50");
        assertThat(response.getDailyTransactionLimit()).isEqualByComparingTo(limit);
    }

    @Test
    void rejectsDuplicateEmailBeforeSaving() {
        var request = new CreateAccountRequest("Anna", "anna@example.com", "123456789",
                AccountType.CURRENT, BigDecimal.TEN);
        when(repository.existsByEmail(request.getEmail())).thenReturn(true);

        assertThatThrownBy(() -> service.createAccount(request))
                .isInstanceOf(RuntimeException.class).hasMessage("Account already exists");

        verify(repository, never()).save(any());
    }

    @ParameterizedTest
    @CsvSource({"0.01, 99.99", "100, 0"})
    void deductsUpToEntireBalance(BigDecimal amount, BigDecimal remaining) {
        Account account = existingAccount(AccountStatus.ACTIVE);

        service.deductBalance("123", amount);

        assertThat(account.getBalance()).isEqualByComparingTo(remaining);
        verify(repository).save(account);
    }

    @ParameterizedTest
    @CsvSource({"BLOCKED, 10, Account is not active", "ACTIVE, 100.01, Insufficient balance"})
    void rejectedDebitLeavesBalanceUnchanged(AccountStatus status, BigDecimal amount, String reason) {
        Account account = existingAccount(status);

        assertThatThrownBy(() -> service.deductBalance("123", amount))
                .isInstanceOf(RuntimeException.class).hasMessage(reason);

        assertThat(account.getBalance()).isEqualByComparingTo("100");
        verify(repository, never()).save(any());
    }

    @Test
    void addsCreditToExistingBalance() {
        Account account = existingAccount(AccountStatus.ACTIVE);

        service.creditBalance("123", new BigDecimal("12.34"));

        assertThat(account.getBalance()).isEqualByComparingTo("112.34");
        verify(repository).save(account);
    }

    @Test
    void blocksAccountWithoutChangingBalance() {
        Account account = existingAccount(AccountStatus.ACTIVE);

        service.blockAccount("123");

        assertThat(account.getStatus()).isEqualTo(AccountStatus.BLOCKED);
        assertThat(account.getBalance()).isEqualByComparingTo("100");
        verify(repository).save(account);
    }

    private Account existingAccount(AccountStatus status) {
        Account account = Account.builder().accountNumber("123").status(status)
                .balance(new BigDecimal("100.00")).build();
        when(repository.findByAccountNumber("123")).thenReturn(Optional.of(account));
        return account;
    }
}
