# Event-Driven Payment System

A payment backend built with **Java 17**, **Spring Boot**, and **Apache Kafka**. Six services handle internal account transfers and Razorpay payment orders.

The project explores how to coordinate money movement across services that commit changes independently. A transfer starts with a debit. If a fraud check calls for extra verification and the sender enters the wrong code, the system must return the money. The [transfer saga](#transfer-saga) shows how that refund works.

[Architecture](#architecture) &middot; [Transfer saga](#transfer-saga) &middot; [Razorpay payments](#razorpay-payments) &middot; [Local setup](#local-setup) &middot; [Try a transfer](#try-a-transfer) &middot; [Tests](#tests)

> [!IMPORTANT]
> Use synthetic data and test credentials only. This project logs verification codes and accepts payment webhooks without verifying their signatures.

## Architecture

Services use HTTP for operations that need an immediate answer, such as debiting an account. Kafka carries events that other services can process independently, such as a completed transfer.

```mermaid
flowchart LR
    Client -->|HTTP| Gateway[API Gateway]
    Gateway -->|Accounts| A[Account Service]
    Gateway -->|Transfers| T[Transaction Service]
    Gateway -->|Orders| P[Payment Service]
    T -->|Debit or refund| A
    F[Fraud Detection Service] -->|Read balance| A
    T <--> K[(Kafka)]
    F <--> K
    P --> K
    K --> A
    K --> N[Notification Service]
    P -->|Create order| R[Razorpay]
    R -->|Webhook| P
```

The diagram shows the intended gateway routes. The [local example](#try-a-transfer) calls the services directly because the gateway and account controller currently use different paths.

| Module | Port | Responsibility |
| --- | ---: | --- |
| [API Gateway](api-gateway/) | 8080 | Routes HTTP requests and configures IP-based rate limits in Redis. |
| [Account Service](account-service/) | 8081 | Creates accounts, maintains balances, applies debits and credits, and blocks accounts. |
| [Transaction Service](transaction-service/) | 8082 | Records transfers, manages OTP verification, and issues refunds. |
| [Payment Service](payment-service/) | 8083 | Creates USD orders through Razorpay and processes payment webhooks. |
| [Fraud Detection Service](fraud-detection-service/) | 8084 | Checks transfer frequency, amount, and the sender's remaining balance. |
| [Notification Service](notification-service/) | 8085 | Consumes Kafka events and logs OTPs, transfer alerts, and payment outcomes. |

**Storage.** Account, Transaction, and Payment each own a separate database on one MySQL instance (`account_db`, `transaction_db`, and `payment_db`). They use Spring Data JPA and Hibernate. Redis stores rate-limit counters, fraud check data, and short-lived verification codes.

## Transfer saga

A **saga** breaks a business operation into steps that commit separately. If a later step fails, a new operation can reverse the effect of an earlier one. This is called **compensation**.

In this project, the [Transaction Service](transaction-service/src/main/java/com/rlnkoo/transactionservice/service/TransactionService.java) coordinates the transfer. It calls the Account Service through OpenFeign to debit or refund the sender. Kafka events carry the fraud decision and trigger the recipient credit.

### A transfer of 600

Alex starts with 1,000 and sends 600 to Sam. The fraud check reads the balance **after** the debit. Alex has 400 left, so the transfer exceeds 90% of the remaining balance and requires a one-time password (OTP).

```mermaid
sequenceDiagram
    actor C as Client
    participant T as Transaction
    participant A as Account
    participant F as Fraud Detection
    participant N as Notification
    C->>T: Request transfer of 600
    T->>A: Debit Alex by 600
    A-->>T: Debit confirmed
    T->>T: Save as PROCESSING
    T--)F: transaction.initiated
    T-->>C: 201 Created with transfer ID
    F->>A: Read Alex's balance
    A-->>F: 400
    F--)T: verification.required
    T->>T: Store OTP in Redis and mark PENDING_VERIFICATION
    T--)N: transaction.otp.generated
    C->>T: Submit OTP
    alt Correct code
        T->>T: Mark COMPLETED
        T--)A: transaction.completed
        A->>A: Credit Sam by 600
    else Incorrect code
        T--)A: fraud.detected
        T->>A: Refund Alex by 600
        T->>T: Mark FLAGGED
        T--)N: transaction.refunded
    end
```

The refund is a second balance update. Alex gets the 600 back, Sam receives nothing, and the original transfer remains in the database with a failure reason. The [Account Service](account-service/src/main/java/com/rlnkoo/accountservice/service/AccountEventConsumer.java) also blocks Alex's account when it consumes `fraud.detected`.

### Fraud checks and outcomes

The [fraud rules](fraud-detection-service/src/main/resources/application.yaml) request verification when any of these conditions holds for the sender.

- More than five transfers occur in a 60-second window.
- The amount exceeds five times the stored average.
- The amount exceeds 90% of a positive balance after the debit.

| Decision | Transfer status | Effect on balances |
| --- | --- | --- |
| All checks pass (`fraud.check.clean`) | `COMPLETED` | Account Service credits the recipient asynchronously. |
| Verification requested | `PENDING_VERIFICATION` | The sender has been debited. The recipient is still waiting. |
| Correct OTP | `COMPLETED` | The same recipient credit runs as for a clean transfer. |
| Incorrect OTP | `FLAGGED` | The sender receives a refund and the account is flagged for blocking. |
| OTP submitted after expiry | `FLAGGED` | The sender receives a refund without an account block. |

**Timing matters.** A `201 Created` response means the transfer was recorded. Even after the status changes to `COMPLETED`, the recipient's balance can lag behind until the Account Service consumes `transaction.completed`. This is an example of eventual consistency.

**Recovery limits.** The OTP expires in Redis after five minutes. Expiry alone leaves the transfer pending until someone attempts verification. Compensation covers the verification failures above. A crash between a database write and event publication can still interrupt the flow, and repeated verification requests or duplicate events can apply a balance change more than once.

## Razorpay payments

The [Payment Service](payment-service/src/main/java/com/rlnkoo/paymentservice/service/PaymentService.java) tracks external orders separately from internal transfers. A successful Razorpay payment updates the payment record and triggers a notification. It does not credit an internal account.

| Endpoint on port 8083 | Behavior |
| --- | --- |
| `POST /api/v1/payments/create-order` | Creates a USD order with Razorpay and stores its order ID with status `CREATED`. |
| `POST /api/v1/payments/webhook` | Handles `payment.captured` and `payment.failed`, updates the record, and publishes `payment.completed` or `payment.failed`. |

To try order creation, provide Razorpay test credentials through the local properties `razorpay.key-id` and `razorpay.key-secret`. Keep credentials out of version control.

## Local setup

Install **JDK 17** and **Docker with Docker Compose**. Each module includes its own Maven Wrapper.

### Start the infrastructure

```sh
git clone https://github.com/rlNkoo/event-driven-payment-system.git
cd event-driven-payment-system
docker compose up -d
docker compose ps
```

[Docker Compose](docker-compose.yml) starts MySQL on port 3306, Redis on 6379, Kafka on 9092, and ZooKeeper on the internal Docker network. Wait for MySQL and Kafka to accept connections before starting the Java applications. The JDBC configuration creates missing databases on startup.

### Start the applications

Open four terminals at the repository root. Start one service per terminal and wait for all four to finish starting before sending requests. The gateway and payment service are optional for the transfer demo.

| Terminal | Working directory |
| --- | --- |
| 1 | `cd account-service` |
| 2 | `cd transaction-service` |
| 3 | `cd fraud-detection-service` |
| 4 | `cd notification-service` |

Run the following commands in each terminal. The environment variable sets the Kafka JSON producer serializer for the current shell. It overrides a deserializer configured in the producer settings of the fraud detection, notification, and payment modules.

**PowerShell**

```powershell
$env:SPRING_KAFKA_PRODUCER_VALUE_SERIALIZER = 'org.springframework.kafka.support.serializer.JacksonJsonSerializer'
.\mvnw.cmd spring-boot:run
```

**macOS or Linux**

```sh
export SPRING_KAFKA_PRODUCER_VALUE_SERIALIZER=org.springframework.kafka.support.serializer.JacksonJsonSerializer
sh ./mvnw spring-boot:run
```

## Try a transfer

Open a new PowerShell terminal. Choose an amount from the table and run the script once per scenario. Each run creates fresh accounts for Alex and Sam with starting balances of 1,000 and 100.

| Amount | Expected outcome | Alex | Sam |
| ---: | --- | ---: | ---: |
| 25 | Clean transfer | 975 | 125 |
| 600 | Correct OTP | 400 | 700 |
| 600 | Incorrect OTP, refund and sender block | 1,000 | 100 |

<details>
<summary><strong>PowerShell script to create accounts and submit the transfer</strong></summary>

```powershell
$amount = 25  # Change to 600 to trigger verification
$accounts = 'http://localhost:8081/api/v1/accounts'
$transactions = 'http://localhost:8082/api/v1/transactions'
$run = [guid]::NewGuid().ToString('N')

$sender = Invoke-RestMethod -Method Post -Uri $accounts -ContentType 'application/json' -Body (@{
    accountHolderName = 'Alex Lee'
    email = "alex-$run@example.com"
    phone = '2025550101'
    accountType = 'SAVINGS'
    initialDeposit = 1000
} | ConvertTo-Json)

$receiver = Invoke-RestMethod -Method Post -Uri $accounts -ContentType 'application/json' -Body (@{
    accountHolderName = 'Sam Chen'
    email = "sam-$run@example.com"
    phone = '2025550102'
    accountType = 'CURRENT'
    initialDeposit = 100
} | ConvertTo-Json)

$transfer = Invoke-RestMethod -Method Post -Uri "$transactions/transfer" -ContentType 'application/json' -Body (@{
    senderAccountNumber = $sender.accountNumber
    receiverAccountNumber = $receiver.accountNumber
    amount = $amount
    description = 'Sample transfer'
} | ConvertTo-Json)

$transfer | Select-Object id, status
```

</details>

**For the 600 transfer only**, wait for the Notification Service to log the six-digit OTP. Submit it once within five minutes. To observe compensation instead, enter a different six-digit code while the OTP is valid.

```powershell
$otp = Read-Host 'Enter the six-digit OTP'
Invoke-RestMethod -Method Post -Uri "$transactions/$($transfer.id)/verify?otp=$otp"
```

**Check the result** in the same terminal. If the recipient credit is still in progress, repeat only these read requests.

```powershell
Invoke-RestMethod "$accounts/$($sender.accountNumber)" | Select-Object balance, status
Invoke-RestMethod "$accounts/$($receiver.accountNumber)" | Select-Object balance, status
```

### Routing notes

- The [gateway](api-gateway/src/main/resources/application.yaml) routes `/api/v1/account/**` while the [account controller](account-service/src/main/java/com/rlnkoo/accountservice/controller/AccountController.java) uses `/api/v1/accounts`. The demo connects to port 8081 directly.
- The [transaction controller](transaction-service/src/main/java/com/rlnkoo/transactionservice/controller/TransactionController.java) currently maps both transaction lookup and account history to the same GET path pattern. This makes those requests ambiguous. Use the balance checks and service logs above to follow the example.

## Tests

The [transaction tests](transaction-service/src/test/java/com/rlnkoo/transactionservice/service/TransactionServiceTest.java) cover debit ordering, clean transfers, OTP verification, refunds, and account blocking. To run just these tests, open the `transaction-service` directory and run the command for your shell.

| Scope | PowerShell | macOS or Linux |
| --- | --- | --- |
| Transfer logic | `.\mvnw.cmd "-Dtest=TransactionServiceTest" test` | `sh ./mvnw -Dtest=TransactionServiceTest test` |
| All tests in the current module | `.\mvnw.cmd test` | `sh ./mvnw test` |

Keep the infrastructure running for tests that load the Spring application context.

## Shutdown

Stop the Java processes with Ctrl+C, then run `docker compose down` from the repository root. The named MySQL volume retains account, transaction, and payment records between runs.
