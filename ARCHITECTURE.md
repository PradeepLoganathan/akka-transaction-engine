# Financial Transaction System Architecture

## Table of Contents
1. [System Overview](#system-overview)
2. [Architecture Diagram](#architecture-diagram)
3. [Core Components](#core-components)
4. [Data Flow](#data-flow)
5. [Deployment](#deployment)
6. [Monitoring & Observability](#monitoring--observability)
7. [Resilience Patterns](#resilience-patterns)
8. [Performance Considerations](#performance-considerations)
9. [Security](#security)

## System Overview

This is a distributed financial transaction processing system built on Akka Typed Cluster (2.8.x), designed for high availability, scalability, and reliability. The system handles account management and transaction processing via both Kafka and REST, and provides health/management endpoints for operations.

### Key Features
- Akka Typed Cluster & Sharding for horizontal scaling
- Event sourcing with Akka Persistence JDBC (PostgreSQL)
- Kafka (Alpakka Kafka) and REST ingestion paths
- Validation & idempotency at actor boundary
- Circuit breaker (Java DSL) and per-client rate limiting
- Health and cluster state endpoints; Prometheus JVM metrics
- Multi-AZ deployment (3 nodes) with Docker Compose

## Architecture Diagram

```mermaid
graph TD
  subgraph Clients
    C1[Web/Mobile] -->|REST| H[Akka HTTP API]
    C2[Producers] -->|JSON| K[Kafka Topic]
  end

  subgraph App Cluster (Akka Typed 2.8)
    R[Routes: Accounts + Transactions]
    TP[TransactionProcessor (Alpakka Kafka)]
    SH[Cluster Sharding]
    AA[AccountActor (Event Sourced)]
  end

  subgraph Data
    PG[(PostgreSQL)]
  end

  subgraph Ops
    M1[Akka Management]
    P[Prometheus]
    G[Grafana]
  end

  H --> R --> SH --> AA
  K --> TP --> SH --> AA
  AA -->|Journal/Snapshot| PG
  App Cluster -->|Health/Cluster| M1
  App Cluster -->|JVM Hotspot Metrics| P --> G
```

## Core Components

### 1. Account Actor (Event Sourced)
Manages user accounts, balances, and account-related operations.

- Behavior: `EventSourcedBehavior<Command, Event, AccountState>`
- Commands: `CreateAccount(accountId, number, holder, currency, initialBalance)`, `ProcessTransaction(Transaction)`, `GetAccount`
- Events: `AccountCreated(accountId, ..., initialBalance, timestamp)`, `TransactionProcessed(id, from, to, amount, timestamp)`
- State: current Account, balance, and processedTransactionIds (idempotency)
- Validation: positive amount, active account, currency match, sufficient funds
- Sharding: `EntityTypeKey<AccountActor.Command>("Account")` keyed by `accountId`

```mermaid
sequenceDiagram
  participant R as REST Route
  participant SH as Cluster Sharding
  participant AA as AccountActor
  participant DB as PostgreSQL (Journal)

  R->>SH: Get entityRef(accountId)
  SH->>AA: CreateAccount/ProcessTransaction
  AA->>DB: Persist Event
  AA->>R: Response (success/error)
```

### 2. Transaction Processor (Kafka → Actors)
- Alpakka Kafka consumer subscribes to configured topic.
- Deserializes JSON payloads to `Transaction` and asks the `fromAccountId` actor.
- On success/failure, logs and commits offsets (extend with DLQ/retry as needed).

```mermaid
sequenceDiagram
  participant K as Kafka
  participant TP as TransactionProcessor
  participant SH as Sharding
  participant AA as AccountActor
  K-->>TP: JSON record
  TP->>SH: entityRef(fromAccountId)
  SH->>AA: ProcessTransaction
  AA-->>TP: TransactionResponse
  TP-->>K: Commit offset
```

### 3. HTTP API (Akka HTTP)
- POST `/api/accounts` → create account (accepts `accountId` and `initialBalance`)
- GET `/api/accounts/{id}` → account details
- GET `/api/accounts/{id}/balance` → current balance only
- POST `/api/transactions` → process transaction

## Data Flow

```mermaid
flowchart LR
    A[Client Request] --> B[API Gateway]
    B --> C{Rate Limiter}
    C -->|Allowed| D[Load Balancer]
    C -->|Rate Limited| E[429 Too Many Requests]
    D --> F[Service Instance]
    F --> G{Circuit Breaker}
    G -->|Closed| H[Process Request]
    G -->|Open| I[Fallback Response]
    H --> J[Database/Kafka]
    J --> K[Response]
    K --> L[Client]
    
    M[Prometheus] -->|Scrape| N[Metrics Endpoint]
    O[Logstash] -->|Collect| P[Application Logs]
    Q[Grafana] -->|Visualize| M & O
```

## Deployment

Docker Compose orchestrates a 3‑node cluster (multi‑AZ simulation) with PostgreSQL, Kafka, Prometheus, and Grafana.

```mermaid
graph TD
  subgraph Docker Compose
    A1[app-az1 :2552/:8558/:8081]
    A2[app-az2 :2553/:8559/:8082]
    A3[app-az3 :2554/:8560/:8083]
    DB[(PostgreSQL)]
    K[(Kafka+ZK)]
    PM[Prometheus]
    GF[Grafana]
  end
  A1 --- A2 --- A3
  A1 & A2 & A3 --> DB
  A1 & A2 & A3 --> K
  PM --> A1 & A2 & A3
  GF --> PM
```

- Akka remoting: 2552+ per node; Akka Management HTTP: 8558+; HTTP API: 8081/8082/8083.
- Cluster Bootstrap/Management enabled; seeds set via environment.
- Persistence: Akka Persistence JDBC → PostgreSQL.

## Monitoring & Observability

### Metrics & Health
- Health/Cluster: `/health/ready`, `/health/alive`, `/health/cluster`
- Akka Management HTTP endpoints (port 8558)
- JVM Hotspot metrics registered (Prometheus). To expose `/metrics` via HTTP, integrate a Prometheus HTTP server or akka-http metrics exporter.

### Logging Strategy
- Structured JSON logging with Logback (async appender)
- Log levels: DEBUG, INFO, WARN, ERROR

## Resilience Patterns

### 1. Circuit Breaker (Java DSL)
`CircuitBreaker.create(scheduler, maxFailures, callTimeout, resetTimeout)` with Java‑friendly error handling.
```mermaid
stateDiagram-v2
  [*] --> Closed
  Closed --> Open: Failures > threshold
  Open --> HalfOpen: After reset timeout
  HalfOpen --> Closed: Next request succeeds
  HalfOpen --> Open: Next request fails
```

### 2. Retry with Backoff
```mermaid
graph LR
    A[Request] --> B{Success?}
    B -->|Yes| C[Process Response]
    B -->|No| D{Retry Count < Max?}
    D -->|Yes| E[Wait Backoff Time]
    E --> A
    D -->|No| F[Fail with Error]
```

## Performance Considerations

### Caching Strategy
- Not implemented in the current codebase (future enhancement)

### Database Optimization
- Read replicas for reporting
- Sharding by account ID
- Connection pooling

### Asynchronous Processing
- Alpakka Kafka stream with backpressure
- AskPattern to sharded actors for processing

## Security

### Authentication & Authorization
- JWT-based authentication
- Role-based access control (RBAC)
- OAuth2 for third-party access

### Data Protection
- Encryption at rest (AES-256)
- TLS 1.3 for data in transit
- Field-level encryption for PII

### Compliance
- GDPR compliance
- Financial regulations
- Audit logging

## Development & Operations

### CI/CD Pipeline
```mermaid
graph LR
    A[Code Commit] --> B[Build]
    B --> C[Unit Tests]
    C --> D[Integration Tests]
    D --> E[Build Image]
    E --> F[Deploy to Staging]
    F --> G[Performance Tests]
    G --> H[Deploy to Production]
    H --> I[Smoke Tests]
    I --> J[Monitor]
```

### Scaling Strategy
- Horizontal pod autoscaling
- Cluster auto-scaling
- Read/write separation

## Monitoring Dashboard

```mermaid
graph TB
    subgraph Dashboard
        A[Service Health] --> B[Node Status]
        A --> C[Cluster Health]
        D[Performance] --> E[Request Rate]
        D --> F[Latency]
        D --> G[Error Rate]
        H[Business Metrics] --> I[Transactions/Sec]
        H --> J[Active Accounts]
        H --> K[Revenue]
    end
```
## Getting Started

### Prerequisites
- Java 17+
- Docker & Docker Compose
- Maven 3.6+

### Running Locally
```bash
# Start full stack
docker-compose up --build

# Build & run application
mvn clean package
java -jar target/transaction-engine-1.0-SNAPSHOT-shaded.jar

# Tests
mvn test

# Performance tests (Gatling)
mvn gatling:test
```

## Contributing
1. Fork the repository
2. Create a feature branch
3. Commit your changes
4. Push to the branch
5. Create a Pull Request

## License
This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
