# Financial Transaction Processing Engine

A resilient, distributed financial transaction processing system built with Java, Akka, and Kafka, designed for high availability across multiple availability zones.

## ✨ Features

- **Multi-AZ Deployment** - Deploy across multiple availability zones for high availability
- **Akka Cluster** - Automatic node discovery and cluster management
- **Akka Persistence** - Event sourcing for reliable state management
- **Akka Streams** - Backpressured stream processing of financial transactions
- **Kafka Integration** - Durable message queuing and event streaming
- **PostgreSQL** - Persistent storage with ACID compliance
- **Prometheus & Grafana** - Comprehensive monitoring and visualization
- **Health Checks** - Readiness and liveness probes for Kubernetes
- **Idempotent Operations** - Safe retry of transactions
- **Validation Rules** - Configurable transaction validation
- **Compensation Logic** - Automatic rollback of failed transactions

## 🚀 Prerequisites

- Java 17 or higher
- Docker and Docker Compose (for local development)
- Apache Kafka (included in Docker Compose)
- PostgreSQL 13 or higher (included in Docker Compose)
- Maven 3.8 or higher

## 🛠️ Setup

### 1. Local Development with Docker Compose

The easiest way to run the entire system locally is using Docker Compose:

```bash
# Build the application and start all services
docker-compose up --build

# Scale application nodes across multiple AZs
docker-compose up --scale app-az1=1 --scale app-az2=1 --scale app-az3=1
```

This will start:
- 3 application nodes (one in each AZ)
- PostgreSQL database
- Kafka with Zookeeper
- Prometheus for metrics
- Grafana for dashboards

### 2. Access the Services

- **Application Nodes**:
  - AZ1: http://localhost:8081
  - AZ2: http://localhost:8082
  - AZ3: http://localhost:8083
- **Prometheus**: http://localhost:9090
- **Grafana**: http://localhost:3000 (admin/admin)

### 3. Build the Application Manually

```bash
mvn clean package
```

### 4. REST API (minimal)

- `POST /api/accounts` → create account
  - Body: `{ accountId, accountNumber, accountHolderName, initialBalance, currency }`
  - 201 response: `{ accountId, accountNumber, accountHolderName, balance, currency, status }`
- `GET /api/accounts/{accountId}` → fetch account
- `GET /api/accounts/{accountId}/balance` → fetch balance only
- `POST /api/transactions` → process transaction
  - Body: `{ id, fromAccountId, toAccountId, amount, currency, description }`
  - 200 response: `{ transactionId, success, message }`

Notes:
- The shaded JAR main class is `com.financial.FinancialTransactionApp`.
- Kafka messages for transactions are expected as JSON matching the Transaction model.

## 🏗️ Architecture

### Cluster Architecture

The system is designed to run across multiple availability zones for high availability:

1. **Seed Nodes**: Automatic discovery using DNS for cluster formation
2. **Sharding**: Automatic distribution of accounts across the cluster
3. **Persistence**: Event-sourced state with PostgreSQL for durability
4. **Monitoring**: Built-in metrics and health checks

### Data Flow

1. **Ingestion**: Transactions are published to Kafka topics
2. **Processing**: Stream processors consume and validate transactions
3. **State Management**: Account actors maintain consistent state
4. **Persistence**: All state changes are journaled for recovery
5. **Monitoring**: Metrics are exposed via Prometheus endpoints

### Multi-AZ Deployment

The system is designed to be deployed across multiple availability zones with:

- **Automatic failover** between AZs
- **Network segmentation** for security
- **Zone-aware routing** to minimize cross-AZ traffic
- **Failure detection** with configurable timeouts

## 📊 Monitoring and Observability

The system provides comprehensive monitoring capabilities:

### Metrics
- **JVM Metrics**: Memory, threads, and garbage collection
- **Akka Metrics**: Actor processing times, mailbox sizes, and failures
- **HTTP Metrics**: Request rates, latencies, and error rates
- **Cluster Metrics**: Node status, shard distribution, and message rates

### Health Checks
- **Readiness**: Is the node ready to handle traffic?
- **Liveness**: Is the node healthy?
- **Cluster State**: Current cluster membership and health

### Logging
- Structured JSON logging with Logback
- Correlation IDs for tracing requests across services
- Log aggregation ready for production use

## 🧪 Testing

### Unit Tests

```bash
mvn test
```

### Integration Tests

```bash
mvn verify -Pintegration-tests
```

### Performance Testing

```bash
# Run Gatling performance tests
mvn gatling:test
```

## 🔒 Security

- **TLS/SSL** for all network communication
- **Authentication** for management endpoints
- **Role-based access control** for sensitive operations
- **Secrets management** integration

## 🚀 Production Deployment

### Kubernetes

Deploy to Kubernetes using the provided Helm charts:

```bash
# Install the chart
helm install financial-transaction ./charts/financial-transaction \
  --set replicaCount=3 \
  --set image.tag=latest \
  --set config.akka.cluster.seedNodes={akka://FinancialTransactionSystem@financial-transaction-0.financial-transaction:2552}
```

### High Availability

- Deploy at least 3 nodes across different AZs
- Configure pod anti-affinity rules
- Set up horizontal pod autoscaling
- Use persistent volumes for data storage

### Backup and Recovery

- Regular database backups
- Snapshot Akka Persistence journal
- Test recovery procedures regularly

## 📈 Scaling

The system is designed to scale horizontally:
- Add more nodes to handle increased load
- Scale Kafka partitions for higher throughput
- Adjust sharding settings as needed

## 🔄 CI/CD

Example GitHub Actions workflow:

```yaml
name: Build and Deploy

on: [push]

jobs:
  build:
    runs-on: ubuntu-latest
    steps:
    - uses: actions/checkout@v2
    - name: Set up JDK 17
      uses: actions/setup-java@v2
      with:
        java-version: '17'
        distribution: 'temurin'
    - name: Build with Maven
      run: mvn -B package --file pom.xml
    - name: Run tests
      run: mvn test
    - name: Build and push Docker image
      uses: docker/build-push-action@v2
      with:
        push: true
        tags: your-registry/financial-transaction:latest
```

## 📚 Documentation

- [API Documentation](docs/api.md)
- [Deployment Guide](docs/deployment.md)
- [Monitoring Guide](docs/monitoring.md)
- [Troubleshooting](docs/troubleshooting.md)

## 🤝 Contributing

1. Fork the repository
2. Create your feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add some amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

- Built with [Akka](https://akka.io/)
- Metrics with [Prometheus](https://prometheus.io/)
- Visualization with [Grafana](https://grafana.com/)
- Stream processing with [Kafka](https://kafka.apache.org/)
