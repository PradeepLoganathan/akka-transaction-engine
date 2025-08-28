# Performance Testing Guide

This document provides information about the performance test suite for the Financial Transaction System.

## Prerequisites

- Java 17 or higher
- Maven 3.6 or higher
- Docker and Docker Compose (for running the system locally)

## Running the Tests

### 1. Start the System

Before running the performance tests, start the system with all its dependencies:

```bash
docker-compose up -d
```

### 2. Run All Performance Tests

To run all performance tests:

```bash
mvn gatling:test
```

This will execute all Gatling simulations in the `com.financial.performance` package.

### 3. Run a Specific Simulation

To run a specific simulation (e.g., `TransactionSimulation`):

```bash
mvn gatling:test -Dgatling.simulationClass=com.financial.performance.TransactionSimulation
```

### 4. Running with Different Load Profiles

You can customize the load by editing the simulation parameters in `TransactionSimulation.scala`:

```scala
val loadTestUsers = 100 // Number of concurrent users
val rampUpDuration = 30.seconds // Time to ramp up to full load
val testDuration = 5.minutes // Total test duration
```

## Test Scenarios

The test suite includes the following scenarios:

1. **Account Creation**
   - Creates new accounts with random data
   - Validates successful account creation

2. **Transaction Processing**
   - Processes transactions between accounts
   - Handles concurrent transactions
   - Validates transaction status and account balances

3. **Balance Queries**
   - Queries account balances
   - Validates response times

4. **User Journey**
   - Simulates a complete user flow:
     1. Creates an account
     2. Performs multiple transactions
     3. Checks account balance

## Performance Requirements

The tests include the following assertions:

- 99% of requests should respond in less than 500ms
- Less than 1% of requests should fail
- No single request should take longer than 1000ms

## Analyzing Results

After running the tests, Gatling will generate an HTML report in:

```
target/gatling/transactionsimulation-<timestamp>/index.html
```

The report includes:

- Global statistics
- Response time distribution
- Requests per second
- Number of active users
- Error rates

## Customizing Tests

To add new test scenarios or modify existing ones, edit the appropriate simulation file in `src/test/scala/com/financial/performance/`.

## Troubleshooting

- **Connection Refused**: Ensure all services are running before starting the tests
- **Timeout Errors**: Check if the system is under heavy load or if there are network issues
- **Validation Errors**: Verify that the API endpoints and request/response formats match the test expectations

## Continuous Integration

To integrate performance tests into your CI/CD pipeline, add the following to your pipeline configuration:

```yaml
- name: Run Performance Tests
  run: mvn gatling:test
  env:
    JAVA_OPTS: "-Xmx2g"
```

## License

This performance test suite is part of the Financial Transaction System and is licensed under the same terms as the main project.
