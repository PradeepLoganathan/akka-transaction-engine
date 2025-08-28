package com.financial.performance

import io.gatling.core.Predef._
import io.gatling.core.structure.ScenarioBuilder
import io.gatling.http.Predef._

import scala.concurrent.duration._

/**
 * Performance test for the transaction processing system.
 * 
 * This simulation tests the following scenarios:
 * 1. Creating accounts
 * 2. Processing transactions between accounts
 * 3. Querying account balances
 * 4. Handling concurrent transactions
 */
class TransactionSimulation extends BaseSimulation {

  // Feeder for account creation
  val accountFeeder = Iterator.continually(Map(
    "accountId" -> randomAccountId(),
    "accountNumber" -> ("ACC" + (1000000 + scala.util.Random.nextInt(9000000))),
    "accountHolderName" -> ("User" + (1000 + scala.util.Random.nextInt(9000))),
    "initialBalance" -> 10000.0
  ))

  // Feeder for transactions
  val transactionFeeder = Iterator.continually({
    val amount = randomAmount(1.0, 1000.0)
    Map(
      "transactionId" -> randomTransactionId(),
      "amount" -> amount,
      "description" -> s"Test transaction for $$amount"
    )
  })

  // Scenario: Create a new account
  val createAccountScenario: ScenarioBuilder = scenario("Create Account")
    .feed(accountFeeder)
    .exec(
      http("Create Account")
        .post("/api/accounts")
        .headers(jsonHeader)
        .body(StringBody(
          """
            |{
            |  "accountId": "${accountId}",
            |  "accountNumber": "${accountNumber}",
            |  "accountHolderName": "${accountHolderName}",
            |  "initialBalance": ${initialBalance},
            |  "currency": "USD"
            |}
          """.stripMargin)).asJson
        .check(status.is(201))
        .check(jsonPath("$.accountId").is("${accountId}"))
        .check(jsonPath("$.balance").is("${initialBalance}"))
    )

  // Scenario: Process a transaction
  val processTransactionScenario: ScenarioBuilder = scenario("Process Transaction")
    .feed(transactionFeeder)
    .exec(session => {
      // In a real test, we would have pre-created accounts
      // For this example, we'll use hardcoded account IDs
      session
        .set("fromAccountId", "account1")
        .set("toAccountId", "account2")
    })
    .exec(
      http("Process Transaction")
        .post("/api/transactions")
        .headers(jsonHeader)
        .body(StringBody(
          """
            |{
            |  "transactionId": "${transactionId}",
            |  "fromAccountId": "${fromAccountId}",
            |  "toAccountId": "${toAccountId}",
            |  "amount": ${amount},
            |  "currency": "USD",
            |  "description": "${description}"
            |}
          """.stripMargin)).asJson
        .check(status.in(200, 202))
        .check(jsonPath("$.status").in("COMPLETED", "PENDING"))
    )

  // Scenario: Get account balance
  val getBalanceScenario: ScenarioBuilder = scenario("Get Account Balance")
    .exec(session => session.set("accountId", "account1"))
    .exec(
      http("Get Account Balance")
        .get("/api/accounts/${accountId}/balance")
        .check(status.is(200))
        .check(jsonPath("$.balance").ofType[Double].saveAs("balance"))
    )

  // Combined scenario: Full user journey
  val userJourneyScenario: ScenarioBuilder = scenario("User Journey")
    .feed(accountFeeder)
    .exec(
      http("Create Account")
        .post("/api/accounts")
        .headers(jsonHeader)
        .body(StringBody(
          """
            |{
            |  "accountId": "${accountId}",
            |  "accountNumber": "${accountNumber}",
            |  "accountHolderName": "${accountHolderName}",
            |  "initialBalance": ${initialBalance},
            |  "currency": "USD"
            |}
          """.stripMargin)).asJson
        .check(status.is(201))
        .check(jsonPath("$.accountId").is("${accountId}"))
    )
    .pause(1.second, 3.seconds)
    .repeat(5, "i") {
      feed(transactionFeeder)
        .exec(session => {
          // Alternate between sending and receiving money
          val isSending = session("i").as[Int] % 2 == 0
          val fromAccount = if (isSending) "${accountId}" else "other-account"
          val toAccount = if (isSending) "other-account" else "${accountId}"
          session
            .set("fromAccountId", fromAccount)
            .set("toAccountId", toAccount)
        })
        .exec(
          http("Process Transaction ${i}")
            .post("/api/transactions")
            .headers(jsonHeader)
            .body(StringBody(
              """
                |{
                |  "transactionId": "${transactionId}",
                |  "fromAccountId": "${fromAccountId}",
                |  "toAccountId": "${toAccountId}",
                |  "amount": ${amount},
                |  "currency": "USD",
                |  "description": "${description}"
                |}
              """.stripMargin)).asJson
            .check(status.in(200, 202))
        )
        .pause(100.milliseconds, 500.milliseconds)
    }

  // Load test configuration
  val loadTestUsers = 100 // Number of concurrent users
  val rampUpDuration = 30.seconds // Time to ramp up to full load
  val testDuration = 5.minutes // Total test duration

  // Define the test setup
  setUp(
    // Create accounts with low concurrency
    createAccountScenario.inject(
      atOnceUsers(1),
      rampUsers(10).during(10.seconds)
    ).protocols(httpProtocol),
    
    // Run the main user journey with the main load
    userJourneyScenario.inject(
      nothingFor(5.seconds), // Wait for accounts to be created
      rampUsers(loadTestUsers).during(rampUpDuration),
      constantUsersPerSec(loadTestUsers / 2).during(testDuration - rampUpDuration)
    ).protocols(httpProtocol),
    
    // Add some balance checks in parallel
    getBalanceScenario.inject(
      constantUsersPerSec(5).during(testDuration)
    ).protocols(httpProtocol)
  )
  .assertions(
    // Global performance requirements
    global.responseTime.percentile3.lt(500), // 99% of requests < 500ms
    global.failedRequests.percent.lt(1), // Less than 1% failures
    forAll.responseTime.percentile3.lt(1000) // All requests < 1s
  )
  .maxDuration(testDuration + 1.minute) // Add some buffer time
}
