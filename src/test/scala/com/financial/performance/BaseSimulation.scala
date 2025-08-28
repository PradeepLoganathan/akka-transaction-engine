package com.financial.performance

import io.gatling.core.Predef._
import io.gatling.core.structure.ScenarioBuilder
import io.gatling.http.Predef._
import io.gatling.http.protocol.HttpProtocolBuilder

import scala.concurrent.duration._

/**
 * Base class for all performance test simulations.
 * Provides common configuration and helper methods.
 */
abstract class BaseSimulation extends Simulation {
  
  // Base URL for the API
  val baseUrl: String = "http://localhost:8080"
  
  // Common HTTP configuration
  val httpProtocol: HttpProtocolBuilder = http
    .baseUrl(baseUrl)
    .acceptHeader("application/json")
    .userAgentHeader("Gatling Performance Test")
    .warmUp(s"$baseUrl/health/ready")
  
  // Default headers for JSON requests
  val jsonHeader = Map("Content-Type" -> "application/json")
  
  // Helper method to create a random account ID
  def randomAccountId(): String = java.util.UUID.randomUUID().toString
  
  // Helper method to create a random transaction ID
  def randomTransactionId(): String = java.util.UUID.randomUUID().toString
  
  // Helper method to create a random amount between min and max
  def randomAmount(min: Double = 1.0, max: Double = 1000.0): Double = {
    min + (Math.random() * (max - min))
  }
  
  // Common pause time between actions
  val pauseDuration = 1.second
  
  // Common setup for all simulations
  override def before(description: String): Unit = {
    println(s"🚀 Starting performance test: $description")
    println(s"Base URL: $baseUrl")
  }
  
  // Common teardown for all simulations
  override def after(description: String): Unit = {
    println(s"✅ Completed performance test: $description")
  }
  
  // Helper method to run a single scenario
  def runScenario(scenarioName: String, scenarioBuilder: ScenarioBuilder, userCount: Int): Unit = {
    setUp(
      scenarioBuilder.inject(
        // Ramp up users over 30 seconds
        rampUsers(userCount).during(30.seconds)
      )
    ).protocols(httpProtocol)
  }
  
  // Helper method to run a scenario with multiple injection steps
  def runScenarioWithSteps(
    scenarioName: String, 
    scenarioBuilder: ScenarioBuilder, 
    steps: Seq[io.gatling.core.controller.inject.open.OpenInjectionStep]
  ): Unit = {
    setUp(
      scenarioBuilder.inject(steps)
    ).protocols(httpProtocol)
  }
}
