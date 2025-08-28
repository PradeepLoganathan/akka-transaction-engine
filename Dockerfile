# Build stage
FROM maven:3.8.4-openjdk-17-slim AS build
WORKDIR /app
COPY pom.xml .
COPY src ./src
RUN mvn clean package -DskipTests

# Run stage
FROM openjdk:17-jdk-slim
WORKDIR /app

# Copy the JAR file
COPY --from=build /app/target/*.jar app.jar

# Copy configuration
COPY src/main/resources/application.conf /app/conf/application.conf

# Expose ports
EXPOSE 8080 8558 2552

# Set environment variables
ENV CONFIG_FILE=/app/conf/application.conf
ENV JAVA_OPTS="-Xms512m -Xmx1g -XX:MaxMetaspaceSize=256m -XX:+UseG1GC -XX:MaxGCPauseMillis=100 -XX:+ParallelRefProcEnabled -Djava.awt.headless=true"

# Run the application
ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -Dconfig.file=$CONFIG_FILE -jar /app/app.jar"]
