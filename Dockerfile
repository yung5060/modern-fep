# syntax=docker/dockerfile:1

FROM eclipse-temurin:21-jdk AS builder
WORKDIR /workspace

COPY gradlew settings.gradle.kts build.gradle.kts ./
COPY gradle ./gradle
COPY mock-institution/build.gradle.kts ./mock-institution/build.gradle.kts
COPY log-bridge/build.gradle.kts ./log-bridge/build.gradle.kts
RUN chmod +x ./gradlew

COPY src ./src
RUN ./gradlew :bootJar --no-daemon -x test && \
    find build/libs -maxdepth 1 -name '*.jar' ! -name '*-plain.jar' -exec cp {} /workspace/app.jar \;

FROM eclipse-temurin:21-jre
WORKDIR /app

COPY --from=builder /workspace/app.jar /app/app.jar

EXPOSE 8080 9100
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
