# syntax=docker/dockerfile:1

FROM eclipse-temurin:21-jdk AS builder
WORKDIR /workspace

COPY gradlew settings.gradle.kts build.gradle.kts ./
COPY gradle ./gradle
COPY mock-institution/build.gradle.kts ./mock-institution/build.gradle.kts
COPY log-bridge/build.gradle.kts ./log-bridge/build.gradle.kts
RUN chmod +x ./gradlew

COPY log-bridge/src ./log-bridge/src
RUN ./gradlew :log-bridge:bootJar --no-daemon -x test && \
    find log-bridge/build/libs -maxdepth 1 -name '*.jar' ! -name '*-plain.jar' -exec cp {} /workspace/app.jar \;

FROM eclipse-temurin:21-jre
WORKDIR /app

COPY --from=builder /workspace/app.jar /app/app.jar

EXPOSE 8091
ENTRYPOINT ["java", "-Xms128m", "-Xmx256m", "-XX:MaxMetaspaceSize=96m", "-jar", "/app/app.jar"]
