import org.gradle.api.tasks.testing.logging.TestExceptionFormat
import org.gradle.api.tasks.testing.logging.TestLogEvent

plugins {
	kotlin("jvm") version "2.4.21"
	kotlin("plugin.spring") version "2.4.21"
	id("org.springframework.boot") version "4.2.1"
	id("io.spring.dependency-management") version "1.1.7"
}

group = "com.modern.fep"
version = "0.0.1-SNAPSHOT"
description = "Lightweight ActiveMQ Artemis (MIRROR.Q) to Kafka (fep-tx-raw) ZSTD Log Bridge"

java {
	toolchain {
		languageVersion = JavaLanguageVersion.of(21)
	}
}

repositories {
	mavenCentral()
}

dependencies {
	// Lightweight WebFlux + Actuator/Prometheus observability
	implementation("org.springframework.boot:spring-boot-starter-webflux")
	implementation("org.springframework.boot:spring-boot-starter-actuator")
	implementation("io.micrometer:micrometer-registry-prometheus")

	// JMS Consumer (ActiveMQ Artemis / TIBCO EMS compatible)
	implementation("org.springframework.boot:spring-boot-starter-artemis")

	// Kafka Producer (ZSTD batch compression -> fep-tx-raw)
	implementation("org.springframework.boot:spring-boot-starter-kafka")

	// Kotlin & Jackson 3
	implementation("org.jetbrains.kotlin:kotlin-reflect")
	implementation("tools.jackson.module:jackson-module-kotlin")

	// Test (Embedded Artemis + Embedded Kafka)
	testImplementation("org.springframework.boot:spring-boot-starter-test")
	testImplementation("org.apache.activemq:artemis-jakarta-server")
	testImplementation("org.springframework.kafka:spring-kafka-test")
	testImplementation("org.jetbrains.kotlin:kotlin-test-junit5")
	testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
	compilerOptions {
		freeCompilerArgs.addAll("-Xjsr305=strict")
		allWarningsAsErrors = true
	}
}

tasks.withType<Test> {
	useJUnitPlatform()
	testLogging {
		events(TestLogEvent.FAILED, TestLogEvent.SKIPPED)
		exceptionFormat = TestExceptionFormat.FULL
		showExceptions = true
		showCauses = true
		showStackTraces = true
	}
}

tasks.register<Test>("quickTest") {
	description = "Runs fast unit tests for log-bridge."
	group = "verification"
	testClassesDirs = sourceSets["test"].output.classesDirs
	classpath = sourceSets["test"].runtimeClasspath
	filter {
		excludeTestsMatching("*IntegrationTest")
		excludeTestsMatching("*ApplicationTests")
	}
}
