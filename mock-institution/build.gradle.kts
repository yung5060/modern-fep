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
description = "Mock External Institution TCP Server & VAN Client Simulator for modern-fep"

java {
	toolchain {
		languageVersion = JavaLanguageVersion.of(21)
	}
}

repositories {
	mavenCentral()
}

dependencies {
	// Spring WebFlux (제어 HTTP API + Reactor Netty)
	implementation("org.springframework.boot:spring-boot-starter-webflux")

	// Netty 4.2 TCP Server / VAN Client
	implementation("io.projectreactor.netty:reactor-netty-core")
	implementation("io.netty:netty-handler")

	// Mock 내부 승인계 JMS 워커 (ActiveMQ Artemis / TIBCO EMS 호환)
	implementation("org.springframework.boot:spring-boot-starter-artemis")

	// Kotlin & Coroutines
	implementation("org.jetbrains.kotlin:kotlin-reflect")
	implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core")
	implementation("org.jetbrains.kotlinx:kotlinx-coroutines-reactor")
	implementation("io.projectreactor.kotlin:reactor-kotlin-extensions")
	implementation("tools.jackson.module:jackson-module-kotlin")

	// Test
	testImplementation("org.springframework.boot:spring-boot-starter-webflux-test")
	testImplementation("org.apache.activemq:artemis-jakarta-server")
	testImplementation("io.projectreactor:reactor-test")
	testImplementation("org.jetbrains.kotlin:kotlin-test-junit5")
	testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-test")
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
	description = "Runs fast unit tests for mock-institution."
	group = "verification"
	testClassesDirs = sourceSets["test"].output.classesDirs
	classpath = sourceSets["test"].runtimeClasspath
	filter {
		excludeTestsMatching("*IntegrationTest")
		excludeTestsMatching("*ApplicationTests")
	}
}
