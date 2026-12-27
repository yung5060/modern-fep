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
description = "Modern FEP based on Spring Boot, Kotlin Coroutines, and WebFlux (Netty)"

java {
	toolchain {
		languageVersion = JavaLanguageVersion.of(21)
	}
}

repositories {
	mavenCentral()
}

dependencies {
	// Spring WebFlux (Reactor Netty 포함)
	implementation("org.springframework.boot:spring-boot-starter-webflux")

	// TCP/IP 연결 유지형 소켓 통신 (Reactor Netty / Netty Pipeline)
	implementation("io.projectreactor.netty:reactor-netty-core")
	implementation("io.netty:netty-handler")

	// EAI 연동용 표준 JMS (ActiveMQ Artemis - 로컬/테스트 Embedded 지원, 추후 TIBCO EMS 교체 용이)
	implementation("org.springframework.boot:spring-boot-starter-artemis")
	implementation("org.apache.activemq:artemis-jakarta-server")

	// Observability (Spring Boot Actuator + Prometheus 메트릭 노출)
	implementation("org.springframework.boot:spring-boot-starter-actuator")
	runtimeOnly("io.micrometer:micrometer-registry-prometheus")

	// Kotlin & Coroutines
	implementation("org.jetbrains.kotlin:kotlin-reflect")
	implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core")
	implementation("org.jetbrains.kotlinx:kotlinx-coroutines-reactor")
	implementation("io.projectreactor.kotlin:reactor-kotlin-extensions")
	implementation("tools.jackson.module:jackson-module-kotlin")

	// Test
	testImplementation("org.springframework.boot:spring-boot-starter-webflux-test")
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
	description = "Runs fast unit and architecture guard tests without Spring context or E2E socket tests."
	group = "verification"
	testClassesDirs = sourceSets["test"].output.classesDirs
	classpath = sourceSets["test"].runtimeClasspath
	filter {
		excludeTestsMatching("*IntegrationTest")
		excludeTestsMatching("*ApplicationTests")
	}
}
