package com.modern.fep.harness

import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import kotlin.io.path.extension
import kotlin.io.path.invariantSeparatorsPathString
import kotlin.io.path.readText

/**
 * FEP Non-Blocking(WebFlux / Netty 4.2 / Coroutines) 핵심 아키텍처 불변식을
 * 외부 의존성 없이 정적으로 검증하는 하네스 가드 테스트.
 */
class FepArchitectureGuardTest {

    private val mainKotlinRoot: Path = Path.of("src", "main", "kotlin")
    private val mainPropertiesPath: Path = Path.of("src", "main", "resources", "application.properties")

    @Test
    fun `프로덕션 코드에서 Thread_sleep 사용을 금지한다`() {
        val violations = findCodeViolations(Regex("""\bThread\s*\.\s*sleep\s*\("""))
        assertTrue(
            violations.isEmpty(),
            "Blocking Thread.sleep() is forbidden in src/main/kotlin:\n${violations.joinToString("\n")}",
        )
    }

    @Test
    fun `프로덕션 코드에서 runBlocking 사용을 금지한다`() {
        val violations = findCodeViolations(Regex("""\brunBlocking\s*[(\{<]"""))
        assertTrue(
            violations.isEmpty(),
            "Blocking runBlocking is forbidden in src/main/kotlin (blocks Netty EventLoop / worker threads):\n" +
                violations.joinToString("\n"),
        )
    }

    @Test
    fun `프로덕션 코드에서 Netty 4_1 Deprecated NioEventLoopGroup 사용을 금지한다`() {
        val violations = findCodeViolations(Regex("""\bNioEventLoopGroup\b"""))
        assertTrue(
            violations.isEmpty(),
            "Use Netty 4.2 MultiThreadIoEventLoopGroup(..., NioIoHandler.newFactory()) instead of NioEventLoopGroup:\n" +
                violations.joinToString("\n"),
        )
    }

    @Test
    fun `모든 프로덕션 Kotlin 소스 파일은 com_modern_fep 기본 패키지를 따른다`() {
        val packageRegex = Regex("""^\s*package\s+com\.modern\.fep(\.[A-Za-z0-9_.]+)?\s*$""", RegexOption.MULTILINE)
        val violations = listMainKotlinFiles().mapNotNull { file ->
            val content = file.readText(StandardCharsets.UTF_8)
            if (packageRegex.containsMatchIn(content)) {
                null
            } else {
                file.invariantSeparatorsPathString
            }
        }
        assertTrue(
            violations.isEmpty(),
            "All production files must declare package under com.modern.fep:\n${violations.joinToString("\n")}",
        )
    }

    @Test
    fun `기본 application_properties는 외부 접속 및 EAI 리스너를 안전 기본값(false)으로 유지한다`() {
        assertTrue(Files.exists(mainPropertiesPath), "Missing $mainPropertiesPath")
        val lines = Files.readAllLines(mainPropertiesPath, StandardCharsets.UTF_8)
            .map { it.trim() }
            .filter { it.isNotEmpty() && !it.startsWith("#") }

        assertTrue(
            lines.contains("fep.tcp.client.enabled=false"),
            "application.properties must keep fep.tcp.client.enabled=false by default",
        )
        assertTrue(
            lines.contains("fep.eai.jms.enabled=false"),
            "application.properties must keep fep.eai.jms.enabled=false by default",
        )
        assertTrue(
            lines.contains("fep.tcp.server.enabled=false"),
            "application.properties must keep fep.tcp.server.enabled=false by default",
        )
        assertTrue(
            lines.contains("fep.eai.jms.inbound.enabled=false"),
            "application.properties must keep fep.eai.jms.inbound.enabled=false by default",
        )
        assertTrue(
            lines.contains("fep.txlog.enabled=false"),
            "application.properties must keep fep.txlog.enabled=false by default",
        )
    }

    private fun listMainKotlinFiles(): List<Path> {
        assertTrue(Files.isDirectory(mainKotlinRoot), "Missing source directory: $mainKotlinRoot")
        return Files.walk(mainKotlinRoot).use { stream ->
            stream.filter { Files.isRegularFile(it) && it.extension == "kt" }
                .sorted()
                .toList()
        }
    }

    private fun findCodeViolations(pattern: Regex): List<String> =
        listMainKotlinFiles().flatMap { file ->
            val stripped = stripCommentsAndStrings(file.readText(StandardCharsets.UTF_8))
            stripped.lines().mapIndexedNotNull { index, line ->
                if (pattern.containsMatchIn(line)) {
                    "${file.invariantSeparatorsPathString}:${index + 1}: ${line.trim()}"
                } else {
                    null
                }
            }
        }

    /**
     * 주석(//, /* ... */, /** ... */)과 문자열 리터럴을 공백으로 치환하되 줄 번호는 유지한다.
     */
    private fun stripCommentsAndStrings(source: String): String {
        val out = StringBuilder(source.length)
        var i = 0
        val n = source.length
        while (i < n) {
            val c = source[i]
            val next = if (i + 1 < n) source[i + 1] else '\u0000'
            when {
                c == '/' && next == '/' -> {
                    i += 2
                    while (i < n && source[i] != '\n') i++
                }

                c == '/' && next == '*' -> {
                    i += 2
                    while (i + 1 < n && !(source[i] == '*' && source[i + 1] == '/')) {
                        if (source[i] == '\n') out.append('\n')
                        i++
                    }
                    i = (i + 2).coerceAtMost(n)
                }

                c == '"' && i + 2 < n && source[i + 1] == '"' && source[i + 2] == '"' -> {
                    out.append(' ')
                    i += 3
                    while (i + 2 < n && !(source[i] == '"' && source[i + 1] == '"' && source[i + 2] == '"')) {
                        if (source[i] == '\n') out.append('\n')
                        i++
                    }
                    i = (i + 3).coerceAtMost(n)
                }

                c == '"' -> {
                    out.append(' ')
                    i++
                    while (i < n && source[i] != '"') {
                        if (source[i] == '\\' && i + 1 < n) {
                            i += 2
                        } else {
                            if (source[i] == '\n') out.append('\n')
                            i++
                        }
                    }
                    if (i < n) i++
                }

                else -> {
                    out.append(c)
                    i++
                }
            }
        }
        return out.toString()
    }
}
