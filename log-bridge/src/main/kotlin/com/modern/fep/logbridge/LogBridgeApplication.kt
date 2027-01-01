package com.modern.fep.logbridge

import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.runApplication

@SpringBootApplication
@EnableConfigurationProperties(LogBridgeProperties::class)
class LogBridgeApplication

fun main(args: Array<String>) {
    runApplication<LogBridgeApplication>(*args)
}
