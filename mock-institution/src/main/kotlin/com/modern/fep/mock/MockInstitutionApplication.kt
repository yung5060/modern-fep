package com.modern.fep.mock

import com.modern.fep.mock.config.MockInstitutionProperties
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.runApplication

@SpringBootApplication
@EnableConfigurationProperties(MockInstitutionProperties::class)
class MockInstitutionApplication

fun main(args: Array<String>) {
    runApplication<MockInstitutionApplication>(*args)
}
