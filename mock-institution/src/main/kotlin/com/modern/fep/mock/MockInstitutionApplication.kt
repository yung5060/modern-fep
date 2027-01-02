package com.modern.fep.mock

import com.modern.fep.mock.config.MockInstitutionProperties
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.http.codec.ServerCodecConfigurer
import org.springframework.web.reactive.config.WebFluxConfigurer

@SpringBootApplication
@EnableConfigurationProperties(MockInstitutionProperties::class)
class MockInstitutionApplication {

    @Bean
    fun largePayloadWebFluxConfigurer(): WebFluxConfigurer = object : WebFluxConfigurer {
        override fun configureHttpMessageCodecs(configurer: ServerCodecConfigurer) {
            configurer.defaultCodecs().maxInMemorySize(10 * 1024 * 1024)
        }
    }
}

fun main(args: Array<String>) {
    runApplication<MockInstitutionApplication>(*args)
}
