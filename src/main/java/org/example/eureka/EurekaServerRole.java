package org.example.eureka;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.cloud.netflix.eureka.server.EnableEurekaServer;
import org.springframework.context.annotation.Configuration;

/** Registre Eureka (TP4) — actif uniquement avec APP_ROLE=eureka. */
@Configuration
@EnableEurekaServer
@ConditionalOnProperty(name = "app.role", havingValue = "eureka")
public class EurekaServerRole {
}
