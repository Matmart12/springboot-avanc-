package org.example.philosopher.part3.locking;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.example.philosopher.part3.HttpClients;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.client.RestClient;

import java.time.Duration;

/** Choisit le verrou selon le rôle du conteneur. */
@Configuration
public class ForkLockConfiguration {

    @Bean
    @ConditionalOnProperty(name = "app.role", havingValue = "pair-philosopher")
    ForkLock supervisorForkLock(
            DiscoveryClient discoveryClient,
            RestClient.Builder builder,
            @Value("${app.philosopher.name:P1}") String name
    ) {
        return new SupervisorForkLock(
                discoveryClient, HttpClients.withTimeout(builder, Duration.ofSeconds(2)), name);
    }

    @Bean
    @ConditionalOnProperty(name = "app.role", havingValue = "zk-philosopher")
    ForkLock zooKeeperForkLock(@Value("${app.zookeeper.connect:localhost:2181}") String connectString) {
        CuratorFramework client = CuratorFrameworkFactory.newClient(
                connectString, 10_000, 3_000, new ExponentialBackoffRetry(500, 10));
        client.start();
        return new ZooKeeperForkLock(client);
    }
}
