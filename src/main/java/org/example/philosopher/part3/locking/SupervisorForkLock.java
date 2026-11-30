package org.example.philosopher.part3.locking;

import org.example.philosopher.part3.ForkPair;
import org.example.philosopher.part3.supervisor.PairSupervisorRole;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.util.concurrent.ThreadLocalRandom;

/** Parties 3.1 / 3.2 : demande les deux fourchettes en une fois au superviseur. */
public class SupervisorForkLock implements ForkLock {

    private static final Logger logger = LoggerFactory.getLogger(SupervisorForkLock.class);

    private final DiscoveryClient discoveryClient;
    private final RestClient restClient;
    private final String philosopher;

    public SupervisorForkLock(DiscoveryClient discoveryClient, RestClient restClient, String philosopher) {
        this.discoveryClient = discoveryClient;
        this.restClient = restClient;
        this.philosopher = philosopher;
    }

    @Override
    public void acquire(ForkPair pair) throws InterruptedException {
        // L'acquisition est idempotente : si la réponse est perdue, on peut redemander.
        while (!call("acquire", pair)) {
            Thread.sleep(ThreadLocalRandom.current().nextInt(100, 301));
        }
    }

    @Override
    public void release(ForkPair pair) throws InterruptedException {
        // La libération est répétée jusqu'à obtenir une réponse, pour ne pas perdre de fourchette.
        while (!call("release", pair)) {
            Thread.sleep(500);
        }
    }

    @Override
    public ForkPair pairFor(int id, long sequence, int count) {
        return ForkPair.neighbours(id, count);
    }

    private boolean call(String operation, ForkPair pair) {
        try {
            var instances = discoveryClient.getInstances("pair-supervisor");
            if (instances.isEmpty()) {
                return false;
            }
            PairSupervisorRole.PairResult result = restClient.post()
                    .uri(instances.get(0).getUri() + "/supervisor/pairs/" + operation)
                    .body(new PairSupervisorRole.PairRequest(philosopher, pair.first(), pair.second()))
                    .retrieve()
                    .body(PairSupervisorRole.PairResult.class);
            return result != null && result.successful();
        } catch (RestClientException exception) {
            logger.warn("{} could not {} {}: {}", philosopher, operation, pair, exception.getMessage());
            return false;
        }
    }
}
