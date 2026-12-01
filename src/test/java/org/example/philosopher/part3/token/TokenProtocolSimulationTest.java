package org.example.philosopher.part3.token;

import org.example.philosopher.part3.ForkPair;
import org.example.philosopher.part3.token.Messages.Announce;
import org.example.philosopher.part3.token.Messages.Announcement;
import org.example.philosopher.part3.token.Messages.Outbound;
import org.example.philosopher.part3.token.Messages.Transfer;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Réseau simulé et reproductible (une graine = une exécution) : les messages et les accusés de
 * réception sont perdus, dupliqués et livrés dans le désordre. Après chaque pas on vérifie la
 * sûreté ; à la fin, que tout le monde a mangé le nombre de fois prévu.
 */
class TokenProtocolSimulationTest {

    private static final int MEALS = 12;

    @Test
    void reliableButReorderingNetwork() {
        run(300, 5, 0.0, 0.0);
    }

    @Test
    void lossyAndDuplicatingNetwork() {
        run(500, 5, 0.30, 0.15);
    }

    @Test
    void severeLoss() {
        run(100, 5, 0.70, 0.20);
    }

    @Test
    void otherTableSizes() {
        run(60, 2, 0.25, 0.10);
        run(60, 3, 0.25, 0.10);
        run(40, 9, 0.25, 0.10);
    }

    private void run(int seeds, int count, double loss, double duplication) {
        for (int seed = 0; seed < seeds; seed++) {
            new Simulation(seed, count, loss, duplication).run();
        }
    }

    /** Un message en vol ; {@code ack} désigne l'accusé de réception d'un jeton. */
    private record InFlight(int from, Outbound message, boolean ack) {
    }

    private static final class Simulation {
        private final int seed;
        private final int count;
        private final double loss;
        private final double duplication;
        private final Random random;
        private final TokenNode[] nodes;
        private final int[] meals;
        private final List<InFlight> network = new ArrayList<>();
        /** Demandes en cours : demandeur -> annonce. */
        private final Map<Integer, Announcement> pending = new HashMap<>();
        /** Pairs ayant reçu la demande en cours de chaque demandeur. */
        private final Map<Integer, Set<Integer>> informed = new HashMap<>();

        Simulation(int seed, int count, double loss, double duplication) {
            this.seed = seed;
            this.count = count;
            this.loss = loss;
            this.duplication = duplication;
            this.random = new Random(seed);
            this.nodes = new TokenNode[count + 1];
            this.meals = new int[count + 1];
            for (int id = 1; id <= count; id++) {
                nodes[id] = new TokenNode(id, count, (state, action, fork, clock) -> { });
            }
        }

        void run() {
            for (int step = 0; step < 400_000; step++) {
                if (finished()) {
                    return;
                }
                TokenNode.State[] before = states();
                int choice = random.nextInt(100);
                if (choice < 70 && !network.isEmpty()) {
                    deliverOne();
                } else if (choice < 90) {
                    act(1 + random.nextInt(count));
                } else if (network.size() < 40 * count) {
                    int id = 1 + random.nextInt(count);
                    send(id, nodes[id].retransmit());
                }
                checkSafety(step);
                checkPriority(before, step);
            }
            fail("seed " + seed + ": liveness failed, meals so far " + java.util.Arrays.toString(meals));
        }

        private void act(int id) {
            TokenNode node = nodes[id];
            if (node.state() == TokenNode.State.THINKING && meals[id] < MEALS) {
                List<Outbound> out = node.request(ForkPair.rotating(id, meals[id] + 1, count));
                node.snapshot().pendingRequests().stream()
                        .filter(request -> request.requester() == id)
                        .findFirst()
                        .ifPresent(request -> pending.put(id, request));
                informed.put(id, new HashSet<>());
                send(id, out);
            } else if (node.state() == TokenNode.State.EATING) {
                meals[id]++;
                pending.remove(id);
                send(id, node.finishEating());
            }
        }

        private void deliverOne() {
            InFlight flight = network.remove(random.nextInt(network.size()));
            if (random.nextDouble() < loss) {
                return;
            }
            if (random.nextDouble() < duplication) {
                network.add(flight);
            }
            int to = flight.message().to();
            if (flight.ack()) {
                Transfer transfer = (Transfer) flight.message();
                nodes[flight.from()].onTokenAcknowledged(
                        transfer.token().fork(), transfer.token().version());
            } else if (flight.message() instanceof Announce announce) {
                Announcement received = announce.announcement();
                Announcement current = pending.get(received.requester());
                if (current != null && current.sequence() == received.sequence()) {
                    informed.get(received.requester()).add(to);
                }
                send(to, nodes[to].onAnnouncement(received));
            } else if (flight.message() instanceof Transfer transfer) {
                send(to, nodes[to].onToken(transfer.token()));
                network.add(new InFlight(flight.from(), transfer, true));
            }
        }

        private void send(int from, List<Outbound> messages) {
            messages.forEach(message -> network.add(new InFlight(from, message, false)));
        }

        /** Une fourchette n'a jamais deux détenteurs et son jeton ne disparaît jamais. */
        private void checkSafety(int step) {
            Map<Integer, Integer> holder = new HashMap<>();
            Set<Integer> travelling = new HashSet<>();
            for (int id = 1; id <= count; id++) {
                TokenNode.Snapshot snapshot = nodes[id].snapshot();
                for (int fork : snapshot.heldTokens().keySet()) {
                    Integer other = holder.put(fork, id);
                    if (other != null) {
                        fail("seed " + seed + " step " + step + ": fork " + fork
                                + " held by P" + other + " and P" + id);
                    }
                }
                travelling.addAll(snapshot.tokensInTransit().keySet());
                if (snapshot.state() == TokenNode.State.EATING) {
                    Announcement meal = pending.get(id);
                    assertTrue(snapshot.heldTokens().containsKey(meal.firstFork())
                                    && snapshot.heldTokens().containsKey(meal.secondFork()),
                            "seed " + seed + ": P" + id + " eats without both tokens");
                }
            }
            for (int fork = 1; fork <= count; fork++) {
                assertTrue(holder.containsKey(fork) || travelling.contains(fork),
                        "seed " + seed + " step " + step + ": token " + fork + " lost");
            }
        }

        /**
         * Equité : dès qu'une demande est connue de tous, aucune demande plus récente utilisant
         * une des mêmes fourchettes ne peut commencer à manger avant elle.
         */
        private void checkPriority(TokenNode.State[] before, int step) {
            for (int eater = 1; eater <= count; eater++) {
                if (before[eater] == TokenNode.State.EATING
                        || nodes[eater].state() != TokenNode.State.EATING) {
                    continue;
                }
                Announcement meal = pending.get(eater);
                for (Announcement waiting : pending.values()) {
                    boolean older = waiting.timestamp() < meal.timestamp()
                            || (waiting.timestamp() == meal.timestamp()
                            && waiting.requester() < eater);
                    boolean conflict = meal.needs(waiting.firstFork()) || meal.needs(waiting.secondFork());
                    if (waiting.requester() != eater && older && conflict
                            && informed.get(waiting.requester()).size() == count - 1) {
                        fail("seed " + seed + " step " + step + ": P" + eater
                                + " overtook the older request of P" + waiting.requester());
                    }
                }
            }
        }

        private TokenNode.State[] states() {
            TokenNode.State[] states = new TokenNode.State[count + 1];
            for (int id = 1; id <= count; id++) {
                states[id] = nodes[id].state();
            }
            return states;
        }

        private boolean finished() {
            for (int id = 1; id <= count; id++) {
                if (meals[id] < MEALS) {
                    return false;
                }
            }
            return true;
        }
    }
}
