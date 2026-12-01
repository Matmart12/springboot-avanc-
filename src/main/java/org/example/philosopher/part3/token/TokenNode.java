package org.example.philosopher.part3.token;

import org.example.philosopher.part3.ForkPair;
import org.example.philosopher.part3.token.Messages.Announce;
import org.example.philosopher.part3.token.Messages.Announcement;
import org.example.philosopher.part3.token.Messages.Outbound;
import org.example.philosopher.part3.token.Messages.TokenTransfer;
import org.example.philosopher.part3.token.Messages.Transfer;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Protocole d'exclusion mutuelle par jetons, sans réseau ni thread : chaque méthode modifie
 * l'état local et retourne les messages à envoyer. L'appelant ne fait donc jamais d'entrée/sortie
 * pendant que le moniteur Java est tenu.
 * <p>
 * Règles :
 * <ol>
 * <li>Le philosophe Pi possède au départ le jeton de la fourchette Fi.</li>
 * <li>Une demande est diffusée à tous avec son horodatage de Lamport.</li>
 * <li>La priorité d'une demande est (horodatage, identifiant) : la plus petite l'emporte.</li>
 * <li>Un détenteur qui ne mange pas avec la fourchette cède le jeton à la demande prioritaire
 * qui en a besoin, même s'il a faim lui-même.</li>
 * <li>Un philosophe mange seulement quand il détient les deux jetons ; il ne les cède pas
 * pendant le repas.</li>
 * <li>Un jeton envoyé reste « en transit » et est réémis jusqu'à l'accusé de réception. Le
 * numéro de version fait ignorer les doublons.</li>
 * </ol>
 */
public class TokenNode {

    public enum State { THINKING, HUNGRY, EATING }

    /** Observe les faits du protocole, dans l'ordre où ils se produisent. */
    public interface Trace {
        void record(State state, String action, Integer fork, long clock);
    }

    private static final Comparator<Announcement> PRIORITY =
            Comparator.comparingLong(Announcement::timestamp).thenComparingInt(Announcement::requester);

    private final int id;
    private final int count;
    private final Trace trace;

    /** Jetons détenus : fourchette -> version. */
    private final Map<Integer, Long> held = new TreeMap<>();
    /** Plus haute version vue pour chaque jeton. */
    private final Map<Integer, Long> lastVersion = new TreeMap<>();
    /** Jetons envoyés et pas encore acquittés. */
    private final Map<Integer, Transfer> inTransit = new TreeMap<>();
    /** Dernière demande connue de chaque philosophe, y compris la sienne. */
    private final Map<Integer, Announcement> requests = new TreeMap<>();

    private State state = State.THINKING;
    private long clock;
    private long sequence;

    public TokenNode(int id, int count, Trace trace) {
        if (count < 2 || id < 1 || id > count) {
            throw new IllegalArgumentException("Invalid philosopher " + id + " of " + count);
        }
        this.id = id;
        this.count = count;
        this.trace = trace;
        held.put(id, 0L);
        lastVersion.put(id, 0L);
    }

    /** Le philosophe a faim : il diffuse sa demande. */
    public synchronized List<Outbound> request(ForkPair pair) {
        if (state != State.THINKING) {
            throw new IllegalStateException("A request is only possible while thinking, not " + state);
        }
        requireFork(pair.higher());
        state = State.HUNGRY;
        clock++;
        sequence++;
        Announcement own = new Announcement(
                id, sequence, clock, pair.first(), pair.second(), false, clock);
        requests.put(id, own);
        record("REQUEST_BROADCAST", null);
        List<Outbound> out = new ArrayList<>(broadcast(own));
        out.addAll(progress());
        return out;
    }

    /** Fin du repas : annonce la libération puis transmet les jetons attendus. */
    public synchronized List<Outbound> finishEating() {
        if (state != State.EATING) {
            throw new IllegalStateException("Not eating: " + state);
        }
        Announcement own = requests.get(id);
        record("FORK_RELEASED", own.firstFork());
        record("FORK_RELEASED", own.secondFork());
        state = State.THINKING;
        clock++;
        Announcement done = new Announcement(id, own.sequence(), own.timestamp(),
                own.firstFork(), own.secondFork(), true, clock);
        requests.put(id, done);
        List<Outbound> out = new ArrayList<>(broadcast(done));
        out.addAll(progress());
        return out;
    }

    public synchronized List<Outbound> onAnnouncement(Announcement announcement) {
        requirePeer(announcement.requester());
        requireFork(announcement.firstFork());
        requireFork(announcement.secondFork());
        receiveClock(announcement.clock());
        Announcement known = requests.get(announcement.requester());
        // Les messages peuvent arriver en double ou dans le désordre : on ne revient jamais en arrière.
        boolean newer = known == null
                || announcement.sequence() > known.sequence()
                || (announcement.sequence() == known.sequence()
                && announcement.completed() && !known.completed());
        if (newer) {
            requests.put(announcement.requester(), announcement);
        }
        return progress();
    }

    /**
     * Réception d'un jeton. Le retour normal vaut accusé de réception, y compris pour un doublon.
     */
    public synchronized List<Outbound> onToken(TokenTransfer token) {
        requirePeer(token.from());
        requireFork(token.fork());
        receiveClock(token.clock());
        if (token.version() > lastVersion.getOrDefault(token.fork(), -1L)) {
            lastVersion.put(token.fork(), token.version());
            held.put(token.fork(), token.version());
            // Un jeton qui revient prouve que notre envoi précédent a été reçu.
            inTransit.remove(token.fork());
            record("TOKEN_RECEIVED", token.fork());
        }
        return progress();
    }

    /** Accusé de réception d'un jeton envoyé. */
    public synchronized void onTokenAcknowledged(int fork, long version) {
        Transfer pending = inTransit.get(fork);
        if (pending != null && pending.token().version() == version) {
            inTransit.remove(fork);
        }
    }

    /** A appeler périodiquement : réémet tout ce qui a pu se perdre. */
    public synchronized List<Outbound> retransmit() {
        List<Outbound> out = new ArrayList<>();
        Announcement own = requests.get(id);
        if (own != null) {
            out.addAll(broadcast(new Announcement(id, own.sequence(), own.timestamp(),
                    own.firstFork(), own.secondFork(), own.completed(), clock)));
        }
        out.addAll(inTransit.values());
        return out;
    }

    public synchronized State state() {
        return state;
    }

    public synchronized Snapshot snapshot() {
        Map<Integer, Integer> transit = new TreeMap<>();
        inTransit.forEach((fork, transfer) -> transit.put(fork, transfer.to()));
        List<Announcement> pending = requests.values().stream()
                .filter(request -> !request.completed())
                .sorted(PRIORITY)
                .toList();
        return new Snapshot(id, state, clock, sequence, new TreeMap<>(held), transit, pending);
    }

    /** Cède les jetons réclamés par plus prioritaire, puis commence à manger si possible. */
    private List<Outbound> progress() {
        List<Outbound> out = new ArrayList<>();
        Announcement own = requests.get(id);
        for (int fork : new ArrayList<>(held.keySet())) {
            if (state == State.EATING && own.needs(fork)) {
                continue;
            }
            Announcement winner = requests.values().stream()
                    .filter(request -> !request.completed() && request.needs(fork))
                    .min(PRIORITY)
                    .orElse(null);
            if (winner != null && winner.requester() != id) {
                out.add(send(fork, winner.requester()));
            }
        }
        if (state == State.HUNGRY
                && held.containsKey(own.firstFork()) && held.containsKey(own.secondFork())) {
            state = State.EATING;
            record("FORK_ACQUIRED", own.firstFork());
            record("FORK_ACQUIRED", own.secondFork());
        }
        return out;
    }

    private Transfer send(int fork, int destination) {
        long version = held.remove(fork) + 1;
        lastVersion.put(fork, version);
        record("TOKEN_SENT", fork);
        Transfer transfer = new Transfer(
                destination, new TokenTransfer(fork, version, id, clock));
        inTransit.put(fork, transfer);
        return transfer;
    }

    private List<Outbound> broadcast(Announcement announcement) {
        List<Outbound> out = new ArrayList<>();
        for (int peer = 1; peer <= count; peer++) {
            if (peer != id) {
                out.add(new Announce(peer, announcement));
            }
        }
        return out;
    }

    private void receiveClock(long remote) {
        clock = Math.max(clock, remote) + 1;
    }

    private void record(String action, Integer fork) {
        clock++;
        trace.record(state, action, fork, clock);
    }

    private void requirePeer(int peer) {
        if (peer < 1 || peer > count || peer == id) {
            throw new IllegalArgumentException("Unknown peer: " + peer);
        }
    }

    private void requireFork(int fork) {
        if (fork < 1 || fork > count) {
            throw new IllegalArgumentException("Unknown fork: " + fork);
        }
    }

    public record Snapshot(
            int id,
            State state,
            long clock,
            long sequence,
            Map<Integer, Long> heldTokens,
            Map<Integer, Integer> tokensInTransit,
            List<Announcement> pendingRequests
    ) {
    }
}
