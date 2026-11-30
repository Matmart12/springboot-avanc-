package org.example.philosopher.part3.token;

/** Messages échangés entre philosophes (partie 3.3). */
public final class Messages {

    private Messages() {
    }

    /**
     * Dernière demande connue d'un philosophe. La même forme annonce la demande
     * ({@code completed = false}) puis la fin du repas ({@code completed = true}).
     *
     * @param sequence  numéro de la demande chez le demandeur (1, 2, 3...)
     * @param timestamp horloge de Lamport au moment de la demande : fixe sa priorité
     * @param clock     horloge de Lamport de l'émetteur au moment de l'envoi
     */
    public record Announcement(
            int requester,
            long sequence,
            long timestamp,
            int firstFork,
            int secondFork,
            boolean completed,
            long clock
    ) {
        boolean needs(int fork) {
            return fork == firstFork || fork == secondFork;
        }
    }

    /** Le jeton d'une fourchette. La version augmente à chaque transfert. */
    public record TokenTransfer(int fork, long version, int from, long clock) {
    }

    /** Un message à envoyer. */
    public sealed interface Outbound {
        int to();
    }

    public record Announce(int to, Announcement announcement) implements Outbound {
    }

    public record Transfer(int to, TokenTransfer token) implements Outbound {
    }
}
