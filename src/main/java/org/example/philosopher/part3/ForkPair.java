package org.example.philosopher.part3;

/** Les deux fourchettes (numérotées à partir de 1) nécessaires pour un repas. */
public record ForkPair(int first, int second) {

    public ForkPair {
        if (first < 1 || second < 1 || first == second) {
            throw new IllegalArgumentException("A meal needs two distinct forks: " + first + ", " + second);
        }
    }

    public boolean contains(int fork) {
        return fork == first || fork == second;
    }

    public int lower() {
        return Math.min(first, second);
    }

    public int higher() {
        return Math.max(first, second);
    }

    /** Voisinage classique (parties 3.1 et 3.2) : F_i et F_{i+1}. */
    public static ForkPair neighbours(int philosopher, int count) {
        return new ForkPair(philosopher, philosopher % count + 1);
    }

    /**
     * Règle d'attribution automatique (parties 3.3 et 3.4) : n'importe quelle paire, sans voisinage.
     * La première fourchette tourne à chaque demande ; l'écart avec la seconde augmente tous les
     * {@code count} repas. A numéro de demande égal, chaque fourchette est visée exactement deux fois.
     */
    public static ForkPair rotating(int philosopher, long sequence, int count) {
        long round = sequence - 1;
        int first = (int) ((philosopher - 1 + round) % count) + 1;
        int gap = 1 + (int) ((round / count) % (count - 1));
        int second = (first - 1 + gap) % count + 1;
        return new ForkPair(first, second);
    }
}
