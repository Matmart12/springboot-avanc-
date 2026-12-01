package org.example.philosopher.part3.token;

import org.example.philosopher.part3.ForkPair;
import org.example.philosopher.part3.token.Messages.Announce;
import org.example.philosopher.part3.token.Messages.Announcement;
import org.example.philosopher.part3.token.Messages.Outbound;
import org.example.philosopher.part3.token.Messages.TokenTransfer;
import org.example.philosopher.part3.token.Messages.Transfer;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TokenNodeTest {

    private static final TokenNode.Trace SILENT = (state, action, fork, clock) -> { };

    private static TokenNode node(int id) {
        return new TokenNode(id, 5, SILENT);
    }

    private static Announcement request(int requester, long timestamp, int first, int second) {
        return new Announcement(requester, 1, timestamp, first, second, false, timestamp);
    }

    private static List<Transfer> transfers(List<Outbound> messages) {
        return messages.stream()
                .filter(Transfer.class::isInstance)
                .map(Transfer.class::cast)
                .toList();
    }

    @Test
    void startsWithOnlyItsOwnToken() {
        assertEquals(Map.of(3, 0L), node(3).snapshot().heldTokens());
    }

    @Test
    void broadcastsItsRequestToEveryPeer() {
        List<Outbound> out = node(2).request(new ForkPair(2, 4));

        assertEquals(List.of(1, 3, 4, 5),
                out.stream().filter(Announce.class::isInstance).map(Outbound::to).toList());
    }

    @Test
    void idleHolderTransfersTheRequestedToken() {
        List<Transfer> sent = transfers(node(1).onAnnouncement(request(2, 1, 1, 2)));

        assertEquals(1, sent.size());
        assertEquals(2, sent.get(0).to());
        assertEquals(1L, sent.get(0).token().version());
    }

    @Test
    void hungryHolderYieldsToAnOlderRequest() {
        TokenNode p3 = node(3);
        p3.onAnnouncement(request(4, 100, 4, 5)); // avance l'horloge de P3
        p3.request(new ForkPair(3, 4));

        List<Transfer> sent = transfers(p3.onAnnouncement(request(2, 1, 2, 3)));

        assertEquals(2, sent.get(0).to());
        assertEquals(TokenNode.State.HUNGRY, p3.state());
    }

    @Test
    void hungryHolderKeepsTheTokenAgainstAYoungerRequest() {
        TokenNode p3 = node(3);
        p3.request(new ForkPair(3, 4));

        assertTrue(transfers(p3.onAnnouncement(request(2, 50, 2, 3))).isEmpty());
    }

    @Test
    void equalTimestampsAreOrderedByIdentifier() {
        TokenNode p3 = node(3);
        p3.request(new ForkPair(3, 4)); // horodatage 1

        List<Transfer> sent = transfers(p3.onAnnouncement(request(2, 1, 2, 3)));

        assertEquals(2, sent.get(0).to());
    }

    @Test
    void eatsOnlyWithBothTokensAndKeepsThemWhileEating() {
        TokenNode p1 = node(1);
        p1.request(new ForkPair(1, 2));
        assertEquals(TokenNode.State.HUNGRY, p1.state());

        p1.onToken(new TokenTransfer(2, 1, 2, 5));
        assertEquals(TokenNode.State.EATING, p1.state());

        // Une demande, même plus ancienne, attend la fin du repas.
        assertTrue(transfers(p1.onAnnouncement(request(3, 0, 1, 3))).isEmpty());
        List<Transfer> sent = transfers(p1.finishEating());
        assertEquals(3, sent.get(0).to());
        assertEquals(1, sent.get(0).token().fork());
    }

    @Test
    void duplicateTokenIsIgnored() {
        TokenNode p1 = node(1);
        TokenTransfer token = new TokenTransfer(2, 1, 2, 5);
        p1.onToken(token);
        p1.onAnnouncement(request(3, 1, 2, 3)); // le jeton repart vers P3

        p1.onToken(token); // ancien message rejoué

        assertEquals(Map.of(1, 0L), p1.snapshot().heldTokens());
    }

    @Test
    void unacknowledgedTokenIsRetransmittedUntilAcknowledged() {
        TokenNode p1 = node(1);
        p1.onAnnouncement(request(2, 1, 1, 2));

        assertEquals(1, transfers(p1.retransmit()).size());
        assertEquals(1, transfers(p1.retransmit()).size());
        p1.onTokenAcknowledged(1, 1);
        assertTrue(transfers(p1.retransmit()).isEmpty());
    }

    @Test
    void lateCopyOfAnOldAnnouncementDoesNotReviveACompletedRequest() {
        TokenNode p1 = node(1);
        Announcement pending = request(2, 1, 1, 2);
        p1.onAnnouncement(new Announcement(2, 1, 1, 1, 2, true, 9));

        assertTrue(transfers(p1.onAnnouncement(pending)).isEmpty());
        assertTrue(p1.snapshot().pendingRequests().isEmpty());
    }

    @Test
    void rejectsInvalidMessagesAndTransitions() {
        TokenNode p1 = node(1);
        assertThrows(IllegalArgumentException.class, () -> p1.onAnnouncement(request(9, 1, 1, 2)));
        assertThrows(IllegalArgumentException.class, () -> p1.onToken(new TokenTransfer(7, 1, 2, 1)));
        assertThrows(IllegalStateException.class, p1::finishEating);
        p1.request(new ForkPair(1, 2));
        assertThrows(IllegalStateException.class, () -> p1.request(new ForkPair(1, 3)));
    }
}
