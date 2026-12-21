package io.zmux.control;

import io.zmux.Attempt;

import static org.junit.jupiter.api.Assertions.*;

import java.io.IOException;
import java.nio.channels.ClosedChannelException;
import java.util.List;
import org.junit.jupiter.api.Test;

/** A carrier closed under a join is the candidate's failure; a refusal on its own is not. */
class CandidateFailureTest {
    private static Attempt.Result result(Attempt.Disposition d, Throwable error) {
        return new Attempt.Result(1, 0, 0, d, null, List.of(), error);
    }

    @Test void aCarrierClosedUnderTheJoinIsTheCandidatesFailure() {
        assertTrue(SessionControl.candidateFailed(result(Attempt.Disposition.CONFIRMATION_FAILED,
                new IOException("join", new ClosedChannelException()))));
        assertTrue(SessionControl.candidateFailed(result(Attempt.Disposition.JOIN_REFUSED, new ClosedChannelException())));
        assertFalse(SessionControl.candidateFailed(result(Attempt.Disposition.JOIN_REFUSED, new IOException("refused"))));
    }
}
