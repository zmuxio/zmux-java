package io.zmux;

/** A named candidate is absent from the controller's registrations. */
public final class NoEligibleCandidateException extends ZmuxException {
    public NoEligibleCandidateException(String candidate) {
        super("candidate " + candidate + " is not registered");
    }
}
