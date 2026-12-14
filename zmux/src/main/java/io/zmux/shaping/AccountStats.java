package io.zmux.shaping;

import java.util.OptionalLong;

/**
 * The readings of one account, the same for every scope and kind. Byte counters are unsigned and saturating.
 *
 * @param balance the balance, frozen or not; a window's current allowance. Empty for an open account and for a
 *     session's sum over the instances of a pipe account.
 * @param left what the account can pay now, zero while frozen; empty where balance is
 * @param creditedBytes initial content, accrual and credits added to the balance
 * @param releasedBytes bytes moved into tranches
 * @param expiredBytes tranche bytes that expired unused
 * @param voidBytes balance discarded by a ceiling clamp or at the end of the instance, returned bytes above the
 *     ceiling, and unproved bytes settled while frozen
 * @param reservedBytes parts in flight not yet proved
 * @param consumedBytes proved bytes the account paid
 * @param unresolvedBytes upper estimates kept after unknown terminal results
 * @param shortBytes bytes of committed increments that reached the account in its chain and passed down unpaid
 * @param baselineBytes a window's baseline; empty otherwise
 * @param windowBytes a window's consumed and unresolved bytes inside the window; empty otherwise
 */
public record AccountStats(OptionalLong balance, OptionalLong left, long creditedBytes, long releasedBytes,
                           long expiredBytes, long voidBytes, long reservedBytes, long consumedBytes,
                           long unresolvedBytes, long shortBytes, OptionalLong baselineBytes, OptionalLong windowBytes) {
}
