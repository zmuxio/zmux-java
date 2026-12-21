package io.zmux;

/** Chooses the record mode of a carrier the local endpoint joins ({@link SecurityConfig.Builder#recordPolicy(RecordPolicy)}). */
@FunctionalInterface
public interface RecordPolicy {
    RecordMode choose(RecordPolicyInput carrier);
}
