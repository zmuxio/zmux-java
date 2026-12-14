package io.zmux.shaping.machine;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Random;
import java.util.random.RandomGenerator;
import java.util.random.RandomGeneratorFactory;
import org.junit.jupiter.api.Test;

/** Lxm, the default source on every runtime, gives the JDK's L64X256MixRandom words for the same seed. */
class LxmTest {
    @Test void matchesTheJdkGenerator() {
        RandomGeneratorFactory<RandomGenerator> jdk = RandomGeneratorFactory.of("L64X256MixRandom");
        var seeds = new Random(7);
        for (int round = 0; round < 64; round++) {
            byte[] seed = new byte[Lxm.SEED_BYTES];
            seeds.nextBytes(seed);
            RandomGenerator expected = jdk.create(seed);
            var actual = new Lxm(seed);
            for (int i = 0; i < 1000; i++) assertEquals(expected.nextLong(), actual.getAsLong());
        }
    }

    @Test void refusesAZeroXoshiroState() {
        byte[] seed = new byte[Lxm.SEED_BYTES];
        seed[0] = 1;
        assertThrows(IllegalArgumentException.class, () -> new Lxm(seed));
    }
}
