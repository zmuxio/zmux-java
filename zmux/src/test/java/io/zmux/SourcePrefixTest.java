package io.zmux;

import static org.junit.jupiter.api.Assertions.*;
import io.zmux.internal.core.CarrierAdmission;
import java.net.InetSocketAddress;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Source aggregation: one prefix per address family for everything the listener keeps per source. */
@Timeout(30)
class SourcePrefixTest {
    static InetSocketAddress at(String address, int port) throws Exception {
        return new InetSocketAddress(java.net.InetAddress.getByName(address), port);
    }

    /** IPv4-mapped IPv6, as an IPv6 address object (getByName would give an IPv4 one). */
    static InetSocketAddress mapped(int a, int b, int c, int d) throws Exception {
        byte[] x = new byte[16];
        x[10] = (byte) 0xff; x[11] = (byte) 0xff;
        x[12] = (byte) a; x[13] = (byte) b; x[14] = (byte) c; x[15] = (byte) d;
        return new InetSocketAddress(java.net.Inet6Address.getByAddress(null, x, -1), 9);
    }

    @Test void prefixesOutsideTheirRangeAreConfigurationErrors() {
        var b = ListenerLimits.builder();
        for (int bad : new int[] {-1, 33}) assertThrows(IllegalArgumentException.class, () -> b.sourcePrefixV4(bad), "v4 " + bad);
        for (int bad : new int[] {-1, 129}) assertThrows(IllegalArgumentException.class, () -> b.sourcePrefixV6(bad), "v6 " + bad);
        var d = ListenerLimits.defaults();
        assertTrue(d.sourcePrefixV4().isEmpty());
        assertTrue(d.sourcePrefixV6().isEmpty());
        var set = b.sourcePrefixV4(0).sourcePrefixV6(128).build();
        assertEquals(0, set.sourcePrefixV4().orElseThrow());
        assertEquals(128, set.sourcePrefixV6().orElseThrow());
        assertEquals(set, set.toBuilder().build());
        assertEquals(set, ListenerConfig.builder().limits(set).build().limits());
    }

    @Test void slotsAndStallDurationsAreSharedWithinAPrefix() throws Exception {
        var adm = Admission.builder(1, Admission.Decider.immediate((info, prefix) -> Admission.Decision.CLOSE))
                .stall(Duration.ofSeconds(1), Duration.ofDays(1)).build();
        var lc = ListenerConfig.builder().limits(ListenerLimits.builder().maxPendingPerSource(2).sourcePrefixV4(24).sourcePrefixV6(56).build())
                .admission(adm).build();
        try (var l = Zmux.listener(lc)) {
            // Two IPv4 sources of one /24 hold its two slots; a third, mapped or not, has none.
            assertNotNull(l.adapter().reserve(at("10.0.0.1", 1), null));
            assertNotNull(l.adapter().reserve(at("10.0.0.2", 2), null));
            assertNull(l.adapter().reserve(at("10.0.0.200", 3), null));
            assertNull(l.adapter().reserve(mapped(10, 0, 0, 7), null), "IPv4-mapped IPv6 counts as IPv4");
            assertNotNull(l.adapter().reserve(at("10.0.1.1", 4), null), "another /24 has its own share");
            // IPv6: /56 is the first seven bytes.
            assertNotNull(l.adapter().reserve(at("2001:db8:0:1::1", 5), null));
            assertNotNull(l.adapter().reserve(at("2001:db8:0:ff::2", 6), null));
            assertNull(l.adapter().reserve(at("2001:db8:0:42::3", 7), null));
            assertNotNull(l.adapter().reserve(at("2001:db8:0:100::1", 8), null), "another /56 has its own share");

            assertEquals(l.adapter().stallDuration(at("10.0.0.1", 1)), l.adapter().stallDuration(at("10.0.0.99", 2)));
            assertEquals(l.adapter().stallDuration(at("10.0.0.1", 1)), l.adapter().stallDuration(mapped(10, 0, 0, 3)));
            assertNotEquals(l.adapter().stallDuration(at("10.0.0.1", 1)), l.adapter().stallDuration(at("10.0.1.1", 1)));
            assertEquals(l.adapter().stallDuration(at("2001:db8:0:1::1", 1)), l.adapter().stallDuration(at("2001:db8:0:ff::9", 1)));
            assertNotEquals(l.adapter().stallDuration(at("2001:db8:0:1::1", 1)), l.adapter().stallDuration(at("2001:db8:0:100::1", 1)));
        }
    }

    @Test void theDefaultsCountAnIpv4AddressAloneAndAnIpv6OneByItsSlash64() throws Exception {
        var a = new CarrierAdmission(2, -1, ListenerLimits.DEFAULT_SOURCE_PREFIX_V4, ListenerLimits.DEFAULT_SOURCE_PREFIX_V6);
        assertNotEquals(a.sourceKey(at("10.0.0.1", 1)), a.sourceKey(at("10.0.0.2", 1)));
        assertEquals(a.sourceKey(at("10.0.0.1", 1)), a.sourceKey(at("10.0.0.1", 2)), "ports are ignored");
        assertEquals(a.sourceKey(at("2001:db8::1", 1)), a.sourceKey(at("2001:db8::ffff:2", 1)));
        assertNotEquals(a.sourceKey(at("2001:db8::1", 1)), a.sourceKey(at("2001:db8:0:1::1", 1)));
        assertNotEquals(a.sourceKey(at("0.0.0.1", 1)), a.sourceKey(at("::1", 1)), "the families never meet");
    }

    @Test void stalledCarriersAreCountedPerPrefix() throws Exception {
        var a = new CarrierAdmission(3, -1, 24, 56);
        for (String s : new String[] {"10.0.0.1", "10.0.0.2", "10.0.0.3"}) assertEquals(CarrierAdmission.TAKEN, a.take(a.sourceKey(at(s, 1))));
        assertTrue(a.stall(a.sourceKey(at("10.0.0.1", 1))));
        assertTrue(a.stall(a.sourceKey(at("10.0.0.2", 1))));
        assertFalse(a.stall(a.sourceKey(at("10.0.0.3", 1))), "the /24 holds maxPerSource - 1 stalled carriers");
        assertEquals(CarrierAdmission.TAKEN, a.take(a.sourceKey(at("10.0.1.1", 1))));
        assertTrue(a.stall(a.sourceKey(at("10.0.1.1", 1))), "another /24 has its own count");
        assertEquals(CarrierAdmission.TAKEN, a.take(a.sourceKey(at("2001:db8:0:1::1", 1))));
        assertEquals(CarrierAdmission.TAKEN, a.take(a.sourceKey(at("2001:db8:0:2::1", 1))));
        assertTrue(a.stall(a.sourceKey(at("2001:db8:0:1::1", 1))));
        assertTrue(a.stall(a.sourceKey(at("2001:db8:0:2::1", 1))));
        assertEquals(CarrierAdmission.TAKEN, a.take(a.sourceKey(at("2001:db8:0:3::1", 1))));
        assertFalse(a.stall(a.sourceKey(at("2001:db8:0:3::1", 1))), "the /56 holds maxPerSource - 1 stalled carriers");
    }

    /**
     * Source prefixes changed by setLimits: new arrivals count under the new prefix at once,
     * held carriers release under the key they were counted with, 0 aggregates a whole family,
     * an IPv4-mapped source counts as IPv4, unset reads back as the default, and an invalid
     * prefix changes nothing.
     */
    @Test void setLimitsChangesThePrefixesOfNewArrivalsOnly() throws Exception {
        var initial = ListenerLimits.builder().maxPendingPerSource(2).build();
        try (var l = Zmux.listener(ListenerConfig.builder().limits(initial).build())) {
            var ad = l.adapter();
            assertEquals(32, l.limits().sourcePrefixV4().orElseThrow(), "unset reads back as the default");
            assertEquals(64, l.limits().sourcePrefixV6().orElseThrow());

            // At /32 a plain and a mapped carrier of one address fill its share; another address has its own.
            var a1 = ad.reserve(at("192.0.2.1", 1), null);
            var a2 = ad.reserve(mapped(192, 0, 2, 1), null);
            assertNotNull(a1);
            assertNotNull(a2);
            assertNull(ad.reserve(at("192.0.2.1", 3), null), "the /32 share is full");
            var b1 = ad.reserve(at("192.0.2.9", 1), null);
            assertNotNull(b1);

            // Aggregate every IPv4 source: new arrivals share 0.0.0.0/0, the held ones keep their /32 keys.
            l.setLimits(l.limits().toBuilder().sourcePrefixV4(0).build());
            assertEquals(0, l.limits().sourcePrefixV4().orElseThrow());
            var c1 = ad.reserve(at("198.51.100.7", 1), null);
            var c2 = ad.reserve(at("192.0.2.1", 4), null);
            assertNotNull(c1, "the /0 source starts empty");
            assertNotNull(c2, "192.0.2.1 now counts under /0, not its full /32");
            assertNull(ad.reserve(mapped(203, 0, 113, 5), null), "a mapped source counts under the full /0");
            var v6 = ad.reserve(at("2001:db8::1", 1), null);
            assertNotNull(v6, "IPv6 stays at /64");
            v6.release();

            // The old carriers release their /32 keys, not the /0 one.
            a1.release();
            a2.release();
            b1.release();
            assertNull(ad.reserve(at("203.0.113.5", 1), null), "/0 still holds c1 and c2");

            // Back to the default (unset): the /32 keys were freed, the /0 carriers release their own key.
            l.setLimits(initial);
            assertEquals(32, l.limits().sourcePrefixV4().orElseThrow());
            var d1 = ad.reserve(at("192.0.2.1", 5), null);
            var d2 = ad.reserve(at("192.0.2.1", 6), null);
            assertNotNull(d1);
            assertNotNull(d2);
            c1.release();
            c2.release();
            assertNull(ad.reserve(at("192.0.2.1", 7), null), "d1 and d2 hold the /32 share");
            d1.release();
            d2.release();
            l.setLimits(l.limits().toBuilder().sourcePrefixV4(0).build());
            var e1 = ad.reserve(at("198.51.100.7", 2), null);
            var e2 = ad.reserve(at("192.0.2.1", 8), null);
            assertNotNull(e1, "c1 and c2 released their /0 key");
            assertNotNull(e2);
            e1.release();
            e2.release();

            // An invalid prefix is refused before setLimits sees it: nothing changes.
            var before = l.limits();
            var b = before.toBuilder();
            assertThrows(IllegalArgumentException.class, () -> b.sourcePrefixV6(129));
            assertThrows(IllegalArgumentException.class, () -> b.sourcePrefixV4(33));
            l.setLimits(b.build());
            assertEquals(before, l.limits());
        }
    }

    @Test void aZeroPrefixMakesAFamilyOneSource() throws Exception {
        var a = new CarrierAdmission(2, -1, 0, 0);
        assertEquals(a.sourceKey(at("10.0.0.1", 1)), a.sourceKey(at("203.0.113.9", 2)));
        assertEquals(a.sourceKey(at("10.0.0.1", 1)), a.sourceKey(mapped(198, 51, 100, 7)));
        assertEquals(a.sourceKey(at("2001:db8::1", 1)), a.sourceKey(at("fe80::1", 1)));
        assertNotEquals(a.sourceKey(at("10.0.0.1", 1)), a.sourceKey(at("::1", 1)), "the families never meet");
    }
}
