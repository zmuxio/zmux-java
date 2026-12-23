package io.zmux;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;

/** Test addresses: a label stands for one client. */
public final class TestAddr {
    private TestAddr() {}

    /** An unresolved address named label: one source per label. */
    public static InetSocketAddress peer(String label) {
        return InetSocketAddress.createUnresolved(label, 0);
    }

    /** An IP literal as an address, other text as {@link #peer}. */
    public static InetSocketAddress literal(String text) {
        try {
            return new InetSocketAddress(ip(text), 0);
        } catch (IllegalArgumentException notLiteral) {
            return peer(text);
        }
    }

    /** The address of an IP literal, never a lookup. */
    public static InetAddress ip(String literal) {
        if (literal.indexOf(':') < 0 && !literal.matches("[0-9]+([.][0-9]+){3}")) throw new IllegalArgumentException(literal);
        try {
            return InetAddress.getByName(literal);
        } catch (UnknownHostException e) {
            throw new IllegalArgumentException(literal, e);
        }
    }
}
