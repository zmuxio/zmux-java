package io.zmux.internal.util;

/** Lowercase hexadecimal, as {@code java.util.HexFormat.of()} writes it (Android has that class from API 34 only). */
public final class Hex {
    private static final char[] DIGITS = "0123456789abcdef".toCharArray();

    private Hex() {}

    public static String format(byte[] b) {
        char[] out = new char[b.length * 2];
        for (int i = 0; i < b.length; i++) {
            out[2 * i] = DIGITS[(b[i] >> 4) & 0xf];
            out[2 * i + 1] = DIGITS[b[i] & 0xf];
        }
        return new String(out);
    }

    /** The bytes of an even-length string of hexadecimal digits, either case. */
    public static byte[] parse(CharSequence s) {
        if (s.length() % 2 != 0) throw new IllegalArgumentException("odd hexadecimal length " + s.length());
        byte[] out = new byte[s.length() / 2];
        for (int i = 0; i < out.length; i++) out[i] = (byte) (digit(s.charAt(2 * i)) << 4 | digit(s.charAt(2 * i + 1)));
        return out;
    }

    private static int digit(char c) {
        int d = Character.digit(c, 16);
        if (d < 0) throw new IllegalArgumentException("not a hexadecimal digit: " + c);
        return d;
    }
}
