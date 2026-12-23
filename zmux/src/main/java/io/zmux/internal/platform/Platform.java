package io.zmux.internal.platform;

/** What the runtime is, detected once. Detection only: nothing here is configuration. */
public final class Platform {
    /** Android's runtime (ART), which names its virtual machine Dalvik. */
    public static final boolean ANDROID = "Dalvik".equals(System.getProperty("java.vm.name"));
    /** Whether {@code Thread.ofVirtual} exists: on every JVM zmux supports (JDK 21 or newer), never on Android. */
    public static final boolean VIRTUAL_THREADS = !ANDROID;

    private Platform() {}
}
