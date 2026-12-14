# Consumer rules for R8 and ProGuard, applied by the Android Gradle plugin from this jar.
# io.zmux.internal.platform.jvm holds the JVM-only paths (virtual threads, System.Logger, the JDK's ML-KEM and
# ML-DSA); zmux loads those classes only on a JVM, so their JDK references are absent on Android by design.
-dontwarn java.lang.System$Logger
-dontwarn java.lang.System$Logger$Level
-dontwarn java.lang.Thread$Builder
-dontwarn java.lang.Thread$Builder$OfVirtual
-dontwarn javax.crypto.KEM
-dontwarn javax.crypto.KEM$*
# BouncyCastle is optional: an app on Android adds org.bouncycastle:bcprov-jdk18on for ML-KEM, ML-DSA, X25519 and
# ChaCha20-Poly1305.
-dontwarn org.bouncycastle.**
