#!/usr/bin/env sh
# Android check of the zmux jars, as an app's build would see them:
#   1. D8 --min-api 26 (a debug build): every zmux class, unshrunk;
#   2. R8 --min-api 26 with zmux's consumer rules (a release build): zmux and the BouncyCastle classes it reaches.
# What each dex references must exist on API 26 (tools/android-api-check.py). Needs an Android SDK: ANDROID_HOME, or
# ~/Library/Android/sdk; ANDROID_BUILD_TOOLS and ANDROID_PLATFORM (e.g. 37.0.0, android-36) pick versions, else the
# newest installed.
# usage: tools/android-check.sh [--no-build]
set -eu
repo_root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
cd "$repo_root"
min_api=26
sdk=${ANDROID_HOME:-$HOME/Library/Android/sdk}
if [ -n "${ANDROID_BUILD_TOOLS:-}" ]; then
    build_tools="$sdk/build-tools/$ANDROID_BUILD_TOOLS"
else
    build_tools=$(find "$sdk/build-tools" -mindepth 1 -maxdepth 1 -type d | sort -V | tail -n 1)
fi
if [ -n "${ANDROID_PLATFORM:-}" ]; then
    platform="$sdk/platforms/$ANDROID_PLATFORM"
else
    platform=$(find "$sdk/platforms" -mindepth 1 -maxdepth 1 -type d -name 'android-*' | sort -V | tail -n 1)
fi
if [ "${1:-}" != "--no-build" ]; then
    ./mvnw -B -q -pl zmux,zmux-shaping -am -DskipTests package
fi
bc_version=$(sed -n 's:.*<bouncycastle.version>\(.*\)</bouncycastle.version>.*:\1:p' zmux/pom.xml)
bc="$HOME/.m2/repository/org/bouncycastle/bcprov-jdk18on/$bc_version/bcprov-jdk18on-$bc_version.jar"
set --
for jar in zmux/target/zmux-*.jar zmux-shaping/target/zmux-shaping-*.jar; do
    case $jar in *-sources.jar | *-javadoc.jar) ;; *) set -- "$@" "$jar" ;; esac
done
rules=zmux/src/main/resources/META-INF/proguard/zmux.pro
out=target/android-check
rm -rf "$out"
mkdir -p "$out/d8" "$out/r8"
check() {
    python3 -I tools/android-api-check.py \
        --jvm-only io.zmux.internal.platform.jvm. \
        --allow io.zmux.internal.platform.Alpn=29 \
        "$platform/data/api-versions.xml" "$min_api" "$@"
}
"$build_tools/d8" --release --min-api "$min_api" --lib "$platform/android.jar" --classpath "$bc" --output "$out/d8" "$@"
check "$out"/d8/classes*.dex
# An app that keeps zmux's API: R8 must accept the consumer rules and find no missing class beyond them.
printf '%s\n' '-keep class io.zmux.** { public protected *; }' '-dontobfuscate' > "$out/app.pro"
java -cp "$build_tools/lib/d8.jar" com.android.tools.r8.R8 --release --min-api "$min_api" \
    --lib "$platform/android.jar" --pg-conf "$out/app.pro" --pg-conf "$rules" --output "$out/r8" "$@" "$bc"
check "$out"/r8/classes*.dex
echo "android-check: D8 and R8 --min-api $min_api and the API check passed"
