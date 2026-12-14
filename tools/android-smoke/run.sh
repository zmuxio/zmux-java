#!/usr/bin/env sh
# Runs AndroidSmoke on a running emulator or device through app_process: builds the zmux jar, dexes it with
# BouncyCastle and the smoke main (D8 --min-api 26), pushes the dex and a TLS key store, and runs it. Needs an
# Android SDK (ANDROID_HOME or ~/Library/Android/sdk) and keytool; ANDROID_SERIAL picks the device.
# usage: tools/android-smoke/run.sh [--no-build]
set -eu
repo_root=$(CDPATH='' cd -- "$(dirname -- "$0")/../.." && pwd)
cd "$repo_root"
sdk=${ANDROID_HOME:-$HOME/Library/Android/sdk}
build_tools=$(find "$sdk/build-tools" -mindepth 1 -maxdepth 1 -type d | sort -V | tail -n 1)
platform=$(find "$sdk/platforms" -mindepth 1 -maxdepth 1 -type d -name 'android-*' | sort -V | tail -n 1)
adb="$sdk/platform-tools/adb"
if [ "${1:-}" != "--no-build" ]; then
    ./mvnw -B -q -pl zmux -am -DskipTests package
fi
bc_version=$(sed -n 's:.*<bouncycastle.version>\(.*\)</bouncycastle.version>.*:\1:p' zmux/pom.xml)
bc="$HOME/.m2/repository/org/bouncycastle/bcprov-jdk18on/$bc_version/bcprov-jdk18on-$bc_version.jar"
zmux=$(find zmux/target -maxdepth 1 -name 'zmux-*.jar' ! -name '*-sources.jar' ! -name '*-javadoc.jar' | sort -V | tail -n 1)
out=target/android-smoke
rm -rf "$out"
mkdir -p "$out/classes" "$out/dex"
javac --release 21 -nowarn -d "$out/classes" -cp "$platform/android.jar:$zmux:$bc" tools/android-smoke/AndroidSmoke.java
(cd "$out/classes" && jar cf ../smoke.jar ./*.class)
"$build_tools/d8" --release --min-api 26 --lib "$platform/android.jar" --output "$out/dex" "$zmux" "$bc" "$out/smoke.jar"
(cd "$out/dex" && jar cf ../smoke-dex.jar classes*.dex)
# Legacy PKCS#12 algorithms: API 26 reads no PBES2/HmacSHA256 key store.
keytool -J-Dkeystore.pkcs12.legacy -genkeypair -alias smoke -keyalg EC -groupname secp256r1 -validity 30 -dname CN=localhost \
    -ext SAN=dns:localhost,ip:127.0.0.1 -storetype PKCS12 -keystore "$out/smoke.p12" \
    -storepass zmuxsmoke -keypass zmuxsmoke >/dev/null 2>&1
dir=/data/local/tmp/zmux-smoke
"$adb" shell "rm -rf $dir && mkdir -p $dir"
"$adb" push "$out/smoke-dex.jar" "$out/smoke.p12" "$dir/" >/dev/null
"$adb" logcat -c 2>/dev/null || true # API 26 cannot always clear it
status=0
"$adb" shell "cd $dir && CLASSPATH=$dir/smoke-dex.jar app_process / AndroidSmoke $dir/smoke.p12; echo EXIT=\$?" \
    | tee "$out/output.txt" || status=$?
"$adb" logcat -d -s zmux:V zmux-smoke:V io.zmux:V > "$out/logcat.txt" || true
echo "logcat (zmux, zmux-smoke, io.zmux):"
cat "$out/logcat.txt"
grep -q '^SMOKE PASS' "$out/output.txt" || status=1
exit $status
