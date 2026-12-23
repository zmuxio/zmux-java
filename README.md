# zmux for Java

[![CI](https://github.com/zmuxio/zmux-java/actions/workflows/ci.yml/badge.svg)](https://github.com/zmuxio/zmux-java/actions/workflows/ci.yml) [![Maven Central](https://img.shields.io/maven-central/v/io.github.zmuxio/zmux?label=maven%20central)](https://central.sonatype.com/artifact/io.github.zmuxio/zmux) [![Javadoc](https://javadoc.io/badge2/io.github.zmuxio/zmux/javadoc.svg)](https://javadoc.io/doc/io.github.zmuxio/zmux) [![Java](https://img.shields.io/badge/Java-25%2B-blue)](pom.xml) [![License](https://img.shields.io/github/license/zmuxio/zmux-java)](LICENSE)

[![zmux-quic](https://img.shields.io/maven-central/v/io.github.zmuxio/zmux-quic?label=zmux-quic)](https://central.sonatype.com/artifact/io.github.zmuxio/zmux-quic) [![zmux-http](https://img.shields.io/maven-central/v/io.github.zmuxio/zmux-http?label=zmux-http)](https://central.sonatype.com/artifact/io.github.zmuxio/zmux-http) [![zmux-http3](https://img.shields.io/maven-central/v/io.github.zmuxio/zmux-http3?label=zmux-http3)](https://central.sonatype.com/artifact/io.github.zmuxio/zmux-http3)

**Run many streams over one connection and keep them alive when the network changes.**

- **Share a connection.** Give a shell, a file transfer and a log feed independent streams with their own flow control.
- **Use what you have.** Carry the same streams over TCP, TLS, WebSocket, HTTP or QUIC.
- **Keep streams alive.** Two zmux peers can share traffic across authenticated connections and carry on if one fails.
- **Pick up after an outage.** With resume enabled on both zmux peers, reconnect and authenticate before the timeout to continue the same session.
- **Send live updates.** Use datagrams alongside streams when a fresh reading matters more than a missed one.
- **Talk to QMux peers.** A plain QMux draft-02 peer sees a single connection with standard QMux streams.

[Install](#install) · [Try the TCP echo](#tcp-echo-in-two-terminals) · [Find an example](#what-can-you-build)

```mermaid
flowchart LR
    A[Shell] <--> C[Client session]
    B[File transfer] <--> C
    C <-->|TLS| S[Server session]
    C <-->|WebSocket| S
    S <--> D[Shell handler]
    S <--> E[File handler]
```

Both streams can use either connection. Your code keeps the same stream
handles when traffic moves between them.

## Install

`zmux` and `zmux-shaping` need Java 21 or newer. The HTTP and QUIC adapters need Java 25.
On Java 25 the core has no runtime dependencies.
Replace `VERSION` with a version from [Maven Central](https://central.sonatype.com/artifact/io.github.zmuxio/zmux).

Maven

```xml
<dependency>
    <groupId>io.github.zmuxio</groupId>
    <artifactId>zmux</artifactId>
    <version>VERSION</version>
</dependency>
```

Gradle

```kotlin
implementation("io.github.zmuxio:zmux:VERSION")
```

The `zmux` and `zmux-shaping` artifacts also run on Android from API 26.
For authenticated joins or the secure carrier on Android or on Java 21 to 24, add
`org.bouncycastle:bcprov-jdk18on:1.87`. Binding them to a TLS connection uses the TLS
exporter, which needs Java 25 or Android API 31. TLS ALPN on Android needs API 29.
See [ZmuxRuntime](zmux/src/main/java/io/zmux/ZmuxRuntime.java)
for Android runtime settings. To protect a dialed socket from your VPN or bind it
to a network before it connects, use `DialOptions.withSocketSetup`.

The JVM adapters use the same group and version. See
[zmux-http](zmux-http/README.md) for HTTP/1.1, HTTP/2 and WebSocket,
[zmux-quic](zmux-quic/README.md) for QUIC, and
[zmux-http3](https://central.sonatype.com/artifact/io.github.zmuxio/zmux-http3)
for HTTP/3 and WebTransport.

## TCP echo in two terminals

You can pair this Java example with the TCP echo example in Go, Rust or Python.

To try both files from a checkout, run the Maven wrapper from the repository root.

```sh
./mvnw -pl zmux -am compile
```

The server handles one request on `localhost:7070` and exits after sending
the reply. Start the client within a minute. The demo limits each direction to 1 MiB.

### Server

Save as `Server.java` and run `java -cp zmux/target/classes Server.java`. Wait for `ready`.

```java
import io.zmux.ListenerConfig;
import io.zmux.Zmux;
import java.net.InetSocketAddress;
import java.time.Duration;

class Server {
    public static void main(String[] args) throws Exception {
        var timeout = Duration.ofMinutes(1);
        try (var listener = Zmux.listener(ListenerConfig.defaults())
                .serve(new InetSocketAddress("localhost", 7070))) {
            System.out.println("ready");
            try (var session = listener.accept(timeout);
                 var stream = session.acceptBi(timeout)) {
                stream.setReadTimeout(timeout);
                stream.setWriteTimeout(timeout);
                stream.write(stream.readToEnd(1 << 20));
                stream.finish();
                session.shutdown(0, "", timeout);
            }
        }
    }
}
```

`finish()` sends the end of the reply. `shutdown()` drains the session
before the server exits.

### Client

Save as `Client.java` and run `java -cp zmux/target/classes Client.java`.

```java
import static java.nio.charset.StandardCharsets.UTF_8;

import io.zmux.Preamble;
import io.zmux.Role;
import io.zmux.Zmux;
import java.net.InetSocketAddress;
import java.time.Duration;

class Client {
    public static void main(String[] args) throws Exception {
        var timeout = Duration.ofMinutes(1);
        var address = InetSocketAddress.createUnresolved("localhost", 7070);
        try (var session = Zmux.start(Zmux.dial(address), Role.CLIENT);
             var stream = session.openBi(Preamble.EMPTY, timeout)) {
            stream.setReadTimeout(timeout);
            stream.setWriteTimeout(timeout);
            stream.write("hello from zmux\n".getBytes(UTF_8));
            stream.finish();
            System.out.print(new String(stream.readToEnd(1 << 20), UTF_8));
        }
    }
}
```

You should see `hello from zmux`. The client's `finish()` ends its writes
while the reply is still readable.

To try this across machines, use [TLS](examples/src/main/java/examples/Tls.java)
with a verified server identity.

## What can you build?

Each program starts both peers, prints its result and exits. Run this command
from the repository root and substitute the class name from the table.

```sh
./mvnw -q -pl examples -am compile exec:exec@run-example -Dexec.mainClass=examples.Multipath
```

| I want to… | Start here | Class |
|---|---|---|
| Continue a transfer after one link fails and resume after losing both | [Multipath](examples/src/main/java/examples/Multipath.java) | `Multipath` |
| Verify a server's identity | [TLS](examples/src/main/java/examples/Tls.java) | `Tls` |
| Send the latest sensor reading | [Datagrams](examples/src/main/java/examples/Datagrams.java) | `Datagrams` |
| Forward a stream to another service | [Bidirectional relay](examples/src/main/java/examples/Relay.java) | `Relay` |
| Upgrade an HTTP connection | [WebSocket](examples/src/main/java/examples/WebSocket.java) | `WebSocket` |
| Use QUIC as the transport | [QUIC](examples/src/main/java/examples/Quic.java) | `Quic` |
| Let requests finish before closing | [Graceful shutdown](examples/src/main/java/examples/Shutdown.java) | `Shutdown` |

## Advanced multipath example

Give a long-running transfer another connection to use if the first
one drops. Each connection attached to the session is called a pipe.

For two peers with an authenticated end-to-end connection and a shared
random 32-byte `key`, configure both sides before starting the session.
Pass `config` to the server with `Zmux.listener(ListenerConfig.of(config))`.

```java
var config = ZmuxConfig.builder()
        .multipath(MultipathConfig.builder()
                .steadyAttachments(2)
                .pipeAuth(PipeAuth.builder().psk(key).endToEnd(true).build())
                .resumeTimeout(Duration.ofSeconds(30))
                .build())
        .build();
```

On the client, pass `config` to `Zmux.start`. To add a pipe, dial the same
listener again.

```java
var second = Zmux.dial(address, DialOptions.from(config));
session.addPipe(second);
```

Set `endToEnd(true)` only when you have verified the peer on the first
connection.

If both connections go away, the session can wait up to 30 seconds in
this example. Dial a replacement and call `addPipe` within that window
to resume. [See how the two peers attach a pipe](examples/src/main/java/examples/Multipath.java).

## When to use zmux

A virtual thread can handle each conversation independently while the
streams share a connection. Either peer can start new work. Add another
pipe when the work needs to survive a link failure.

## When a socket is enough

For one continuous byte stream over a stable link, a plain `Socket` keeps
things simple. Streams sharing a single TCP connection also share its
delays during packet loss.
