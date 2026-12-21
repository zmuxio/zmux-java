# zmux-quic

For raw QUIC, configure TLS on both peers with `ZmuxConfig.nextProtos("")`
(convert the list to a `String[]` for Netty). This uses `qmux-02` and accepts
its draft-01 alias `qmux-01`. Use `h3` for zmux over HTTP/3 or WebTransport.

Netty 4.2 QUIC streams as reliable carriers for zmux. A bidirectional QUIC
stream carries the bootstrap or a joined pipe; extra unidirectional QUIC
streams carry zmux lanes. Logical streams still use the zmux protocol and API.

Requires Java 25 or newer. Add `io.github.zmuxio:zmux-quic` and a runtime
`io.netty:netty-codec-native-quic:4.2.22.Final` dependency with the native
classifier for the deployment platform (for example `osx-aarch_64` or
`linux-x86_64`). Native support must be available; failures are reported rather
than silently selecting a different transport. On the module path, enable
native access with `--enable-native-access=io.netty.common`; on the class path
use `--enable-native-access=ALL-UNNAMED`.

## Example

[QUIC echo](../examples/src/main/java/examples/Quic.java) verifies a local server identity and echoes one request over QUIC.
Run from the repository root.

```sh
./mvnw -q -pl examples -am compile exec:exec@run-example -Dexec.mainClass=examples.Quic
```

## Client

```java
import io.netty.handler.codec.quic.QuicSslContextBuilder;
import io.zmux.*;
import io.zmux.quic.*;
import java.net.InetSocketAddress;

var tls = QuicSslContextBuilder.forClient().applicationProtocols(ZmuxConfig.nextProtos("").toArray(String[]::new));
try (var endpoint = new QuicClient(tls, QuicOptions.defaults());
     var session = endpoint.connect(new InetSocketAddress("example.com", 9000),
             "example.com", ConnectOptions.standalone(ZmuxConfig.defaults()))) {
    try (var stream = session.openBi()) {
        stream.write(request);
        stream.finish();
        // Read the response with stream.read(...).
    }
}
```

The client uses the supplied trust configuration and enforces HTTPS server
name verification. The negotiated ALPN must match the session configuration.
`connect` establishes a session over a new connection; `dial(address,
serverName, session)` only dials a connection and returns its first stream as a
carrier (a `PipeIo` for `addPipe`). Both wait; `connectAsync` and `dialAsync`
return a cancellable `ZmuxFuture` instead. Closing the endpoint fails pending
operations and closes its native connections. Close sessions before their
endpoint: an endpoint hosts the sessions of its connections on its native event
loop, so closing it ends them. Blocking zmux calls are refused on that loop, as
on zmux's own loops; call them from application (for example virtual) threads. `connections()` gives a snapshot of native connections for
transport-specific statistics and control.

## Closing a connection

A session's end on QUIC is the zmux close on its streams; the QUIC connection
closes after it, never sooner. Once none of a connection's streams carries a
pipe any more, each pipe having ended after its zmux close was delivered (the
peer ended its side) or its linger expired, the side that ended the last
session (with `close(code, reason)`, `abort` or a local error) closes the
connection with an application close carrying that session's code; an end
without an application code (a transport error, an idle timeout) and a
connection that never carried a session (refused, stalled, fallback) close
with 0. The other side waits for that close; a client connection of its own
closes itself 2 s later if it does not come. A `QuicPool` connection stays open
while other sessions use it and closes as the pool decides, with the code of
its last session. This is a limit of Netty's QUIC interface, whose close takes a
32-bit code: a session code above
2^31 - 1 closes the connection with 0. A session hosted on another loop through
a stream's `PipeIo` halves does not pass its code on; its connection closes
with 0.

## UDP endpoint address families

A client owns an IPv4 UDP endpoint and creates an IPv6 endpoint lazily when
first needed. Both use the same native event loop; concurrent IPv6 dials share
one binding, and client close also reclaims an endpoint whose bind finishes
late. IPv4-mapped addresses use the IPv4 route. One client can dial both address families.

## Bidirectional path creation

Bind an application-owned zmux listener when the peer may initiate joined pipes.
The listener owns the session configuration and advertises its locator before
bootstrap parameters are sent:

```java
try (var listener = Zmux.listener(ListenerConfig.of(config));
     var client = new QuicClient(tls, QuicOptions.defaults(), listener);
     var session = client.connect(peerAddress, serverName, ConnectOptions.registered())) {
    // Incoming joined pipes and lanes on every connection use this listener.
}
```

Use `ConnectOptions.registered()` for a listener-backed client and
`ConnectOptions.standalone(config)` for standalone sessions.
The client does
not close the application listener. Keep that listener alive while accepting new
incoming carriers. Existing attached pipes remain usable when the listener stops.

A server can open a new bidirectional carrier on a connection it already owns:

```java
var connection = server.connections().getFirst(); // Choose the authenticated peer.
var carrier = server.openPipe(connection, OpenRequest.bidi());
var pipe = session.addPipe(carrier, PipeOptions.defaults());
```

The peer's client must use a bound listener to classify the incoming Hello.
`openPipe` rejects connections owned by another endpoint. The completion of `openPipeAsync`
is delivered outside the native event loop, in order, in the endpoint's completion context. Cancelling its future reclaims only
the new stream, including a stream created after cancellation; it does not close
the shared QUIC connection. Once a carrier is returned, transfer it to `session.addPipe`
or close its halves if it will not be used. This is an explicit carrier opener,
not a connection pool or an independent-path guarantee. Pipes and lanes on one
connection share its transport failure and receive-window estimate. When joining
several pipes of the same joiner on one connection, supply their shared non-zero
`PipeOptions.Builder.fateGroup`. For automatic placement and fate-group assignment,
use `QuicPool` below.

A listener-backed client's `dial(address, serverName, session)` also keeps
that same incoming routing on the new connection. This enables the ordinary
`Zmux.resolveDuplicate` rejoin callback to join a fresh carrier to an initiated
session. Use the attempt's cancellation when waiting for carrier creation; if
an interrupted wait races a completed future, reclaim the completed carrier too.

## Server

```java
// keys is a configured javax.net.ssl.KeyManagerFactory.
var tls = QuicSslContextBuilder.forServer(keys, keyPassword)
        .applicationProtocols(ZmuxConfig.nextProtos("").toArray(String[]::new));
try (var listener = Zmux.listener(ListenerConfig.of(config));
     var endpoint = new QuicServer(new InetSocketAddress("0.0.0.0", 9000),
             tls, QuicOptions.defaults(), listener);
     var session = listener.accept()) {
    // Accept and serve logical zmux streams.
}
```

The ordinary listener remains application-owned and can also accept other
carrier kinds. Its existing admission checks, locator map, Lane Key map,
source quotas and shared budget govern QUIC streams too. Its `Admission`
decides on a connection by the client's stream 0, whichever stream arrives
first; the connection's other streams wait and then reach the listener
without a new admission. A client presents a `CarrierCredential` on stream 0 of
every connection it opens, in 1-RTT data: `connect` takes `ConnectOptions.withCredential` or the registered listener's
outbound credential. `dial` uses its dial options and `QuicPool` inherits the opening request. A token
bound to the connection's TLS exporter (`PrefixAuth.CarrierOptions` with `bound` enabled) works here:
see [Joins and the exporter](#joins-and-the-exporter). A source is the
remote IP address, not the QUIC connection ID. Native stream credit bounds
the number of streams awaiting classification. Listener closure leaves
already accepted sessions application-owned; endpoint closure closes every
connection that endpoint owns.

A host that runs its own QUIC endpoint hands each established connection to
`QuicServer.serve(connection, options, listener)`, on the
connection's loop once its handshake completes: the connection takes a slot of
its source, its first bidirectional stream the listener's admission, then the
inbound transform, as on a `QuicServer` endpoint. Its codec hands streams on
with `QuicServer.streamHandler()`. The returned `QuicConnectionService` offers
`stopAdmission()` to withdraw new bidirectional pipes while attached pipes
still accept authenticated lanes. `stop()` also stops accepting lanes.
`whenDrained()` completes after the adapter drains, hands back the connection,
or the connection ends. A stopped external service leaves the connection to
its owner. A managed endpoint provides the same admission boundary through
`QuicServer.stopAdmission()`, and closes its owned connections after they drain.
Netty offers no query for
whether a connection used 0-RTT, so a host whose listener has an admission
refuses early data in its TLS configuration.

The server name (SNI) a client asks for reaches the admission and the session
configuration (`Admission.CarrierInfo.serverName()`) when the server's TLS
context has an SNI mapping: Netty tells it to no other. With one certificate,
`QuicOptions.builder().serverNames(true)` makes `QuicServer` and
`Http3Server.bind` set such a mapping; the TLS builder then belongs to that
server. With several, build it with `QuicSslContextBuilder.sni(mapping)`; every
context it selects needs the ALPN protocols, `earlyData(false)` and
`keylog(QuicExporter.KEYLOG)` itself. Without a mapping the name is empty.

For native datagrams and the server name on an externally served connection, call
`QuicServer.observeDatagramCapacity(connection)` from the codec's connection
initializer to capture Netty's handshake and activation events. A detached host can receive
later streams via the supplier overload of `QuicServer.streamHandler()`.

Both `FALLBACK` and `TAKEOVER` hand the connection and its first stream
to the listener's `ListenerConfig.fallback` as a `Takeover`: its pipe
replays the bytes read, and `QuicTakeover.connection(takeover)` returns an
`Optional<QuicChannel>` for access to the underlying connection. Its other streams are closed, and the connection closes once the
fallback is done with the stream.

## Multiple connections and lanes

Enable multipath and configure the same PSK on both peers. Then use
`endpoint.dial(address, serverName, session)` and
`session.addPipe(pipeIo, PipeOptions.defaults())` to join another QUIC
connection. A failed connection can be replaced while the zmux session and
its logical streams survive. Connection identity is checked before admitting
lanes; lane IDs are independent in each direction. Lane refusal resets only
the outbound lane it names.

`QuicOptions` configures native receive stream windows, incoming bidirectional
stream credit, incoming lane credit and the native idle timeout. Connection
initial credit is the sum of the configured stream windows. The associated
initial receive-window estimate is reserved once per connection against the
listener budget (or a standalone session budget), shared across attached
pipes and lanes and released when the last attachment leaves. This is an
estimate for attached carriers, **not a bound on total native memory**:
Netty's native flow-control tuning, UDP buffers, TLS state, pending streams
and native send queues also consume memory. Limit native connections and
size deployment budgets accordingly. The zmux protocol still enforces its
own logical stream/session flow control.

## Connection pools

`QuicPool` opens carriers over a route's reusable QUIC connections. It uses a
listener-backed client so one connection can route joins and lanes for several
sessions through the existing listener:

```java
try (var listener = Zmux.listener(ListenerConfig.of(config));
     var client = new QuicClient(tls, QuicOptions.defaults(), listener);
     var session = client.connect(peerAddress, serverName, ConnectOptions.registered());
     var pool = QuicPool.builder(client, peerAddress, serverName)
             .limits(QuicPool.Limits.defaults()
                     .withMaxPipesPerConnection(8)
                     .withMaxPipesPerConnectionLifetime(2000)
                     .withMaxConnectionAge(Duration.ofMinutes(30)))
             .build()) {
    var carrier = pool.openPipe(OpenRequest.bidi());
    session.addPipe(carrier, PipeOptions.defaults());
}
```

The limits are concurrent pipes per connection (`maxPipesPerConnection`, default 8),
pipes over a connection's lifetime (`maxPipesPerConnectionLifetime`, by default
unlimited), and connection age (`maxConnectionAge`, by default unlimited).
`openPipeAsync(OpenRequest.bidi())` is the non-blocking form of `openPipe(OpenRequest.bidi())`. There is no additional connection-count cap. The pool picks the
connection with the most remaining room, considering outstanding creation
reservations too. When none fits, concurrent callers share one pending dial;
additional connections are opened as that connection fills. Native stream
creation and application completion run outside the pool lock.

Each pooled connection supplies one non-zero varint62 fate group through its
`PipeIo` capabilities. `addPipe` uses that group when options leave it
unset; an explicit application group wins, allowing a broader shared path group.
Bootstrap pipe 0 keeps its protocol-defined
group 0. `connections()` returns `PooledConnection` snapshots with the native
connection, fate group, active reservation count, total, retiring flag and age.
`total` conservatively includes failed native opening attempts; it counts a
created stream even if its application notification was cancelled.

A stream's native close future releases its active slot, including cancelled or
failed creation. Returning both carrier halves completes their shutdown before
closing the local channel; one half alone does not close the other. Reaching an
age or lifetime limit stops new allocation on that connection. Existing streams
continue and the connection closes after the last one ends. An idle connection
past its age limit also closes without another pool call.

`QuicPool.builder(client, address, serverName)` takes the `limits`, a
`credential`, a `policy`, a `decisionRejected` callback and a `logger`. The
policy takes a `PoolView` and returns a `PoolDecision`. Each member is a
connection with a fate group, its age,
the time since its last pipe ended as idle, its active pipes, zero byte
counts, and `usable` while it is not retired and has room; `PoolView.dialing`
counts a dial in progress. The policy is asked when a pipe is taken or
released, after each dial ends, no later than a decision's recheck, and every
100 ms. A `count` is the connections to spread pipes over: while fewer are
open and `dialAfter` has passed since the last dial started, the next pipe
goes to a new connection, or the pool opens one itself. A `count` below the
pool's size (connections not retired and the policy's dial in progress)
cancels that dial first, then retires connections: those
`retireConnections` names, then the longest idle (a connection carrying
pipes is idle 0), ties broken by the fewest pipes, the least age and the
highest fate group. `dialAfter` spaces only the policy's dials; a pipe with
no room anywhere still dials at once. A retired connection takes no new pipe
at once, no longer counts and is reported unusable; its sessions keep their
streams, it closes after the last one ends, and the pool dials a new
connection when a pipe needs room. A policy that throws or returns null is
rejected: the pool keeps its own behaviour for that look and hands the error
to `decisionRejected`, or, without one, logs it through the builder's
`logger`; without a logger nothing is logged.

Pool `close()` stops new requests, fails uncommitted requests and retires its
connections. A concurrently completed carrier may have committed before close;
it remains the caller's responsibility. Already handed-out carriers and their
sessions continue until their streams end. The pool does not close its client
endpoint or application listener. To force all underlying connections to stop,
close their owning client. Use explicit cancellation of an unfinished open and
return the carrier's halves when it will not be joined.

A session controller's `CarrierOpener` passes its request to `pool.openPipeAsync(request)`.
The pool reuses connections only for the same credential object. `OpenRequest.bidi()`
selects the standalone pool credential.
Propagate the setup cancellation signal to the open request. Return opened
carriers to the attempt executor, including those opened before a later
failure in the layout.

Pipes on the same connection share its network path and native flow control.

## Handshake and routing

The adapter deliberately operates after the QUIC handshake. Constructors
accept TLS builders and force `earlyData(false)` on both peers; transport
0-RTT is unavailable. The adapter does not invent an early-data outcome from
a successful handshake. Protocol-level early opening over an established
carrier remains governed by the zmux configuration.

Do not use the explicitly insecure mode on untrusted paths.

Standalone clients accept reverse unidirectional lanes. Listener-backed clients
also route server-initiated joined pipes; servers can open them on their accepted
connections. The connections of an externally owned endpoint are served with
`QuicServer.serve` (see [Server](#server)).

## Joins and the exporter

A join on a QUIC stream is Sealed by default. A QUIC stream declares the Bound contract: `RecordMode.BOUND`
asks for it, with the connection's TLS exporter as the Binding; lanes exist only outside Sealed.
`QuicClient` and `QuicServer` read the exporter from the TLS key log (`QuicExporter.KEYLOG`), which they install
on the TLS builder: it replaces a key log of the host's. A host that builds its own codec for
`QuicServer.serve` passes `QuicExporter.KEYLOG` itself. 0-RTT stays off, so a Hello never travels as early data.
The key log hands over every secret of the connection, its traffic secrets included: `QuicExporter.KEYLOG` keeps only the
exporter secret, in memory for the life of the connection's engine, but the lines with the others pass through the heap as
strings until they are collected.

