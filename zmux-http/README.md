# zmux-http

HTTP carriers for zmux on Netty 4.2: a zmux session runs over HTTP requests
where a plain TCP or TLS connection does not get through. The server side is an
`HttpEndpoint` in front of a `ZmuxListener`; the client side is an
`HttpCarrierClient` that dials carriers and hands them to `Zmux.start`. Logical
streams still use the zmux protocol and API.

Requires Java 25 or newer. Add `io.github.zmuxio:zmux-http`; it brings Netty's
HTTP/1.1, HTTP/2 and WebSocket codecs.

Carrier kinds, each enabled on its own on the endpoint:

- **streaming** (`streaming()`): one full-duplex request, HTTP/1.1 or HTTP/2;
  also the uplink and downlink of a **split** carrier (a POST and a GET paired
  by a header), for paths that buffer one direction.
- **exchange** (`exchange(ExchangeConfig)`): a sequence of bounded POST
  exchanges authenticated with a pre-shared key
  (`ExchangeConfig.builder(psk)`), for paths that buffer whole bodies.
- **WebSocket** (`webSocket(protocols...)`): an HTTP/1.1 upgrade, one binary
  message per record.

## Example

[WebSocket echo](../examples/src/main/java/examples/WebSocket.java) upgrades an HTTP/1.1 connection and echoes one request.
Run from the repository root.

```sh
./mvnw -q -pl examples -am compile exec:exec@run-example -Dexec.mainClass=examples.WebSocket
```

## Streaming HTTP echo

A cleartext server and a client in one process; the client opens a streaming
carrier, the server echoes one stream.

```java
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.zmux.*;
import io.zmux.http.*;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.TimeUnit;

var group = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
try (var listener = Zmux.listener(ListenerConfig.defaults());
     var endpoint = HttpEndpoint.builder(listener).streaming().build();
     var http = HttpCarrierClient.builder().group(group).build()) {
    var socket = new ServerBootstrap().group(group).channel(NioServerSocketChannel.class)
            .childHandler(endpoint.initializer(null, null))
            .bind(new InetSocketAddress("localhost", 0)).sync().channel();
    try {
        int port = ((InetSocketAddress) socket.localAddress()).getPort();
        var uri = URI.create("http://localhost:" + port + "/zmux");
        var options = HttpDialOptions.streaming(Map.of(), PipeOptions.Direction.BIDIRECTIONAL);
        try (var client = Zmux.start(http.dial(uri, options), Role.CLIENT);
             var server = listener.accept();
             var request = client.openBi()) {
            request.write("hello".getBytes(StandardCharsets.UTF_8));
            request.finish();
            try (var reply = server.acceptBi()) {
                reply.write(reply.readToEnd(64));
                reply.finish();
            }
            System.out.println(new String(request.readToEnd(64), StandardCharsets.UTF_8));
        }
    } finally {
        socket.close().sync();
    }
} finally {
    group.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
}
```

`endpoint.initializer(ssl, host)` builds the server pipeline: with an
`SslContext` (`HttpEndpoint.serverSsl(builder)` sets ALPN h2 and http/1.1) it
serves TLS, without one cleartext HTTP/1.1 and HTTP/2 by prior knowledge;
`host` supplies the handler for every request that is not a carrier (null: a
404). `endpoint.handler()` mounts the endpoint in an existing pipeline after
the HTTP codec instead. A host that terminates TLS there with an `SslHandler` of
its own calls `HttpEndpoint.watchServerName(sslHandler.engine())` before the
handshake, so that `Admission.CarrierInfo.serverName()` is the name this client
asked for, on a resumed TLS session too.

## Client

`HttpCarrierClient` dials one carrier per call and returns a `PipeIo`:
`dial(url, HttpDialOptions.streaming(headers, direction))`,
`dial(url, HttpDialOptions.split(headers))`, `dial(urlTemplate, config)` and
`dial(url, HttpDialOptions.webSocket(headers, protocols))`. A dial option
can supply a credential with `withCredential`. A session controller
can use these methods as carrier openers. `splitOpener(url, headers)` opens
paired POST/GET carriers for a Join layout. Each pair occupies one attachment.
Candidate factories take a registration ID first, so several routes may share
a transport kind. For example, use `client.streamingCandidate("east", url, headers)`.
`tls(SslContextBuilder)` sets the trust
configuration, `http1()` or `http2()` fixes the version, and `timeout(Duration)`
bounds a dial.

`close()` fails its exchange carriers with the client's close as the cause,
closes every connection the client opened (those of carriers in use and those
still connecting too), and shuts down its own event loop group; it returns
once that is done, except when called on one of the group's event loops. A client built on your
group with `group(EventLoopGroup)` leaves the group running: close the client
first, then shut the group down, as the example above does. When the group
shuts down first, calls on the client's carriers fail at once and the group's
shutdown closes their connections.

Streaming, split and WebSocket requests follow redirects on the same host name
(another path, or an upgrade from http to https), at most five hops; any other
redirect fails the carrier with `HttpRedirectException`, a status other than
2xx with `HttpStatusException`. WebTransport follows no redirect: its dial fails
with the same `HttpRedirectException`. A carrier that fails after it was set up (an
exchange carrier's peer forgot it, its deadline passed, its framing was
violated) reports `CarrierFailedException`. All of them are `ZmuxException`s.

## Server

A request is classified on its head. A carrier of an
enabled kind passes the listener's admission before anything is written; any
other request goes to the host's HTTP handler. `FALLBACK` sends the request to
the same handler, with every body byte read replayed. `TAKEOVER` sends the
carrier to `ListenerConfig.fallback` after the acceptance response head has
been written. The host can then read the request body and write the response
body. An exchange is admitted on its initial authenticated request.
A WebSocket takeover finishes the upgrade first. A head decision of `DEFER`
also completes the upgrade (101) and decides again on the first binary message
within the same peek timeout. At that stage both handback verdicts supply
the upgraded stream with its first message replayed. Every carrier takes the listener's source and
pending slots like its TCP carriers; a split bootstrap holds one slot per half
until the pair is complete, so `maxPendingPerSource` is at least 2. Behind a
proxy, `trusted(TrustedProxies)` takes the client address from the PROXY
protocol or a forwarding header of a trusted hop, and a host that resolves the
address itself sets `HttpEndpoint.SOURCE` on the connection's channel.

An application that runs another HTTP server hands each carrier to the listener
itself, through `listener.adapter().handleRequest(io, hint, onHead, fallback, takeoverHead)`
for a request carrier and `admitFirst(io, hint, upgrade, headFallback)` for an
upgrade (`io.zmux.adapter.ListenerAdapter`), with a `JoinHint` built from the
request head.
