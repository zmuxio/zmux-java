package examples;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.netty.handler.codec.quic.QuicSslContextBuilder;
import io.zmux.ListenerConfig;
import io.zmux.Zmux;
import io.zmux.ZmuxConfig;
import io.zmux.quic.ConnectOptions;
import io.zmux.quic.QuicClient;
import io.zmux.quic.QuicOptions;
import io.zmux.quic.QuicServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.TrustManagerFactory;

/** Echoes a stream over a local QUIC connection with a verified identity. */
public final class Quic {
    private Quic() {}

    @SuppressWarnings("SystemOut") // The command prints its result on standard output.
    static void main(String[] args) throws ExecutionException, InterruptedException, TimeoutException {
        var demo = new FutureTask<>(Quic::exchange);
        Thread.ofVirtual().start(demo);
        try {
            System.out.println(demo.get(10, TimeUnit.SECONDS));
        } finally {
            demo.cancel(true);
        }
    }

    private static String exchange() throws IOException, GeneralSecurityException, InterruptedException {
        var password = UUID.randomUUID().toString().toCharArray();
        var identity = identity(password);
        var keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keys.init(identity, password);
        var trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trust.init(identity);
        var protocols = ZmuxConfig.nextProtos("").toArray(String[]::new);
        var serverTls = QuicSslContextBuilder.forServer(keys, new String(password)).applicationProtocols(protocols);
        var clientTls = QuicSslContextBuilder.forClient().trustManager(trust)
                .endpointIdentificationAlgorithm("HTTPS").applicationProtocols(protocols);
        var config = ZmuxConfig.defaults();
        var options = QuicOptions.defaults();
        try (var listener = Zmux.listener(ListenerConfig.of(config));
             var endpoint = new QuicServer(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), serverTls, options, listener);
             var dialer = new QuicClient(clientTls, options);
             var client = dialer.connect(endpoint.address(), "localhost", ConnectOptions.standalone(config));
             var server = listener.accept();
             var request = client.openBi()) {
            request.write("hello".getBytes(UTF_8));
            request.finish();
            try (var reply = server.acceptBi()) {
                reply.write(reply.readToEnd(64));
                reply.finish();
            }
            String message = new String(request.readToEnd(64), UTF_8);
            if (!message.equals("hello")) throw new IOException("Unexpected reply");
            return message;
        }
    }

    // Generate a short-lived localhost certificate and use it as the only trusted identity.
    private static KeyStore identity(char[] password) throws IOException, GeneralSecurityException, InterruptedException {
        var directory = Files.createTempDirectory("zmux-localhost-");
        var store = directory.resolve("localhost.p12");
        try {
            var keytool = Path.of(System.getProperty("java.home"), "bin", "keytool");
            var command = new ProcessBuilder(keytool.toString(), "-genkeypair", "-alias", "localhost",
                    "-keyalg", "EC", "-groupname", "secp256r1", "-dname", "CN=localhost",
                    "-ext", "SAN=dns:localhost", "-validity", "1", "-storetype", "PKCS12",
                    "-keystore", "localhost.p12", "-storepass:env", "ZMUX_EXAMPLE_PASSWORD")
                    .directory(directory.toFile()).redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD);
            command.environment().put("ZMUX_EXAMPLE_PASSWORD", new String(password));
            var process = command.start();
            try {
                if (!process.waitFor(8, TimeUnit.SECONDS) || process.exitValue() != 0) {
                    throw new IOException("Could not generate the localhost certificate");
                }
            } finally {
                if (process.isAlive()) process.destroyForcibly();
            }
            var identity = KeyStore.getInstance("PKCS12");
            try (var input = Files.newInputStream(store)) {
                identity.load(input, password);
            }
            return identity;
        } finally {
            Files.deleteIfExists(store);
            Files.delete(directory);
        }
    }
}
