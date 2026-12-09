package org.mqtt4j.hato.client.internal;

import java.net.ServerSocket;
import java.time.Duration;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import org.mqtt4j.hato.*;
import org.mqtt4j.hato.EnhancedAuthentication.Exchange;
import org.mqtt4j.hato.EnhancedAuthentication.Input;
import org.mqtt4j.hato.internal.log.Log;
import org.mqtt4j.hato.internal.protocol.Packet;
import org.mqtt4j.hato.internal.protocol.Properties;
import org.mqtt4j.hato.internal.protocol.Property;
import org.mqtt4j.hato.internal.protocol.PropertyId;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.mqtt4j.hato.client.internal.SessionPersistenceIntegrationTest.failureOf;
import static org.mqtt4j.hato.internal.protocol.Properties.EMPTY;

/// The first authentication of a client with an enhanced authentication over TCP, and the
/// re-authentication of its established connection, against a peer whose packets each test
/// chooses: when the connection is established, how the client gives up a connection that the
/// broker accepted, what the logs keep of the exchange, and how a re-authentication ends.
@Timeout(30)
class EnhancedAuthenticationConnectionTest {

    // The Authentication Method of the tests, which stands for no real mechanism.
    private static final String METHOD = "ROUNDS";

    @Test
    void a_connection_is_established_once_the_exchange_has_accepted_it() throws Exception {
        // Arrange: an exchange whose last step a test holds.
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var proof = new CompletableFuture<String>();
        EnhancedAuthentication authentication = () -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.of(bytes("hello"));
            }

            @Override
            public Optional<byte[]> answer(Input input) {
                return input.data().map(data -> bytes("re: " + new String(data, UTF_8)));
            }

            @Override
            public void accepted(Input input) throws InterruptedException {
                proof.complete(input.data().map(data -> new String(data, UTF_8)).orElse(""));
                entered.countDown();
                assertThat(release.await(20, SECONDS)).isTrue();
            }
        };
        try (ServerSocket server = ScriptedBroker.listen();
                MqttClient sut = builder(server, authentication).build()) {
            CompletableFuture<ConnAck> connected = sut.connect();
            try (ScriptedBroker peer = ScriptedBroker.accept(server, MqttVersion.V5)) {
                assertThat(peer.receive()).isInstanceOfSatisfying(
                        Packet.Connect.class,
                        connect -> assertThat(connect.properties().entries())
                                .containsAll(authentication(bytes("hello")).entries())
                );
                peer.send(challenge(bytes("who")));
                assertThat(peer.receive()).isEqualTo(challenge(bytes("re: who")));

                // Act: the broker accepts the connection and publishes to it, before and after
                // the exchange has the CONNACK.
                peer.send(accepting(false, bytes("proof")));
                peer.publish("held", 1);
                assertThat(entered.await(5, SECONDS)).isTrue();
                peer.publish("held", 2);

                // Assert: the client has not established the connection, and answers nothing.
                assertThat(proof.get(5, SECONDS)).isEqualTo("proof");
                assertThat(connected).isNotDone();
                assertThat(peer.hasPending()).isFalse();

                // Act
                release.countDown();

                // Assert: it answers what it held and what it had yet to read, in order.
                assertThat(connected.get(5, SECONDS).sessionPresent()).isFalse();
                peer.expectAcknowledgements(1, 2);
                peer.roundTripBarrier(sut);
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    void a_client_subscribes_again_after_a_connection_that_its_exchange_did_not_accept()
            throws Exception {
        // Arrange: a client whose second exchange does not accept the broker, with a session
        // that outlives its connections and holds one subscription.
        var refusal = new IllegalStateException("The broker did not prove itself");
        var begun = new AtomicInteger();
        EnhancedAuthentication authentication = () -> {
            int exchange = begun.incrementAndGet();
            return new Exchange() {
                @Override
                public Optional<byte[]> first() {
                    return Optional.empty();
                }

                @Override
                public void accepted(Input input) {
                    if (exchange == 2) {
                        throw refusal;
                    }
                }
            };
        };
        var ended = new LinkedBlockingQueue<Disconnection>();
        try (ServerSocket server = ScriptedBroker.listen();
                MqttClient sut = builder(server, authentication)
                        .clientId("authentication-session")
                        .sessionExpiry(Duration.ofHours(1))
                        .connectionListener(ended::add)
                        .build()) {
            CompletableFuture<ConnAck> first = sut.connect();
            try (ScriptedBroker peer = ScriptedBroker.accept(server, MqttVersion.V5)) {
                assertThat(peer.receive()).isInstanceOf(Packet.Connect.class);
                peer.send(accepting(false, null));
                first.get(5, SECONDS);
                peer.subscribe(sut, "kept", AckMode.ON_RECEIVE, _ -> { });
            }
            assertThat(ended.poll(5, SECONDS)).isNotNull();

            // Act: the broker accepts the next attempt, without a session for the client.
            CompletableFuture<ConnAck> refused = sut.connect();
            try (ScriptedBroker peer = ScriptedBroker.accept(server, MqttVersion.V5)) {
                assertThat(peer.receive()).isInstanceOfSatisfying(
                        Packet.Connect.class,
                        connect -> assertThat(connect.cleanStart()).isFalse()
                );
                peer.send(accepting(false, null));

                // Assert: the client leaves with a DISCONNECT, for which a broker publishes no
                // Will, that ends the session that this CONNECT started.
                assertThat(peer.receive()).isEqualTo(new Packet.Disconnect(
                        ReasonCode.SUCCESS,
                        new Properties(List.of(
                                new Property.FourByteValue(PropertyId.SESSION_EXPIRY_INTERVAL, 0)
                        ))
                ));
                peer.expectClosed();
            }
            MqttConnectException failure = assertInstanceOf(
                    MqttConnectException.class,
                    failureOf(refused)
            );
            assertThat(failure).hasCause(refusal);

            // Act & Assert: a broker that kept that session all the same continues it on the
            // next attempt. The client creates the subscription again, which that session lacks.
            CompletableFuture<ConnAck> connected = sut.connect();
            try (ScriptedBroker peer = ScriptedBroker.accept(server, MqttVersion.V5)) {
                assertThat(peer.receive()).isInstanceOfSatisfying(
                        Packet.Connect.class,
                        connect -> assertThat(connect.cleanStart()).isFalse()
                );
                peer.send(accepting(true, null));
                assertThat(connected.get(5, SECONDS).sessionPresent()).isTrue();
                Packet.Subscribe request = assertInstanceOf(Packet.Subscribe.class, peer.receive());
                assertThat(request.subscriptions().getFirst().filter())
                        .isEqualTo(new TopicFilter("kept"));
                peer.send(new Packet.SubAck(
                        request.packetId(),
                        List.of(ReasonCode.GRANTED_QOS_1),
                        EMPTY
                ));
                peer.roundTripBarrier(sut);
            }
        }
    }

    @Test
    void authentication_data_reaches_no_log_at_any_level() throws Exception {
        // Arrange: every log of the client records at its finest level, and each packet of the
        // exchange carries data of its own.
        byte[] first = bytes("first-data-7d3a");
        byte[] challenge = bytes("challenge-data-1c9e");
        byte[] answer = bytes("answer-data-52b8");
        byte[] proof = bytes("proof-data-e04f");
        EnhancedAuthentication authentication = () -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.of(first);
            }

            @Override
            public Optional<byte[]> answer(Input input) {
                return Optional.of(answer);
            }
        };
        var records = new CopyOnWriteArrayList<LogRecord>();
        var handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                records.add(record);
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        Logger hato = Logger.getLogger("org.mqtt4j.hato");
        Level previousLevel = hato.getLevel();
        boolean previousParents = hato.getUseParentHandlers();
        hato.addHandler(handler);
        hato.setUseParentHandlers(false);
        hato.setLevel(Level.ALL);
        try {
            assertThat(Log.awaitLevels(Duration.ofSeconds(10))).isTrue();
            try (ServerSocket server = ScriptedBroker.listen();
                    MqttClient sut = builder(server, authentication).build()) {
                // Act: the data travels in the CONNECT, in an AUTH each way, and in the CONNACK
                // of an accepted connection, which then carries a publication each way.
                CompletableFuture<ConnAck> connected = sut.connect();
                try (ScriptedBroker peer = ScriptedBroker.accept(server, MqttVersion.V5)) {
                    assertThat(peer.receive()).isInstanceOf(Packet.Connect.class);
                    peer.send(challenge(challenge));
                    assertThat(peer.receive()).isEqualTo(challenge(answer));
                    peer.send(accepting(false, proof));
                    connected.get(5, SECONDS);
                    peer.publish("after", 1);
                    peer.expectAcknowledgements(1, 1);
                    peer.roundTripBarrier(sut);
                }
            }
            // The handler stays until it has what the client logged.
            assertThat(Log.awaitWritten(Duration.ofSeconds(10))).isTrue();
        } finally {
            // Whatever failed above, the tests that follow get the logger as it was.
            hato.removeHandler(handler);
            hato.setLevel(previousLevel);
            hato.setUseParentHandlers(previousParents);
        }

        // Assert: the logs saw the connection down to its bytes, and none of the data in any
        // form, as a handler that prints messages, parameters, and exceptions would write them.
        assertThat(records).extracting(LogRecord::getLevel).contains(Level.FINER);
        var formatter = new SimpleFormatter();
        HexFormat hex = HexFormat.of();
        for (byte[] data : List.of(first, challenge, answer, proof)) {
            assertThat(records).extracting(formatter::format).allSatisfy(text -> assertThat(text)
                    .doesNotContain(
                            new String(data, UTF_8),
                            hex.formatHex(data),
                            Arrays.toString(data)
                    ));
        }
    }

    @Test
    void a_reauthentication_completes_once_its_exchange_has_accepted_the_brokers_last_auth()
            throws Exception {
        // Arrange: the exchange of the re-authentication, whose last step a test holds.
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var proof = new CompletableFuture<String>();
        EnhancedAuthentication authentication = renewedBy(() -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.of(bytes("again"));
            }

            @Override
            public Optional<byte[]> answer(Input input) {
                return input.data().map(data -> bytes("re: " + new String(data, UTF_8)));
            }

            @Override
            public void accepted(Input input) throws InterruptedException {
                proof.complete(input.data().map(data -> new String(data, UTF_8)).orElse(""));
                entered.countDown();
                assertThat(release.await(20, SECONDS)).isTrue();
            }
        });
        try (ServerSocket server = ScriptedBroker.listen();
                MqttClient sut = builder(server, authentication).build()) {
            CompletableFuture<ConnAck> connected = sut.connect();
            try (ScriptedBroker peer = accept(server)) {
                connected.get(5, SECONDS);

                // Act & Assert: the client begins, and answers each AUTH that continues.
                CompletableFuture<Void> renewed = sut.reauthenticate();
                assertThat(peer.receive())
                        .isEqualTo(auth(ReasonCode.RE_AUTHENTICATE, bytes("again")));
                peer.send(challenge(bytes("who")));
                assertThat(peer.receive()).isEqualTo(challenge(bytes("re: who")));
                peer.send(challenge(null));
                assertThat(peer.receive()).isEqualTo(challenge(null));

                // Act & Assert: the connection carries publications both ways while the
                // exchange has yet to accept the AUTH that completes.
                peer.send(auth(ReasonCode.SUCCESS, bytes("proof")));
                assertThat(entered.await(5, SECONDS)).isTrue();
                assertThat(proof.get(5, SECONDS)).isEqualTo("proof");
                peer.publish("held", 1);
                peer.expectAcknowledgements(1, 1);
                peer.roundTripBarrier(sut);
                assertThat(renewed).isNotDone();
                release.countDown();
                renewed.get(5, SECONDS);
                assertThat(peer.hasPending()).isFalse();
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    void a_broker_that_refuses_a_reauthentication_ends_the_connection_and_the_client_reconnects()
            throws Exception {
        // Arrange: a client that reconnects, whose exchanges tell which one began them.
        var begun = new AtomicInteger();
        EnhancedAuthentication authentication = () -> {
            int exchange = begun.incrementAndGet();
            return () -> Optional.of(bytes("exchange " + exchange));
        };
        try (ServerSocket server = ScriptedBroker.listen();
                MqttClient sut = builder(server, authentication)
                        .reconnectPolicy(ReconnectPolicy.exponentialBackoff(
                                Duration.ofMillis(10),
                                Duration.ofMillis(10)
                        ))
                        .build()) {
            CompletableFuture<ConnAck> connected = sut.connect();
            CompletableFuture<Void> renewed;
            try (ScriptedBroker peer = accept(server)) {
                connected.get(5, SECONDS);
                renewed = sut.reauthenticate();
                assertThat(peer.receive())
                        .isEqualTo(auth(ReasonCode.RE_AUTHENTICATE, bytes("exchange 2")));

                // Act
                peer.send(new Packet.Disconnect(ReasonCode.NOT_AUTHORIZED, EMPTY));

                // Assert
                assertThat(failureOf(renewed))
                        .isInstanceOf(MqttConnectionLostException.class)
                        .cause()
                        .isInstanceOfSatisfying(
                                MqttBrokerDisconnectException.class,
                                refusal -> assertThat(refusal.reasonCode())
                                        .isEqualTo(ReasonCode.NOT_AUTHORIZED)
                        );
                peer.expectClosed();
            }

            // Assert: the next connection authenticates from its start, and the client takes
            // the re-authentication up on it no more.
            try (ScriptedBroker peer = ScriptedBroker.accept(server, MqttVersion.V5)) {
                assertThat(peer.receive()).isInstanceOfSatisfying(
                        Packet.Connect.class,
                        connect -> assertThat(connect.properties().entries())
                                .containsAll(authentication(bytes("exchange 3")).entries())
                );
                peer.send(accepting(false, null));
                sut.connect().get(5, SECONDS);
                peer.roundTripBarrier(sut);
                assertThat(peer.hasPending()).isFalse();
            }
        }
    }

    @Test
    void a_reauthentication_that_cannot_answer_tells_the_broker_and_the_client_reconnects()
            throws Exception {
        // Arrange: a client that reconnects, whose re-authentication cannot answer.
        var failure = new IllegalStateException("bad challenge");
        EnhancedAuthentication authentication = renewedBy(() -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.empty();
            }

            @Override
            public Optional<byte[]> answer(Input input) {
                throw failure;
            }
        });
        try (ServerSocket server = ScriptedBroker.listen();
                MqttClient sut = builder(server, authentication)
                        .reconnectPolicy(ReconnectPolicy.exponentialBackoff(
                                Duration.ofMillis(10),
                                Duration.ofMillis(10)
                        ))
                        .build()) {
            CompletableFuture<ConnAck> connected = sut.connect();
            CompletableFuture<Void> renewed;
            try (ScriptedBroker peer = accept(server)) {
                connected.get(5, SECONDS);
                renewed = sut.reauthenticate();
                assertThat(peer.receive()).isEqualTo(auth(ReasonCode.RE_AUTHENTICATE, null));

                // Act
                peer.send(challenge(null));

                // Assert: the DISCONNECT lets the broker publish the Will.
                assertThat(peer.receive())
                        .isEqualTo(new Packet.Disconnect(ReasonCode.UNSPECIFIED_ERROR, EMPTY));
                peer.expectClosed();
                assertThat(failureOf(renewed))
                        .isInstanceOf(MqttConnectionLostException.class)
                        .hasCause(failure);
            }
            try (ScriptedBroker peer = accept(server)) {
                sut.connect().get(5, SECONDS);
                peer.roundTripBarrier(sut);
            }
        }
    }

    /// A builder of an MQTT 5.0 client for `server` that authenticates with [#METHOD] through
    /// `authentication` and does not reconnect.
    private static MqttClientBuilder builder(
            ServerSocket server,
            EnhancedAuthentication authentication
    ) {
        return MqttClient.builder()
                .server(ScriptedBroker.endpoint(server))
                .version(MqttVersion.V5)
                .reconnectPolicy(ReconnectPolicy.disabled())
                .enhancedAuthentication(METHOD, authentication);
    }

    /// An authentication whose first exchange, that of the first connection attempt, begins
    /// without data and accepts the connection at once, and whose later ones `renewal` begins.
    private static EnhancedAuthentication renewedBy(EnhancedAuthentication renewal) {
        var begun = new AtomicInteger();
        return () -> begun.getAndIncrement() == 0 ? Optional::empty : renewal.begin();
    }

    /// The peer of the next connection of a client, which it has accepted at once.
    private static ScriptedBroker accept(ServerSocket server) throws Exception {
        ScriptedBroker peer = ScriptedBroker.accept(server, MqttVersion.V5);
        assertThat(peer.receive()).isInstanceOf(Packet.Connect.class);
        peer.send(accepting(false, null));
        return peer;
    }

    /// An AUTH of the tests' method with `reasonCode`, and with `data` unless that is null.
    private static Packet.Auth auth(ReasonCode reasonCode, byte @Nullable [] data) {
        return new Packet.Auth(reasonCode, authentication(data));
    }

    /// What a packet says of an authentication with [#METHOD]: the method, and `data` unless
    /// that is null.
    private static Properties authentication(byte @Nullable [] data) {
        var named = new Property.StringValue(PropertyId.AUTHENTICATION_METHOD, METHOD);
        return new Properties(data == null
                ? List.of(named)
                : List.of(named, new Property.BinaryValue(PropertyId.AUTHENTICATION_DATA, data)));
    }

    /// An AUTH that continues the authentication, the broker's or the client's, with `data`
    /// unless that is null.
    private static Packet.Auth challenge(byte @Nullable [] data) {
        return new Packet.Auth(ReasonCode.CONTINUE_AUTHENTICATION, authentication(data));
    }

    /// A CONNACK that accepts the connection, with `data` unless that is null.
    private static Packet.ConnAck accepting(boolean sessionPresent, byte @Nullable [] data) {
        return new Packet.ConnAck(sessionPresent, ReasonCode.SUCCESS, authentication(data));
    }

    private static byte[] bytes(String text) {
        return text.getBytes(UTF_8);
    }
}
