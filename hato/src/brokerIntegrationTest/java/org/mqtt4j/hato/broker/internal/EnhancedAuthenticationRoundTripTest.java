package org.mqtt4j.hato.broker.internal;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import org.mqtt4j.hato.Disconnection;
import org.mqtt4j.hato.EnhancedAuthentication;
import org.mqtt4j.hato.EnhancedAuthentication.Exchange;
import org.mqtt4j.hato.EnhancedAuthentication.Input;
import org.mqtt4j.hato.MqttBrokerDisconnectException;
import org.mqtt4j.hato.MqttClient;
import org.mqtt4j.hato.MqttClientBuilder;
import org.mqtt4j.hato.MqttConnectException;
import org.mqtt4j.hato.MqttConnectionLostException;
import org.mqtt4j.hato.MqttMessage;
import org.mqtt4j.hato.Qos;
import org.mqtt4j.hato.ReasonCode;
import org.mqtt4j.hato.ReconnectPolicy;
import org.mqtt4j.hato.Subscribe;
import org.mqtt4j.hato.Topic;
import org.mqtt4j.hato.TopicFilter;
import org.mqtt4j.hato.broker.Authenticator;
import org.mqtt4j.hato.broker.EnhancedAuthenticator;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.InitialStep;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.Reauthentication;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.RenewalStep;
import org.mqtt4j.hato.broker.MqttBroker;
import org.mqtt4j.hato.internal.inproc.InprocBrokers;
import org.mqtt4j.hato.internal.protocol.Packet;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mqtt4j.hato.Qos.AT_LEAST_ONCE;
import static org.mqtt4j.hato.broker.internal.RawSession.connected;

/// Hato's client and Hato's broker at the two ends of an enhanced authentication, each with its
/// application's side of a method: the exchange of a method of several steps, a refusal of the
/// broker's, and a client that does not accept the broker; and the same of a re-authentication
/// of the established connection, with what becomes of the client's Will and of the time until
/// which the connection is valid. Each runs over TCP and within one JVM.
class EnhancedAuthenticationRoundTripTest {

    // The Authentication Method of the tests, which stands for no real mechanism.
    private static final String METHOD = "ROUNDS";

    /// How the client reaches the broker.
    enum Way {
        TCP {
            @Override
            URI to(int port, String name) {
                return URI.create("mqtt://localhost:" + port);
            }
        },
        IN_PROCESS {
            @Override
            URI to(int port, String name) {
                return InprocBrokers.uri(name);
            }
        };

        /// Where the broker with the name `name` that listens on `port` is.
        abstract URI to(int port, String name);

        URI to(MqttBroker broker) {
            return to(broker.port(), broker.name());
        }
    }

    @ParameterizedTest
    @EnumSource(Way.class)
    void a_method_of_several_steps_connects_the_client(Way way) throws Exception {
        // Arrange: a broker that challenges the client twice, once without data, and proves
        // itself as it accepts; each side records what the other sent.
        var heardByBroker = new CopyOnWriteArrayList<String>();
        var heardByClient = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator authenticator = _ -> {
            var steps = new AtomicInteger();
            return input -> {
                heardByBroker.add(text(input.data().orElse(null)));
                return switch (steps.incrementAndGet()) {
                    case 1 -> InitialStep.challenge(bytes("who"));
                    case 2 -> InitialStep.challenge();
                    default -> InitialStep.accept(Authenticator.Scope.all())
                            .withData(bytes("proof"));
                };
            };
        };
        EnhancedAuthentication authentication = () -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.of(bytes("hello"));
            }

            @Override
            public Optional<byte[]> answer(Input input) {
                heardByClient.add(text(input.data().orElse(null)));
                return input.data().map(data -> bytes("re: " + new String(data, UTF_8)));
            }

            @Override
            public void accepted(Input input) {
                heardByClient.add(text(input.data().orElse(null)));
            }
        };
        try (MqttBroker broker = MqttBroker.builder()
                .enhancedAuthenticator(METHOD, authenticator)
                .start();
                MqttClient sut = client(way.to(broker), authentication).build()) {
            // Act
            sut.connect().get(5, SECONDS);

            // Assert: the data of every step reached the other side, and the connection carries
            // the client's messages.
            assertThat(heardByBroker).containsExactly("hello", "re: who", "nothing");
            assertThat(heardByClient).containsExactly("who", "nothing", "proof");
            var received = new LinkedBlockingQueue<String>();
            sut.subscribe(
                    Subscribe.of(new TopicFilter("echo"), Qos.AT_LEAST_ONCE),
                    delivery -> received.add(new String(delivery.message().payload(), UTF_8))
            ).established().get(5, SECONDS);
            sut.publish(message("echo", "after")).get(5, SECONDS);
            assertThat(received.poll(5, SECONDS)).isEqualTo("after");
        }
    }

    @ParameterizedTest
    @EnumSource(Way.class)
    void a_refusal_after_a_challenge_fails_the_attempt_with_the_reason_of_the_broker(Way way)
            throws Exception {
        // Arrange
        var accepted = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator authenticator = _ -> {
            var steps = new AtomicInteger();
            return _ -> (steps.incrementAndGet() == 1)
                    ? InitialStep.challenge()
                    : InitialStep.refuseBadCredentials();
        };
        EnhancedAuthentication authentication = () -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.empty();
            }

            @Override
            public Optional<byte[]> answer(Input input) {
                return Optional.of(bytes("wrong"));
            }

            @Override
            public void accepted(Input input) {
                accepted.add(text(input.data().orElse(null)));
            }
        };
        try (MqttBroker broker = MqttBroker.builder()
                .enhancedAuthenticator(METHOD, authenticator)
                .start();
                MqttClient sut = client(way.to(broker), authentication).build()) {
            // Act & Assert
            assertThatThrownBy(() -> sut.connect().get(5, SECONDS))
                    .cause()
                    .isInstanceOfSatisfying(
                            MqttConnectException.class,
                            refusal -> assertThat(refusal.reasonCode())
                                    .contains(ReasonCode.BAD_USER_NAME_OR_PASSWORD)
                    );
            assertThat(accepted).isEmpty();
        }
    }

    @ParameterizedTest
    @EnumSource(Way.class)
    void a_client_that_does_not_accept_the_broker_leaves_neither_a_session_nor_its_will(Way way)
            throws Exception {
        // Arrange: a client with a Will and a session that outlives its connections, whose first
        // exchange does not accept the broker; and a watcher of the Will, which the broker lets
        // in without a method.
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
                    if (exchange == 1) {
                        throw refusal;
                    }
                }
            };
        };
        try (MqttBroker broker = MqttBroker.builder()
                .enhancedAuthenticator(
                        METHOD,
                        _ -> _ -> InitialStep.accept(Authenticator.Scope.all())
                )
                .allowAnonymous()
                .start();
                RawSession watcher = connected(broker.port(), "watcher");
                MqttClient sut = client(way.to(broker), authentication)
                        .clientId("leaving")
                        .sessionExpiry(Duration.ofHours(1))
                        .will(message("left/leaving", "gone"))
                        .build()) {
            watcher.subscribe("left/#", AT_LEAST_ONCE);

            // Act
            assertThatThrownBy(() -> sut.connect().get(5, SECONDS))
                    .cause()
                    .isInstanceOf(MqttConnectException.class)
                    .hasCause(refusal);

            // Assert: the broker ends the session that the CONNECT started with the connection.
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(broker.stats().connections()).isEqualTo(1);
                assertThat(broker.stats().persistentSessions()).isZero();
            });

            // Act & Assert: the next attempt starts a session, and the watcher hears what the
            // client publishes then without a Will before it.
            assertThat(sut.connect().get(5, SECONDS).sessionPresent()).isFalse();
            sut.publish(message("left/marker", "here")).get(5, SECONDS);
            assertThat(watcher.expect(Packet.Publish.class).topic())
                    .isEqualTo(new Topic("left/marker"));
        }
    }

    @ParameterizedTest
    @EnumSource(Way.class)
    void a_reauthentication_of_several_steps_renews_the_connection(Way way) throws Exception {
        // Arrange: a broker that challenges the client twice, once without data, and proves
        // itself as it renews; each side records what the other sent.
        var heardByBroker = new CopyOnWriteArrayList<String>();
        var heardByClient = new CopyOnWriteArrayList<String>();
        Reauthentication reauthentication = () -> {
            var steps = new AtomicInteger();
            return input -> {
                heardByBroker.add(text(input.data().orElse(null)));
                return switch (steps.incrementAndGet()) {
                    case 1 -> RenewalStep.challenge(bytes("who"));
                    case 2 -> RenewalStep.challenge();
                    default -> RenewalStep.renewed().withData(bytes("proof"));
                };
            };
        };
        EnhancedAuthentication authentication = renewedBy(() -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.of(bytes("again"));
            }

            @Override
            public Optional<byte[]> answer(Input input) {
                heardByClient.add(text(input.data().orElse(null)));
                return input.data().map(data -> bytes("re: " + new String(data, UTF_8)));
            }

            @Override
            public void accepted(Input input) {
                heardByClient.add(text(input.data().orElse(null)));
            }
        });
        try (MqttBroker broker = MqttBroker.builder()
                .enhancedAuthenticator(METHOD, renewing(reauthentication))
                .start();
                MqttClient sut = client(way.to(broker), authentication).build()) {
            sut.connect().get(5, SECONDS);

            // Act
            sut.reauthenticate().get(5, SECONDS);

            // Assert: the data of every step reached the other side, and the connection carries
            // the client's messages as before.
            assertThat(heardByBroker).containsExactly("again", "re: who", "nothing");
            assertThat(heardByClient).containsExactly("who", "nothing", "proof");
            var received = new LinkedBlockingQueue<String>();
            sut.subscribe(
                    Subscribe.of(new TopicFilter("echo"), Qos.AT_LEAST_ONCE),
                    delivery -> received.add(new String(delivery.message().payload(), UTF_8))
            ).established().get(5, SECONDS);
            sut.publish(message("echo", "after")).get(5, SECONDS);
            assertThat(received.poll(5, SECONDS)).isEqualTo("after");

            // Act & Assert: the connection takes another re-authentication.
            sut.reauthenticate().get(5, SECONDS);
            assertThat(heardByClient).hasSize(6);
        }
    }

    @ParameterizedTest
    @EnumSource(Way.class)
    void a_refused_reauthentication_ends_the_connection_with_its_will(Way way) throws Exception {
        // Arrange: a client with a Will, and a watcher of it, which the broker lets in without
        // a method.
        Reauthentication reauthentication = () -> _ -> RenewalStep.refuse();
        try (MqttBroker broker = MqttBroker.builder()
                .enhancedAuthenticator(METHOD, renewing(reauthentication))
                .allowAnonymous()
                .start();
                RawSession watcher = connected(broker.port(), "watcher");
                MqttClient sut = client(way.to(broker), renewedBy(() -> Optional::empty))
                        .clientId("leaving")
                        .will(message("left/leaving", "gone"))
                        .build()) {
            watcher.subscribe("left/#", AT_LEAST_ONCE);
            sut.connect().get(5, SECONDS);

            // Act
            CompletableFuture<Void> renewed = sut.reauthenticate();

            // Assert
            assertThatThrownBy(() -> renewed.get(5, SECONDS))
                    .cause()
                    .isInstanceOf(MqttConnectionLostException.class)
                    .cause()
                    .isInstanceOfSatisfying(
                            MqttBrokerDisconnectException.class,
                            refusal -> assertThat(refusal.reasonCode())
                                    .isEqualTo(ReasonCode.NOT_AUTHORIZED)
                    );
            assertThat(watcher.expect(Packet.Publish.class).topic())
                    .isEqualTo(new Topic("left/leaving"));
        }
    }

    @ParameterizedTest
    @EnumSource(Way.class)
    void a_reauthentication_that_the_client_fails_ends_the_connection_with_its_will(Way way)
            throws Exception {
        // Arrange: a client with a Will, whose exchange cannot answer the broker's challenge.
        var failure = new IllegalStateException("bad challenge");
        Reauthentication reauthentication = () -> _ -> RenewalStep.challenge();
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
        try (MqttBroker broker = MqttBroker.builder()
                .enhancedAuthenticator(METHOD, renewing(reauthentication))
                .allowAnonymous()
                .start();
                RawSession watcher = connected(broker.port(), "watcher");
                MqttClient sut = client(way.to(broker), authentication)
                        .clientId("leaving")
                        .will(message("left/leaving", "gone"))
                        .build()) {
            watcher.subscribe("left/#", AT_LEAST_ONCE);
            sut.connect().get(5, SECONDS);

            // Act
            CompletableFuture<Void> renewed = sut.reauthenticate();

            // Assert
            assertThatThrownBy(() -> renewed.get(5, SECONDS))
                    .cause()
                    .isInstanceOf(MqttConnectionLostException.class)
                    .hasCause(failure);
            assertThat(watcher.expect(Packet.Publish.class).topic())
                    .isEqualTo(new Topic("left/leaving"));
        }
    }

    @ParameterizedTest
    @EnumSource(Way.class)
    void a_disconnect_during_a_reauthentication_ends_the_connection_without_its_will(Way way)
            throws Exception {
        // Arrange: a client with a Will, and a broker whose application a test holds in the
        // re-authentication.
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        Reauthentication reauthentication = () -> _ -> {
            entered.countDown();
            assertThat(release.await(20, SECONDS)).isTrue();
            return RenewalStep.renewed();
        };
        try (MqttBroker broker = MqttBroker.builder()
                .enhancedAuthenticator(METHOD, renewing(reauthentication))
                .allowAnonymous()
                .start();
                RawSession watcher = connected(broker.port(), "watcher");
                MqttClient sut = client(way.to(broker), renewedBy(() -> Optional::empty))
                        .clientId("leaving")
                        .will(message("left/leaving", "gone"))
                        .build()) {
            watcher.subscribe("left/#", AT_LEAST_ONCE);
            sut.connect().get(5, SECONDS);
            CompletableFuture<Void> renewed = sut.reauthenticate();
            assertThat(entered.await(5, SECONDS)).isTrue();

            // Act
            sut.disconnect().get(5, SECONDS);
            release.countDown();

            // Assert: the watcher hears what the client publishes on its next connection
            // without a Will before it.
            assertThatThrownBy(() -> renewed.get(5, SECONDS))
                    .hasCauseInstanceOf(MqttConnectionLostException.class);
            sut.connect().get(5, SECONDS);
            sut.publish(message("left/marker", "here")).get(5, SECONDS);
            assertThat(watcher.expect(Packet.Publish.class).topic())
                    .isEqualTo(new Topic("left/marker"));
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest
    @EnumSource(Way.class)
    void a_reauthentication_replaces_the_time_until_which_the_connection_is_valid(Way way)
            throws Exception {
        // Arrange: a broker with a clock of its own, whose application accepts the client until
        // a time and renews its authentication until three times as far. The client has no
        // keep-alive, so that nothing but those times ends its connection.
        var timer = new BrokerDeadlineTest.ManualTimer();
        Duration first = Duration.ofMinutes(10);
        Reauthentication reauthentication = () -> _ -> RenewalStep.renewed()
                .withValidUntil(Instant.now().plus(first.multipliedBy(3)));
        EnhancedAuthenticator authenticator = _ -> _ -> InitialStep
                .accept(Authenticator.Scope.all())
                .withReauthentication(reauthentication)
                .withValidUntil(Instant.now().plus(first));
        var ended = new LinkedBlockingQueue<Disconnection>();
        try (BrokerServer broker = BrokerServer.builder()
                .enhancedAuthenticator(METHOD, authenticator)
                .scheduler(timer)
                .start(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
                MqttClient sut = client(
                        way.to(broker.port(), broker.name()),
                        renewedBy(() -> Optional::empty)
                )
                        .keepAlive(Duration.ZERO)
                        .connectionListener(ended::add)
                        .build()) {
            sut.connect().get(5, SECONDS);

            // Act
            sut.reauthenticate().get(5, SECONDS);

            // Assert: the connection carries the client's messages beyond the first time, and
            // the broker ends it at the time of the renewal.
            timer.clock.advance(first.multipliedBy(2));
            var received = new LinkedBlockingQueue<String>();
            sut.subscribe(
                    Subscribe.of(new TopicFilter("echo"), Qos.AT_LEAST_ONCE),
                    delivery -> received.add(new String(delivery.message().payload(), UTF_8))
            ).established().get(5, SECONDS);
            sut.publish(message("echo", "after")).get(5, SECONDS);
            assertThat(received.poll(5, SECONDS)).isEqualTo("after");
            assertThat(ended).isEmpty();
            timer.clock.advance(first);
            Disconnection end = ended.poll(5, SECONDS);
            assertThat(end).isNotNull();
            assertThat(end.cause()).get().isInstanceOfSatisfying(
                    MqttBrokerDisconnectException.class,
                    told -> assertThat(told.reasonCode())
                            .isEqualTo(ReasonCode.MAXIMUM_CONNECT_TIME)
            );
        }
    }

    /// A builder of an MQTT 5.0 client for `server` that authenticates with [#METHOD] through
    /// `authentication` and does not reconnect.
    private static MqttClientBuilder client(URI server, EnhancedAuthentication authentication) {
        return MqttClient.builder()
                .server(server)
                .reconnectPolicy(ReconnectPolicy.disabled())
                .enhancedAuthentication(METHOD, authentication);
    }

    /// A broker's side of [#METHOD] that accepts every connection at once and authenticates it
    /// again through `reauthentication`.
    private static EnhancedAuthenticator renewing(Reauthentication reauthentication) {
        return _ -> _ -> InitialStep.accept(Authenticator.Scope.all())
                .withReauthentication(reauthentication);
    }

    /// An authentication whose first exchange begins without data and accepts the connection at
    /// once, and whose later ones `renewal` begins.
    private static EnhancedAuthentication renewedBy(EnhancedAuthentication renewal) {
        var begun = new AtomicInteger();
        return () -> begun.getAndIncrement() == 0 ? Optional::empty : renewal.begin();
    }

    private static MqttMessage message(String topic, String payload) {
        return MqttMessage.of(new Topic(topic), bytes(payload), Qos.AT_LEAST_ONCE, false);
    }

    private static byte[] bytes(String text) {
        return text.getBytes(UTF_8);
    }

    private static String text(byte @Nullable [] data) {
        return (data == null) ? "nothing" : new String(data, UTF_8);
    }
}
