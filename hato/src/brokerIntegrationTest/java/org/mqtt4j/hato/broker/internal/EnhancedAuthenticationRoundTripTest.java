package org.mqtt4j.hato.broker.internal;

import java.net.URI;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import org.mqtt4j.hato.EnhancedAuthentication;
import org.mqtt4j.hato.EnhancedAuthentication.Exchange;
import org.mqtt4j.hato.EnhancedAuthentication.Input;
import org.mqtt4j.hato.MqttClient;
import org.mqtt4j.hato.MqttClientBuilder;
import org.mqtt4j.hato.MqttConnectException;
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
import org.mqtt4j.hato.broker.MqttBroker;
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
/// broker's, and a client that does not accept the broker. Each runs over TCP and within one JVM.
class EnhancedAuthenticationRoundTripTest {

    // The Authentication Method of the tests, which stands for no real mechanism.
    private static final String METHOD = "ROUNDS";

    /// How the client reaches the broker.
    enum Way {
        TCP {
            @Override
            URI to(MqttBroker broker) {
                return URI.create("mqtt://localhost:" + broker.port());
            }
        },
        IN_PROCESS {
            @Override
            URI to(MqttBroker broker) {
                return broker.uri();
            }
        };

        abstract URI to(MqttBroker broker);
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

    /// A builder of an MQTT 5.0 client for `server` that authenticates with [#METHOD] through
    /// `authentication` and does not reconnect.
    private static MqttClientBuilder client(URI server, EnhancedAuthentication authentication) {
        return MqttClient.builder()
                .server(server)
                .reconnectPolicy(ReconnectPolicy.disabled())
                .enhancedAuthentication(METHOD, authentication);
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
