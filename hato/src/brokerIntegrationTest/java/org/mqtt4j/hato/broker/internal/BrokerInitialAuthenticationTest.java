package org.mqtt4j.hato.broker.internal;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import java.util.stream.Stream;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import org.mqtt4j.hato.MqttVersion;
import org.mqtt4j.hato.ReasonCode;
import org.mqtt4j.hato.Topic;
import org.mqtt4j.hato.TopicFilter;
import org.mqtt4j.hato.broker.Authenticator;
import org.mqtt4j.hato.broker.EnhancedAuthenticator;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.InitialStep;
import org.mqtt4j.hato.internal.inproc.InprocBrokers;
import org.mqtt4j.hato.internal.inproc.InprocLink;
import org.mqtt4j.hato.internal.log.Log;
import org.mqtt4j.hato.internal.protocol.Packet;
import org.mqtt4j.hato.internal.protocol.PacketCodec;
import org.mqtt4j.hato.internal.protocol.Properties;
import org.mqtt4j.hato.internal.protocol.Property;
import org.mqtt4j.hato.internal.protocol.PropertyId;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mqtt4j.hato.Qos.AT_MOST_ONCE;
import static org.mqtt4j.hato.broker.internal.RawSession.connectV5;
import static org.mqtt4j.hato.broker.internal.RawSession.publication;
import static org.mqtt4j.hato.internal.protocol.Properties.EMPTY;

/// The first authentication of a client with an enhanced authenticator: the steps of the
/// exchange and the packets that carry them, how each result answers the client, what a client
/// may send meanwhile, the deadline of it all, and the threads that the steps run on.
class BrokerInitialAuthenticationTest {

    private static final Duration WAIT = Duration.ofSeconds(5);

    // The Authentication Method of the tests, which stands for no real mechanism.
    static final String METHOD = "ROUNDS";

    @Test
    void one_step_can_accept_a_client_which_learns_its_method_from_connack() throws Exception {
        // Arrange: an authenticator that accepts at once, and notes whom it was asked about.
        var asked = new AtomicReference<Authenticator.Request>();
        EnhancedAuthenticator sut = request -> {
            asked.set(request);
            return _ -> InitialStep.accept(Authenticator.Scope.all());
        };
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            // Act: a client that leaves its identifier to the broker.
            client.send(connect("", bytes("credentials")));
            Packet.ConnAck connAck = client.expect(Packet.ConnAck.class);
            // Assert: the CONNACK names the method and carries no authentication data, the
            // authenticator has learned the identifier that the client has, and the client is in.
            assertThat(connAck.reasonCode()).isEqualTo(ReasonCode.SUCCESS);
            assertThat(connAck.properties().entries())
                    .contains(new Property.StringValue(PropertyId.AUTHENTICATION_METHOD, METHOD))
                    .noneMatch(property -> property.id() == PropertyId.AUTHENTICATION_DATA);
            assertThat(connAck.properties().find(PropertyId.ASSIGNED_CLIENT_IDENTIFIER)).contains(
                    new Property.StringValue(
                            PropertyId.ASSIGNED_CLIENT_IDENTIFIER,
                            asked.get().clientId()
                    )
            );
            client.ping();
        }
    }

    @Test
    void a_challenge_goes_out_as_auth_and_the_answer_goes_to_the_next_step() throws Exception {
        // Arrange: a method of three steps, whose last one accepts with data of its own.
        var heard = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = scripted((_, number, data) -> {
            heard.add(text(data));
            return switch (number) {
                case 1 -> InitialStep.challenge(bytes("challenge-1"));
                case 2 -> InitialStep.challenge(bytes("challenge-2"));
                default -> InitialStep.accept(Authenticator.Scope.all()).withData(bytes("proof"));
            };
        });
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            // Act & Assert: each AUTH of the broker continues the authentication with the method
            // and the data of its step, and nothing else.
            client.send(connect("client", bytes("hello")));
            assertThat(client.expect(Packet.Auth.class))
                    .isEqualTo(auth(ReasonCode.CONTINUE_AUTHENTICATION, bytes("challenge-1")));
            client.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, bytes("answer-1")));
            assertThat(client.expect(Packet.Auth.class))
                    .isEqualTo(auth(ReasonCode.CONTINUE_AUTHENTICATION, bytes("challenge-2")));
            client.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, bytes("answer-2")));
            Packet.ConnAck connAck = client.expect(Packet.ConnAck.class);
            assertThat(connAck.reasonCode()).isEqualTo(ReasonCode.SUCCESS);
            assertThat(connAck.properties().entries()).containsAll(
                    authentication(METHOD, bytes("proof")).entries()
            );
            assertThat(heard).containsExactly("hello", "answer-1", "answer-2");
            client.ping();
        }
    }

    @Test
    void a_packet_without_authentication_data_differs_from_one_with_empty_data() throws Exception {
        // Arrange: a method in which the broker speaks first, without data of its own, and
        // accepts with data of no bytes.
        var heard = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = scripted((_, number, data) -> {
            heard.add((data == null) ? "no data" : "data of " + data.length + " bytes");
            return (number == 1)
                    ? InitialStep.challenge()
                    : InitialStep.accept(Authenticator.Scope.all()).withData(new byte[0]);
        });
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            // Act
            client.send(connect("client", null));
            Packet.Auth challenge = client.expect(Packet.Auth.class);
            client.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, new byte[0]));
            Packet.ConnAck connAck = client.expect(Packet.ConnAck.class);
            // Assert: either way, each side learns which of the two the other sent.
            assertThat(challenge).isEqualTo(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            assertThat(connAck.properties().entries()).contains(
                    new Property.BinaryValue(PropertyId.AUTHENTICATION_DATA, new byte[0])
            );
            assertThat(heard).containsExactly("no data", "data of 0 bytes");
        }
    }

    @Test
    void each_reading_of_the_authentication_data_gives_a_copy() throws Exception {
        // Arrange: a step that overwrites the data that it reads, and reads it again.
        var readAgain = new AtomicReference<String>();
        EnhancedAuthenticator sut = _ -> input -> {
            Arrays.fill(input.data().orElseThrow(), (byte) 0);
            readAgain.set(text(input.data().orElse(null)));
            return InitialStep.accept(Authenticator.Scope.all());
        };
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            // Act
            client.send(connect("client", bytes("credentials")));
            client.expect(Packet.ConnAck.class);
            // Assert
            assertThat(readAgain).hasValue("credentials");
        }
    }

    static Stream<Arguments> refusals() {
        return Stream.of(
                Arguments.of(
                        "a step that refuses the credentials",
                        (EnhancedAuthenticator) _ -> _ -> InitialStep.refuseBadCredentials(),
                        ReasonCode.BAD_USER_NAME_OR_PASSWORD
                ),
                Arguments.of(
                        "a step that refuses the client",
                        (EnhancedAuthenticator) _ -> _ -> InitialStep.refuseNotAuthorized(),
                        ReasonCode.NOT_AUTHORIZED
                ),
                Arguments.of(
                        "an exchange that cannot begin",
                        (EnhancedAuthenticator) _ -> {
                            throw new IllegalStateException("the accounts are out of reach");
                        },
                        ReasonCode.SERVER_UNAVAILABLE
                ),
                Arguments.of(
                        "a step that fails",
                        (EnhancedAuthenticator) _ -> _ -> {
                            throw new IllegalStateException("the accounts are out of reach");
                        },
                        ReasonCode.SERVER_UNAVAILABLE
                ),
                Arguments.of(
                        "no exchange",
                        (EnhancedAuthenticator) _ -> nothing(),
                        ReasonCode.SERVER_UNAVAILABLE
                ),
                Arguments.of(
                        "no step",
                        (EnhancedAuthenticator) _ -> _ -> nothing(),
                        ReasonCode.SERVER_UNAVAILABLE
                )
        );
    }

    @ParameterizedTest(name = "{0} answers with {2}")
    @MethodSource("refusals")
    void what_does_not_accept_the_client_refuses_it(
            String description,
            EnhancedAuthenticator sut,
            ReasonCode expected
    ) throws Exception {
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            // Act
            client.send(connect("client", bytes("credentials")));
            // Assert
            assertThat(client.expect(Packet.ConnAck.class))
                    .isEqualTo(new Packet.ConnAck(false, expected, EMPTY));
            client.expectClosed();
        }
    }

    @Test
    void a_later_step_can_refuse_the_client() throws Exception {
        // Arrange
        EnhancedAuthenticator sut = scripted((_, number, _) -> (number == 1)
                ? InitialStep.challenge(bytes("challenge"))
                : InitialStep.refuseBadCredentials());
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            client.send(connect("client", null));
            client.expect(Packet.Auth.class);
            // Act
            client.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, bytes("wrong")));
            // Assert
            assertThat(client.expect(Packet.ConnAck.class)).isEqualTo(
                    new Packet.ConnAck(false, ReasonCode.BAD_USER_NAME_OR_PASSWORD, EMPTY)
            );
            client.expectClosed();
        }
    }

    @Test
    void an_acceptance_whose_connack_the_client_cannot_take_refuses_the_client() throws Exception {
        // Arrange: a client that takes packets of 40 bytes, which the CONNACK of a client
        // without a method fits, and so does one with the method. The data of the accepting step
        // makes it larger than that.
        EnhancedAuthenticator sut = _ -> _ ->
                InitialStep.accept(Authenticator.Scope.all()).withData(new byte[30]);
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            // Act
            client.send(connect("client", null, maximumPacketSize(40)));
            // Assert
            assertThat(client.expect(Packet.ConnAck.class)).isEqualTo(
                    new Packet.ConnAck(false, ReasonCode.IMPLEMENTATION_SPECIFIC_ERROR, EMPTY)
            );
            client.expectClosed();
        }
    }

    @Test
    void a_challenge_that_the_client_cannot_take_refuses_the_client() throws Exception {
        // Arrange: a client that takes packets as large as an AUTH with 24 bytes of data, and a
        // method whose first challenge has as many and whose second has one more.
        int limit = PacketCodec.of(MqttVersion.V5)
                .size(auth(ReasonCode.CONTINUE_AUTHENTICATION, new byte[24]));
        EnhancedAuthenticator sut = scripted((_, number, _) -> (number == 1)
                ? InitialStep.challenge(new byte[24])
                : InitialStep.challenge(new byte[25]));
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            client.send(connect("client", null, maximumPacketSize(limit)));
            client.expect(Packet.Auth.class);
            // Act
            client.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            // Assert
            assertThat(client.expect(Packet.ConnAck.class)).isEqualTo(
                    new Packet.ConnAck(false, ReasonCode.IMPLEMENTATION_SPECIFIC_ERROR, EMPTY)
            );
            client.expectClosed();
        }
    }

    @Test
    void a_client_that_answers_without_reading_the_challenges_loses_its_connection()
            throws Exception {
        // Arrange: a method that never ends, with challenges of 60,000 bytes.
        EnhancedAuthenticator sut = _ -> _ -> InitialStep.challenge(new byte[60_000]);
        PacketCodec codec = PacketCodec.of(MqttVersion.V5);
        byte[] answer = codec.encode(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                var client = new Socket(InetAddress.getLoopbackAddress(), broker.port())) {
            // Act: the client sends one answer after the other, and reads nothing.
            var failed = new CompletableFuture<IOException>();
            Thread.ofPlatform().daemon().start(() -> {
                try {
                    OutputStream output = client.getOutputStream();
                    output.write(codec.encode(connect("client", null)));
                    while (true) {
                        output.write(answer);
                    }
                } catch (IOException failure) {
                    failed.complete(failure);
                }
            });
            // Assert: the broker ends the connection once the challenges that the client has
            // yet to read leave no room for another, long before the deadline of the
            // authentication, and the client's sending fails.
            assertThat(failed).succeedsWithin(WAIT);
        }
    }

    @Test
    void a_will_outside_the_scope_of_the_accepting_step_refuses_the_client() throws Exception {
        // Arrange: a step that accepts the client for the topics under "own".
        Authenticator.Scope scope = Authenticator.Scope.of(
                List.of(new TopicFilter("own/#")),
                List.of()
        );
        EnhancedAuthenticator sut = _ -> _ -> InitialStep.accept(scope);
        var will = new Packet.Will(
                new Topic("other/status"),
                bytes("gone"),
                AT_MOST_ONCE,
                false,
                EMPTY
        );
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            // Act
            client.send(connect("client", true, 0, will, null));
            // Assert
            assertThat(client.expect(Packet.ConnAck.class))
                    .isEqualTo(new Packet.ConnAck(false, ReasonCode.NOT_AUTHORIZED, EMPTY));
            client.expectClosed();
        }
    }

    @Test
    void a_client_beyond_the_client_limit_is_refused_once_its_authentication_accepts_it()
            throws Exception {
        // Arrange: room for one client, which has connected.
        var asked = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = scripted((clientId, number, _) -> {
            asked.add(clientId + " " + number);
            return (number == 1)
                    ? InitialStep.challenge()
                    : InitialStep.accept(Authenticator.Scope.all());
        });
        try (BrokerServer broker = brokerWith(sut).maxClients(1).start(loopback());
                RawSession first = authenticated(broker.port(), "first");
                RawSession second = RawSession.open(broker.port(), MqttVersion.V5)) {
            // Act
            second.send(connect("second", null));
            second.expect(Packet.Auth.class);
            second.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            // Assert: the limit refuses the client after the application has accepted it.
            assertThat(second.expect(Packet.ConnAck.class))
                    .isEqualTo(new Packet.ConnAck(false, ReasonCode.QUOTA_EXCEEDED, EMPTY));
            second.expectClosed();
            assertThat(asked).containsExactly("first 1", "first 2", "second 1", "second 2");
            first.ping();
        }
    }

    @Test
    void the_connection_of_an_identifier_goes_on_until_another_is_accepted_for_it()
            throws Exception {
        // Arrange: a client that has connected.
        EnhancedAuthenticator sut = scripted((_, number, _) -> (number == 1)
                ? InitialStep.challenge()
                : InitialStep.accept(Authenticator.Scope.all()));
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession earlier = authenticated(broker.port(), "same");
                RawSession later = RawSession.open(broker.port(), MqttVersion.V5)) {
            // Act: another connection authenticates for the identifier.
            later.send(connect("same", null));
            later.expect(Packet.Auth.class);
            // Assert: the earlier connection goes on meanwhile, and ends as the broker accepts
            // the later one.
            earlier.ping();
            later.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            assertThat(later.expect(Packet.ConnAck.class).reasonCode())
                    .isEqualTo(ReasonCode.SUCCESS);
            assertThat(earlier.expect(Packet.Disconnect.class).reasonCode())
                    .isEqualTo(ReasonCode.SESSION_TAKEN_OVER);
        }
    }

    @Test
    void a_client_whose_unread_challenges_leave_no_room_for_its_connack_takes_nothing_over()
            throws Exception {
        // Arrange: a client that has connected, and a method that accepts another connection
        // of its identifier only after 256 challenges. A connection in the broker's JVM holds
        // 128 packets that its client has yet to read, and the broker's room for responses
        // holds 128 more, so the challenges fill both.
        EnhancedAuthenticator sut = scripted((_, number, data) -> (data != null || number > 256)
                ? InitialStep.accept(Authenticator.Scope.all())
                : InitialStep.challenge());
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession earlier = RawSession.open(broker.port(), MqttVersion.V5)) {
            earlier.send(connect("same", bytes("known")));
            earlier.expect(Packet.ConnAck.class);
            var later = new InprocLink();
            requireNonNull(InprocBrokers.find(broker.name())).connect(later);
            assertThat(later.awaitAnswer(SECONDS.toNanos(5))).isTrue();
            // Act: the other connection answers every challenge and reads none.
            pass(later, connect("same", null));
            for (int answer = 1; answer <= 256; answer++) {
                pass(later, auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            }
            // Assert: the broker ends that connection without CONNACK, and the connection that
            // has the session goes on.
            await().atMost(WAIT).until(later::brokerEnded);
            var passed = new ArrayList<Packet>();
            for (InprocLink.Item next = later.receive(); next != null; next = later.receive()) {
                passed.add(next.packet());
            }
            assertThat(passed).isNotEmpty().allSatisfy(
                    packet -> assertThat(packet).isInstanceOf(Packet.Auth.class)
            );
            earlier.ping();
            later.endClient();
        }
    }

    @Test
    void a_refusing_step_refuses_the_client_where_anonymous_clients_are_allowed()
            throws Exception {
        // Arrange
        EnhancedAuthenticator sut = _ -> _ -> InitialStep.refuseNotAuthorized();
        try (BrokerServer broker = brokerWith(sut).allowAnonymous().start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            // Act
            client.send(connect("client", null));
            // Assert
            assertThat(client.expect(Packet.ConnAck.class))
                    .isEqualTo(new Packet.ConnAck(false, ReasonCode.NOT_AUTHORIZED, EMPTY));
            client.expectClosed();
        }
    }

    @Test
    void the_enhanced_authenticator_registered_last_for_a_method_authenticates_its_clients()
            throws Exception {
        // Arrange: two enhanced authenticators for one method, of which the earlier refuses.
        EnhancedAuthenticator replaced = _ -> _ -> InitialStep.refuseNotAuthorized();
        EnhancedAuthenticator sut = _ -> _ -> InitialStep.accept(Authenticator.Scope.all());
        try (BrokerServer broker = brokerWith(replaced)
                .enhancedAuthenticator(METHOD, sut)
                .start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            // Act
            client.send(connect("client", null));
            // Assert
            assertThat(client.expect(Packet.ConnAck.class).reasonCode())
                    .isEqualTo(ReasonCode.SUCCESS);
        }
    }

    static Stream<Arguments> answersThatRefuse() {
        PacketCodec codec = PacketCodec.of(MqttVersion.V5);
        return Stream.of(
                Arguments.of(
                        "a PINGREQ",
                        codec.encode(new Packet.PingReq()),
                        ReasonCode.PROTOCOL_ERROR
                ),
                Arguments.of(
                        "a PUBLISH",
                        codec.encode(publication("topic", "payload", AT_MOST_ONCE, 0)),
                        ReasonCode.PROTOCOL_ERROR
                ),
                Arguments.of(
                        "a second CONNECT",
                        codec.encode(connect("client", null)),
                        ReasonCode.PROTOCOL_ERROR
                ),
                Arguments.of(
                        "a CONNECT of MQTT 3.1.1",
                        PacketCodec.of(MqttVersion.V3_1_1)
                                .encode(RawSession.connect("client", true, 0)),
                        ReasonCode.PROTOCOL_ERROR
                ),
                Arguments.of(
                        "an AUTH of no bytes, which names no method",
                        new byte[] {(byte) 0xF0, 0},
                        ReasonCode.PROTOCOL_ERROR
                ),
                Arguments.of(
                        "an AUTH that continues without a method",
                        new byte[] {(byte) 0xF0, 2, 0x18, 0},
                        ReasonCode.PROTOCOL_ERROR
                ),
                Arguments.of(
                        "an AUTH of another method",
                        codec.encode(new Packet.Auth(
                                ReasonCode.CONTINUE_AUTHENTICATION,
                                authentication("OTHER", null)
                        )),
                        ReasonCode.BAD_AUTHENTICATION_METHOD
                ),
                Arguments.of(
                        "an AUTH that asks for another authentication",
                        codec.encode(auth(ReasonCode.RE_AUTHENTICATE, null)),
                        ReasonCode.PROTOCOL_ERROR
                ),
                Arguments.of(
                        "an AUTH that tells of success",
                        codec.encode(auth(ReasonCode.SUCCESS, null)),
                        ReasonCode.PROTOCOL_ERROR
                ),
                Arguments.of(
                        "a packet of a reserved type",
                        new byte[] {0, 0},
                        ReasonCode.MALFORMED_PACKET
                ),
                Arguments.of(
                        "a PUBLISH with the Topic Alias 0, for which CONNACK has no reason code",
                        new byte[] {0x30, 7, 0, 1, 't', 3, 0x23, 0, 0},
                        ReasonCode.PROTOCOL_ERROR
                )
        );
    }

    @ParameterizedTest(name = "{0} answers with {2}")
    @MethodSource("answersThatRefuse")
    void what_a_client_sends_in_place_of_its_answer_refuses_it(
            String description,
            byte[] sent,
            ReasonCode expected
    ) throws Exception {
        // Arrange: an authenticator that challenges the client, and would accept it then.
        var asked = new AtomicInteger();
        EnhancedAuthenticator sut = scripted((_, number, _) -> {
            asked.incrementAndGet();
            return (number == 1)
                    ? InitialStep.challenge()
                    : InitialStep.accept(Authenticator.Scope.all());
        });
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            client.send(connect("client", null));
            client.expect(Packet.Auth.class);
            // Act
            client.sendRaw(sent);
            // Assert: CONNACK tells the client, as the broker has accepted no CONNECT yet, and
            // the application hears no more of the client.
            assertThat(client.expect(Packet.ConnAck.class))
                    .isEqualTo(new Packet.ConnAck(false, expected, EMPTY));
            client.expectClosed();
            assertThat(asked).hasValue(1);
        }
    }

    @Test
    void an_answer_above_the_limit_of_a_connect_refuses_the_client() throws Exception {
        // Arrange: a broker that takes 64 bytes as a CONNECT, and far more from its clients.
        var asked = new AtomicInteger();
        EnhancedAuthenticator sut = scripted((_, _, _) -> {
            asked.incrementAndGet();
            return InitialStep.challenge();
        });
        try (BrokerServer broker = brokerWith(sut).maxConnectSize(64).start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            client.send(connect("client", null));
            client.expect(Packet.Auth.class);
            // Act: an answer of more than 64 bytes.
            client.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, new byte[64]));
            // Assert: the limit of a CONNECT holds until the broker has accepted the client.
            assertThat(client.expect(Packet.ConnAck.class))
                    .isEqualTo(new Packet.ConnAck(false, ReasonCode.PACKET_TOO_LARGE, EMPTY));
            client.expectClosed();
            assertThat(asked).hasValue(1);
        }
    }

    @Test
    void a_disconnect_in_place_of_the_answer_ends_the_authentication_without_connack()
            throws Exception {
        // Arrange: room for one connection that waits for the broker to accept its CONNECT.
        var asked = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = scripted((clientId, number, _) -> {
            asked.add(clientId + " " + number);
            return (clientId.equals("leaving"))
                    ? InitialStep.challenge()
                    : InitialStep.accept(Authenticator.Scope.all());
        });
        try (BrokerServer broker = brokerWith(sut).maxAwaitingConnect(1).start(loopback())) {
            try (RawSession leaving = RawSession.open(broker.port(), MqttVersion.V5)) {
                leaving.send(connect("leaving", null));
                leaving.expect(Packet.Auth.class);
                // Act
                leaving.send(new Packet.Disconnect(ReasonCode.SUCCESS, EMPTY));
                // Assert
                leaving.expectClosed();
            }
            // Assert: the place waits for the next client, and the application heard no more of
            // the one that left.
            try (RawSession next = authenticated(broker.port(), "next")) {
                next.ping();
            }
            assertThat(asked).containsExactly("leaving 1", "next 1");
        }
    }

    @Test
    void a_client_that_leaves_in_place_of_its_answer_frees_its_place() throws Exception {
        // Arrange: room for one connection that waits for the broker to accept its CONNECT.
        var asked = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = scripted((clientId, number, _) -> {
            asked.add(clientId + " " + number);
            return (clientId.equals("leaving"))
                    ? InitialStep.challenge()
                    : InitialStep.accept(Authenticator.Scope.all());
        });
        try (BrokerServer broker = brokerWith(sut).maxAwaitingConnect(1).start(loopback())) {
            // Act: the client closes its connection once it has the broker's AUTH.
            try (RawSession leaving = RawSession.open(broker.port(), MqttVersion.V5)) {
                leaving.send(connect("leaving", null));
                leaving.expect(Packet.Auth.class);
            }
            // Assert: the place waits for the next client long before the deadline of the one
            // that left, and the application heard no more of that one.
            try (RawSession next = authenticated(broker.port(), "next")) {
                next.ping();
            }
            assertThat(asked).containsExactly("leaving 1", "next 1");
        }
    }

    @Test
    void a_client_that_leaves_while_a_challenging_step_runs_frees_its_place_after_the_step()
            throws Exception {
        // Arrange: room for one connection that waits for the broker to accept its CONNECT, and
        // a step that challenges the client once the test lets it go.
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var asked = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = scripted((clientId, number, _) -> {
            asked.add(clientId + " " + number);
            if (clientId.equals("leaving")) {
                running.countDown();
                release.await();
                return InitialStep.challenge();
            }
            return InitialStep.accept(Authenticator.Scope.all());
        });
        try (BrokerServer broker = brokerWith(sut).maxAwaitingConnect(1).start(loopback())) {
            try (RawSession leaving = RawSession.open(broker.port(), MqttVersion.V5)) {
                leaving.send(connect("leaving", null));
                assertThat(running.await(5, SECONDS)).isTrue();
            }
            // Act: the step ends after the client has closed its connection.
            release.countDown();
            // Assert: the broker finds the client gone as it reads for the answer.
            try (RawSession next = authenticated(broker.port(), "next")) {
                next.ping();
            }
            assertThat(asked).containsExactly("leaving 1", "next 1");
        } finally {
            release.countDown();
        }
    }

    @Test
    void a_client_that_leaves_while_its_accepting_step_runs_is_accepted_and_then_found_gone()
            throws Exception {
        // Arrange: a client with a Will, whose second step accepts it once the test lets it go,
        // and another client that subscribes to the Will.
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthenticator sut = scripted((clientId, number, _) -> {
            if (!clientId.equals("leaving")) {
                return InitialStep.accept(Authenticator.Scope.all());
            }
            if (number == 1) {
                return InitialStep.challenge();
            }
            running.countDown();
            release.await();
            return InitialStep.accept(Authenticator.Scope.all());
        });
        var will = new Packet.Will(new Topic("wills"), bytes("gone"), AT_MOST_ONCE, false, EMPTY);
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession watcher = authenticated(broker.port(), "watcher")) {
            watcher.subscribe("wills", AT_MOST_ONCE);
            try (RawSession leaving = RawSession.open(broker.port(), MqttVersion.V5)) {
                leaving.send(connect("leaving", true, 0, will, null));
                leaving.expect(Packet.Auth.class);
                leaving.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
                assertThat(running.await(5, SECONDS)).isTrue();
            }
            // Act: the step ends after the client has closed its connection.
            release.countDown();
            // Assert: the broker accepted the client before it found it gone, as the Will tells.
            Packet.Publish published = watcher.expect(Packet.Publish.class);
            assertThat(published.topic()).isEqualTo(new Topic("wills"));
            assertThat(published.payload()).containsExactly(bytes("gone"));
        } finally {
            release.countDown();
        }
    }

    @Test
    void the_deadline_counts_from_the_connect_whatever_the_client_answers() throws Exception {
        // Arrange: an authentication that may take 100 ms, and never ends by itself.
        var timer = new BrokerDeadlineTest.ManualTimer();
        EnhancedAuthenticator sut = _ -> _ -> InitialStep.challenge();
        try (BrokerServer broker = brokerWith(sut)
                .authenticationTimeout(Duration.ofMillis(100))
                .scheduler(timer)
                .start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            client.send(connect("client", null));
            client.expect(Packet.Auth.class);
            timer.clock.advance(Duration.ofMillis(60));
            client.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            client.expect(Packet.Auth.class);
            // Act: 120 ms after the CONNECT, and 60 ms after the client's answer.
            timer.clock.advance(Duration.ofMillis(60));
            // Assert: the broker waits for the next answer no longer.
            assertThat(client.expect(Packet.ConnAck.class))
                    .isEqualTo(new Packet.ConnAck(false, ReasonCode.SERVER_UNAVAILABLE, EMPTY));
            client.expectClosed();
        }
    }

    @Test
    void the_deadline_refuses_a_client_whose_step_runs_and_drops_what_the_step_returns()
            throws Exception {
        // Arrange: an authentication that may take 100 ms. The first step accepts a persistent
        // session once the test lets it go, and later ones accept at once. The steps have one
        // thread, so that the step of a later client runs only once the broker has dealt with
        // what the first one returned.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var returned = new CountDownLatch(1);
        var first = new AtomicBoolean(true);
        var interrupted = new AtomicBoolean();
        EnhancedAuthenticator sut = _ -> _ -> {
            if (first.getAndSet(false)) {
                running.countDown();
                try {
                    release.await();
                } catch (InterruptedException _) {
                    interrupted.set(true);
                }
                returned.countDown();
            }
            return InitialStep.accept(Authenticator.Scope.all());
        };
        Packet.Connect persistent = connect(
                "kept",
                false,
                0,
                null,
                null,
                new Property.FourByteValue(PropertyId.SESSION_EXPIRY_INTERVAL, 60)
        );
        try (BrokerServer broker = brokerWith(sut)
                .maxAuthentications(1)
                .authenticationTimeout(Duration.ofMillis(100))
                .scheduler(timer)
                .start(loopback())) {
            try (RawSession late = RawSession.open(broker.port(), MqttVersion.V5)) {
                late.send(persistent);
                assertThat(running.await(5, SECONDS)).isTrue();
                // Act: the deadline passes while the step runs.
                timer.clock.advance(Duration.ofMillis(100));
                // Assert: the broker refuses the client without waiting for the step.
                assertThat(late.expect(Packet.ConnAck.class)).isEqualTo(
                        new Packet.ConnAck(false, ReasonCode.SERVER_UNAVAILABLE, EMPTY)
                );
                late.expectClosed();
            }
            // Act: the step accepts the client after the broker has refused it.
            release.countDown();
            assertThat(returned.await(5, SECONDS)).isTrue();
            // Assert: the broker left the step alone, and what it returned started no session
            // that a later client resumes.
            assertThat(interrupted).isFalse();
            try (RawSession later = RawSession.open(broker.port(), MqttVersion.V5)) {
                later.send(persistent);
                Packet.ConnAck connAck = later.expect(Packet.ConnAck.class);
                assertThat(connAck.reasonCode()).isEqualTo(ReasonCode.SUCCESS);
                assertThat(connAck.sessionPresent()).isFalse();
            }
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest(name = "a timer that comes {0} leaves {2} in the queue")
    @CsvSource({"in time, PT0S, 0", "a minute late, PT1M, 1"})
    void the_deadline_refuses_a_client_whose_step_waits_for_a_thread_without_asking_about_it(
            String description,
            Duration lateness,
            int left
    ) throws Exception {
        // Arrange: authentications that may take 100 ms, and one thread for their steps, which
        // the step of a first client holds until the test lets it go. The step of a second
        // client waits for the thread.
        var timer = new BrokerDeadlineTest.ManualTimer();
        timer.lateness = lateness;
        var arrivals = new Arrivals();
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var asked = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = scripted((clientId, _, _) -> {
            asked.add(clientId);
            if (clientId.equals("first")) {
                running.countDown();
                release.await();
            }
            return InitialStep.accept(Authenticator.Scope.all());
        });
        try (BrokerServer broker = brokerWith(sut)
                .maxAuthentications(1)
                .authenticationTimeout(Duration.ofMillis(100))
                .scheduler(timer)
                .beforeProcess(arrivals)
                .start(loopback());
                RawSession first = RawSession.open(broker.port(), MqttVersion.V5);
                RawSession waiting = RawSession.open(broker.port(), MqttVersion.V5)) {
            first.send(connect("first", null));
            arrivals.await();
            assertThat(running.await(5, SECONDS)).isTrue();
            waiting.send(connect("waiting", null));
            arrivals.await();
            await().atMost(WAIT).until(() -> broker.waitingSteps() == 1);
            // Act: the deadline of both passes.
            timer.clock.advance(Duration.ofMillis(100));
            // Assert: the timer that refuses the second client takes its step out of the queue.
            // Behind a late timer the step waits on, for the thread to find it too late.
            assertThat(broker.waitingSteps()).isEqualTo(left);
            // Act: the first step ends.
            release.countDown();
            // Assert: the broker refuses both, and asks the application about no client whose
            // deadline has passed: the next step that it runs is that of a later client.
            assertThat(waiting.expect(Packet.ConnAck.class))
                    .isEqualTo(new Packet.ConnAck(false, ReasonCode.SERVER_UNAVAILABLE, EMPTY));
            waiting.expectClosed();
            assertThat(first.expect(Packet.ConnAck.class))
                    .isEqualTo(new Packet.ConnAck(false, ReasonCode.SERVER_UNAVAILABLE, EMPTY));
            try (RawSession next = authenticated(broker.port(), "next")) {
                next.ping();
            }
            assertThat(asked).containsExactly("first", "next");
        } finally {
            release.countDown();
        }
    }

    @Test
    void an_answer_taken_up_as_its_deadline_passes_leaves_no_step_in_the_queue() throws Exception {
        // Arrange: authentications that may take 100 ms, with one thread for their steps and one
        // selector. The first step of a client challenges it, and the step of a second client
        // then holds the thread until the test lets it go. The deadline of both passes as the
        // selector takes up the first client's answer, before the answer has its step: the
        // refusal finds no step to take out of the queue, and the answer's step gets there after
        // it.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var arrivals = new Arrivals();
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthenticator sut = scripted((clientId, _, _) -> {
            if (clientId.equals("holding")) {
                running.countDown();
                release.await();
            }
            return InitialStep.challenge();
        });
        try (BrokerServer broker = brokerWith(sut)
                .maxAuthentications(1)
                .selectors(1)
                .authenticationTimeout(Duration.ofMillis(100))
                .scheduler(timer)
                .beforeProcess(packet -> {
                    if (packet instanceof Packet.Auth) {
                        timer.clock.advance(Duration.ofMillis(100));
                    }
                    arrivals.accept(packet);
                })
                .start(loopback());
                RawSession answering = RawSession.open(broker.port(), MqttVersion.V5);
                RawSession holding = RawSession.open(broker.port(), MqttVersion.V5);
                RawSession other = RawSession.open(broker.port(), MqttVersion.V5)) {
            answering.send(connect("answering", null));
            arrivals.await();
            answering.expect(Packet.Auth.class);
            holding.send(connect("holding", null));
            arrivals.await();
            assertThat(running.await(5, SECONDS)).isTrue();
            // Act
            answering.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            arrivals.await();
            // Assert: the broker refuses the client for its deadline. Once the selector has gone
            // on to the packet of another client, which names no method and so has no step, the
            // refused connection has ended, and its step has left the queue with it.
            assertThat(answering.expect(Packet.ConnAck.class))
                    .isEqualTo(new Packet.ConnAck(false, ReasonCode.SERVER_UNAVAILABLE, EMPTY));
            other.send(connectV5("other", true, 0, 0));
            arrivals.await();
            assertThat(broker.waitingSteps()).isZero();
        } finally {
            release.countDown();
        }
    }

    static Stream<Arguments> lateAnswers() {
        PacketCodec codec = PacketCodec.of(MqttVersion.V5);
        return Stream.of(
                Arguments.of(
                        "an AUTH that continues the authentication",
                        codec.encode(auth(ReasonCode.CONTINUE_AUTHENTICATION, null))
                ),
                Arguments.of(
                        "an AUTH above the limit of a CONNECT",
                        codec.encode(auth(ReasonCode.CONTINUE_AUTHENTICATION, new byte[64]))
                )
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("lateAnswers")
    void an_answer_after_the_deadline_is_too_late_even_if_the_timer_comes_late(
            String description,
            byte[] sent
    ) throws Exception {
        // Arrange: authentications that may take 100 ms, a timer that runs its tasks a minute
        // late, and one thread for the steps. The first step of a client challenges it, and the
        // step of a second client then holds the thread until the test lets it go. The broker
        // takes 64 bytes as a CONNECT.
        var timer = new BrokerDeadlineTest.ManualTimer();
        timer.lateness = Duration.ofMinutes(1);
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthenticator sut = scripted((clientId, _, _) -> {
            if (clientId.equals("holding")) {
                running.countDown();
                release.await();
            }
            return InitialStep.challenge();
        });
        try (BrokerServer broker = brokerWith(sut)
                .maxAuthentications(1)
                .maxConnectSize(64)
                .authenticationTimeout(Duration.ofMillis(100))
                .scheduler(timer)
                .start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5);
                RawSession holding = RawSession.open(broker.port(), MqttVersion.V5)) {
            client.send(connect("client", null));
            client.expect(Packet.Auth.class);
            holding.send(connect("holding", null));
            assertThat(running.await(5, SECONDS)).isTrue();
            // Act: the deadline passes, and then the client answers.
            timer.clock.advance(Duration.ofMillis(100));
            client.sendRaw(sent);
            // Assert: the broker refuses the client for the deadline, whatever the answer was,
            // and waits neither for the timer nor for the thread that a step for the answer
            // would need.
            assertThat(client.expect(Packet.ConnAck.class))
                    .isEqualTo(new Packet.ConnAck(false, ReasonCode.SERVER_UNAVAILABLE, EMPTY));
            client.expectClosed();
        } finally {
            release.countDown();
        }
    }

    static Stream<Arguments> lateResults() {
        return Stream.of(
                Arguments.of("a challenge", InitialStep.challenge()),
                Arguments.of("an acceptance", InitialStep.accept(Authenticator.Scope.all())),
                Arguments.of("a refusal", InitialStep.refuseBadCredentials())
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("lateResults")
    void a_step_that_ends_after_the_deadline_is_too_late_even_if_the_timer_comes_late(
            String description,
            InitialStep result
    ) throws Exception {
        // Arrange: an authentication that may take 100 ms, a timer that runs its tasks a minute
        // late, as a busy one might, and a step that ends once the test lets it go.
        var timer = new BrokerDeadlineTest.ManualTimer();
        timer.lateness = Duration.ofMinutes(1);
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthenticator sut = _ -> _ -> {
            running.countDown();
            release.await();
            return result;
        };
        try (BrokerServer broker = brokerWith(sut)
                .authenticationTimeout(Duration.ofMillis(100))
                .scheduler(timer)
                .start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            client.send(connect("client", null));
            assertThat(running.await(5, SECONDS)).isTrue();
            // Act: the deadline passes, and then the step ends.
            timer.clock.advance(Duration.ofMillis(100));
            release.countDown();
            // Assert: the broker refuses the client for the deadline, whatever the step returned.
            assertThat(client.expect(Packet.ConnAck.class))
                    .isEqualTo(new Packet.ConnAck(false, ReasonCode.SERVER_UNAVAILABLE, EMPTY));
            client.expectClosed();
        } finally {
            release.countDown();
        }
    }

    @Test
    void the_keep_alive_counts_from_the_acceptance() throws Exception {
        // Arrange: a client with a keep-alive of 2 seconds, which answers the broker's AUTH after
        // 4, longer than the one and a half keep-alives within which the broker must hear from a
        // client.
        var timer = new BrokerDeadlineTest.ManualTimer();
        EnhancedAuthenticator sut = scripted((_, number, _) -> (number == 1)
                ? InitialStep.challenge()
                : InitialStep.accept(Authenticator.Scope.all()));
        try (BrokerServer broker = brokerWith(sut).scheduler(timer).start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            client.send(connect("slow", true, 2, null, null));
            client.expect(Packet.Auth.class);
            timer.clock.advance(Duration.ofSeconds(4));
            // Act
            client.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            assertThat(client.expect(Packet.ConnAck.class).reasonCode())
                    .isEqualTo(ReasonCode.SUCCESS);
            timer.clock.advance(Duration.ofSeconds(2));
            // Assert
            client.ping();
        }
    }

    @Test
    void a_shutdown_refuses_the_clients_whose_authentication_goes_on() throws Exception {
        // Arrange: one thread for the steps. One client has yet to answer the broker's AUTH, the
        // step of a second holds the thread until the test lets it go, and the step of a third
        // waits for the thread. The one selector takes up the CONNECT of a fourth after it has
        // put the step of the third into the queue.
        var arrivals = new Arrivals();
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var asked = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = scripted((clientId, _, _) -> {
            asked.add(clientId);
            if (clientId.equals("answering")) {
                return InitialStep.challenge();
            }
            running.countDown();
            release.await();
            return InitialStep.accept(Authenticator.Scope.all());
        });
        try (BrokerServer broker = brokerWith(sut)
                .maxAuthentications(1)
                .selectors(1)
                .beforeProcess(arrivals)
                .start(loopback());
                RawSession answering = RawSession.open(broker.port(), MqttVersion.V5);
                RawSession stepRunning = RawSession.open(broker.port(), MqttVersion.V5);
                RawSession stepWaiting = RawSession.open(broker.port(), MqttVersion.V5);
                RawSession last = RawSession.open(broker.port(), MqttVersion.V5)) {
            answering.send(connect("answering", null));
            arrivals.await();
            answering.expect(Packet.Auth.class);
            stepRunning.send(connect("running", null));
            arrivals.await();
            assertThat(running.await(5, SECONDS)).isTrue();
            stepWaiting.send(connect("waiting", null));
            arrivals.await();
            last.send(connect("last", null));
            arrivals.await();
            // Act
            var delivered = new CompletableFuture<Boolean>();
            Thread.ofPlatform().start(() -> delivered.complete(broker.shutdown(WAIT)));
            // Assert: the broker refuses each of them as unavailable, and asks the application
            // about none of them any more.
            for (RawSession client : List.of(answering, stepRunning, stepWaiting, last)) {
                assertThat(client.expect(Packet.ConnAck.class)).isEqualTo(
                        new Packet.ConnAck(false, ReasonCode.SERVER_UNAVAILABLE, EMPTY)
                );
                client.expectClosed();
                client.close();
            }
            assertThat(delivered).succeedsWithin(WAIT).isEqualTo(true);
            assertThat(asked).containsExactly("answering", "running");
        } finally {
            release.countDown();
        }
    }

    @Test
    @SuppressWarnings("try") // The explicit close is what the test is about.
    void closing_the_broker_interrupts_a_step_and_its_end_waits_for_it() throws Exception {
        // Arrange: a step that does not stop for the interrupt until the test lets it go.
        var running = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthenticator sut = _ -> _ -> {
            running.countDown();
            while (true) {
                try {
                    release.await();
                    return InitialStep.accept(Authenticator.Scope.all());
                } catch (InterruptedException _) {
                    interrupted.countDown();
                }
            }
        };
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            client.send(connect("waiting", null));
            assertThat(running.await(5, SECONDS)).isTrue();
            // Act
            broker.close();
            // Assert: the end does not come while the step runs, however long the rest of the
            // broker has had to end.
            assertThat(interrupted.await(5, SECONDS)).isTrue();
            assertThat(broker.terminated()).failsWithin(Duration.ofMillis(300));
            release.countDown();
            assertThat(broker.terminated()).succeedsWithin(WAIT);
        } finally {
            release.countDown();
        }
    }

    @Test
    void steps_that_continue_an_authentication_run_before_those_that_begin_one() throws Exception {
        // Arrange: one thread for the steps. Two clients have yet to answer the broker's AUTH,
        // and the first step of a third holds the thread until the test lets it go.
        var arrivals = new Arrivals();
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var asked = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = scripted((clientId, number, _) -> {
            asked.add(clientId + " " + number);
            if (clientId.equals("holding")) {
                running.countDown();
                release.await();
            }
            return (clientId.startsWith("answering") && number == 1)
                    ? InitialStep.challenge()
                    : InitialStep.accept(Authenticator.Scope.all());
        });
        try (BrokerServer broker = brokerWith(sut)
                .maxAuthentications(1)
                .selectors(1)
                .beforeProcess(arrivals)
                .start(loopback());
                RawSession answering1 = RawSession.open(broker.port(), MqttVersion.V5);
                RawSession answering2 = RawSession.open(broker.port(), MqttVersion.V5);
                RawSession holding = RawSession.open(broker.port(), MqttVersion.V5);
                RawSession beginning1 = RawSession.open(broker.port(), MqttVersion.V5);
                RawSession beginning2 = RawSession.open(broker.port(), MqttVersion.V5);
                RawSession last = RawSession.open(broker.port(), MqttVersion.V5)) {
            answering1.send(connect("answering-1", null));
            arrivals.await();
            answering1.expect(Packet.Auth.class);
            answering2.send(connect("answering-2", null));
            arrivals.await();
            answering2.expect(Packet.Auth.class);
            holding.send(connect("holding", null));
            arrivals.await();
            assertThat(running.await(5, SECONDS)).isTrue();
            // Act: steps of the two kinds come by turns, each after the one selector has put the
            // step before it into the queue, and then the thread is free. The step of the last
            // client stands for no kind: its CONNECT tells that the step before it is in the
            // queue.
            beginning1.send(connect("beginning-1", null));
            arrivals.await();
            answering1.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            arrivals.await();
            beginning2.send(connect("beginning-2", null));
            arrivals.await();
            answering2.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            arrivals.await();
            last.send(connect("last", null));
            arrivals.await();
            release.countDown();
            // Assert: the steps that continue run first, and the steps of each kind in the order
            // in which they came.
            for (RawSession client : List.of(
                    holding, answering1, answering2, beginning1, beginning2, last
            )) {
                assertThat(client.expect(Packet.ConnAck.class).reasonCode())
                        .isEqualTo(ReasonCode.SUCCESS);
            }
            assertThat(asked).containsExactly(
                    "answering-1 1",
                    "answering-2 1",
                    "holding 1",
                    "answering-1 2",
                    "answering-2 2",
                    "beginning-1 1",
                    "beginning-2 1",
                    "last 1"
            );
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest(name = "steps held: {0}")
    @ValueSource(booleans = {true, false})
    void steps_and_decisions_do_not_wait_for_each_other(boolean stepsHeld) throws Exception {
        // Arrange: one thread for the steps and one for the decisions of the authenticator.
        // What is asked about the client "held" holds its thread until the test lets it go.
        var holding = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        Authenticator authenticator = request -> {
            if (request.clientId().equals("held")) {
                holding.countDown();
                release.await();
            }
            return Authenticator.Decision.accept(Authenticator.Scope.all());
        };
        EnhancedAuthenticator sut = scripted((clientId, _, _) -> {
            if (clientId.equals("held")) {
                holding.countDown();
                release.await();
            }
            return InitialStep.accept(Authenticator.Scope.all());
        });
        try (BrokerServer broker = brokerWith(sut)
                .authenticator(authenticator)
                .maxAuthentications(1)
                .start(loopback());
                RawSession held = RawSession.open(broker.port(), MqttVersion.V5);
                RawSession other = RawSession.open(broker.port(), MqttVersion.V5)) {
            held.send(stepsHeld ? connect("held", null) : connectV5("held", true, 0, 0));
            assertThat(holding.await(5, SECONDS)).isTrue();
            try {
                // Act: a client for the other threads.
                other.send(stepsHeld ? connectV5("other", true, 0, 0) : connect("other", null));
                // Assert
                assertThat(other.expect(Packet.ConnAck.class).reasonCode())
                        .isEqualTo(ReasonCode.SUCCESS);
            } finally {
                release.countDown();
            }
            assertThat(held.expect(Packet.ConnAck.class).reasonCode())
                    .isEqualTo(ReasonCode.SUCCESS);
        }
    }

    @Test
    void authentication_data_reaches_no_log() throws Exception {
        // Arrange: every log of the broker records at its finest level. The authenticator
        // accepts one client after a challenge, refuses a second after one, and fails for a
        // third; a fourth answers the challenge with a packet that refuses it.
        byte[] fromClient = bytes("client-proof-7c1d");
        byte[] fromBroker = bytes("broker-proof-93ab");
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
        EnhancedAuthenticator sut = scripted((clientId, number, _) -> {
            if (clientId.equals("failing")) {
                throw new IllegalStateException("the accounts are out of reach");
            }
            if (number == 1) {
                return InitialStep.challenge(fromBroker);
            }
            return clientId.equals("refused")
                    ? InitialStep.refuseBadCredentials()
                    : InitialStep.accept(Authenticator.Scope.all()).withData(fromBroker);
        });
        Logger hato = Logger.getLogger("org.mqtt4j.hato");
        Level previousLevel = hato.getLevel();
        boolean previousParents = hato.getUseParentHandlers();
        hato.addHandler(handler);
        hato.setUseParentHandlers(false);
        hato.setLevel(Level.ALL);
        try {
            assertThat(Log.awaitLevels(WAIT)).isTrue();
            try (BrokerServer broker = brokerWith(sut).start(loopback())) {
                for (String clientId : List.of("accepted", "refused", "failing", "confused")) {
                    try (RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
                        // Act
                        client.send(connect(clientId, fromClient));
                        if (client.expect(Packet.class) instanceof Packet.Auth) {
                            String named = clientId.equals("confused") ? "OTHER" : METHOD;
                            client.send(new Packet.Auth(
                                    ReasonCode.CONTINUE_AUTHENTICATION,
                                    authentication(named, fromClient)
                            ));
                            client.expect(Packet.ConnAck.class);
                        }
                    }
                }
            }
            // The handler stays until it has what the broker logged.
            assertThat(Log.awaitWritten(WAIT)).isTrue();
        } finally {
            // Whatever failed above, the tests that follow get the logger as it was.
            hato.removeHandler(handler);
            hato.setLevel(previousLevel);
            hato.setUseParentHandlers(previousParents);
        }

        // Assert: the logs saw the refusals and the failure, and none of the data in any form.
        var formatter = new SimpleFormatter();
        HexFormat hex = HexFormat.of();
        assertThat(records).extracting(formatter::format)
                .anySatisfy(text -> assertThat(text).contains("refused"))
                .anySatisfy(text -> assertThat(text).contains("could not authenticate"))
                .allSatisfy(text -> assertThat(text).doesNotContain(
                        new String(fromClient, UTF_8),
                        hex.formatHex(fromClient),
                        Arrays.toString(fromClient),
                        new String(fromBroker, UTF_8),
                        hex.formatHex(fromBroker),
                        Arrays.toString(fromBroker)
                ));
    }

    @Test
    void a_client_in_the_same_jvm_authenticates_in_steps_too() throws Exception {
        // Arrange: a method of two steps, and the link of a client in the broker's JVM, which
        // passes its packets to the broker as they are.
        var heard = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = scripted((_, number, data) -> {
            heard.add(text(data));
            return (number == 1)
                    ? InitialStep.challenge(bytes("challenge"))
                    : InitialStep.accept(Authenticator.Scope.all()).withData(bytes("proof"));
        });
        try (BrokerServer broker = brokerWith(sut).start(loopback())) {
            var link = new InprocLink();
            requireNonNull(InprocBrokers.find(broker.name())).connect(link);
            assertThat(link.awaitAnswer(SECONDS.toNanos(5))).isTrue();
            // Act
            link.send(item(connect("client", bytes("hello"))));
            Packet challenge = received(link);
            link.send(item(auth(ReasonCode.CONTINUE_AUTHENTICATION, bytes("answer"))));
            Packet answer = received(link);
            // Assert
            assertThat(challenge)
                    .isEqualTo(auth(ReasonCode.CONTINUE_AUTHENTICATION, bytes("challenge")));
            assertThat(answer).isInstanceOfSatisfying(Packet.ConnAck.class, connAck -> {
                assertThat(connAck.reasonCode()).isEqualTo(ReasonCode.SUCCESS);
                assertThat(connAck.properties().entries())
                        .containsAll(authentication(METHOD, bytes("proof")).entries());
            });
            assertThat(heard).containsExactly("hello", "answer");
            link.endClient();
        }
    }

    // One step of the exchange of the client `clientId`: its `number` in the exchange, from 1,
    // and the authentication data that the client sent for it.
    private interface Script {

        InitialStep step(String clientId, int number, byte @Nullable [] data) throws Exception;
    }

    // An enhanced authenticator whose exchanges take each of their steps from `script`.
    private static EnhancedAuthenticator scripted(Script script) {
        return request -> {
            // The broker runs the steps of an exchange one after the other.
            var numbers = new ArrayList<Integer>();
            return input -> {
                numbers.add(numbers.size() + 1);
                return script.step(request.clientId(), numbers.size(), input.data().orElse(null));
            };
        };
    }

    // What an authenticator that breaks its contract returns.
    @SuppressWarnings("NullAway")
    static <T> T nothing() {
        return null;
    }

    // A broker whose clients authenticate with `sut` when they name the method of the tests.
    static BrokerServer.Builder brokerWith(EnhancedAuthenticator sut) {
        return BrokerServer.builder().enhancedAuthenticator(METHOD, sut);
    }

    // A client `clientId` that the broker on `port` has accepted, after as many AUTHs with the
    // method of the tests as its authenticator asked for.
    static RawSession authenticated(int port, String clientId) throws Exception {
        RawSession session = RawSession.open(port, MqttVersion.V5);
        try {
            session.send(connect(clientId, null));
            while (true) {
                Packet answer = session.expect(Packet.class);
                if (answer instanceof Packet.ConnAck connAck) {
                    assertThat(connAck.reasonCode()).isEqualTo(ReasonCode.SUCCESS);
                    return session;
                }
                assertThat(answer).isInstanceOf(Packet.Auth.class);
                session.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            }
        } catch (Exception | AssertionError failure) {
            session.close();
            throw failure;
        }
    }

    // An MQTT 5.0 CONNECT of `clientId` for a clean session without a keep-alive, which names the
    // method of the tests, with `data` for its authentication data unless null, and `more`.
    static Packet.Connect connect(
            String clientId,
            byte @Nullable [] data,
            Property... more
    ) {
        return connect(clientId, true, 0, null, data, more);
    }

    // An MQTT 5.0 CONNECT of `clientId` that names the method of the tests, with `data` for its
    // authentication data unless null, and `more`.
    static Packet.Connect connect(
            String clientId,
            boolean cleanStart,
            int keepAlive,
            Packet.@Nullable Will will,
            byte @Nullable [] data,
            Property... more
    ) {
        var properties = new ArrayList<>(authentication(METHOD, data).entries());
        properties.addAll(List.of(more));
        return new Packet.Connect(
                clientId,
                MqttVersion.V5,
                cleanStart,
                keepAlive,
                will,
                null,
                null,
                new Properties(properties)
        );
    }

    // `packet` as a client in the broker's JVM passes it, with the size that it has on the wire.
    static InprocLink.Item item(Packet packet) {
        return new InprocLink.Item(packet, PacketCodec.of(MqttVersion.V5).size(packet));
    }

    // Passes `packet` to the broker over `link`, as a client in the broker's JVM that waits for
    // room in the link.
    private static void pass(InprocLink link, Packet packet) {
        InprocLink.Item item = item(packet);
        while (!link.send(item) && !link.brokerEnded()) {
            link.awaitRoom(item.size());
        }
    }

    // The next packet that the broker passes over `link`.
    static Packet received(InprocLink link) {
        return await().atMost(WAIT).until(link::receive, Objects::nonNull).packet();
    }

    // Tells the test of each packet that a selector of the broker takes up. A broker with one
    // selector takes up a packet once it is done with the one before, whatever connections the
    // two came on: with a CONNECT or an AUTH of a first authentication, once the step for it is
    // in the queue of the steps or on a thread.
    private static final class Arrivals implements Consumer<Packet> {

        private final BlockingQueue<Packet> taken = new LinkedBlockingQueue<>();

        @Override
        public void accept(Packet packet) {
            taken.add(packet);
        }

        // Waits until the broker has taken up one more packet.
        void await() throws InterruptedException {
            assertThat(taken.poll(5, SECONDS)).isNotNull();
        }
    }

    // An AUTH with `reasonCode` that names the method of the tests, with `data` unless null.
    static Packet.Auth auth(ReasonCode reasonCode, byte @Nullable [] data) {
        return new Packet.Auth(reasonCode, authentication(METHOD, data));
    }

    // The properties that name `method`, with `data` for the authentication data unless null.
    static Properties authentication(String method, byte @Nullable [] data) {
        var properties = new ArrayList<Property>();
        properties.add(new Property.StringValue(PropertyId.AUTHENTICATION_METHOD, method));
        if (data != null) {
            properties.add(new Property.BinaryValue(PropertyId.AUTHENTICATION_DATA, data));
        }
        return new Properties(properties);
    }

    static Property maximumPacketSize(int bytes) {
        return new Property.FourByteValue(PropertyId.MAXIMUM_PACKET_SIZE, bytes);
    }

    static byte[] bytes(String text) {
        return text.getBytes(UTF_8);
    }

    static String text(byte @Nullable [] data) {
        return (data == null) ? "no data" : new String(data, UTF_8);
    }

    static InetSocketAddress loopback() {
        return new InetSocketAddress(InetAddress.getLoopbackAddress(), 0);
    }
}
