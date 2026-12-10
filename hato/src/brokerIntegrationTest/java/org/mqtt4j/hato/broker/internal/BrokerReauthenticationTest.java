package org.mqtt4j.hato.broker.internal;

import java.io.ByteArrayOutputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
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
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import org.mqtt4j.hato.MqttVersion;
import org.mqtt4j.hato.ReasonCode;
import org.mqtt4j.hato.Topic;
import org.mqtt4j.hato.TopicFilter;
import org.mqtt4j.hato.broker.Authenticator;
import org.mqtt4j.hato.broker.BrokerListener;
import org.mqtt4j.hato.broker.BrokerListener.DisconnectReason;
import org.mqtt4j.hato.broker.EnhancedAuthenticator;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.InitialStep;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.Reauthentication;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.RenewalStep;
import org.mqtt4j.hato.internal.concurrent.Timer;
import org.mqtt4j.hato.internal.inproc.InprocBrokers;
import org.mqtt4j.hato.internal.inproc.InprocLink;
import org.mqtt4j.hato.internal.log.Log;
import org.mqtt4j.hato.internal.protocol.Packet;
import org.mqtt4j.hato.internal.protocol.PacketCodec;
import org.mqtt4j.hato.internal.protocol.Property;
import org.mqtt4j.hato.internal.protocol.PropertyId;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mqtt4j.hato.Qos.AT_LEAST_ONCE;
import static org.mqtt4j.hato.Qos.AT_MOST_ONCE;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.METHOD;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.auth;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.authenticated;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.authentication;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.brokerWith;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.bytes;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.connect;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.item;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.loopback;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.maximumPacketSize;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.nothing;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.received;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.text;
import static org.mqtt4j.hato.broker.internal.RawSession.publication;
import static org.mqtt4j.hato.broker.internal.RawSession.subscription;
import static org.mqtt4j.hato.internal.protocol.Properties.EMPTY;

/// The re-authentication of a client on a connection that the broker accepted with an enhanced
/// authenticator: which AUTH of the client begins or continues one, how each result of a step
/// answers the client, what the connection does meanwhile, the time that the client has for its
/// answer, the threads that the steps run on, and what the end of the connection does to it.
class BrokerReauthenticationTest {

    private static final Duration WAIT = Duration.ofSeconds(5);

    // How long the brokers of the tests with a clock of their own wait for a client's answer.
    private static final Duration ANSWER_TIME = Duration.ofSeconds(10);

    // Why connections ended, as the broker's listener heard it, in the order of its calls.
    private final BlockingQueue<DisconnectReason> ended = new LinkedBlockingQueue<>();

    private final BrokerListener listener = new BrokerListener() {
        @Override
        public void onDisconnected(Connection connection, DisconnectReason reason) {
            ended.add(reason);
        }
    };

    @Test
    void a_re_authentication_goes_step_by_step_until_the_broker_s_auth_ends_it() throws Exception {
        // Arrange: a method of three steps, whose second challenge has no data and whose last
        // step has data of its own.
        var heard = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = renewing((_, number, data) -> {
            heard.add(text(data));
            return switch (number) {
                case 1 -> RenewalStep.challenge(bytes("challenge"));
                case 2 -> RenewalStep.challenge();
                default -> RenewalStep.renewed().withData(bytes("proof"));
            };
        });
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            // Act
            client.send(auth(ReasonCode.RE_AUTHENTICATE, bytes("again")));
            Packet.Auth first = client.expect(Packet.Auth.class);
            client.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, bytes("answer")));
            Packet.Auth second = client.expect(Packet.Auth.class);
            client.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            Packet.Auth last = client.expect(Packet.Auth.class);
            // Assert: each AUTH of the broker names the method and carries the data of its step,
            // each step has what the client sent for it, and the connection goes on.
            assertThat(first)
                    .isEqualTo(auth(ReasonCode.CONTINUE_AUTHENTICATION, bytes("challenge")));
            assertThat(second).isEqualTo(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            assertThat(last).isEqualTo(auth(ReasonCode.SUCCESS, bytes("proof")));
            assertThat(heard).containsExactly("again", "answer", "no data");
            client.ping();
        }
    }

    @Test
    void a_client_authenticates_again_as_often_as_it_asks() throws Exception {
        // Arrange: a method of one step. More re-authentications follow each other than a
        // connection keeps room for answers.
        var asked = new CopyOnWriteArrayList<Integer>();
        EnhancedAuthenticator sut = renewing((_, number, _) -> {
            asked.add(number);
            return RenewalStep.renewed();
        });
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            for (int count = 1; count <= 130; count++) {
                // Act
                client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
                // Assert
                assertThat(client.expect(Packet.Auth.class))
                        .as("the answer to re-authentication %s", count)
                        .isEqualTo(auth(ReasonCode.SUCCESS, null));
            }
            // Each of them was an exchange of its own, which began with its first step.
            assertThat(asked).hasSize(130).containsOnly(1);
            client.ping();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("unexpected")
    void an_auth_that_neither_begins_nor_continues_a_re_authentication_breaks_the_protocol(
            String name,
            byte[] packet
    ) throws Exception {
        // Arrange: a client whose connection could authenticate again, and does not now.
        var asked = new AtomicInteger();
        EnhancedAuthenticator sut = renewing((_, _, _) -> {
            asked.incrementAndGet();
            return RenewalStep.renewed();
        });
        try (BrokerServer broker = brokerWith(sut).listener(listener).start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            // Act
            client.sendRaw(packet);
            // Assert
            assertThat(client.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.PROTOCOL_ERROR, EMPTY));
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.PROTOCOL_ERROR);
            assertThat(asked).hasValue(0);
        }
    }

    private static Stream<Arguments> unexpected() {
        PacketCodec codec = PacketCodec.of(MqttVersion.V5);
        return Stream.of(
                // The codec of the tests writes no such packet: Re-authenticate and no property.
                Arguments.of(
                        "a request without a method",
                        new byte[] {(byte) 0xf0, 0x02, 0x19, 0x00}
                ),
                Arguments.of(
                        "a request with another method",
                        codec.encode(new Packet.Auth(
                                ReasonCode.RE_AUTHENTICATE,
                                authentication("OTHER", null)
                        ))
                ),
                Arguments.of(
                        "an AUTH with Success",
                        codec.encode(auth(ReasonCode.SUCCESS, null))
                ),
                Arguments.of(
                        "an answer to nothing",
                        codec.encode(auth(ReasonCode.CONTINUE_AUTHENTICATION, null))
                )
        );
    }

    @Test
    void an_auth_on_a_connection_accepted_without_a_method_breaks_the_protocol()
            throws Exception {
        // Arrange: a broker with an authenticator of each kind, and a client that named no
        // method as it connected.
        var asked = new AtomicInteger();
        EnhancedAuthenticator sut = renewing((_, _, _) -> {
            asked.incrementAndGet();
            return RenewalStep.renewed();
        });
        try (BrokerServer broker = brokerWith(sut)
                .authenticator(_ -> Authenticator.Decision.accept(Authenticator.Scope.all()))
                .start(loopback());
                RawSession client = RawSession.connectedV5(broker.port(), "robot")) {
            // Act
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            // Assert
            assertThat(client.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.PROTOCOL_ERROR, EMPTY));
            client.expectClosed();
            assertThat(asked).hasValue(0);
        }
    }

    @Test
    void a_request_on_a_connection_without_a_way_to_authenticate_again_is_refused()
            throws Exception {
        // Arrange: an authenticator whose accepting step gives the connection no way to
        // authenticate again.
        EnhancedAuthenticator sut = _ -> _ -> InitialStep.accept(Authenticator.Scope.all());
        try (BrokerServer broker = brokerWith(sut).listener(listener).start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            // Act
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            // Assert
            assertThat(client.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.NOT_AUTHORIZED, EMPTY));
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.REAUTHENTICATION_REFUSED);
        }
    }

    @Test
    void a_request_with_another_method_breaks_the_protocol_whatever_the_connection_can_do()
            throws Exception {
        // Arrange: an authenticator whose accepting step gives the connection no way to
        // authenticate again.
        EnhancedAuthenticator sut = _ -> _ -> InitialStep.accept(Authenticator.Scope.all());
        try (BrokerServer broker = brokerWith(sut).listener(listener).start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            // Act
            client.send(new Packet.Auth(
                    ReasonCode.RE_AUTHENTICATE,
                    authentication("OTHER", null)
            ));
            // Assert
            assertThat(client.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.PROTOCOL_ERROR, EMPTY));
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.PROTOCOL_ERROR);
        }
    }

    @ParameterizedTest
    @EnumSource(value = ReasonCode.class, names = {"RE_AUTHENTICATE", "CONTINUE_AUTHENTICATION"})
    void an_auth_while_a_step_runs_breaks_the_protocol(ReasonCode reasonCode) throws Exception {
        // Arrange: a step that runs until the test lets it go.
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var asked = new AtomicInteger();
        EnhancedAuthenticator sut = renewing((_, _, _) -> {
            asked.incrementAndGet();
            running.countDown();
            release.await();
            return RenewalStep.renewed();
        });
        try (BrokerServer broker = brokerWith(sut).listener(listener).start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(running.await(5, SECONDS)).isTrue();
            // Act: the client asks again, or answers what the broker has not sent.
            client.send(auth(reasonCode, null));
            // Assert
            assertThat(client.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.PROTOCOL_ERROR, EMPTY));
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.PROTOCOL_ERROR);
            assertThat(asked).hasValue(1);
        } finally {
            release.countDown();
        }
    }

    @Test
    void a_request_before_the_end_of_a_re_authentication_breaks_the_protocol() throws Exception {
        // Arrange: one thread for the steps. The only step of the client "robot" holds the
        // thread until the test lets it go, and then renews. The session of
        // that client stops before a PINGREQ until the test lets it go on, so that the result
        // of the step waits behind the PINGREQ in its order, ahead of what the client sends
        // next. The step of a second client tells when the thread is done with the first step,
        // and the publication of the client "robot" tells when the selector is done with the
        // AUTH that the client sent before it.
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var threadFree = new CountDownLatch(1);
        var atRequest = new CountDownLatch(1);
        var pastRequest = new CountDownLatch(1);
        var taken = new LinkedBlockingQueue<Packet>();
        var asked = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = renewing((clientId, number, _) -> {
            asked.add(clientId + " " + number);
            if (clientId.equals("witness")) {
                threadFree.countDown();
                return RenewalStep.renewed();
            }
            running.countDown();
            release.await();
            return RenewalStep.renewed();
        });
        try (BrokerServer broker = brokerWith(sut)
                .maxAuthentications(1)
                .listener(listener)
                .beforeProcess(packet -> {
                    if (packet instanceof Packet.Publish) {
                        taken.add(packet);
                    }
                })
                .beforeHandle(packet -> {
                    if (packet instanceof Packet.PingReq) {
                        atRequest.countDown();
                        awaitUninterruptibly(pastRequest);
                    }
                })
                .start(loopback());
                RawSession client = authenticated(broker.port(), "robot");
                RawSession witness = authenticated(broker.port(), "witness")) {
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(running.await(5, SECONDS)).isTrue();
            client.send(new Packet.PingReq());
            assertThat(atRequest.await(5, SECONDS)).isTrue();
            witness.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            await().atMost(WAIT).until(() -> broker.waitingRenewals() == 1);
            release.countDown();
            assertThat(threadFree.await(5, SECONDS)).isTrue();
            // Act: the client asks again before the broker has sent the AUTH that ends its
            // re-authentication.
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            client.send(publication("marker", "1", AT_MOST_ONCE, 0));
            assertThat(taken.poll(5, SECONDS)).isNotNull();
            pastRequest.countDown();
            // Assert: the request breaks the protocol, though the re-authentication has ended
            // by the time the session comes to it.
            client.expect(Packet.PingResp.class);
            assertThat(client.expect(Packet.Auth.class))
                    .isEqualTo(auth(ReasonCode.SUCCESS, null));
            assertThat(client.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.PROTOCOL_ERROR, EMPTY));
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.PROTOCOL_ERROR);
            assertThat(asked).containsExactly("robot 1", "witness 1");
        } finally {
            release.countDown();
            pastRequest.countDown();
        }
    }

    @Test
    void a_request_instead_of_the_answer_that_the_broker_waits_for_breaks_the_protocol()
            throws Exception {
        // Arrange: a method that challenges the client.
        var asked = new AtomicInteger();
        EnhancedAuthenticator sut = renewing((_, _, _) -> {
            asked.incrementAndGet();
            return RenewalStep.challenge();
        });
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            client.expect(Packet.Auth.class);
            // Act
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            // Assert
            assertThat(client.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.PROTOCOL_ERROR, EMPTY));
            client.expectClosed();
            assertThat(asked).hasValue(1);
        }
    }

    @Test
    void an_auth_that_came_before_the_broker_s_auth_does_not_answer_it() throws Exception {
        // Arrange: one selector, and one thread for the steps. The first step of the client
        // "early" holds the thread until the test lets it go, and then challenges the client.
        // The session of that client stops before a PINGREQ until the test lets it go on, so
        // that what comes to the session meanwhile waits behind the PINGREQ in its order, and
        // it stops again before the first answer of the client. The step of a second client
        // tells when the thread is done with the first step. Each publication of the client
        // "early" tells when the selector is done with the AUTH that the client sent before it:
        // the broker takes up the packets of a connection in their order.
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var threadFree = new CountDownLatch(1);
        var atRequest = new CountDownLatch(1);
        var pastRequest = new CountDownLatch(1);
        var atAnswer = new CountDownLatch(1);
        var pastAnswer = new CountDownLatch(1);
        var taken = new LinkedBlockingQueue<Packet>();
        var asked = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = renewing((clientId, number, data) -> {
            asked.add(clientId + " " + number + " " + text(data));
            if (clientId.equals("witness")) {
                threadFree.countDown();
                return RenewalStep.renewed();
            }
            running.countDown();
            release.await();
            return RenewalStep.challenge();
        });
        try (BrokerServer broker = brokerWith(sut)
                .maxAuthentications(1)
                .selectors(1)
                .beforeProcess(packet -> {
                    if (packet instanceof Packet.Publish) {
                        taken.add(packet);
                    }
                })
                .beforeHandle(packet -> {
                    if (packet instanceof Packet.PingReq) {
                        atRequest.countDown();
                        awaitUninterruptibly(pastRequest);
                    } else if (packet instanceof Packet.Auth answer
                            && answer.reasonCode() == ReasonCode.CONTINUE_AUTHENTICATION
                            && atAnswer.getCount() > 0) {
                        atAnswer.countDown();
                        awaitUninterruptibly(pastAnswer);
                    }
                })
                .start(loopback());
                RawSession early = authenticated(broker.port(), "early");
                RawSession witness = authenticated(broker.port(), "witness")) {
            early.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(running.await(5, SECONDS)).isTrue();
            early.send(new Packet.PingReq());
            assertThat(atRequest.await(5, SECONDS)).isTrue();
            witness.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            await().atMost(WAIT).until(() -> broker.waitingRenewals() == 1);
            release.countDown();
            assertThat(threadFree.await(5, SECONDS)).isTrue();
            // Act: the client answers the challenge that the broker has yet to send. Once the
            // session has sent the challenge and stops before that answer, the client answers
            // again.
            early.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, bytes("too early")));
            early.send(publication("marker", "1", AT_MOST_ONCE, 0));
            assertThat(taken.poll(5, SECONDS)).isNotNull();
            pastRequest.countDown();
            assertThat(atAnswer.await(5, SECONDS)).isTrue();
            early.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, bytes("in time")));
            early.send(publication("marker", "2", AT_MOST_ONCE, 0));
            assertThat(taken.poll(5, SECONDS)).isNotNull();
            pastAnswer.countDown();
            // Assert: the AUTH that came before the challenge answers nothing, though the
            // broker has an answer to it by the time the session comes to that AUTH.
            early.expect(Packet.PingResp.class);
            assertThat(early.expect(Packet.Auth.class))
                    .isEqualTo(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            assertThat(early.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.PROTOCOL_ERROR, EMPTY));
            early.expectClosed();
            assertThat(asked).containsExactly("early 1 no data", "witness 1 no data");
        } finally {
            release.countDown();
            pastRequest.countDown();
            pastAnswer.countDown();
        }
    }

    @ParameterizedTest(name = "the step renews: {0}")
    @ValueSource(booleans = {false, true})
    void a_step_whose_auth_the_client_cannot_take_ends_the_connection(boolean renews)
            throws Exception {
        // Arrange: a client that takes packets as large as an AUTH with 24 bytes of data, and
        // a method whose first step has as many and whose second has one more.
        int limit = PacketCodec.of(MqttVersion.V5)
                .size(auth(ReasonCode.CONTINUE_AUTHENTICATION, new byte[24]));
        EnhancedAuthenticator sut = renewing((_, number, _) -> {
            if (number == 1) {
                return RenewalStep.challenge(new byte[24]);
            }
            return renews
                    ? RenewalStep.renewed().withData(new byte[25])
                    : RenewalStep.challenge(new byte[25]);
        });
        try (BrokerServer broker = brokerWith(sut).listener(listener).start(loopback());
                RawSession client = accepted(
                        broker.port(),
                        connect("robot", null, maximumPacketSize(limit))
                )) {
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            client.expect(Packet.Auth.class);
            // Act
            client.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            // Assert
            assertThat(client.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.PACKET_TOO_LARGE, EMPTY));
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.PROTOCOL_ERROR);
        }
    }

    @Test
    void a_step_that_refuses_ends_the_connection_and_its_will_goes_out() throws Exception {
        // Arrange: a method that refuses, a client with a Will, and a subscriber to it.
        EnhancedAuthenticator sut = renewing((_, _, _) -> RenewalStep.refuse());
        var will = new Packet.Will(new Topic("gone"), bytes("robot"), AT_MOST_ONCE, false, EMPTY);
        try (BrokerServer broker = brokerWith(sut).listener(listener).start(loopback());
                RawSession watcher = authenticated(broker.port(), "watcher");
                RawSession client = accepted(
                        broker.port(),
                        connect("robot", true, 0, will, null)
                )) {
            watcher.subscribe("gone", AT_MOST_ONCE);
            // Act
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            // Assert
            assertThat(client.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.NOT_AUTHORIZED, EMPTY));
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.REAUTHENTICATION_REFUSED);
            assertThat(watcher.expect(Packet.Publish.class))
                    .isEqualTo(publication("gone", "robot", AT_MOST_ONCE, 0));
        }
    }

    @Test
    void an_auth_behind_released_responses_meets_the_maximum_packet_size_as_it_joins_them()
            throws Exception {
        // Arrange: a broker with a clock of its own, and a client that takes packets of 80
        // bytes, to which the broker writes nothing for now: the write of a delivery is kept
        // back. The step of its re-authentication runs until the test lets it go, and then
        // challenges the client with more data than it takes. Meanwhile the test holds the
        // client's SUBACKs back and releases 130 of them, more than the 128 responses that the
        // send queue keeps room for, so that the last of them wait for room outside the send
        // queue, where the AUTH of the step comes behind them.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var writer = new HeldWrite();
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthenticator sut = renewing((_, _, _) -> {
            running.countDown();
            release.await();
            return RenewalStep.challenge(new byte[200]);
        });
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .authenticationTimeout(ANSWER_TIME)
                .holdDeliveryWrite(writer)
                .listener(listener)
                .start(loopback());
                RawSession publisher = authenticated(broker.port(), "publisher");
                RawSession client = accepted(
                        broker.port(),
                        connect("robot", true, 0, null, null, maximumPacketSize(80))
                )) {
            client.subscribe("deliveries", AT_MOST_ONCE);
            writer.hold();
            publisher.publish("deliveries", "held", AT_MOST_ONCE, 0);
            writer.awaitHeld();
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(running.await(5, SECONDS)).isTrue();
            broker.holdResponses(Packet.SubAck.class, "robot");
            for (int request = 0; request < 130; request++) {
                client.send(new Packet.Subscribe(
                        2 + request,
                        List.of(subscription("held/" + request, AT_MOST_ONCE)),
                        EMPTY
                ));
            }
            await().atMost(WAIT).until(() -> broker.heldResponses().size() == 130);
            broker.releaseResponses(Packet.SubAck.class, "robot");
            int timers = timer.actions.size();
            // Act: the step's AUTH comes behind the released responses that wait, which the
            // timer that the broker asks for its answer tells.
            release.countDown();
            await().atMost(WAIT).until(() -> timer.actions.size() > timers);
            // Assert: the AUTH has ended the connection as it came. The broker asks for that
            // timer under the connection's monitor, which this look at the connection takes.
            assertThat(broker.connectedClients()).doesNotContain("robot");
            // Act: the time for the answer passes before the broker writes again.
            timer.clock.advance(ANSWER_TIME);
            writer.release();
            // Assert: the connection ends for the AUTH, as it does on the way of the other
            // responses, and not for the time of an answer to an AUTH that could not go out.
            // The client gets the 128 responses that the send queue had room for. The two that
            // still waited outside it end with the connection, which shows that the AUTH came
            // behind them.
            int responses = 0;
            Packet next;
            do {
                next = client.expect(Packet.class);
                if (next instanceof Packet.SubAck) {
                    responses++;
                }
            } while (next instanceof Packet.Publish || next instanceof Packet.SubAck);
            assertThat(next)
                    .isEqualTo(new Packet.Disconnect(ReasonCode.PACKET_TOO_LARGE, EMPTY));
            assertThat(responses).isEqualTo(128);
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.PROTOCOL_ERROR);
        } finally {
            release.countDown();
            writer.release();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("failures")
    void a_failure_of_the_application_ends_the_connection_as_an_error_of_the_broker(
            String name,
            Reauthentication failing
    ) throws Exception {
        // Arrange
        EnhancedAuthenticator sut = _ -> _ ->
                InitialStep.accept(Authenticator.Scope.all()).withReauthentication(failing);
        try (BrokerServer broker = brokerWith(sut).listener(listener).start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            // Act
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            // Assert
            assertThat(client.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.UNSPECIFIED_ERROR, EMPTY));
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.BROKER_ERROR);
        }
    }

    private static Stream<Arguments> failures() {
        return Stream.of(
                Arguments.of("no exchange begins", (Reauthentication) () -> {
                    throw new IllegalStateException("the accounts are out of reach");
                }),
                Arguments.of("no exchange at all", (Reauthentication) () -> nothing()),
                Arguments.of("a step fails", (Reauthentication) () -> _ -> {
                    throw new IllegalStateException("the accounts are out of reach");
                }),
                Arguments.of("no step at all", (Reauthentication) () -> _ -> nothing())
        );
    }

    @Test
    void an_auth_of_a_re_authentication_may_be_as_large_as_any_packet_of_the_connection()
            throws Exception {
        // Arrange: a broker that takes 128 bytes of a client until it has accepted it.
        var heard = new AtomicReference<byte @Nullable []>();
        EnhancedAuthenticator sut = renewing((_, _, data) -> {
            heard.set(data);
            return RenewalStep.renewed();
        });
        try (BrokerServer broker = brokerWith(sut).maxConnectSize(128).start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            // Act
            client.send(auth(ReasonCode.RE_AUTHENTICATE, new byte[1000]));
            // Assert
            assertThat(client.expect(Packet.Auth.class))
                    .isEqualTo(auth(ReasonCode.SUCCESS, null));
            assertThat(heard.get()).isEqualTo(new byte[1000]);
        }
    }

    @Test
    void the_connection_goes_on_within_its_scope_while_a_step_runs() throws Exception {
        // Arrange: clients that the first step accepted for the topics under "own", and a step
        // of the re-authentication that runs until the test lets it go.
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthenticator sut = renewing(own(), (_, _, _) -> {
            running.countDown();
            release.await();
            return RenewalStep.renewed();
        });
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession watcher = authenticated(broker.port(), "watcher");
                RawSession robot = authenticated(broker.port(), "robot")) {
            watcher.subscribe("own/watcher/#", AT_MOST_ONCE);
            robot.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(running.await(5, SECONDS)).isTrue();
            // Act and assert: the client subscribes and publishes as far as its scope goes,
            // and gets what it has subscribed to.
            robot.subscribe("own/robot/#", AT_MOST_ONCE);
            robot.send(new Packet.Subscribe(
                    2,
                    List.of(subscription("other/#", AT_MOST_ONCE)),
                    EMPTY
            ));
            assertThat(robot.expect(Packet.SubAck.class).reasonCodes())
                    .containsExactly(ReasonCode.NOT_AUTHORIZED);
            robot.publish("own/watcher/1", "from the robot", AT_LEAST_ONCE, 1);
            assertThat(watcher.expect(Packet.Publish.class).payload())
                    .isEqualTo(bytes("from the robot"));
            robot.send(publication("other/1", "refused", AT_LEAST_ONCE, 2));
            assertThat(robot.expect(Packet.PubAck.class).reasonCode())
                    .isEqualTo(ReasonCode.NOT_AUTHORIZED);
            watcher.publish("own/robot/1", "to the robot", AT_MOST_ONCE, 0);
            assertThat(robot.expect(Packet.Publish.class))
                    .isEqualTo(publication("own/robot/1", "to the robot", AT_MOST_ONCE, 0));
            // The step still has its answer.
            release.countDown();
            assertThat(robot.expect(Packet.Auth.class))
                    .isEqualTo(auth(ReasonCode.SUCCESS, null));
        } finally {
            release.countDown();
        }
    }

    @Test
    void a_renewal_changes_neither_scope_nor_subscriptions_nor_deliveries() throws Exception {
        // Arrange: clients that the first step accepted for the topics under "own". One has a
        // subscription, and a delivery that it has yet to acknowledge.
        EnhancedAuthenticator sut = renewing(own(), (_, _, _) -> RenewalStep.renewed());
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession watcher = authenticated(broker.port(), "watcher");
                RawSession robot = authenticated(broker.port(), "robot")) {
            watcher.subscribe("own/watcher/#", AT_MOST_ONCE);
            robot.subscribe("own/robot/#", AT_LEAST_ONCE);
            watcher.publish("own/robot/1", "before", AT_LEAST_ONCE, 1);
            Packet.Publish before = robot.expect(Packet.Publish.class);
            // Act
            robot.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(robot.expect(Packet.Auth.class))
                    .isEqualTo(auth(ReasonCode.SUCCESS, null));
            // Assert: the delivery ends with its acknowledgement and does not come again, the
            // subscription has the next publication, and the scope refuses and allows what it
            // did.
            robot.send(new Packet.PubAck(before.packetId(), ReasonCode.SUCCESS, EMPTY));
            watcher.publish("own/robot/2", "after", AT_LEAST_ONCE, 2);
            assertThat(robot.expect(Packet.Publish.class).payload()).isEqualTo(bytes("after"));
            robot.send(publication("other/1", "refused", AT_LEAST_ONCE, 1));
            assertThat(robot.expect(Packet.PubAck.class).reasonCode())
                    .isEqualTo(ReasonCode.NOT_AUTHORIZED);
            robot.publish("own/watcher/1", "allowed", AT_LEAST_ONCE, 2);
            assertThat(watcher.expect(Packet.Publish.class).payload())
                    .isEqualTo(bytes("allowed"));
        }
    }

    @Test
    void the_answer_of_a_step_has_its_room_among_the_responses_that_wait() throws Exception {
        // Arrange: a step that runs until the test lets it go, and a client to which the broker
        // writes nothing for now, so that its responses wait: the write of a delivery is kept
        // back.
        var writer = new HeldWrite();
        var requests = new AtomicInteger();
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthenticator sut = renewing((_, _, _) -> {
            running.countDown();
            release.await();
            return RenewalStep.renewed();
        });
        PacketCodec codec = PacketCodec.of(MqttVersion.V5);
        try (BrokerServer broker = brokerWith(sut)
                .holdDeliveryWrite(writer)
                .beforeProcess(packet -> {
                    if (packet instanceof Packet.PingReq) {
                        requests.incrementAndGet();
                    }
                })
                .start(loopback());
                RawSession publisher = authenticated(broker.port(), "publisher");
                RawSession client = authenticated(broker.port(), "robot")) {
            client.subscribe("deliveries", AT_MOST_ONCE);
            writer.hold();
            publisher.publish("deliveries", "held", AT_MOST_ONCE, 0);
            writer.awaitHeld();
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(running.await(5, SECONDS)).isTrue();
            // Act: more requests than a connection keeps room for responses. The reader takes
            // them until their responses and the answer of the step would fill the room, and
            // stops with the 128th in its hands.
            var burst = new ByteArrayOutputStream();
            for (int request = 0; request < 130; request++) {
                burst.writeBytes(codec.encode(new Packet.PingReq()));
            }
            client.sendRaw(burst.toByteArray());
            await().atMost(WAIT).untilAsserted(() ->
                    assertThat(requests).hasValueGreaterThanOrEqualTo(128));
            release.countDown();
            writer.release();
            // Assert: the answer of the step finds its room, and no response finds none, which
            // would end the connection.
            assertThat(client.expect(Packet.Publish.class))
                    .isEqualTo(publication("deliveries", "held", AT_MOST_ONCE, 0));
            var answers = new ArrayList<Packet>();
            for (int answer = 0; answer < 131; answer++) {
                answers.add(client.expect(Packet.class));
            }
            assertThat(answers)
                    .containsOnlyOnce(auth(ReasonCode.SUCCESS, null))
                    .filteredOn(Packet.PingResp.class::isInstance)
                    .hasSize(130);
            client.ping();
        } finally {
            release.countDown();
            writer.release();
        }
    }

    @Test
    void no_time_limits_a_step_that_waits_for_its_thread_or_runs() throws Exception {
        // Arrange: a broker with a clock of its own, and one thread for the steps, which the
        // step of another client holds until the test lets it go. The step of the client
        // "robot" then runs until the test lets it go, too.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var holding = new CountDownLatch(1);
        var releaseHolding = new CountDownLatch(1);
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthenticator sut = renewing((clientId, _, _) -> {
            if (clientId.equals("holding")) {
                holding.countDown();
                releaseHolding.await();
            } else {
                running.countDown();
                release.await();
            }
            return RenewalStep.renewed();
        });
        try (BrokerServer broker = brokerWith(sut)
                .maxAuthentications(1)
                .scheduler(timer)
                .authenticationTimeout(ANSWER_TIME)
                .start(loopback());
                RawSession other = authenticated(broker.port(), "holding");
                RawSession client = authenticated(broker.port(), "robot")) {
            other.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(holding.await(5, SECONDS)).isTrue();
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            await().atMost(WAIT).until(() -> broker.waitingRenewals() == 1);
            // Act: three times the time for an answer passes while the step waits, and again
            // while it runs.
            timer.clock.advance(ANSWER_TIME.multipliedBy(3));
            client.ping();
            releaseHolding.countDown();
            assertThat(running.await(5, SECONDS)).isTrue();
            timer.clock.advance(ANSWER_TIME.multipliedBy(3));
            client.ping();
            release.countDown();
            // Assert
            assertThat(client.expect(Packet.Auth.class))
                    .isEqualTo(auth(ReasonCode.SUCCESS, null));
        } finally {
            releaseHolding.countDown();
            release.countDown();
        }
    }

    @ParameterizedTest(name = "part of the answer arrives: {0}")
    @ValueSource(booleans = {false, true})
    void a_client_whose_answer_is_not_there_in_time_loses_its_connection(boolean partly)
            throws Exception {
        // Arrange: a broker with a clock of its own, and a step that challenges the client
        // once the test lets it go.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthenticator sut = renewing((_, _, _) -> {
            running.countDown();
            release.await();
            return RenewalStep.challenge();
        });
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .authenticationTimeout(ANSWER_TIME)
                .listener(listener)
                .start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(running.await(5, SECONDS)).isTrue();
            // The time counts from the broker's AUTH, not from the client's request.
            timer.clock.advance(ANSWER_TIME);
            release.countDown();
            client.expect(Packet.Auth.class);
            // Act: all but a nanosecond of the time passes, and then the rest. Or half of the
            // time passes, the client sends all but the last byte of its answer, behind a
            // PINGREQ whose response tells that the broker has read both, and the other half
            // passes.
            if (partly) {
                Duration half = ANSWER_TIME.dividedBy(2);
                timer.clock.advance(half);
                PacketCodec codec = PacketCodec.of(MqttVersion.V5);
                byte[] answer =
                        codec.encode(auth(ReasonCode.CONTINUE_AUTHENTICATION, bytes("answer")));
                var sent = new ByteArrayOutputStream();
                sent.writeBytes(codec.encode(new Packet.PingReq()));
                sent.write(answer, 0, answer.length - 1);
                client.sendRaw(sent.toByteArray());
                client.expect(Packet.PingResp.class);
                timer.clock.advance(ANSWER_TIME.minus(half));
            } else {
                timer.clock.advance(ANSWER_TIME.minusNanos(1));
                client.ping();
                timer.clock.advance(Duration.ofNanos(1));
            }
            // Assert
            assertThat(client.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.UNSPECIFIED_ERROR, EMPTY));
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.PROTOCOL_ERROR);
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("late")
    void what_arrives_after_the_time_for_the_answer_ends_the_connection_though_the_timer_is_late(
            String name,
            Packet late
    ) throws Exception {
        // Arrange: a broker with a clock of its own, whose timer comes five seconds late.
        var timer = new BrokerDeadlineTest.ManualTimer();
        timer.lateness = Duration.ofSeconds(5);
        var asked = new AtomicInteger();
        EnhancedAuthenticator sut = renewing((_, _, _) -> {
            asked.incrementAndGet();
            return RenewalStep.challenge();
        });
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .authenticationTimeout(ANSWER_TIME)
                .listener(listener)
                .start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            client.expect(Packet.Auth.class);
            // Act: the packet arrives when the time has passed and the timer has yet to come.
            timer.clock.advance(ANSWER_TIME);
            client.send(late);
            // Assert: the connection ends as the timer would have ended it, whatever the packet
            // is: an answer goes to no step, and a DISCONNECT ends nothing any more.
            assertThat(client.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.UNSPECIFIED_ERROR, EMPTY));
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.PROTOCOL_ERROR);
            assertThat(asked).hasValue(1);
        }
    }

    private static Stream<Arguments> late() {
        return Stream.of(
                Arguments.of("the answer", auth(ReasonCode.CONTINUE_AUTHENTICATION, null)),
                Arguments.of("a DISCONNECT", new Packet.Disconnect(ReasonCode.SUCCESS, EMPTY)),
                Arguments.of("another packet", new Packet.PingReq())
        );
    }

    @Test
    void an_answer_counts_as_in_time_by_the_time_noted_for_its_arrival() throws Exception {
        // Arrange: a broker with a clock of its own, whose timer comes five seconds late. The
        // clock reaches the end of the time for the answer right after the selector's first
        // look at it behind the hook for a PINGREQ: the look with which the connection notes
        // the arrival of the answer, which the client sends together with that PINGREQ, in one
        // write that the connection reads at once.
        var timer = new BrokerDeadlineTest.ManualTimer();
        timer.lateness = Duration.ofSeconds(5);
        ThreadLocal<Boolean> moving = ThreadLocal.withInitial(() -> false);
        var moved = new AtomicBoolean();
        Timer clock = new Timer() {

            @Override
            public long nanoTime() {
                long now = timer.nanoTime();
                if (moving.get()) {
                    moving.set(false);
                    timer.clock.advance(Duration.ofNanos(1));
                    moved.set(true);
                }
                return now;
            }

            @Override
            public Cancellable schedule(Duration delay, Runnable task) {
                return timer.schedule(delay, task);
            }
        };
        EnhancedAuthenticator sut = renewing((_, number, _) ->
                number == 1 ? RenewalStep.challenge() : RenewalStep.renewed());
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(clock)
                .authenticationTimeout(ANSWER_TIME)
                .beforeProcess(packet -> {
                    if (packet instanceof Packet.PingReq) {
                        moving.set(true);
                    }
                })
                .start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            client.expect(Packet.Auth.class);
            timer.clock.advance(ANSWER_TIME.minusNanos(1));
            // Act
            PacketCodec codec = PacketCodec.of(MqttVersion.V5);
            var sent = new ByteArrayOutputStream();
            sent.writeBytes(codec.encode(new Packet.PingReq()));
            sent.writeBytes(codec.encode(auth(ReasonCode.CONTINUE_AUTHENTICATION, null)));
            client.sendRaw(sent.toByteArray());
            // Assert
            client.expect(Packet.PingResp.class);
            assertThat(client.expect(Packet.Auth.class))
                    .isEqualTo(auth(ReasonCode.SUCCESS, null));
            assertThat(moved).isTrue();
        }
    }

    @Test
    void an_answer_in_time_ends_the_wait_as_the_connection_notes_its_arrival() throws Exception {
        // Arrange: a broker with a clock of its own. The time for the answer ends, and its
        // timer would come, right after the connection has noted the arrival of the answer: as
        // the selector comes to its hook for the packet.
        var timer = new BrokerDeadlineTest.ManualTimer();
        EnhancedAuthenticator sut = renewing((_, number, _) ->
                number == 1 ? RenewalStep.challenge() : RenewalStep.renewed());
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .authenticationTimeout(ANSWER_TIME)
                .beforeProcess(packet -> {
                    if (packet instanceof Packet.Auth answer
                            && answer.reasonCode() == ReasonCode.CONTINUE_AUTHENTICATION) {
                        timer.clock.advance(Duration.ofNanos(1));
                    }
                })
                .start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            client.expect(Packet.Auth.class);
            timer.clock.advance(ANSWER_TIME.minusNanos(1));
            // Act
            client.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            // Assert
            assertThat(client.expect(Packet.Auth.class))
                    .isEqualTo(auth(ReasonCode.SUCCESS, null));
            client.ping();
        }
    }

    @Test
    void an_auth_in_time_that_is_no_answer_ends_the_wait_for_the_answer() throws Exception {
        // Arrange: a broker with a clock of its own, and a client that the broker has
        // challenged. The session of the client stops before a PINGREQ until the test lets it
        // go on, so that it comes to what the client sends meanwhile only after the time for
        // the answer. The publication behind the AUTH tells when the selector is done with the
        // AUTH.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var atRequest = new CountDownLatch(1);
        var pastRequest = new CountDownLatch(1);
        var taken = new LinkedBlockingQueue<Packet>();
        EnhancedAuthenticator sut = renewing((_, _, _) -> RenewalStep.challenge());
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .authenticationTimeout(ANSWER_TIME)
                .listener(listener)
                .beforeProcess(packet -> {
                    if (packet instanceof Packet.Publish) {
                        taken.add(packet);
                    }
                })
                .beforeHandle(packet -> {
                    if (packet instanceof Packet.PingReq) {
                        atRequest.countDown();
                        awaitUninterruptibly(pastRequest);
                    }
                })
                .start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            client.expect(Packet.Auth.class);
            client.send(new Packet.PingReq());
            assertThat(atRequest.await(5, SECONDS)).isTrue();
            // Act: the client asks again within its time instead of answering, and the time
            // passes before the session comes to that AUTH.
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            client.send(publication("marker", "1", AT_MOST_ONCE, 0));
            assertThat(taken.poll(5, SECONDS)).isNotNull();
            timer.clock.advance(ANSWER_TIME);
            pastRequest.countDown();
            // Assert: the AUTH breaks the protocol, as it does where the session comes to it
            // in time. The connection does not end for a missing answer.
            client.expect(Packet.PingResp.class);
            assertThat(client.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.PROTOCOL_ERROR, EMPTY));
            client.expectClosed();
        } finally {
            pastRequest.countDown();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("results")
    void the_result_of_a_step_is_dropped_once_the_client_s_disconnect_has_arrived(
            String name,
            Function<BrokerDeadlineTest.ManualTimer, RenewalStep> result
    ) throws Exception {
        // Arrange: a broker with a clock of its own and one thread for the steps, a client
        // that takes packets of 80 bytes and has a Will, and a subscriber to that Will. The only
        // step of the client holds the thread until the test lets it go, and then ends as
        // `result` does, which may be with more authentication data than the client takes,
        // so that an AUTH with it would end the connection too, or with a time for which the
        // broker's timer fails. The session of
        // the client stops before each of the client's two PINGREQs until the test lets it go
        // on: before the first, so that the result of the step waits behind it in the
        // session's order, ahead of what the client sends next, and before the second, so that
        // the time for an answer can pass between the result and the DISCONNECT. The step of
        // a second client tells when the thread is done with the first step, and the
        // publication behind the DISCONNECT tells when the selector is done with the
        // DISCONNECT.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var threadFree = new CountDownLatch(1);
        var requests = new AtomicInteger();
        List<CountDownLatch> atRequest = List.of(new CountDownLatch(1), new CountDownLatch(1));
        List<CountDownLatch> pastRequest = List.of(new CountDownLatch(1), new CountDownLatch(1));
        var taken = new LinkedBlockingQueue<Packet>();
        EnhancedAuthenticator sut = renewing((clientId, _, _) -> {
            if (clientId.equals("witness")) {
                threadFree.countDown();
                return RenewalStep.renewed();
            }
            running.countDown();
            release.await();
            return result.apply(timer);
        });
        var will = new Packet.Will(new Topic("gone"), bytes("robot"), AT_MOST_ONCE, false, EMPTY);
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .authenticationTimeout(ANSWER_TIME)
                .maxAuthentications(1)
                .listener(listener)
                .beforeProcess(packet -> {
                    if (packet instanceof Packet.Publish) {
                        taken.add(packet);
                    }
                })
                .beforeHandle(packet -> {
                    int request = (packet instanceof Packet.PingReq)
                            ? requests.getAndIncrement()
                            : atRequest.size();
                    if (request < atRequest.size()) {
                        atRequest.get(request).countDown();
                        awaitUninterruptibly(pastRequest.get(request));
                    }
                })
                .start(loopback());
                RawSession watcher = authenticated(broker.port(), "watcher");
                RawSession witness = authenticated(broker.port(), "witness");
                RawSession client = accepted(
                        broker.port(),
                        connect("robot", true, 0, will, null, maximumPacketSize(80))
                )) {
            watcher.subscribe("gone", AT_MOST_ONCE);
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(running.await(5, SECONDS)).isTrue();
            client.send(new Packet.PingReq());
            assertThat(atRequest.get(0).await(5, SECONDS)).isTrue();
            witness.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            await().atMost(WAIT).until(() -> broker.waitingRenewals() == 1);
            release.countDown();
            assertThat(threadFree.await(5, SECONDS)).isTrue();
            // Act: the client leaves before the session has come to the result of the step.
            // Then the session comes to the result, and the time for an answer passes before
            // it comes to the DISCONNECT.
            client.send(new Packet.PingReq());
            client.send(new Packet.Disconnect(ReasonCode.SUCCESS, EMPTY));
            client.send(publication("marker", "1", AT_MOST_ONCE, 0));
            assertThat(taken.poll(5, SECONDS)).isNotNull();
            pastRequest.get(0).countDown();
            assertThat(atRequest.get(1).await(5, SECONDS))
                    .as("the session comes to the second PINGREQ, behind the result")
                    .isTrue();
            timer.clock.advance(ANSWER_TIME);
            pastRequest.get(1).countDown();
            // Assert: the connection ends for the client's DISCONNECT, which discards the Will.
            assertThat(heardEnd()).isEqualTo(DisconnectReason.CLIENT_DISCONNECT);
            watcher.ping();
        } finally {
            release.countDown();
            pastRequest.forEach(CountDownLatch::countDown);
        }
    }

    private static Stream<Arguments> results() {
        return Stream.of(
                Arguments.of(
                        "a challenge, and the time for its answer",
                        (Function<BrokerDeadlineTest.ManualTimer, RenewalStep>)
                                _ -> RenewalStep.challenge()
                ),
                Arguments.of(
                        "a challenge that the client does not take",
                        (Function<BrokerDeadlineTest.ManualTimer, RenewalStep>)
                                _ -> RenewalStep.challenge(new byte[200])
                ),
                Arguments.of(
                        "a renewal that the client does not take",
                        (Function<BrokerDeadlineTest.ManualTimer, RenewalStep>)
                                _ -> RenewalStep.renewed().withData(new byte[200])
                ),
                Arguments.of(
                        "a renewal until a time that has passed",
                        (Function<BrokerDeadlineTest.ManualTimer, RenewalStep>)
                                _ -> RenewalStep.renewed().withValidUntil(Instant.MIN)
                ),
                Arguments.of(
                        "a renewal until a time whose timer cannot start",
                        (Function<BrokerDeadlineTest.ManualTimer, RenewalStep>) timer -> {
                            timer.failNextSchedule.set(true);
                            return RenewalStep.renewed()
                                    .withValidUntil(Instant.now().plus(Duration.ofMinutes(10)));
                        }
                ),
                Arguments.of(
                        "a refusal",
                        (Function<BrokerDeadlineTest.ManualTimer, RenewalStep>)
                                _ -> RenewalStep.refuse()
                ),
                Arguments.of(
                        "a failure",
                        (Function<BrokerDeadlineTest.ManualTimer, RenewalStep>) _ -> {
                            throw new IllegalStateException("the accounts are out of reach");
                        }
                )
        );
    }

    @Test
    void a_disconnect_in_time_ends_the_wait_for_the_answer() throws Exception {
        // Arrange: a broker with a clock of its own, a client with a Will that the broker has
        // challenged, and a subscriber to that Will. The session of the client stops before a
        // PINGREQ until the test lets it go on, so that it comes to what the client sends
        // meanwhile only after the time for the answer. The publication behind the DISCONNECT
        // tells when the selector is done with the DISCONNECT.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var atRequest = new CountDownLatch(1);
        var pastRequest = new CountDownLatch(1);
        var taken = new LinkedBlockingQueue<Packet>();
        EnhancedAuthenticator sut = renewing((_, _, _) -> RenewalStep.challenge());
        var will = new Packet.Will(new Topic("gone"), bytes("robot"), AT_MOST_ONCE, false, EMPTY);
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .authenticationTimeout(ANSWER_TIME)
                .listener(listener)
                .beforeProcess(packet -> {
                    if (packet instanceof Packet.Publish) {
                        taken.add(packet);
                    }
                })
                .beforeHandle(packet -> {
                    if (packet instanceof Packet.PingReq) {
                        atRequest.countDown();
                        awaitUninterruptibly(pastRequest);
                    }
                })
                .start(loopback());
                RawSession watcher = authenticated(broker.port(), "watcher");
                RawSession client = accepted(
                        broker.port(),
                        connect("robot", true, 0, will, null)
                )) {
            watcher.subscribe("gone", AT_MOST_ONCE);
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            client.expect(Packet.Auth.class);
            client.send(new Packet.PingReq());
            assertThat(atRequest.await(5, SECONDS)).isTrue();
            // Act: the client leaves within its time, which passes before the session comes to
            // the DISCONNECT.
            client.send(new Packet.Disconnect(ReasonCode.SUCCESS, EMPTY));
            client.send(publication("marker", "1", AT_MOST_ONCE, 0));
            assertThat(taken.poll(5, SECONDS)).isNotNull();
            timer.clock.advance(ANSWER_TIME);
            pastRequest.countDown();
            // Assert: the connection ends for the client's DISCONNECT, which discards the Will.
            assertThat(heardEnd()).isEqualTo(DisconnectReason.CLIENT_DISCONNECT);
            watcher.ping();
        } finally {
            pastRequest.countDown();
        }
    }

    @Test
    void the_timer_of_an_answered_auth_does_not_end_the_wait_for_the_next_answer()
            throws Exception {
        // Arrange: a broker with a clock of its own, and a method that challenges the client
        // again and again. The client answers the first challenge with a second of its time
        // left.
        var timer = new BrokerDeadlineTest.ManualTimer();
        EnhancedAuthenticator sut = renewing((_, _, _) -> RenewalStep.challenge());
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .authenticationTimeout(ANSWER_TIME)
                .start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            client.expect(Packet.Auth.class);
            Runnable first = timer.actions.getLast();
            timer.clock.advance(ANSWER_TIME.minusSeconds(1));
            client.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            client.expect(Packet.Auth.class);
            // Act: the timer of the first challenge comes all the same, as one does that was
            // on its way when the answer arrived.
            timer.clock.advance(Duration.ofSeconds(1));
            first.run();
            // Assert: the second challenge has its whole time.
            client.ping();
            timer.clock.advance(ANSWER_TIME.minusSeconds(1).minusNanos(1));
            client.ping();
            timer.clock.advance(Duration.ofNanos(1));
            assertThat(client.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.UNSPECIFIED_ERROR, EMPTY));
        }
    }

    @Test
    void the_timer_of_an_answered_auth_does_not_end_a_connection_that_waits_for_nothing()
            throws Exception {
        // Arrange: a broker with a clock of its own, and a method of two steps, whose
        // challenge the client answers in time.
        var timer = new BrokerDeadlineTest.ManualTimer();
        EnhancedAuthenticator sut = renewing((_, number, _) -> (number == 1)
                ? RenewalStep.challenge()
                : RenewalStep.renewed());
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .authenticationTimeout(ANSWER_TIME)
                .start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            int timers = timer.clock.pendingTaskCount();
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            client.expect(Packet.Auth.class);
            Runnable first = timer.actions.getLast();
            client.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            assertThat(client.expect(Packet.Auth.class))
                    .isEqualTo(auth(ReasonCode.SUCCESS, null));
            // The broker has let go of the timer of the challenge.
            assertThat(timer.clock.pendingTaskCount()).isEqualTo(timers);
            // Act: the time of the challenge passes, and its timer comes all the same.
            timer.clock.advance(ANSWER_TIME);
            first.run();
            // Assert
            client.ping();
        }
    }

    @Test
    void a_clock_that_fails_ends_the_connection_that_waits_for_an_answer() throws Exception {
        // Arrange: a broker with a clock of its own, and a client that has a challenge.
        var timer = new BrokerDeadlineTest.ManualTimer();
        EnhancedAuthenticator sut = renewing((_, _, _) -> RenewalStep.challenge());
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .authenticationTimeout(ANSWER_TIME)
                .listener(listener)
                .start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            client.expect(Packet.Auth.class);
            // Act: the timer of the challenge cannot read the clock.
            timer.failNextClockRead.set(true);
            timer.clock.advance(ANSWER_TIME);
            // Assert: the connection does not go on without the limit of its wait.
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.BROKER_ERROR);
        }
    }

    @Test
    void a_clock_that_fails_does_not_end_a_client_that_leaves_meanwhile() throws Exception {
        // Arrange: a broker whose clock fails for the thread that the test names, with a
        // failure whose report waits until the test lets it go on: the thread stops there,
        // between the failure and the end of the connection for it. The client, which has a
        // Will, has answered one challenge and has a second one, and its session stops before
        // a PINGREQ until the test lets it go on. The publication behind the DISCONNECT tells
        // when the selector is done with the DISCONNECT.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var failing = new AtomicReference<@Nullable Thread>();
        var reported = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var failure = new IllegalStateException() {
            @Override
            public String getMessage() {
                reported.countDown();
                awaitUninterruptibly(release);
                return "Injected clock failure";
            }
        };
        var clock = new Timer() {
            @Override
            public long nanoTime() {
                if (Thread.currentThread() == failing.get()) {
                    throw failure;
                }
                return timer.nanoTime();
            }

            @Override
            public Cancellable schedule(Duration delay, Runnable task) {
                return timer.schedule(delay, task);
            }
        };
        var atRequest = new CountDownLatch(1);
        var pastRequest = new CountDownLatch(1);
        var taken = new LinkedBlockingQueue<Packet>();
        EnhancedAuthenticator sut = renewing((_, _, _) -> RenewalStep.challenge());
        var will = new Packet.Will(new Topic("gone"), bytes("robot"), AT_MOST_ONCE, false, EMPTY);
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(clock)
                .authenticationTimeout(ANSWER_TIME)
                .listener(listener)
                .beforeProcess(packet -> {
                    if (packet instanceof Packet.Publish) {
                        taken.add(packet);
                    }
                })
                .beforeHandle(packet -> {
                    if (packet instanceof Packet.PingReq) {
                        atRequest.countDown();
                        awaitUninterruptibly(pastRequest);
                    }
                })
                .start(loopback());
                RawSession watcher = authenticated(broker.port(), "watcher");
                RawSession client = accepted(
                        broker.port(),
                        connect("robot", true, 0, will, null)
                )) {
            watcher.subscribe("gone", AT_MOST_ONCE);
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            client.expect(Packet.Auth.class);
            Thread late = Thread.ofPlatform().unstarted(timer.actions.getLast());
            client.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            client.expect(Packet.Auth.class);
            client.send(new Packet.PingReq());
            assertThat(atRequest.await(5, SECONDS)).isTrue();
            // Act: the timer of the first challenge comes during the wait for the second
            // answer, as one does that was on its way when the first answer arrived, and
            // cannot read the clock. The client leaves before the connection ends for that.
            failing.set(late);
            late.start();
            assertThat(reported.await(5, SECONDS)).isTrue();
            client.send(new Packet.Disconnect(ReasonCode.SUCCESS, EMPTY));
            client.send(publication("marker", "1", AT_MOST_ONCE, 0));
            assertThat(taken.poll(5, SECONDS)).isNotNull();
            release.countDown();
            late.join();
            pastRequest.countDown();
            // Assert: the connection ends for the client's DISCONNECT, which discards the Will.
            assertThat(heardEnd()).isEqualTo(DisconnectReason.CLIENT_DISCONNECT);
            watcher.ping();
        } finally {
            release.countDown();
            pastRequest.countDown();
        }
    }

    @Test
    void a_challenge_whose_timer_cannot_start_ends_the_connection() throws Exception {
        // Arrange: a broker with a clock of its own, and a step that challenges the client
        // once the test lets it go.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthenticator sut = renewing((_, _, _) -> {
            running.countDown();
            release.await();
            return RenewalStep.challenge();
        });
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .listener(listener)
                .start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(running.await(5, SECONDS)).isTrue();
            // Act
            timer.failNextSchedule.set(true);
            release.countDown();
            // Assert: no challenge goes out whose answer nothing would wait for.
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.BROKER_ERROR);
        } finally {
            release.countDown();
        }
    }

    @Test
    void steps_that_continue_a_re_authentication_run_before_those_that_begin_one()
            throws Exception {
        // Arrange: one thread for the steps. Two clients have yet to answer the broker's AUTH,
        // and the first step of a third holds the thread until the test lets it go.
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var asked = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = renewing((clientId, number, _) -> {
            asked.add(clientId + " " + number);
            if (clientId.equals("holding")) {
                running.countDown();
                release.await();
            }
            return (clientId.startsWith("answering") && number == 1)
                    ? RenewalStep.challenge()
                    : RenewalStep.renewed();
        });
        try (BrokerServer broker = brokerWith(sut).maxAuthentications(1).start(loopback());
                RawSession answering1 = authenticated(broker.port(), "answering-1");
                RawSession answering2 = authenticated(broker.port(), "answering-2");
                RawSession holding = authenticated(broker.port(), "holding");
                RawSession beginning1 = authenticated(broker.port(), "beginning-1");
                RawSession beginning2 = authenticated(broker.port(), "beginning-2")) {
            answering1.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            answering1.expect(Packet.Auth.class);
            answering2.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            answering2.expect(Packet.Auth.class);
            holding.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(running.await(5, SECONDS)).isTrue();
            // Act: steps of the two kinds come by turns, each once the step before it is in
            // the queue, and then the thread is free.
            beginning1.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            await().atMost(WAIT).until(() -> broker.waitingRenewals() == 1);
            answering1.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            await().atMost(WAIT).until(() -> broker.waitingRenewals() == 2);
            beginning2.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            await().atMost(WAIT).until(() -> broker.waitingRenewals() == 3);
            answering2.send(auth(ReasonCode.CONTINUE_AUTHENTICATION, null));
            await().atMost(WAIT).until(() -> broker.waitingRenewals() == 4);
            release.countDown();
            // Assert: the steps that continue run first, and the steps of each kind in the
            // order in which they came.
            for (RawSession client : List.of(
                    holding, answering1, answering2, beginning1, beginning2
            )) {
                assertThat(client.expect(Packet.Auth.class))
                        .isEqualTo(auth(ReasonCode.SUCCESS, null));
            }
            assertThat(asked).containsExactly(
                    "answering-1 1",
                    "answering-2 1",
                    "holding 1",
                    "answering-1 2",
                    "answering-2 2",
                    "beginning-1 1",
                    "beginning-2 1"
            );
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest(name = "first steps held: {0}")
    @ValueSource(booleans = {true, false})
    void re_authentications_and_first_authentications_do_not_wait_for_each_other(
            boolean firstHeld
    ) throws Exception {
        // Arrange: one thread for the steps of each kind. A step for the client "held" holds
        // its thread until the test lets it go: its first step, or the step with which it
        // authenticates again.
        var holding = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthenticator sut = request -> _ -> {
            boolean held = request.clientId().equals("held");
            if (held && firstHeld) {
                holding.countDown();
                release.await();
            }
            return InitialStep.accept(Authenticator.Scope.all()).withReauthentication(() -> _ -> {
                if (held) {
                    holding.countDown();
                    release.await();
                }
                return RenewalStep.renewed();
            });
        };
        try (BrokerServer broker = brokerWith(sut).maxAuthentications(1).start(loopback());
                RawSession other = authenticated(broker.port(), "other");
                RawSession held = RawSession.open(broker.port(), MqttVersion.V5);
                RawSession late = RawSession.open(broker.port(), MqttVersion.V5)) {
            held.send(connect("held", null));
            if (!firstHeld) {
                held.expect(Packet.ConnAck.class);
                held.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            }
            assertThat(holding.await(5, SECONDS)).isTrue();
            // Act and assert: a client for the other threads has its answer meanwhile.
            if (firstHeld) {
                other.send(auth(ReasonCode.RE_AUTHENTICATE, null));
                assertThat(other.expect(Packet.Auth.class))
                        .isEqualTo(auth(ReasonCode.SUCCESS, null));
            } else {
                late.send(connect("late", null));
                assertThat(late.expect(Packet.ConnAck.class).reasonCode())
                        .isEqualTo(ReasonCode.SUCCESS);
            }
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest
    @EnumSource(End.class)
    void a_connection_that_ends_takes_its_waiting_step_out_of_the_queue(End end)
            throws Exception {
        // Arrange: a broker with a clock of its own, and one thread for the steps, which the
        // step of another client holds until the test lets it go, so that the step of the
        // client "robot" waits in the queue.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var heard = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = renewing((clientId, _, data) -> {
            if (clientId.equals("holding")) {
                running.countDown();
                release.await();
            } else {
                heard.add(text(data));
            }
            return RenewalStep.renewed();
        });
        try (BrokerServer broker = brokerWith(sut)
                .maxAuthentications(1)
                .scheduler(timer)
                .start(loopback());
                RawSession holding = authenticated(broker.port(), "holding");
                RawSession old = accepted(broker.port(), robot(1))) {
            holding.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(running.await(5, SECONDS)).isTrue();
            old.send(auth(ReasonCode.RE_AUTHENTICATE, bytes("old")));
            await().atMost(WAIT).until(() -> broker.waitingRenewals() == 1);
            // Act: the connection ends, and the client connects again.
            end(end, broker, timer, old);
            try (RawSession next = accepted(broker.port(), robot(0))) {
                // Assert: the step has left the queue, and the application hears of it at no
                // time: the new connection authenticates again for itself alone.
                await().atMost(WAIT).until(() -> broker.waitingRenewals() == 0);
                next.send(auth(ReasonCode.RE_AUTHENTICATE, bytes("new")));
                release.countDown();
                assertThat(next.expect(Packet.Auth.class))
                        .isEqualTo(auth(ReasonCode.SUCCESS, null));
                assertThat(heard).containsExactly("new");
            }
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest
    @EnumSource(End.class)
    void the_result_of_a_step_whose_connection_has_ended_reaches_no_one(End end)
            throws Exception {
        // Arrange: a broker with a clock of its own, and one thread for the steps. The step
        // for the data "old" holds the thread until the test lets it go, and then challenges
        // the client.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthenticator sut = renewing((_, _, data) -> {
            if (text(data).equals("old")) {
                running.countDown();
                release.await();
                return RenewalStep.challenge(bytes("stale"));
            }
            return RenewalStep.renewed().withData(bytes("fresh"));
        });
        try (BrokerServer broker = brokerWith(sut)
                .maxAuthentications(1)
                .scheduler(timer)
                .start(loopback());
                RawSession old = accepted(broker.port(), robot(1))) {
            old.send(auth(ReasonCode.RE_AUTHENTICATE, bytes("old")));
            assertThat(running.await(5, SECONDS)).isTrue();
            // Act: the connection ends, the client connects and asks again, and only then
            // the step returns.
            end(end, broker, timer, old);
            try (RawSession next = accepted(broker.port(), robot(0))) {
                int timers = timer.actions.size();
                next.send(auth(ReasonCode.RE_AUTHENTICATE, bytes("new")));
                await().atMost(WAIT).until(() -> broker.waitingRenewals() == 1);
                release.countDown();
                // Assert: the new connection hears of its own re-authentication alone, and
                // the broker waits for no answer to a challenge that it did not send.
                assertThat(next.expect(Packet.Auth.class))
                        .isEqualTo(auth(ReasonCode.SUCCESS, bytes("fresh")));
                next.ping();
                assertThat(timer.actions).hasSize(timers);
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    void a_connection_that_ends_as_its_session_takes_up_the_request_has_no_step()
            throws Exception {
        // Arrange: one thread for the steps. The application disconnects the client "robot"
        // just when its session takes up the AUTH with which it asks to authenticate again.
        var broker = new AtomicReference<BrokerServer>();
        var heard = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = renewing((_, _, data) -> {
            heard.add(text(data));
            return RenewalStep.renewed();
        });
        try (BrokerServer started = brokerWith(sut)
                .maxAuthentications(1)
                .beforeHandle(packet -> {
                    if (packet instanceof Packet.Auth request) {
                        var data = InitialAuthentication.input(request.properties()).data();
                        if (text(data.orElse(null)).equals("old")) {
                            assertThat(broker.get().disconnect("robot")).isTrue();
                        }
                    }
                })
                .start(loopback());
                RawSession old = accepted(started.port(), robot(0))) {
            broker.set(started);
            // Act
            old.send(auth(ReasonCode.RE_AUTHENTICATE, bytes("old")));
            assertThat(old.expect(Packet.Disconnect.class).reasonCode())
                    .isEqualTo(ReasonCode.ADMINISTRATIVE_ACTION);
            // Assert: the one thread, which runs the steps in their order, has had no step
            // for the connection that ended by the time it has run that of the next one.
            try (RawSession next = accepted(started.port(), robot(0))) {
                next.send(auth(ReasonCode.RE_AUTHENTICATE, bytes("new")));
                assertThat(next.expect(Packet.Auth.class))
                        .isEqualTo(auth(ReasonCode.SUCCESS, null));
                assertThat(heard).containsExactly("new");
            }
        }
    }

    @Test
    void a_connection_that_ends_waits_for_no_answer_any_more() throws Exception {
        // Arrange: a broker with a clock of its own, and a client that has a challenge.
        var timer = new BrokerDeadlineTest.ManualTimer();
        EnhancedAuthenticator sut = renewing((_, _, _) -> RenewalStep.challenge());
        try (BrokerServer broker = brokerWith(sut).scheduler(timer).start(loopback())) {
            int timers = timer.clock.pendingTaskCount();
            try (RawSession client = authenticated(broker.port(), "robot")) {
                client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
                client.expect(Packet.Auth.class);
                // Act
                client.disconnect();
            }
            // Assert: the broker has let go of the timer of the challenge, as of every other
            // of the connection.
            timer.awaitPendingTasks(timers);
        }
    }

    @Test
    void a_shutdown_ends_the_connections_whose_re_authentication_goes_on() throws Exception {
        // Arrange: one thread for the steps. One client has yet to answer the broker's AUTH,
        // the step of a second holds the thread until the test lets it go, and the step of a
        // third waits for the thread.
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var asked = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = renewing((clientId, _, _) -> {
            asked.add(clientId);
            if (clientId.equals("answering")) {
                return RenewalStep.challenge();
            }
            running.countDown();
            release.await();
            return RenewalStep.renewed();
        });
        try (BrokerServer broker = brokerWith(sut).maxAuthentications(1).start(loopback());
                RawSession answering = authenticated(broker.port(), "answering");
                RawSession stepRunning = authenticated(broker.port(), "running");
                RawSession stepWaiting = authenticated(broker.port(), "waiting")) {
            answering.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            answering.expect(Packet.Auth.class);
            stepRunning.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(running.await(5, SECONDS)).isTrue();
            stepWaiting.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            await().atMost(WAIT).until(() -> broker.waitingRenewals() == 1);
            // Act
            var delivered = new CompletableFuture<Boolean>();
            Thread.ofPlatform().start(() -> delivered.complete(broker.shutdown(WAIT)));
            // Assert: each of them learns that the broker shuts down, and the broker asks the
            // application about none of them any more: the step that waited for the thread has
            // left the queue with its connection.
            for (RawSession client : List.of(answering, stepRunning, stepWaiting)) {
                assertThat(client.expect(Packet.Disconnect.class).reasonCode())
                        .isEqualTo(ReasonCode.SERVER_SHUTTING_DOWN);
                client.expectClosed();
                client.close();
            }
            assertThat(broker.waitingRenewals()).isZero();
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
        EnhancedAuthenticator sut = renewing((_, _, _) -> {
            running.countDown();
            while (true) {
                try {
                    release.await();
                    return RenewalStep.renewed();
                } catch (InterruptedException _) {
                    interrupted.countDown();
                }
            }
        });
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = authenticated(broker.port(), "robot")) {
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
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
    void authentication_data_reaches_no_log() throws Exception {
        // Arrange: every log of the broker records at its finest level. The authenticator
        // renews the authentication of one client after a challenge, refuses a second after
        // one, and fails for a third; a fourth answers the challenge with a packet that breaks
        // the protocol.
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
        EnhancedAuthenticator sut = renewing((clientId, number, _) -> {
            if (clientId.equals("failing")) {
                throw new IllegalStateException("the accounts are out of reach");
            }
            if (number == 1) {
                return RenewalStep.challenge(fromBroker);
            }
            return clientId.equals("turned-away")
                    ? RenewalStep.refuse()
                    : RenewalStep.renewed().withData(fromBroker);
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
                for (String clientId : List.of("renewed", "turned-away", "failing", "confused")) {
                    try (RawSession client = authenticated(broker.port(), clientId)) {
                        // Act
                        client.send(auth(ReasonCode.RE_AUTHENTICATE, fromClient));
                        if (client.expect(Packet.class) instanceof Packet.Auth) {
                            String named = clientId.equals("confused") ? "OTHER" : METHOD;
                            client.send(new Packet.Auth(
                                    ReasonCode.CONTINUE_AUTHENTICATION,
                                    authentication(named, fromClient)
                            ));
                            client.expect(Packet.class);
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

        // Assert: the logs saw the refusal and the failure, and none of the data in any form.
        var formatter = new SimpleFormatter();
        HexFormat hex = HexFormat.of();
        assertThat(records).extracting(formatter::format)
                .anySatisfy(text -> assertThat(text).contains("re-authentication refused"))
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
    void a_client_in_the_same_jvm_authenticates_again_too() throws Exception {
        // Arrange: a method of two steps, and the link of a client in the broker's JVM, which
        // passes its packets to the broker as they are.
        var heard = new CopyOnWriteArrayList<String>();
        EnhancedAuthenticator sut = renewing((_, number, data) -> {
            heard.add(text(data));
            return (number == 1)
                    ? RenewalStep.challenge(bytes("challenge"))
                    : RenewalStep.renewed().withData(bytes("proof"));
        });
        try (BrokerServer broker = brokerWith(sut).start(loopback())) {
            var link = new InprocLink();
            requireNonNull(InprocBrokers.find(broker.name())).connect(link);
            assertThat(link.awaitAnswer(SECONDS.toNanos(5))).isTrue();
            link.send(item(connect("robot", null)));
            assertThat(received(link)).isInstanceOf(Packet.ConnAck.class);
            // Act
            link.send(item(auth(ReasonCode.RE_AUTHENTICATE, bytes("again"))));
            Packet challenge = received(link);
            link.send(item(auth(ReasonCode.CONTINUE_AUTHENTICATION, bytes("answer"))));
            Packet answer = received(link);
            // Assert
            assertThat(challenge)
                    .isEqualTo(auth(ReasonCode.CONTINUE_AUTHENTICATION, bytes("challenge")));
            assertThat(answer).isEqualTo(auth(ReasonCode.SUCCESS, bytes("proof")));
            assertThat(heard).containsExactly("again", "answer");
            link.endClient();
        }
    }

    // The ways in which the connection of a client ends before its re-authentication does.
    private enum End {
        CLIENT_DISCONNECTS,
        CONNECTION_LOST,
        KEEP_ALIVE_EXPIRES,
        TAKEN_OVER,
        APPLICATION_DISCONNECTS,
        PROTOCOL_BROKEN
    }

    // Ends `connection`, on which the client "robot" has a keep-alive of one second, in the
    // way `end`. A connection that the next one of its client is to take over stays for that.
    private static void end(
            End end,
            BrokerServer broker,
            BrokerDeadlineTest.ManualTimer timer,
            RawSession connection
    ) throws Exception {
        switch (end) {
            case CLIENT_DISCONNECTS ->
                    connection.send(new Packet.Disconnect(ReasonCode.SUCCESS, EMPTY));
            case CONNECTION_LOST -> connection.close();
            case KEEP_ALIVE_EXPIRES -> timer.clock.advance(Duration.ofMillis(1500));
            case TAKEN_OVER -> { }
            case APPLICATION_DISCONNECTS -> assertThat(broker.disconnect("robot")).isTrue();
            case PROTOCOL_BROKEN -> connection.send(new Packet.PingResp());
        }
    }

    // The CONNECT of the client "robot" with the method of the tests and `keepAlive`, for a
    // session that outlasts its connections, so that every connection of the client has the
    // same session of the broker.
    private static Packet.Connect robot(int keepAlive) {
        return connect(
                "robot",
                false,
                keepAlive,
                null,
                null,
                new Property.FourByteValue(PropertyId.SESSION_EXPIRY_INTERVAL, 60)
        );
    }

    // One step of a re-authentication of the client `clientId`: its `number` in the exchange,
    // from 1, and the authentication data that the client sent for it.
    private interface Script {

        RenewalStep step(String clientId, int number, byte @Nullable [] data) throws Exception;
    }

    // An enhanced authenticator that accepts every client with its first step, for every
    // topic, and authenticates it again with exchanges that take each of their steps from
    // `script`.
    private static EnhancedAuthenticator renewing(Script script) {
        return renewing(Authenticator.Scope.all(), script);
    }

    // As above, for clients that it accepts within `scope`.
    private static EnhancedAuthenticator renewing(Authenticator.Scope scope, Script script) {
        return request -> _ -> InitialStep.accept(scope).withReauthentication(() -> {
            // The broker runs the steps of an exchange one after the other.
            var numbers = new ArrayList<Integer>();
            return input -> {
                numbers.add(numbers.size() + 1);
                return script.step(request.clientId(), numbers.size(), input.data().orElse(null));
            };
        });
    }

    // The scope of a client that may publish and subscribe under "own".
    private static Authenticator.Scope own() {
        return Authenticator.Scope.of(
                List.of(new TopicFilter("own/#")),
                List.of(new TopicFilter("own/#"))
        );
    }

    // A client that the broker on `port` has accepted for `request`, at its first step.
    static RawSession accepted(int port, Packet.Connect request) throws Exception {
        RawSession session = RawSession.open(port, MqttVersion.V5);
        try {
            session.send(request);
            assertThat(session.expect(Packet.ConnAck.class).reasonCode())
                    .isEqualTo(ReasonCode.SUCCESS);
            return session;
        } catch (Exception | AssertionError failure) {
            session.close();
            throw failure;
        }
    }

    // Why the connection that ended next did, as the listener heard it.
    private DisconnectReason heardEnd() throws InterruptedException {
        DisconnectReason reason = ended.poll(WAIT.toSeconds(), SECONDS);
        assertThat(reason).as("a call of the listener").isNotNull();
        return requireNonNull(reason);
    }

    static void awaitUninterruptibly(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try {
                latch.await();
                break;
            } catch (InterruptedException _) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
