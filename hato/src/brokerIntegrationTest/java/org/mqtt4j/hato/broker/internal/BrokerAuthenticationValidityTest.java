package org.mqtt4j.hato.broker.internal;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import org.mqtt4j.hato.MqttVersion;
import org.mqtt4j.hato.ReasonCode;
import org.mqtt4j.hato.Topic;
import org.mqtt4j.hato.broker.Authenticator;
import org.mqtt4j.hato.broker.BrokerListener;
import org.mqtt4j.hato.broker.BrokerListener.DisconnectReason;
import org.mqtt4j.hato.broker.EnhancedAuthenticator;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.InitialStep;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.RenewalStep;
import org.mqtt4j.hato.internal.concurrent.Timer;
import org.mqtt4j.hato.internal.protocol.Packet;
import org.mqtt4j.hato.internal.protocol.PacketCodec;
import org.mqtt4j.hato.internal.protocol.Property;
import org.mqtt4j.hato.internal.protocol.PropertyId;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mqtt4j.hato.Qos.AT_LEAST_ONCE;
import static org.mqtt4j.hato.Qos.AT_MOST_ONCE;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.auth;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.authenticated;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.brokerWith;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.bytes;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.connect;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.loopback;
import static org.mqtt4j.hato.broker.internal.BrokerInitialAuthenticationTest.maximumPacketSize;
import static org.mqtt4j.hato.broker.internal.BrokerReauthenticationTest.accepted;
import static org.mqtt4j.hato.broker.internal.BrokerReauthenticationTest.awaitUninterruptibly;
import static org.mqtt4j.hato.broker.internal.RawSession.publication;
import static org.mqtt4j.hato.internal.protocol.Properties.EMPTY;

/// The time until which the authentication of a connection is valid, as an enhanced
/// authenticator gives it with the step that accepts the client or renews its authentication:
/// the end of the connection at that time, what a renewal does to it, a re-authentication that
/// is under way then, a client that has left by then, a time that has passed already, the order
/// of an end and a renewal that come together, a time that passes before the session takes the
/// connection, a time whose timer cannot start or starts for a connection that has ended, and
/// the timer of a connection that has ended.
///
/// The applications of the tests read the system clock for their times, and the brokers count
/// what is left of them by a clock that the tests move.
class BrokerAuthenticationValidityTest {

    private static final Duration WAIT = Duration.ofSeconds(5);

    // For how long the applications of the tests say that an authentication is valid, from the
    // moment at which they read the system clock. The broker reads that clock a moment later, so
    // no test looks at a connection closer to the end of this time than half of it.
    private static final Duration VALIDITY = Duration.ofMinutes(10);

    // Why connections ended, as the broker's listener heard it, in the order of its calls.
    private final BlockingQueue<DisconnectReason> ended = new LinkedBlockingQueue<>();

    private final BrokerListener listener = new BrokerListener() {
        @Override
        public void onDisconnected(Connection connection, DisconnectReason reason) {
            ended.add(reason);
        }
    };

    @Test
    void a_connection_ends_as_any_that_the_broker_closes_once_its_authentication_is_not_valid()
            throws Exception {
        // Arrange: a broker with a clock of its own. The application accepts the client "robot"
        // until a time, and gives it no way to authenticate again. The client has a Will and a
        // session that outlasts its connection, and a watcher subscribes to the Will.
        var timer = new BrokerDeadlineTest.ManualTimer();
        EnhancedAuthenticator sut = request -> _ -> {
            InitialStep.Accepted step = InitialStep.accept(Authenticator.Scope.all());
            return request.clientId().equals("robot")
                    ? step.withValidUntil(Instant.now().plus(VALIDITY))
                    : step;
        };
        var will = new Packet.Will(new Topic("gone"), bytes("robot"), AT_MOST_ONCE, false, EMPTY);
        Packet.Connect robot = connect(
                "robot",
                false,
                0,
                will,
                null,
                new Property.FourByteValue(PropertyId.SESSION_EXPIRY_INTERVAL, 60)
        );
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .listener(listener)
                .start(loopback());
                RawSession watcher = authenticated(broker.port(), "watcher");
                RawSession client = accepted(broker.port(), robot)) {
            watcher.subscribe("gone", AT_MOST_ONCE);
            // Act & Assert: the connection goes on until that time, and ends then.
            timer.clock.advance(VALIDITY.dividedBy(2));
            client.ping();
            timer.clock.advance(VALIDITY.dividedBy(2));
            assertThat(client.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.MAXIMUM_CONNECT_TIME, EMPTY));
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.AUTHENTICATION_EXPIRED);
            // Assert: the Will goes out, and the session waits for the client's next connection.
            assertThat(watcher.expect(Packet.Publish.class).topic()).isEqualTo(new Topic("gone"));
            try (RawSession next = RawSession.open(broker.port(), MqttVersion.V5)) {
                next.send(robot);
                assertThat(next.expect(Packet.ConnAck.class).sessionPresent()).isTrue();
            }
        }
    }

    @Test
    void the_time_of_a_renewal_takes_the_place_of_the_time_that_the_connection_had()
            throws Exception {
        // Arrange: a broker with a clock of its own, whose application accepts the client until
        // a time and renews its authentication until three times as far.
        var timer = new BrokerDeadlineTest.ManualTimer();
        EnhancedAuthenticator sut = renewing(
                true,
                _ -> RenewalStep.renewed()
                        .withValidUntil(Instant.now().plus(VALIDITY.multipliedBy(3)))
        );
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .listener(listener)
                .start(loopback());
                RawSession client = accepted(broker.port(), connect("robot", null))) {
            int timers = timer.clock.pendingTaskCount();
            // Act
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(client.expect(Packet.Auth.class)).isEqualTo(auth(ReasonCode.SUCCESS, null));
            // Assert: the broker counts one time for the connection, as before. The connection
            // goes on beyond the time of its acceptance, and ends at that of the renewal.
            assertThat(timer.clock.pendingTaskCount()).isEqualTo(timers);
            timer.clock.advance(VALIDITY.multipliedBy(2));
            client.ping();
            timer.clock.advance(VALIDITY);
            assertThat(client.expect(Packet.Disconnect.class).reasonCode())
                    .isEqualTo(ReasonCode.MAXIMUM_CONNECT_TIME);
            assertThat(heardEnd()).isEqualTo(DisconnectReason.AUTHENTICATION_EXPIRED);
        }
    }

    @Test
    void a_renewal_without_a_time_leaves_the_connection_the_time_that_it_had() throws Exception {
        // Arrange: a broker with a clock of its own, whose application accepts the client until
        // a time and renews its authentication without one.
        var timer = new BrokerDeadlineTest.ManualTimer();
        EnhancedAuthenticator sut = renewing(true, _ -> RenewalStep.renewed());
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .listener(listener)
                .start(loopback());
                RawSession client = accepted(broker.port(), connect("robot", null))) {
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(client.expect(Packet.Auth.class)).isEqualTo(auth(ReasonCode.SUCCESS, null));
            // Act
            timer.clock.advance(VALIDITY);
            // Assert
            assertThat(client.expect(Packet.Disconnect.class).reasonCode())
                    .isEqualTo(ReasonCode.MAXIMUM_CONNECT_TIME);
            assertThat(heardEnd()).isEqualTo(DisconnectReason.AUTHENTICATION_EXPIRED);
        }
    }

    @ParameterizedTest(name = "the step waits for its thread: {0}")
    @ValueSource(booleans = {false, true})
    void a_re_authentication_under_way_does_not_keep_the_connection_beyond_its_time(boolean waits)
            throws Exception {
        // Arrange: a broker with a clock of its own and one thread for the steps. The step that
        // the thread takes up holds it until the test lets it go, and would then renew until a
        // later time: the step of the client "robot", which the application accepted until a
        // time, or that of another client, behind which the step of "robot" waits.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthenticator sut = renewing(true, _ -> {
            running.countDown();
            release.await();
            return RenewalStep.renewed()
                    .withValidUntil(Instant.now().plus(VALIDITY.multipliedBy(3)));
        });
        try (BrokerServer broker = brokerWith(sut)
                .maxAuthentications(1)
                .scheduler(timer)
                .listener(listener)
                .start(loopback());
                RawSession holding = authenticated(broker.port(), "holding");
                RawSession client = accepted(broker.port(), connect("robot", null))) {
            if (waits) {
                holding.send(auth(ReasonCode.RE_AUTHENTICATE, null));
                assertThat(running.await(5, SECONDS)).isTrue();
                client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
                await().atMost(WAIT).until(() -> broker.waitingRenewals() == 1);
            } else {
                client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
                assertThat(running.await(5, SECONDS)).isTrue();
            }
            // Act
            timer.clock.advance(VALIDITY);
            // Assert
            assertThat(client.expect(Packet.Disconnect.class).reasonCode())
                    .isEqualTo(ReasonCode.MAXIMUM_CONNECT_TIME);
            assertThat(heardEnd()).isEqualTo(DisconnectReason.AUTHENTICATION_EXPIRED);
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest(name = "the session comes to the renewal first: {0}")
    @ValueSource(booleans = {true, false})
    void the_end_of_a_validity_and_a_renewal_count_in_the_order_in_which_the_session_has_them(
            boolean renewalFirst
    ) throws Exception {
        // Arrange: a broker with a clock of its own and one thread for the steps. The
        // application accepts the client "robot" until a time, and the step of its
        // re-authentication holds the thread until the test lets it go and then renews until a
        // later time. The session of the client stops before the client's PINGREQ until the
        // test lets it go on, so that the renewal and the end of the first time wait for it in
        // the order in which they reach it. The step of a second client tells when the thread
        // is done with that of the first.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var threadFree = new CountDownLatch(1);
        var atRequest = new CountDownLatch(1);
        var pastRequest = new CountDownLatch(1);
        EnhancedAuthenticator sut = renewing(true, clientId -> {
            if (clientId.equals("witness")) {
                threadFree.countDown();
                return RenewalStep.renewed();
            }
            running.countDown();
            release.await();
            return RenewalStep.renewed()
                    .withValidUntil(Instant.now().plus(VALIDITY.multipliedBy(3)));
        });
        try (BrokerServer broker = brokerWith(sut)
                .maxAuthentications(1)
                .scheduler(timer)
                .listener(listener)
                .beforeHandle(packet -> {
                    if (packet instanceof Packet.PingReq) {
                        atRequest.countDown();
                        awaitUninterruptibly(pastRequest);
                    }
                })
                .start(loopback());
                RawSession witness = authenticated(broker.port(), "witness");
                RawSession client = accepted(broker.port(), connect("robot", null))) {
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            assertThat(running.await(5, SECONDS)).isTrue();
            client.send(new Packet.PingReq());
            assertThat(atRequest.await(5, SECONDS)).isTrue();
            witness.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            await().atMost(WAIT).until(() -> broker.waitingRenewals() == 1);
            // Act: the renewal and the end of the first time reach the session, one after the
            // other, and then the session goes on.
            if (renewalFirst) {
                release.countDown();
                assertThat(threadFree.await(5, SECONDS)).isTrue();
                timer.clock.advance(VALIDITY);
            } else {
                timer.clock.advance(VALIDITY);
                release.countDown();
                assertThat(threadFree.await(5, SECONDS)).isTrue();
            }
            pastRequest.countDown();
            client.expect(Packet.PingResp.class);
            if (renewalFirst) {
                // Assert: the renewal holds. The end of the first time does nothing, and the
                // connection goes on until the time of the renewal.
                assertThat(client.expect(Packet.Auth.class))
                        .isEqualTo(auth(ReasonCode.SUCCESS, null));
                client.ping();
                timer.clock.advance(VALIDITY.multipliedBy(3));
            }
            // Assert: the connection ends for its time. With the end first, that is the first
            // time, and the renewal behind the end tells the client nothing.
            assertThat(client.expect(Packet.Disconnect.class).reasonCode())
                    .isEqualTo(ReasonCode.MAXIMUM_CONNECT_TIME);
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.AUTHENTICATION_EXPIRED);
        } finally {
            release.countDown();
            pastRequest.countDown();
        }
    }

    @Test
    void a_client_whose_disconnect_has_arrived_is_not_ended_for_its_validity() throws Exception {
        // Arrange: a broker with a clock of its own, whose application accepts the client
        // "robot" until a time. The client has a Will, and a watcher subscribes to it. The
        // session of the client stops before the client's PINGREQ until the test lets it go
        // on, so that the end of the time waits for it, ahead of the DISCONNECT that the client
        // sends after that time. The publication behind the DISCONNECT tells when the selector
        // is done with the DISCONNECT.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var atRequest = new CountDownLatch(1);
        var pastRequest = new CountDownLatch(1);
        var taken = new LinkedBlockingQueue<Packet>();
        EnhancedAuthenticator sut = renewing(true, _ -> RenewalStep.renewed());
        var will = new Packet.Will(new Topic("gone"), bytes("robot"), AT_MOST_ONCE, false, EMPTY);
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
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
            client.send(new Packet.PingReq());
            assertThat(atRequest.await(5, SECONDS)).isTrue();
            // Act: the time comes, the client leaves, and only then the session goes on.
            timer.clock.advance(VALIDITY);
            client.send(new Packet.Disconnect(ReasonCode.SUCCESS, EMPTY));
            client.send(publication("marker", "1", AT_MOST_ONCE, 0));
            assertThat(taken.poll(5, SECONDS)).isNotNull();
            pastRequest.countDown();
            // Assert: the connection ends for the client's DISCONNECT, which discards the Will.
            assertThat(heardEnd()).isEqualTo(DisconnectReason.CLIENT_DISCONNECT);
            watcher.ping();
        } finally {
            pastRequest.countDown();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("passed")
    void a_client_accepted_until_a_time_that_has_passed_is_refused_before_any_other_check(
            String name,
            Supplier<Instant> time
    ) throws Exception {
        // Arrange: a client that takes no packet as large as the CONNACK of its acceptance, for
        // which the broker would refuse it too, with another reason code.
        EnhancedAuthenticator sut = _ -> _ -> InitialStep.accept(Authenticator.Scope.all())
                .withData(new byte[30])
                .withValidUntil(time.get());
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            // Act
            client.send(connect("robot", null, maximumPacketSize(40)));
            // Assert
            assertThat(client.expect(Packet.ConnAck.class))
                    .isEqualTo(new Packet.ConnAck(false, ReasonCode.NOT_AUTHORIZED, EMPTY));
            client.expectClosed();
        }
    }

    private static Stream<Arguments> passed() {
        return Stream.of(
                Arguments.of(
                        "a moment ago",
                        (Supplier<Instant>) () -> Instant.now().minusMillis(1)
                ),
                Arguments.of("the earliest time", (Supplier<Instant>) () -> Instant.MIN)
        );
    }

    @Test
    void a_time_beyond_what_the_broker_s_clock_counts_lets_the_connection_go_on()
            throws Exception {
        // Arrange
        EnhancedAuthenticator sut = _ -> _ -> InitialStep.accept(Authenticator.Scope.all())
                .withValidUntil(Instant.MAX);
        try (BrokerServer broker = brokerWith(sut).start(loopback());
                RawSession client = accepted(broker.port(), connect("robot", null))) {
            // Act & Assert
            client.ping();
        }
    }

    @Test
    void a_renewal_until_a_time_that_has_passed_ends_the_connection_before_any_other_check()
            throws Exception {
        // Arrange: a client that takes packets as large as an AUTH with 24 bytes of data, and a
        // renewal with one byte more, for which the broker would end the connection too, with
        // another reason code.
        int limit = PacketCodec.of(MqttVersion.V5)
                .size(auth(ReasonCode.CONTINUE_AUTHENTICATION, new byte[24]));
        EnhancedAuthenticator sut = renewing(
                false,
                _ -> RenewalStep.renewed()
                        .withData(new byte[25])
                        .withValidUntil(Instant.now().minusMillis(1))
        );
        try (BrokerServer broker = brokerWith(sut).listener(listener).start(loopback());
                RawSession client = accepted(
                        broker.port(),
                        connect("robot", null, maximumPacketSize(limit))
                )) {
            // Act
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            // Assert
            assertThat(client.expect(Packet.Disconnect.class))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.MAXIMUM_CONNECT_TIME, EMPTY));
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.AUTHENTICATION_EXPIRED);
        }
    }

    @Test
    void the_time_of_an_acceptance_counts_from_its_step_while_the_session_has_yet_to_accept()
            throws Exception {
        // Arrange: a broker with a clock of its own, which has run for a while, and whose
        // application accepts the client until a time. The session of the client stops before
        // it takes the connection until the test lets it go on.
        var timer = new BrokerDeadlineTest.ManualTimer();
        timer.clock.advance(VALIDITY);
        var waiting = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthenticator sut = renewing(true, _ -> RenewalStep.renewed());
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .listener(listener)
                .beforeTakeOver(_ -> {
                    waiting.countDown();
                    awaitUninterruptibly(release);
                })
                .start(loopback());
                RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
            client.send(connect("robot", null));
            assertThat(waiting.await(5, SECONDS)).isTrue();
            // Act: a quarter of the time passes before the session takes the connection.
            timer.clock.advance(VALIDITY.dividedBy(4));
            release.countDown();
            // Assert: the broker accepts the client, and ends the connection once the rest of
            // that time is over.
            assertThat(client.expect(Packet.ConnAck.class).reasonCode())
                    .isEqualTo(ReasonCode.SUCCESS);
            timer.clock.advance(VALIDITY.dividedBy(4));
            client.ping();
            timer.clock.advance(VALIDITY.dividedBy(2));
            assertThat(client.expect(Packet.Disconnect.class).reasonCode())
                    .isEqualTo(ReasonCode.MAXIMUM_CONNECT_TIME);
            assertThat(heardEnd()).isEqualTo(DisconnectReason.AUTHENTICATION_EXPIRED);
        } finally {
            release.countDown();
        }
    }

    @Test
    void a_connection_whose_time_passed_before_its_session_took_it_ends_behind_its_connack()
            throws Exception {
        // Arrange: a broker with a clock of its own, whose application accepts each connection
        // of the client "robot" until a time. The client has a session that outlasts its
        // connections, in which two publications wait for the client's next connection: one
        // of 100 bytes that the client has had and not acknowledged, and one that came while
        // the client was away. The session stops before it takes the next connection, which
        // takes packets of 64 bytes, until the test lets it go on.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var returns = new AtomicBoolean();
        var waiting = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthenticator sut = renewing(true, _ -> RenewalStep.renewed());
        Packet.Connect robot = connect(
                "robot",
                false,
                0,
                null,
                null,
                new Property.FourByteValue(PropertyId.SESSION_EXPIRY_INTERVAL, 3600)
        );
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .listener(listener)
                .beforeTakeOver(id -> {
                    if (returns.get() && id.equals("robot")) {
                        waiting.countDown();
                        awaitUninterruptibly(release);
                    }
                })
                .start(loopback());
                RawSession publisher = authenticated(broker.port(), "publisher")) {
            try (RawSession old = accepted(broker.port(), robot)) {
                old.subscribe("news", AT_LEAST_ONCE);
                publisher.publish("news", "x".repeat(100), AT_LEAST_ONCE, 1);
                old.expect(Packet.Publish.class);
                old.disconnect();
            }
            assertThat(heardEnd()).isEqualTo(DisconnectReason.CLIENT_DISCONNECT);
            publisher.publish("news", "1", AT_LEAST_ONCE, 2);
            returns.set(true);
            try (RawSession client = RawSession.open(broker.port(), MqttVersion.V5)) {
                client.send(connect(
                        "robot",
                        false,
                        0,
                        null,
                        null,
                        new Property.FourByteValue(PropertyId.SESSION_EXPIRY_INTERVAL, 3600),
                        maximumPacketSize(64)
                ));
                assertThat(waiting.await(5, SECONDS)).isTrue();
                // Act: the time passes before the session takes the connection.
                timer.clock.advance(VALIDITY);
                release.countDown();
                // Assert: the broker accepts the client, whose time had not passed at its
                // step, and ends the connection behind the CONNACK, ahead of the publications
                // that wait for the client.
                Packet.ConnAck connAck = client.expect(Packet.ConnAck.class);
                assertThat(connAck.reasonCode()).isEqualTo(ReasonCode.SUCCESS);
                assertThat(connAck.sessionPresent()).isTrue();
                assertThat(client.expect(Packet.Disconnect.class).reasonCode())
                        .isEqualTo(ReasonCode.MAXIMUM_CONNECT_TIME);
                client.expectClosed();
                assertThat(heardEnd()).isEqualTo(DisconnectReason.AUTHENTICATION_EXPIRED);
            }
            // Assert: both publications still wait for the client, the first one too, which
            // the connection that ended would not have taken.
            returns.set(false);
            try (RawSession next = accepted(broker.port(), robot)) {
                Packet.Publish again = next.expect(Packet.Publish.class);
                assertThat(again.dup()).isTrue();
                assertThat(again.payload()).hasSize(100);
                assertThat(next.expect(Packet.Publish.class).payload()).isEqualTo(bytes("1"));
            }
        } finally {
            release.countDown();
        }
    }

    @Test
    void an_acceptance_whose_timer_cannot_start_takes_no_session_over() throws Exception {
        // Arrange: a broker whose timer fails as it is to count the time of the second
        // acceptance of the client "robot", whose first connection goes on.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var first = new AtomicBoolean(true);
        EnhancedAuthenticator sut = _ -> _ -> {
            InitialStep.Accepted step = InitialStep.accept(Authenticator.Scope.all());
            if (first.getAndSet(false)) {
                return step;
            }
            timer.failNextSchedule.set(true);
            return step.withValidUntil(Instant.now().plus(VALIDITY));
        };
        try (BrokerServer broker = brokerWith(sut).scheduler(timer).start(loopback());
                RawSession earlier = accepted(broker.port(), connect("robot", null));
                RawSession later = RawSession.open(broker.port(), MqttVersion.V5)) {
            // Act
            later.send(connect("robot", null));
            // Assert: the client hears of no acceptance whose time nothing counts, and the
            // connection that it would have taken over goes on.
            later.expectClosed();
            earlier.ping();
        }
    }

    @Test
    void an_acceptance_whose_connection_ends_as_its_timer_starts_takes_no_session_over()
            throws Exception {
        // Arrange: a broker with a clock of its own, whose application accepts the second
        // connection of the client "robot" until a time. The keep-alive of that connection
        // runs out as the broker sets the timer of that time, and the first connection of the
        // client goes on.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var second = new AtomicBoolean();
        var ahead = new AtomicReference<@Nullable Runnable>();
        EnhancedAuthenticator sut = _ -> _ -> {
            InitialStep.Accepted step = InitialStep.accept(Authenticator.Scope.all());
            return second.get() ? step.withValidUntil(Instant.now().plus(VALIDITY)) : step;
        };
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(running(timer, ahead))
                .beforeTakeOver(_ -> {
                    if (second.get()) {
                        ahead.set(() -> timer.clock.advance(Duration.ofSeconds(2)));
                    }
                })
                .start(loopback());
                RawSession earlier = accepted(broker.port(), connect("robot", null));
                RawSession later = RawSession.open(broker.port(), MqttVersion.V5)) {
            // Act
            second.set(true);
            later.send(connect("robot", true, 1, null, null));
            // Assert: the connection that has ended takes nothing over, and the connection
            // that it would have taken over goes on.
            later.expectClosed();
            earlier.ping();
        }
    }

    @Test
    void a_renewal_whose_timer_cannot_start_does_not_end_a_client_that_leaves_meanwhile()
            throws Exception {
        // Arrange: a broker with a clock of its own, whose timer waits for the test as it is
        // to count the time of the renewal, and then fails. The client has a Will, and a
        // watcher subscribes to it. The publication behind the client's DISCONNECT tells when
        // the selector is done with the DISCONNECT.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var ahead = new AtomicReference<@Nullable Runnable>();
        var atTimer = new CountDownLatch(1);
        var pastTimer = new CountDownLatch(1);
        var taken = new LinkedBlockingQueue<Packet>();
        EnhancedAuthenticator sut = renewing(false, _ -> {
            ahead.set(() -> {
                atTimer.countDown();
                awaitUninterruptibly(pastTimer);
                throw new IllegalStateException("Injected scheduling failure");
            });
            return RenewalStep.renewed().withValidUntil(Instant.now().plus(VALIDITY));
        });
        var will = new Packet.Will(new Topic("gone"), bytes("robot"), AT_MOST_ONCE, false, EMPTY);
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(running(timer, ahead))
                .listener(listener)
                .beforeProcess(packet -> {
                    if (packet instanceof Packet.Publish) {
                        taken.add(packet);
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
            assertThat(atTimer.await(5, SECONDS)).isTrue();
            // Act: the client leaves while the broker sets the timer, which then fails.
            client.send(new Packet.Disconnect(ReasonCode.SUCCESS, EMPTY));
            client.send(publication("marker", "1", AT_MOST_ONCE, 0));
            assertThat(taken.poll(5, SECONDS)).isNotNull();
            pastTimer.countDown();
            // Assert: the connection ends for the client's DISCONNECT, which discards the Will.
            assertThat(heardEnd()).isEqualTo(DisconnectReason.CLIENT_DISCONNECT);
            watcher.ping();
        } finally {
            pastTimer.countDown();
        }
    }

    @Test
    void a_renewal_whose_timer_cannot_start_ends_the_connection_untold() throws Exception {
        // Arrange: a broker whose timer fails as it is to count the time of the renewal.
        var timer = new BrokerDeadlineTest.ManualTimer();
        EnhancedAuthenticator sut = renewing(false, _ -> {
            timer.failNextSchedule.set(true);
            return RenewalStep.renewed().withValidUntil(Instant.now().plus(VALIDITY));
        });
        try (BrokerServer broker = brokerWith(sut)
                .scheduler(timer)
                .listener(listener)
                .start(loopback());
                RawSession client = accepted(broker.port(), connect("robot", null))) {
            // Act
            client.send(auth(ReasonCode.RE_AUTHENTICATE, null));
            // Assert: the client hears of no renewal whose time nothing counts.
            client.expectClosed();
            assertThat(heardEnd()).isEqualTo(DisconnectReason.BROKER_ERROR);
        }
    }

    @Test
    void a_connection_that_ends_leaves_no_timer_of_its_validity() throws Exception {
        // Arrange: a broker with a clock of its own, which counts the time until which its
        // application accepted the client.
        var timer = new BrokerDeadlineTest.ManualTimer();
        EnhancedAuthenticator sut = renewing(true, _ -> RenewalStep.renewed());
        try (BrokerServer broker = brokerWith(sut).scheduler(timer).start(loopback())) {
            int timers = timer.clock.pendingTaskCount();
            try (RawSession client = accepted(broker.port(), connect("robot", null))) {
                assertThat(timer.clock.pendingTaskCount()).isEqualTo(timers + 1);
                // Act
                client.disconnect();
            }
            // Assert
            timer.awaitPendingTasks(timers);
        }
    }

    @Test
    void a_renewal_for_a_connection_that_has_ended_leaves_no_timer_of_its_time()
            throws Exception {
        // Arrange: a broker with a clock of its own and one thread for the steps. The
        // application accepts each connection of the client "robot" until a time. The step of
        // the first connection holds the thread until the test lets it go and then renews until
        // a later time, and the step of the second renews without one. The client has a session
        // that outlasts its connections, so that one session has both.
        var timer = new BrokerDeadlineTest.ManualTimer();
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var steps = new AtomicInteger();
        EnhancedAuthenticator sut = renewing(true, _ -> {
            if (steps.getAndIncrement() > 0) {
                return RenewalStep.renewed();
            }
            running.countDown();
            release.await();
            return RenewalStep.renewed()
                    .withValidUntil(Instant.now().plus(VALIDITY.multipliedBy(3)));
        });
        Packet.Connect robot = connect(
                "robot",
                false,
                0,
                null,
                null,
                new Property.FourByteValue(PropertyId.SESSION_EXPIRY_INTERVAL, 60)
        );
        try (BrokerServer broker = brokerWith(sut)
                .maxAuthentications(1)
                .scheduler(timer)
                .start(loopback())) {
            int timers = timer.clock.pendingTaskCount();
            try (RawSession old = accepted(broker.port(), robot)) {
                old.send(auth(ReasonCode.RE_AUTHENTICATE, null));
                assertThat(running.await(5, SECONDS)).isTrue();
                // Act: the client leaves and connects again, and only then the step of its
                // first connection returns, ahead of the step of the second.
                old.disconnect();
            }
            try (RawSession next = accepted(broker.port(), robot)) {
                next.send(auth(ReasonCode.RE_AUTHENTICATE, null));
                await().atMost(WAIT).until(() -> broker.waitingRenewals() == 1);
                release.countDown();
                assertThat(next.expect(Packet.Auth.class))
                        .isEqualTo(auth(ReasonCode.SUCCESS, null));
                // Assert: the broker counts the time of the second connection's acceptance
                // alone, and not that of the renewal, which came for a connection that had
                // ended.
                timer.awaitPendingTasks(timers + 1);
            }
        } finally {
            release.countDown();
        }
    }

    // An enhanced authenticator that accepts every client at its first step, for every topic:
    // the client "robot" until VALIDITY from then if `limited`, and any other without such a
    // time. Each of them authenticates again with one step, which `renewal` gives.
    private static EnhancedAuthenticator renewing(boolean limited, Renewal renewal) {
        return request -> _ -> {
            InitialStep.Accepted step = InitialStep.accept(Authenticator.Scope.all())
                    .withReauthentication(() -> _ -> renewal.step(request.clientId()));
            return (limited && request.clientId().equals("robot"))
                    ? step.withValidUntil(Instant.now().plus(VALIDITY))
                    : step;
        };
    }

    // A timer like `timer`, which first runs what the test has put into `ahead`, once, as the
    // broker sets its next timer.
    private static Timer running(
            BrokerDeadlineTest.ManualTimer timer,
            AtomicReference<@Nullable Runnable> ahead
    ) {
        return new Timer() {
            @Override
            public long nanoTime() {
                return timer.nanoTime();
            }

            @Override
            public Cancellable schedule(Duration delay, Runnable task) {
                Runnable first = ahead.getAndSet(null);
                if (first != null) {
                    first.run();
                }
                return timer.schedule(delay, task);
            }
        };
    }

    // The one step of a re-authentication of the client `clientId`.
    private interface Renewal {

        RenewalStep step(String clientId) throws Exception;
    }

    // Why the connection that ended next did, as the listener heard it.
    private DisconnectReason heardEnd() throws InterruptedException {
        DisconnectReason reason = ended.poll(WAIT.toSeconds(), SECONDS);
        assertThat(reason).as("a call of the listener").isNotNull();
        return requireNonNull(reason);
    }
}
