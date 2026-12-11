package org.mqtt4j.hato.client.internal;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import org.mqtt4j.hato.AckMode;
import org.mqtt4j.hato.ConnAck;
import org.mqtt4j.hato.ConnectionListener;
import org.mqtt4j.hato.Disconnection;
import org.mqtt4j.hato.EnhancedAuthentication;
import org.mqtt4j.hato.EnhancedAuthentication.Exchange;
import org.mqtt4j.hato.EnhancedAuthentication.Input;
import org.mqtt4j.hato.MqttCapacityException;
import org.mqtt4j.hato.MqttClient;
import org.mqtt4j.hato.MqttClientBuilder;
import org.mqtt4j.hato.MqttConnectException;
import org.mqtt4j.hato.MqttConnectionLostException;
import org.mqtt4j.hato.MqttCredentials;
import org.mqtt4j.hato.MqttDelivery;
import org.mqtt4j.hato.MqttMessage;
import org.mqtt4j.hato.MqttNotConnectedException;
import org.mqtt4j.hato.MqttVersion;
import org.mqtt4j.hato.PublishResult;
import org.mqtt4j.hato.PullSubscription;
import org.mqtt4j.hato.Qos;
import org.mqtt4j.hato.ReasonCode;
import org.mqtt4j.hato.ReceiveResult;
import org.mqtt4j.hato.ReconnectPolicy;
import org.mqtt4j.hato.Subscribe;
import org.mqtt4j.hato.TimerScheduler;
import org.mqtt4j.hato.Topic;
import org.mqtt4j.hato.TopicFilter;
import org.mqtt4j.hato.Transport;
import org.mqtt4j.hato.internal.protocol.Packet;
import org.mqtt4j.hato.internal.protocol.Properties;
import org.mqtt4j.hato.internal.protocol.Property;
import org.mqtt4j.hato.internal.protocol.PropertyId;
import org.mqtt4j.hato.testkit.ManualTimerScheduler;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.mqtt4j.hato.internal.protocol.Properties.EMPTY;

/// The first authentication of a client with an enhanced authentication, and the
/// re-authentication of its established connection, through the whole client: the calls of the
/// application's exchange, what the client makes of what they return or throw, the calls never
/// overlapping, and the reader of a transport that can pause. The rules of the packets themselves
/// are those of `SessionCoreTest`.
///
/// Each test runs with both ways in which the transports hand what they read to the client, as
/// those of `ClientActorTest` do.
@ParameterizedClass(name = "{0} reads")
@EnumSource(ScriptTransport.Reads.class)
class ClientAuthenticationTest {

    // The Authentication Method of the tests, which stands for no real mechanism.
    private static final String METHOD = "ROUNDS";

    private final ScriptTransport.Reads reads;
    private final ManualTimerScheduler scheduler = new ManualTimerScheduler();
    private final LinkedBlockingQueue<ScriptTransport> transports = new LinkedBlockingQueue<>();

    // Runs as the client asks for the transport of a connection, before the transport exists.
    private volatile Runnable beforeTransport = () -> { };

    // Runs before each clock read of the actor thread, which reads the clock for every event
    // that it handles. A test holds the actor here.
    private volatile Runnable beforeActorTime = () -> { };

    // The tests' clock, as the client reads it.
    private final TimerScheduler clock = new TimerScheduler() {

        private volatile @Nullable Thread actor;

        @Override
        public long nanoTime() {
            // The client's first clock read is on its actor thread.
            if (actor == null) {
                actor = Thread.currentThread();
            }
            if (actor == Thread.currentThread()) {
                beforeActorTime.run();
            }
            return scheduler.nanoTime();
        }

        @Override
        public Cancellable schedule(Duration delay, Runnable task) {
            return scheduler.schedule(delay, task);
        }
    };

    ClientAuthenticationTest(ScriptTransport.Reads reads) {
        this.reads = reads;
    }

    @Test
    void an_exchange_authenticates_the_client_step_by_step() throws Exception {
        // Arrange: an exchange that records what the broker sent to each of its steps.
        var steps = new LinkedBlockingQueue<String>();
        EnhancedAuthentication authentication = () -> {
            steps.add("begin");
            return new Exchange() {
                @Override
                public Optional<byte[]> first() {
                    steps.add("first");
                    return Optional.of(bytes("hello"));
                }

                @Override
                public Optional<byte[]> answer(Input input) {
                    steps.add("answer to " + text(input.data().orElse(null)));
                    return input.data().map(data -> bytes("re: " + new String(data, UTF_8)));
                }

                @Override
                public void accepted(Input input) {
                    steps.add("accepted with " + text(input.data().orElse(null)));
                }
            };
        };
        try (MqttClient sut = builder(authentication)
                .credentials(() -> MqttCredentials.of("user"))
                .build()) {
            // Act & Assert: the CONNECT names the method and carries what the exchange began with,
            // beside the credentials.
            CompletableFuture<ConnAck> connected = sut.connect();
            ScriptTransport transport = nextTransport();
            assertThat(transport.sent.poll(5, SECONDS)).isInstanceOfSatisfying(
                    Packet.Connect.class,
                    connect -> {
                        assertThat(connect.username()).isEqualTo("user");
                        assertThat(authenticationOf(connect.properties()))
                                .isEqualTo(authentication(bytes("hello")));
                    }
            );

            // Act & Assert: every AUTH of the broker's has an answer, with data or without.
            transport.receive(challenge(bytes("who")));
            assertThat(transport.sent.poll(5, SECONDS)).isEqualTo(challenge(bytes("re: who")));
            transport.receive(challenge(null));
            assertThat(transport.sent.poll(5, SECONDS)).isEqualTo(challenge(null));

            // Act & Assert: the CONNACK goes to the exchange, and the connection is established.
            transport.receive(accepting(bytes("proof")));
            assertThat(connected.get(5, SECONDS).sessionPresent()).isFalse();
            assertThat(steps).containsExactly(
                    "begin",
                    "first",
                    "answer to who",
                    "answer to nothing",
                    "accepted with proof"
            );
        }
    }

    @Test
    void a_packet_without_authentication_data_differs_from_one_with_data_of_no_bytes()
            throws Exception {
        // Arrange
        var seen = new LinkedBlockingQueue<String>();
        EnhancedAuthentication authentication = () -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.of(new byte[0]);
            }

            @Override
            public Optional<byte[]> answer(Input input) {
                seen.add(input.data().map(data -> data.length + " bytes").orElse("nothing"));
                return Optional.empty();
            }

            @Override
            public void accepted(Input input) {
                seen.add(input.data().map(data -> data.length + " bytes").orElse("nothing"));
            }
        };
        try (MqttClient sut = builder(authentication).build()) {
            CompletableFuture<ConnAck> connected = sut.connect();
            ScriptTransport transport = nextTransport();

            // Act
            Packet connect = requireNonNull(transport.sent.poll(5, SECONDS));
            transport.receive(challenge(new byte[0]));
            assertThat(transport.sent.poll(5, SECONDS)).isEqualTo(challenge(null));
            transport.receive(accepting(null));
            connected.get(5, SECONDS);

            // Assert: in both directions.
            assertThat(authenticationOf(connect.properties()))
                    .isEqualTo(authentication(new byte[0]));
            assertThat(seen).containsExactly("0 bytes", "nothing");
        }
    }

    @Test
    void each_reading_of_the_authentication_data_gives_a_copy() throws Exception {
        // Arrange: an exchange that overwrites what it read first.
        var second = new CompletableFuture<byte[]>();
        EnhancedAuthentication authentication = () -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.empty();
            }

            @Override
            public void accepted(Input input) {
                Arrays.fill(input.data().orElseThrow(), (byte) 0);
                second.complete(input.data().orElseThrow());
            }
        };
        try (MqttClient sut = builder(authentication).build()) {
            CompletableFuture<ConnAck> connected = sut.connect();
            ScriptTransport transport = nextTransport();
            assertThat(transport.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);

            // Act
            transport.receive(accepting(bytes("proof")));

            // Assert
            connected.get(5, SECONDS);
            assertThat(second.get(5, SECONDS)).isEqualTo(bytes("proof"));
        }
    }

    @Test
    void the_client_sends_the_data_as_a_call_returned_it() throws Exception {
        // Arrange: an exchange that clears its array once the call has returned, before the
        // client has a transport to send it on.
        byte[] returned = bytes("hello");
        beforeTransport = () -> Arrays.fill(returned, (byte) 0);
        try (MqttClient sut = builder(() -> () -> Optional.of(returned)).build()) {
            // Act
            CompletableFuture<ConnAck> connected = sut.connect();

            // Assert
            ScriptTransport transport = nextTransport();
            assertThat(transport.sent.poll(5, SECONDS)).isInstanceOfSatisfying(
                    Packet.Connect.class,
                    connect -> assertThat(authenticationOf(connect.properties()))
                            .isEqualTo(authentication(bytes("hello")))
            );
            transport.receive(accepting(null));
            connected.get(5, SECONDS);
        }
    }

    @Test
    void authentication_data_may_take_up_to_65535_bytes() throws Exception {
        // Arrange
        var largest = new byte[65_535];
        Arrays.fill(largest, (byte) 7);
        EnhancedAuthentication authentication = () -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.of(largest);
            }

            @Override
            public Optional<byte[]> answer(Input input) {
                return Optional.of(largest);
            }
        };
        try (MqttClient sut = builder(authentication).build()) {
            // Act & Assert
            CompletableFuture<ConnAck> connected = sut.connect();
            ScriptTransport transport = nextTransport();
            assertThat(transport.sent.poll(5, SECONDS)).isInstanceOfSatisfying(
                    Packet.Connect.class,
                    connect -> assertThat(authenticationOf(connect.properties()))
                            .isEqualTo(authentication(largest))
            );
            transport.receive(challenge(null));
            assertThat(transport.sent.poll(5, SECONDS)).isEqualTo(challenge(largest));
            transport.receive(accepting(null));
            connected.get(5, SECONDS);
        }
    }

    @SuppressWarnings("NullAway") // Deliberately violates the interface's non-null contracts.
    static Stream<Arguments> startsThatFail() {
        var failure = new IllegalStateException("no exchange");
        return Stream.of(
                Arguments.of(
                        Named.<EnhancedAuthentication>of("begin throws", () -> {
                            throw failure;
                        }),
                        IllegalStateException.class,
                        "no exchange"
                ),
                Arguments.of(
                        Named.<EnhancedAuthentication>of("begin returns null", () -> null),
                        NullPointerException.class,
                        "Enhanced authentication began no exchange"
                ),
                Arguments.of(
                        Named.<EnhancedAuthentication>of("first throws", () -> () -> {
                            throw failure;
                        }),
                        IllegalStateException.class,
                        "no exchange"
                ),
                Arguments.of(
                        Named.<EnhancedAuthentication>of("first returns null", () -> () -> null),
                        NullPointerException.class,
                        "Enhanced authentication returned null"
                ),
                Arguments.of(
                        Named.<EnhancedAuthentication>of(
                                "first returns more than a packet carries",
                                () -> () -> Optional.of(new byte[65_536])
                        ),
                        IllegalArgumentException.class,
                        "Authentication data exceeds 65535 bytes"
                )
        );
    }

    @ParameterizedTest
    @MethodSource("startsThatFail")
    void an_exchange_that_cannot_start_fails_its_attempt_before_a_transport_opens(
            EnhancedAuthentication failing,
            Class<? extends Throwable> cause,
            String message
    ) throws Exception {
        // Arrange: only the first attempt fails.
        var attempts = new AtomicInteger();
        EnhancedAuthentication authentication = () -> attempts.incrementAndGet() == 1
                ? failing.begin()
                : Optional::empty;
        try (MqttClient sut = builder(authentication).build()) {
            // Act
            CompletableFuture<ConnAck> first = sut.connect();

            // Assert
            assertThatThrownBy(() -> first.get(5, SECONDS))
                    .hasCauseInstanceOf(MqttConnectException.class)
                    .hasRootCauseInstanceOf(cause)
                    .hasRootCauseMessage(message);
            assertThat(transports).isEmpty();

            // Act & Assert: the failure was that attempt's alone.
            CompletableFuture<ConnAck> second = sut.connect();
            ScriptTransport transport = nextTransport();
            assertThat(transport.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);
            transport.receive(accepting(null));
            second.get(5, SECONDS);
        }
    }

    @SuppressWarnings("NullAway") // Deliberately violates the interface's non-null contracts.
    static Stream<Arguments> answersThatFail() {
        return Stream.of(
                Arguments.of(
                        Named.of("answer throws", answering(_ -> {
                            throw new IllegalStateException("no answer");
                        })),
                        IllegalStateException.class
                ),
                Arguments.of(
                        Named.of("answer returns null", answering(_ -> null)),
                        NullPointerException.class
                ),
                Arguments.of(
                        Named.of(
                                "answer returns more than a packet carries",
                                answering(_ -> Optional.of(new byte[65_536]))
                        ),
                        IllegalArgumentException.class
                ),
                Arguments.of(
                        Named.<Exchange>of("the exchange expects no AUTH", Optional::empty),
                        UnsupportedOperationException.class
                )
        );
    }

    @ParameterizedTest
    @MethodSource("answersThatFail")
    void an_exchange_that_cannot_answer_closes_the_connection_without_disconnect(
            Exchange failing,
            Class<? extends Throwable> cause
    ) throws Exception {
        // Arrange
        try (MqttClient sut = builder(() -> failing).build()) {
            CompletableFuture<ConnAck> connected = sut.connect();
            ScriptTransport transport = nextTransport();
            assertThat(transport.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);

            // Act
            transport.receive(challenge(null));

            // Assert
            assertThatThrownBy(() -> connected.get(5, SECONDS))
                    .hasCauseInstanceOf(MqttConnectException.class)
                    .hasRootCauseInstanceOf(cause);
            await().until(() -> transport.closed);
            assertThat(transport.sent).isEmpty();
        }
    }

    @Test
    void every_attempt_begins_an_exchange_of_its_own() throws Exception {
        // Arrange: each exchange records its own calls.
        var exchanges = new CopyOnWriteArrayList<List<String>>();
        EnhancedAuthentication authentication = () -> {
            var calls = new CopyOnWriteArrayList<String>();
            exchanges.add(calls);
            return new Exchange() {
                @Override
                public Optional<byte[]> first() {
                    calls.add("first");
                    return Optional.empty();
                }

                @Override
                public Optional<byte[]> answer(Input input) {
                    calls.add("answer");
                    return Optional.empty();
                }

                @Override
                public void accepted(Input input) {
                    calls.add("accepted");
                }
            };
        };
        try (MqttClient sut = builder(authentication).build()) {
            // Act: the broker refuses the first attempt in the middle of its exchange.
            CompletableFuture<ConnAck> refused = sut.connect();
            ScriptTransport first = nextTransport();
            assertThat(first.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);
            first.receive(challenge(null));
            assertThat(first.sent.poll(5, SECONDS)).isEqualTo(challenge(null));
            first.receive(new Packet.ConnAck(false, ReasonCode.NOT_AUTHORIZED, EMPTY));
            assertThatThrownBy(() -> refused.get(5, SECONDS))
                    .hasCauseInstanceOf(MqttConnectException.class);

            // Act: the second attempt goes through.
            CompletableFuture<ConnAck> connected = sut.connect();
            ScriptTransport second = nextTransport();
            assertThat(second.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);
            second.receive(challenge(null));
            assertThat(second.sent.poll(5, SECONDS)).isEqualTo(challenge(null));
            second.receive(accepting(null));
            connected.get(5, SECONDS);

            // Assert: the second attempt went to a new exchange from its first step.
            assertThat(exchanges).containsExactly(
                    List.of("first", "answer"),
                    List.of("first", "answer", "accepted")
            );
        }
    }

    @Test
    void the_end_of_an_attempt_interrupts_the_call_that_runs() throws Exception {
        // Arrange: an answer that waits until it is interrupted.
        var entered = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        EnhancedAuthentication authentication = () -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.empty();
            }

            @Override
            public Optional<byte[]> answer(Input input) throws InterruptedException {
                entered.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException interruption) {
                    interrupted.countDown();
                    throw interruption;
                }
                return Optional.empty();
            }
        };
        try (MqttClient sut = builder(authentication).build()) {
            CompletableFuture<ConnAck> connected = sut.connect();
            ScriptTransport transport = nextTransport();
            assertThat(transport.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);
            transport.receive(challenge(null));
            assertThat(entered.await(5, SECONDS)).isTrue();

            // Act: the attempt ends at its deadline, which the broker's AUTH did not move.
            scheduler.advance(Duration.ofSeconds(30));

            // Assert
            assertThatThrownBy(() -> connected.get(5, SECONDS))
                    .hasCauseInstanceOf(MqttConnectException.class)
                    .hasRootCauseInstanceOf(TimeoutException.class);
            assertThat(interrupted.await(5, SECONDS)).isTrue();
            await().until(() -> transport.closed);
            assertThat(transport.sent).isEmpty();
        }
    }

    @Test
    void a_call_that_ignores_interruption_delays_the_next_attempt_and_gives_it_nothing()
            throws Exception {
        // Arrange: the first step of the first exchange ignores its interruption.
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var begun = new AtomicInteger();
        var active = new AtomicInteger();
        var maximum = new AtomicInteger();
        EnhancedAuthentication authentication = () -> {
            int exchange = begun.incrementAndGet();
            return () -> {
                int running = active.incrementAndGet();
                maximum.accumulateAndGet(running, Math::max);
                try {
                    if (exchange == 1) {
                        entered.countDown();
                        awaitIgnoringInterrupts(release);
                        return Optional.of(bytes("expired"));
                    }
                    assertThat(Thread.currentThread().isInterrupted()).isFalse();
                    return Optional.of(bytes("current"));
                } finally {
                    active.decrementAndGet();
                }
            };
        };
        try (MqttClient sut = builder(authentication).build()) {
            CompletableFuture<ConnAck> first = sut.connect();
            assertThat(entered.await(5, SECONDS)).isTrue();
            await().pollInterval(Duration.ofMillis(1))
                    .until(() -> scheduler.pendingTaskCount() == 1);

            // Act: two attempts expire while the first call still runs.
            scheduler.advance(Duration.ofSeconds(30));
            assertThatThrownBy(() -> first.get(5, SECONDS))
                    .hasCauseInstanceOf(MqttConnectException.class)
                    .hasRootCauseInstanceOf(TimeoutException.class);
            CompletableFuture<ConnAck> second = sut.connect();
            await().pollInterval(Duration.ofMillis(1))
                    .until(() -> scheduler.pendingTaskCount() == 1);
            scheduler.advance(Duration.ofSeconds(30));
            assertThatThrownBy(() -> second.get(5, SECONDS))
                    .hasCauseInstanceOf(MqttConnectException.class);
            CompletableFuture<ConnAck> third = sut.connect();
            await().pollInterval(Duration.ofMillis(1))
                    .until(() -> scheduler.pendingTaskCount() == 1);
            assertThat(begun).hasValue(1);
            assertThat(transports).isEmpty();
            release.countDown();

            // Assert: the third attempt begins its own exchange once the call has returned, and
            // sends what that exchange gave.
            ScriptTransport transport = nextTransport();
            assertThat(transport.sent.poll(5, SECONDS)).isInstanceOfSatisfying(
                    Packet.Connect.class,
                    connect -> assertThat(authenticationOf(connect.properties()))
                            .isEqualTo(authentication(bytes("current")))
            );
            transport.receive(accepting(null));
            third.get(5, SECONDS);
            assertThat(transports).isEmpty();
            assertThat(begun).hasValue(2);
            assertThat(maximum).hasValue(1);
        } finally {
            release.countDown();
        }
    }

    @Test
    @SuppressWarnings("try") // Closing while the call runs is the behavior under test.
    void closing_the_client_interrupts_the_call_that_runs() throws Exception {
        // Arrange: the broker has accepted the connection, and the exchange has yet to.
        var entered = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        EnhancedAuthentication authentication = () -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.empty();
            }

            @Override
            public void accepted(Input input) throws InterruptedException {
                entered.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException interruption) {
                    interrupted.countDown();
                    throw interruption;
                }
            }
        };
        try (MqttClient sut = builder(authentication).build()) {
            CompletableFuture<ConnAck> connected = sut.connect();
            ScriptTransport transport = nextTransport();
            assertThat(transport.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);
            transport.receive(accepting(null));
            assertThat(entered.await(5, SECONDS)).isTrue();

            // Act
            sut.close();

            // Assert
            assertThat(interrupted.await(5, SECONDS)).isTrue();
            assertThatThrownBy(() -> connected.get(5, SECONDS))
                    .hasCauseInstanceOf(MqttConnectException.class);
            assertThat(transport.closed).isTrue();
        }
    }

    @Test
    void a_connection_that_closes_before_its_acceptance_is_established_and_then_ends()
            throws Exception {
        // Arrange: an exchange whose last step a test holds.
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var notices = new LinkedBlockingQueue<String>();
        var listener = new ConnectionListener() {
            @Override
            public void onConnected(ConnAck ack) {
                notices.add("connected");
            }

            @Override
            public void onDisconnected(Disconnection disconnection) {
                notices.add("disconnected");
            }
        };
        EnhancedAuthentication authentication = () -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.empty();
            }

            @Override
            public void accepted(Input input) {
                entered.countDown();
                waitFor(release);
            }
        };
        try (MqttClient sut = builder(authentication).connectionListener(listener).build()) {
            CompletableFuture<ConnAck> connected = sut.connect();
            ScriptTransport transport = nextTransport();
            assertThat(transport.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);
            transport.receive(accepting(null));
            assertThat(entered.await(5, SECONDS)).isTrue();

            // Act: the transport ends while the application accepts the connection.
            transport.finishClose();
            await().until(() -> ((ClientActor) sut).usage().mailboxEvents() == 0);

            // Assert: the end waits for the acceptance.
            assertThat(connected).isNotDone();
            assertThat(notices).isEmpty();

            // Act
            release.countDown();

            // Assert: the connection is established and then ends, as one that the broker
            // closes right after its CONNACK, and takes no DISCONNECT.
            connected.get(5, SECONDS);
            assertThat(notices.poll(5, SECONDS)).isEqualTo("connected");
            assertThat(notices.poll(5, SECONDS)).isEqualTo("disconnected");
            assertThat(transport.sent).isEmpty();
        } finally {
            release.countDown();
        }
    }

    @Test
    void a_connection_that_the_exchange_does_not_accept_fails_its_attempt_once_it_has_closed()
            throws Exception {
        // Arrange: an exchange that does not accept the broker, and a transport that reports
        // its close when the test says so.
        var refusal = new IllegalStateException("The broker did not prove itself");
        EnhancedAuthentication authentication = () -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.empty();
            }

            @Override
            public void accepted(Input input) {
                throw refusal;
            }
        };
        try (MqttClient sut = builder(authentication).build()) {
            CompletableFuture<ConnAck> connected = sut.connect();
            ScriptTransport transport = nextTransport();
            transport.deferCloseReport = true;
            assertThat(transport.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);

            // Act: the broker accepts the connection.
            transport.receive(accepting(null));

            // Assert: the client leaves with DISCONNECT and closes its transport, and the
            // attempt goes on while the transport closes.
            assertThat(transport.sent.poll(5, SECONDS))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.SUCCESS, EMPTY));
            await().until(() -> transport.closed);
            await().until(() -> ((ClientActor) sut).usage().mailboxEvents() == 0);
            assertThat(connected).isNotDone();

            // Act
            transport.finishClose();

            // Assert
            assertThatThrownBy(() -> connected.get(5, SECONDS))
                    .cause()
                    .isInstanceOf(MqttConnectException.class)
                    .hasCause(refusal);
        }
    }

    @Test
    void a_session_continued_after_a_connection_that_was_not_accepted_continues_no_reception()
            throws Exception {
        // Arrange: the exchange of the second connection does not accept the broker. The
        // application holds a QoS 2 publication when the first connection ends. The broker
        // lost the client's session then, and kept the one that the second CONNECT started.
        var exchanges = new AtomicInteger();
        EnhancedAuthentication authentication = () -> {
            boolean accepts = exchanges.incrementAndGet() != 2;
            return new Exchange() {
                @Override
                public Optional<byte[]> first() {
                    return Optional.empty();
                }

                @Override
                public void accepted(Input input) {
                    if (!accepts) {
                        throw new IllegalStateException("The broker did not prove itself");
                    }
                }
            };
        };
        var ends = new LinkedBlockingQueue<Disconnection>();
        var listener = new ConnectionListener() {
            @Override
            public void onDisconnected(Disconnection disconnection) {
                ends.add(disconnection);
            }
        };
        try (MqttClient sut = builder(authentication)
                .sessionExpiry(Duration.ofHours(1))
                .connectionListener(listener)
                .build()) {
            CompletableFuture<ConnAck> connected = sut.connect();
            ScriptTransport first = nextTransport();
            assertThat(first.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);
            first.receive(accepting(null));
            connected.get(5, SECONDS);
            PullSubscription subscription = sut.subscribe(
                    Subscribe.of(new TopicFilter("messages"), Qos.EXACTLY_ONCE)
                            .withAckMode(AckMode.MANUAL)
            );
            grant(first);
            first.receive(exactlyOnce(7, 1));
            MqttDelivery held = received(subscription.receive(Duration.ofSeconds(5)));
            first.finishClose();
            assertThat(ends.poll(5, SECONDS)).isNotNull();
            CompletableFuture<ConnAck> refused = sut.connect();
            ScriptTransport second = nextTransport();
            assertThat(second.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);
            second.receive(accepting(null));
            assertThatThrownBy(() -> refused.get(5, SECONDS))
                    .cause()
                    .isInstanceOf(MqttConnectException.class);
            CompletableFuture<ConnAck> continued = sut.connect();
            ScriptTransport third = nextTransport();
            assertThat(third.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);
            third.receive(new Packet.ConnAck(true, ReasonCode.SUCCESS, authentication(null)));
            continued.get(5, SECONDS);
            grant(third);

            // Act: the broker's session knows no reception, and uses the identifier again.
            third.receive(exactlyOnce(7, 2));

            // Assert: the application gets the other publication, and only that one is
            // answered.
            MqttDelivery other = received(subscription.receive(Duration.ofSeconds(5)));
            assertThat(other.message().payload()).containsExactly(2);
            held.ack();
            other.ack();
            assertThat(third.sent.poll(5, SECONDS))
                    .isEqualTo(new Packet.PubRec(7, ReasonCode.SUCCESS, EMPTY));
            third.receive(new Packet.PubRel(7, ReasonCode.SUCCESS, EMPTY));
            assertThat(third.sent.poll(5, SECONDS))
                    .isEqualTo(new Packet.PubComp(7, ReasonCode.SUCCESS, EMPTY));
        }
    }

    @Test
    void a_handler_failure_of_a_delivery_before_the_connack_leaves_the_connection_of_that_connack()
            throws Exception {
        // Arrange: the handler of a QoS 2 publication still runs when the first connection
        // ends. The broker lost the client's session, and the actor has taken the CONNACK of
        // the second connection, which starts another, and has yet to apply it.
        var entered = new CountDownLatch(1);
        var releaseHandler = new CountDownLatch(1);
        var actorHeld = new CountDownLatch(1);
        var releaseActor = new CountDownLatch(1);
        var ends = new LinkedBlockingQueue<Disconnection>();
        var listener = new ConnectionListener() {
            @Override
            public void onDisconnected(Disconnection disconnection) {
                ends.add(disconnection);
            }
        };
        try (MqttClient sut = builder(() -> answering(_ -> Optional.empty()))
                .sessionExpiry(Duration.ofHours(1))
                .connectionListener(listener)
                .build()) {
            CompletableFuture<ConnAck> connected = sut.connect();
            ScriptTransport first = nextTransport();
            assertThat(first.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);
            first.receive(accepting(null));
            connected.get(5, SECONDS);
            sut.subscribe(
                    Subscribe.of(new TopicFilter("messages"), Qos.EXACTLY_ONCE),
                    _ -> {
                        entered.countDown();
                        waitFor(releaseHandler);
                        throw new IllegalStateException("The handler failed");
                    }
            );
            grant(first);
            first.receive(exactlyOnce(7, 1));
            assertThat(entered.await(5, SECONDS)).isTrue();
            first.finishClose();
            assertThat(ends.poll(5, SECONDS)).isNotNull();
            CompletableFuture<ConnAck> again = sut.connect();
            ScriptTransport second = nextTransport();
            assertThat(second.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);
            // The actor has handled what the CONNECT left once it has refused a second
            // subscription to the filter, so the next event that it takes is the CONNACK. The
            // empty read has the notice of the written CONNECT posted before that command.
            await().until(() -> ((ClientActor) sut).usage().sends() == 0);
            second.receiver().onBytes(new byte[0]);
            Subscribe twice = Subscribe.of(new TopicFilter("messages"), Qos.AT_MOST_ONCE);
            assertThatThrownBy(() -> sut.subscribe(twice, _ -> { }).established().get(5, SECONDS))
                    .hasCauseInstanceOf(IllegalStateException.class);
            beforeActorTime = () -> {
                actorHeld.countDown();
                waitFor(releaseActor);
            };
            second.receiveForActor(accepting(null));
            assertThat(actorHeld.await(5, SECONDS)).isTrue();

            // Act: the failure asks the client to stop, and the actor applies the CONNACK first.
            releaseHandler.countDown();
            await().until(() -> ((ClientActor) sut).reportedHandlerFailures() == 1);
            beforeActorTime = () -> { };
            releaseActor.countDown();

            // Assert: the broker's session does not know the publication of that delivery, so
            // its failure stops nothing. The connection gets established, and the subscription
            // is made again.
            assertThat(again.get(5, SECONDS).sessionPresent()).isFalse();
            grant(second);
            assertThat(second.closed).isFalse();
            assertThat(ends).isEmpty();
        } finally {
            releaseHandler.countDown();
            releaseActor.countDown();
        }
    }

    @Test
    void a_transport_that_can_pause_reads_nothing_from_the_connack_to_the_establishment()
            throws Exception {
        // Arrange: a transport that records when the client pauses and resumes its reading, and
        // an exchange whose last step a test holds.
        var reader = new CopyOnWriteArrayList<String>();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var notices = new LinkedBlockingQueue<String>();
        var listener = new ConnectionListener() {
            @Override
            public void onConnected(ConnAck ack) {
                notices.add("connected");
            }

            @Override
            public void onDisconnected(Disconnection disconnection) {
                notices.add("disconnected");
            }
        };
        EnhancedAuthentication authentication = () -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.empty();
            }

            @Override
            public void accepted(Input input) {
                entered.countDown();
                waitFor(release);
            }
        };
        try (MqttClient sut = builder(authentication)
                .connectionListener(listener)
                .transportFactory(_ -> {
                    var transport = new ScriptTransport(MqttVersion.V5, reads);
                    transports.add(transport);
                    return new PausableScript(transport, reader);
                })
                .build()) {
            CompletableFuture<ConnAck> connected = sut.connect();
            ScriptTransport transport = nextTransport();
            assertThat(transport.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);
            assertThat(reader).isEmpty();

            // Act: the broker accepts the connection and, like one that hands on what a session
            // holds, publishes to it at once: bytes that the transport had begun to hand over.
            transport.receive(accepting(null));
            assertThat(entered.await(5, SECONDS)).isTrue();
            transport.receive(new Packet.Publish(
                    new Topic("held"), new byte[] {1}, Qos.AT_LEAST_ONCE, false, false, 7, EMPTY
            ));

            // Assert: the reader pauses, and the connection is not established yet.
            assertThat(reader).containsExactly("pause");
            assertThat(connected).isNotDone();
            assertThat(notices).isEmpty();
            assertThat(transport.sent).isEmpty();

            // Act
            release.countDown();

            // Assert: the client reads on, and handles what it held as an established one does.
            connected.get(5, SECONDS);
            assertThat(notices.poll(5, SECONDS)).isEqualTo("connected");
            assertThat(transport.sent.poll(5, SECONDS))
                    .isEqualTo(new Packet.PubAck(7, ReasonCode.SUCCESS, EMPTY));
            assertThat(reader).containsExactly("pause", "resume");
        } finally {
            release.countDown();
        }
    }

    @Test
    void a_reader_that_fell_behind_before_the_connack_stays_paused_until_the_establishment()
            throws Exception {
        // Arrange: a transport that hands over copied bytes whichever way the class runs with,
        // since only then can the reader get ahead of the actor; an exchange whose last step a
        // test holds; and an actor that a test holds at its next event.
        var reader = new CopyOnWriteArrayList<String>();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var actorHeld = new CountDownLatch(1);
        EnhancedAuthentication authentication = () -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.empty();
            }

            @Override
            public void accepted(Input input) {
                entered.countDown();
                waitFor(release);
            }
        };
        try (MqttClient sut = builder(authentication)
                .maxPacketSize(16 * 1024 * 1024)
                .transportFactory(_ -> {
                    var transport = new ScriptTransport(
                            MqttVersion.V5,
                            ScriptTransport.Reads.COPIED
                    );
                    transports.add(transport);
                    return new PausableScript(transport, reader);
                })
                .build()) {
            CompletableFuture<ConnAck> connected = sut.connect();
            ScriptTransport transport = nextTransport();
            assertThat(transport.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);
            beforeActorTime = () -> waitFor(actorHeld);

            // Act: behind the CONNACK come publications that fill more than half of the room
            // for received packets before the actor takes any, so the reader pauses for them.
            transport.receive(accepting(null));
            transport.receive(heldPublication(9 * 1024 * 1024));
            assertThat(reader).isEmpty();
            transport.receive(heldPublication(9 * 1024 * 1024));
            assertThat(reader).containsExactly("pause");
            transport.receive(heldPublication(1));
            beforeActorTime = () -> { };
            actorHeld.countDown();

            // Assert: taking those publications out, which would let that reader read on, does
            // not have it read on while the exchange has yet to accept the connection.
            assertThat(entered.await(5, SECONDS)).isTrue();
            await().until(() -> ((ClientActor) sut).usage().mailboxEvents() == 0);
            assertThat(reader).containsExactly("pause", "pause");

            // Act & Assert: the establishment does.
            release.countDown();
            connected.get(5, SECONDS);
            assertThat(reader).containsExactly("pause", "pause", "resume");
        } finally {
            actorHeld.countDown();
            release.countDown();
        }
    }

    @Test
    void a_reauthentication_runs_an_exchange_of_its_own_while_the_connection_goes_on()
            throws Exception {
        // Arrange: the exchange of the re-authentication records its steps, and a test holds
        // the last one.
        var steps = new LinkedBlockingQueue<String>();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthentication authentication = renewedBy(() -> {
            steps.add("begin");
            return new Exchange() {
                @Override
                public Optional<byte[]> first() {
                    steps.add("first");
                    return Optional.of(bytes("again"));
                }

                @Override
                public Optional<byte[]> answer(Input input) {
                    steps.add("answer to " + text(input.data().orElse(null)));
                    return input.data().map(data -> bytes("re: " + new String(data, UTF_8)));
                }

                @Override
                public void accepted(Input input) {
                    steps.add("accepted with " + text(input.data().orElse(null)));
                    entered.countDown();
                    waitFor(release);
                }
            };
        });
        try (MqttClient sut = builder(authentication).build()) {
            ScriptTransport transport = connect(sut);

            // Act & Assert: the AUTH that begins carries what the exchange began with, and
            // every AUTH of the broker's that continues has an answer.
            CompletableFuture<Void> renewed = sut.reauthenticate();
            assertThat(transport.sent.poll(5, SECONDS))
                    .isEqualTo(auth(ReasonCode.RE_AUTHENTICATE, bytes("again")));
            transport.receive(challenge(bytes("who")));
            assertThat(transport.sent.poll(5, SECONDS)).isEqualTo(challenge(bytes("re: who")));

            // Act & Assert: the call waits for the exchange to accept the broker's last AUTH,
            // and publications and subscriptions go on meanwhile.
            transport.receive(auth(ReasonCode.SUCCESS, bytes("proof")));
            assertThat(entered.await(5, SECONDS)).isTrue();
            sut.publish(message(Qos.AT_MOST_ONCE)).get(5, SECONDS);
            assertThat(transport.sent.poll(5, SECONDS)).isInstanceOf(Packet.Publish.class);
            PullSubscription subscription =
                    sut.subscribe(Subscribe.of(new TopicFilter("messages"), Qos.AT_MOST_ONCE));
            grant(transport);
            subscription.established().get(5, SECONDS);
            assertThat(renewed).isNotDone();
            release.countDown();
            renewed.get(5, SECONDS);
            assertThat(steps).containsExactly(
                    "begin",
                    "first",
                    "answer to who",
                    "accepted with proof"
            );
        } finally {
            release.countDown();
        }
    }

    @Test
    void a_call_during_a_reauthentication_fails_and_a_call_after_it_begins_another()
            throws Exception {
        // Arrange: a test holds the first step of the first re-authentication.
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var begun = new AtomicInteger();
        EnhancedAuthentication authentication = renewedBy(() -> {
            int exchange = begun.incrementAndGet();
            return () -> {
                if (exchange == 1) {
                    entered.countDown();
                    waitFor(release);
                }
                return Optional.of(bytes("exchange " + exchange));
            };
        });
        try (MqttClient sut = builder(authentication).build()) {
            ScriptTransport transport = connect(sut);
            CompletableFuture<Void> first = sut.reauthenticate();
            assertThat(entered.await(5, SECONDS)).isTrue();

            // Act
            CompletableFuture<Void> second = sut.reauthenticate();

            // Assert: the first goes on.
            assertThatThrownBy(() -> second.get(5, SECONDS))
                    .cause()
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("A re-authentication is under way");
            release.countDown();
            assertThat(transport.sent.poll(5, SECONDS))
                    .isEqualTo(auth(ReasonCode.RE_AUTHENTICATE, bytes("exchange 1")));
            transport.receive(auth(ReasonCode.SUCCESS, null));
            first.get(5, SECONDS);
            assertThat(begun).hasValue(1);

            // Act & Assert: the connection takes the next call.
            CompletableFuture<Void> third = sut.reauthenticate();
            assertThat(transport.sent.poll(5, SECONDS))
                    .isEqualTo(auth(ReasonCode.RE_AUTHENTICATE, bytes("exchange 2")));
            transport.receive(auth(ReasonCode.SUCCESS, null));
            third.get(5, SECONDS);
        } finally {
            release.countDown();
        }
    }

    @Test
    void a_client_without_an_enhanced_authentication_authenticates_nothing_again()
            throws Exception {
        // Arrange
        MqttClient sut = MqttClient.builder()
                .clientId("authentication-test")
                .server(URI.create("mqtt://localhost:1883"))
                .version(MqttVersion.V5)
                .reconnectPolicy(ReconnectPolicy.disabled())
                .timerScheduler(clock)
                .transportFactory(_ -> new ScriptTransport(MqttVersion.V5, reads))
                .build();
        try (sut) {
            // Act & Assert: the call has failed when it returns, and it names the missing
            // authentication, not the missing connection.
            assertThatThrownBy(() -> sut.reauthenticate().getNow(null))
                    .cause()
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("This client has no enhanced authentication");
        }

        // Act & Assert: a closed client says that first.
        assertThatThrownBy(() -> sut.reauthenticate().getNow(null))
                .cause()
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Client is closed");
    }

    @Test
    void a_reauthentication_needs_a_connection_that_the_exchange_has_accepted() throws Exception {
        // Arrange: a test holds the acceptance of the connection.
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthentication authentication = () -> new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.empty();
            }

            @Override
            public void accepted(Input input) {
                entered.countDown();
                waitFor(release);
            }
        };
        try (MqttClient sut = builder(authentication).build()) {
            // Act & Assert: before the first attempt.
            assertThatThrownBy(() -> sut.reauthenticate().getNow(null))
                    .hasCauseInstanceOf(MqttNotConnectedException.class);

            // Act & Assert: after the CONNACK, while the exchange has yet to accept it.
            CompletableFuture<ConnAck> connected = sut.connect();
            ScriptTransport transport = nextTransport();
            assertThat(transport.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);
            transport.receive(accepting(null));
            assertThat(entered.await(5, SECONDS)).isTrue();
            assertThatThrownBy(() -> sut.reauthenticate().getNow(null))
                    .hasCauseInstanceOf(MqttNotConnectedException.class);
            release.countDown();
            connected.get(5, SECONDS);
            assertThat(transport.sent).isEmpty();
        } finally {
            release.countDown();
        }
    }

    @Test
    void publications_holding_every_operation_slot_cannot_refuse_a_reauthentication()
            throws Exception {
        // Arrange: a test holds the first step of the re-authentication.
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        EnhancedAuthentication authentication = renewedBy(() -> () -> {
            entered.countDown();
            waitFor(release);
            return Optional.empty();
        });
        try (MqttClient sut = builder(authentication).build()) {
            ScriptTransport transport = connect(sut);
            var publications = new ArrayList<CompletableFuture<PublishResult>>();
            for (int i = 0; i < 64; i++) {
                publications.add(sut.publish(message(Qos.AT_LEAST_ONCE)));
                assertThat(transport.sent.poll(5, SECONDS)).isInstanceOf(Packet.Publish.class);
            }
            assertThatThrownBy(() -> sut.publish(message(Qos.AT_LEAST_ONCE)).getNow(null))
                    .hasCauseInstanceOf(MqttCapacityException.class);

            // Act & Assert: the call has a slot of its own, and a second call beside it shares
            // those of the publications.
            CompletableFuture<Void> renewed = sut.reauthenticate();
            assertThat(entered.await(5, SECONDS)).isTrue();
            assertThatThrownBy(() -> sut.reauthenticate().getNow(null))
                    .hasCauseInstanceOf(MqttCapacityException.class);
            release.countDown();
            assertThat(transport.sent.poll(5, SECONDS))
                    .isEqualTo(auth(ReasonCode.RE_AUTHENTICATE, null));
            transport.receive(auth(ReasonCode.SUCCESS, null));
            renewed.get(5, SECONDS);
            assertThat(publications).noneMatch(CompletableFuture::isDone);
        } finally {
            release.countDown();
        }
    }

    @Test
    void a_reauthentication_is_admitted_behind_publications_that_fill_the_command_queue()
            throws Exception {
        // Arrange: the actor is held while 64 publications wait for it with every shared slot.
        var held = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (MqttClient sut = builder(renewedBy(() -> Optional::empty)).build()) {
            ScriptTransport transport = connect(sut);
            holdActor(transport, held, release);
            var publications = new ArrayList<CompletableFuture<PublishResult>>();
            for (int i = 0; i < 64; i++) {
                publications.add(sut.publish(message(Qos.AT_MOST_ONCE)));
            }

            // Act: each of the three calls has a slot of its own.
            CompletableFuture<ConnAck> connected = sut.connect();
            CompletableFuture<Void> renewed = sut.reauthenticate();
            CompletableFuture<Void> disconnected = sut.disconnect();
            release.countDown();

            // Assert: none fails on capacity; the disconnect ends the re-authentication.
            connected.get(5, SECONDS);
            disconnected.get(5, SECONDS);
            for (CompletableFuture<PublishResult> publication : publications) {
                publication.get(5, SECONDS);
            }
            assertThatThrownBy(() -> renewed.get(5, SECONDS))
                    .hasCauseInstanceOf(MqttConnectionLostException.class);
        } finally {
            release.countDown();
        }
    }

    @Test
    void a_reauthentication_whose_connection_ends_before_the_client_takes_it_up_begins_nothing()
            throws Exception {
        // Arrange: the actor is held, and the connection ends behind it.
        var held = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var begun = new AtomicInteger();
        EnhancedAuthentication authentication = () -> {
            begun.incrementAndGet();
            return Optional::empty;
        };
        try (MqttClient sut = builder(authentication).build()) {
            ScriptTransport first = connect(sut);
            holdActor(first, held, release);
            first.receiver().onClosed(new IOException("connection lost"));

            // Act: the call is admitted on the connection that the client still shows.
            CompletableFuture<Void> renewed = sut.reauthenticate();
            release.countDown();

            // Assert
            assertThatThrownBy(() -> renewed.get(5, SECONDS))
                    .cause()
                    .isInstanceOf(MqttConnectionLostException.class)
                    .hasNoCause();
            assertThat(begun).hasValue(1);

            // Act & Assert: the next connection authenticates from its start, and no AUTH
            // follows on it.
            ScriptTransport second = connect(sut);
            assertThat(begun).hasValue(2);
            assertThat(second.sent).isEmpty();
        } finally {
            release.countDown();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("startsThatFail")
    void a_reauthentication_that_cannot_start_sends_nothing_and_leaves_the_connection(
            EnhancedAuthentication failing,
            Class<? extends Throwable> cause,
            String message
    ) throws Exception {
        // Arrange
        try (MqttClient sut = builder(renewedBy(failing)).build()) {
            ScriptTransport transport = connect(sut);

            // Act
            CompletableFuture<Void> renewed = sut.reauthenticate();

            // Assert: the failure reaches the application as it is.
            assertThatThrownBy(() -> renewed.get(5, SECONDS))
                    .cause()
                    .isInstanceOf(cause)
                    .hasMessage(message)
                    .hasNoCause();
            sut.publish(message(Qos.AT_MOST_ONCE)).get(5, SECONDS);
            assertThat(transport.sent.poll(5, SECONDS)).isInstanceOf(Packet.Publish.class);
            assertThat(transport.closed).isFalse();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("answersThatFail")
    void a_reauthentication_that_cannot_answer_writes_disconnect_0x80_and_closes_the_connection(
            Exchange failing,
            Class<? extends Throwable> cause
    ) throws Exception {
        // Arrange
        try (MqttClient sut = builder(renewedBy(() -> failing)).build()) {
            ScriptTransport transport = connect(sut);
            CompletableFuture<Void> renewed = sut.reauthenticate();
            assertThat(transport.sent.poll(5, SECONDS))
                    .isEqualTo(auth(ReasonCode.RE_AUTHENTICATE, null));

            // Act
            transport.receive(challenge(null));

            // Assert
            assertThatThrownBy(() -> renewed.get(5, SECONDS))
                    .cause()
                    .isInstanceOf(MqttConnectionLostException.class)
                    .cause()
                    .isInstanceOf(cause);
            assertThat(transport.sent.poll(5, SECONDS))
                    .isEqualTo(new Packet.Disconnect(ReasonCode.UNSPECIFIED_ERROR, EMPTY));
            await().until(() -> transport.closed);
            assertThat(transport.sent).isEmpty();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("endsOfAConnection")
    void the_end_of_its_connection_interrupts_the_call_of_a_reauthentication(
            String description,
            Ending ending
    ) throws Exception {
        // Arrange: the first step of the re-authentication waits until it is interrupted.
        var entered = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var begun = new AtomicInteger();
        EnhancedAuthentication authentication = () -> {
            if (begun.incrementAndGet() != 2) {
                return Optional::empty;
            }
            return () -> {
                entered.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException interruption) {
                    interrupted.countDown();
                    throw interruption;
                }
                return Optional.empty();
            };
        };
        try (MqttClient sut = builder(authentication).build()) {
            ScriptTransport transport = connect(sut);
            CompletableFuture<Void> renewed = sut.reauthenticate();
            assertThat(entered.await(5, SECONDS)).isTrue();

            // Act
            ending.end(sut, transport);

            // Assert: what the interrupted call throws reaches nobody.
            assertThat(interrupted.await(5, SECONDS)).isTrue();
            assertThatThrownBy(() -> renewed.get(5, SECONDS))
                    .cause()
                    .isInstanceOf(MqttConnectionLostException.class)
                    .satisfies(lost -> assertThat(lost.getCause() instanceof InterruptedException)
                            .isFalse());
            await().until(() -> transport.closed);
            assertThat(transport.sent).noneMatch(Packet.Auth.class::isInstance);

            // Act & Assert: the next connection authenticates from its start.
            connect(sut);
            assertThat(begun).hasValue(3);
        }
    }

    static Stream<Arguments> endsOfAConnection() {
        return Stream.of(
                Arguments.of(
                        "a lost connection",
                        (Ending) (_, transport) ->
                                transport.receiver().onClosed(new IOException("connection lost"))
                ),
                Arguments.of(
                        "a DISCONNECT of the broker",
                        (Ending) (_, transport) -> transport.receive(
                                new Packet.Disconnect(ReasonCode.NOT_AUTHORIZED, EMPTY)
                        )
                ),
                Arguments.of(
                        "disconnect()",
                        (Ending) (client, _) -> client.disconnect().get(5, SECONDS)
                )
        );
    }

    @FunctionalInterface
    private interface Ending {
        void end(MqttClient client, ScriptTransport transport) throws Exception;
    }

    @Test
    @SuppressWarnings("try") // Closing while the call runs is the behavior under test.
    void closing_the_client_interrupts_the_call_of_a_reauthentication() throws Exception {
        // Arrange: the first step of the re-authentication waits until it is interrupted.
        var entered = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        EnhancedAuthentication authentication = renewedBy(() -> () -> {
            entered.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException interruption) {
                interrupted.countDown();
                throw interruption;
            }
            return Optional.empty();
        });
        try (MqttClient sut = builder(authentication).build()) {
            connect(sut);
            CompletableFuture<Void> renewed = sut.reauthenticate();
            assertThat(entered.await(5, SECONDS)).isTrue();

            // Act
            sut.close();

            // Assert
            assertThat(interrupted.await(5, SECONDS)).isTrue();
            assertThatThrownBy(() -> renewed.get(5, SECONDS))
                    .hasCauseInstanceOf(MqttConnectionLostException.class);
        }
    }

    @Test
    void a_call_of_a_reauthentication_that_ignores_interruption_gives_nothing_to_what_follows()
            throws Exception {
        // Arrange: the first step of the re-authentication ignores its interruption.
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var begun = new AtomicInteger();
        EnhancedAuthentication authentication = () -> {
            int exchange = begun.incrementAndGet();
            return () -> {
                if (exchange == 2) {
                    entered.countDown();
                    awaitIgnoringInterrupts(release);
                    return Optional.of(bytes("expired"));
                }
                assertThat(Thread.currentThread().isInterrupted()).isFalse();
                return Optional.of(bytes("exchange " + exchange));
            };
        };
        try (MqttClient sut = builder(authentication).build()) {
            ScriptTransport first = connect(sut);
            CompletableFuture<Void> renewed = sut.reauthenticate();
            assertThat(entered.await(5, SECONDS)).isTrue();

            // Act: the connection ends while the call still runs, and the next attempt begins.
            first.receiver().onClosed(new IOException("connection lost"));
            assertThatThrownBy(() -> renewed.get(5, SECONDS))
                    .hasCauseInstanceOf(MqttConnectionLostException.class);
            CompletableFuture<ConnAck> connected = sut.connect();
            await().pollInterval(Duration.ofMillis(1))
                    .until(() -> scheduler.pendingTaskCount() == 1);
            assertThat(begun).hasValue(2);
            assertThat(transports).isEmpty();
            release.countDown();

            // Assert: the attempt begins its own exchange once the call has returned, and what
            // that call returned goes nowhere.
            ScriptTransport second = nextTransport();
            assertThat(second.sent.poll(5, SECONDS)).isInstanceOfSatisfying(
                    Packet.Connect.class,
                    connect -> assertThat(authenticationOf(connect.properties()))
                            .isEqualTo(authentication(bytes("exchange 3")))
            );
            second.receive(accepting(null));
            connected.get(5, SECONDS);
            assertThat(first.sent).isEmpty();
            assertThat(second.sent).isEmpty();
        } finally {
            release.countDown();
        }
    }

    /// A builder of an MQTT 5.0 client that authenticates with [#METHOD] through
    /// `authentication`, over scripted transports that speak MQTT 5.0, with a connection deadline
    /// of 30 seconds on the tests' clock.
    private MqttClientBuilder builder(EnhancedAuthentication authentication) {
        return MqttClient.builder()
                .clientId("authentication-test")
                .server(URI.create("mqtt://localhost:1883"))
                .version(MqttVersion.V5)
                .reconnectPolicy(ReconnectPolicy.disabled())
                .connectionTimeout(Duration.ofSeconds(30))
                .timerScheduler(clock)
                .enhancedAuthentication(METHOD, authentication)
                .transportFactory(_ -> {
                    beforeTransport.run();
                    var transport = new ScriptTransport(MqttVersion.V5, reads);
                    transports.add(transport);
                    return transport;
                });
    }

    /// An authentication whose first exchange, that of the connection attempt, begins without
    /// data and accepts the connection at once, and whose later ones `renewal` begins.
    private static EnhancedAuthentication renewedBy(EnhancedAuthentication renewal) {
        var begun = new AtomicInteger();
        return () -> begun.getAndIncrement() == 0 ? Optional::empty : renewal.begin();
    }

    /// Establishes a connection of `client`, whose exchange answers no AUTH, and returns its
    /// transport, which has nothing left of what the client sent.
    private ScriptTransport connect(MqttClient client) throws Exception {
        CompletableFuture<ConnAck> connected = client.connect();
        ScriptTransport transport = nextTransport();
        assertThat(transport.sent.poll(5, SECONDS)).isInstanceOf(Packet.Connect.class);
        transport.receive(accepting(null));
        connected.get(5, SECONDS);
        return transport;
    }

    /// Holds the actor thread at its next event, which a PINGRESP on `transport` gives it, until
    /// `release`.
    private void holdActor(
            ScriptTransport transport,
            CountDownLatch held,
            CountDownLatch release
    ) throws InterruptedException {
        beforeActorTime = () -> {
            beforeActorTime = () -> { };
            held.countDown();
            waitFor(release);
        };
        // The actor reads the clock for each received packet; the session ignores this PINGRESP.
        transport.receiveForActor(new Packet.PingResp());
        assertThat(held.await(5, SECONDS)).isTrue();
    }

    /// An AUTH of the tests' method with `reasonCode`, and with `data` unless that is null.
    private static Packet.Auth auth(ReasonCode reasonCode, byte @Nullable [] data) {
        return new Packet.Auth(reasonCode, authentication(data));
    }

    /// A publication of one byte to `messages`.
    private static MqttMessage message(Qos qos) {
        return MqttMessage.of(new Topic("messages"), new byte[] {1}, qos, false);
    }

    private ScriptTransport nextTransport() throws InterruptedException {
        return requireNonNull(transports.poll(5, SECONDS));
    }

    /// An exchange that begins without data and answers every AUTH as `answer` says.
    private static Exchange answering(Answer answer) {
        return new Exchange() {
            @Override
            public Optional<byte[]> first() {
                return Optional.empty();
            }

            @Override
            public Optional<byte[]> answer(Input input) throws Exception {
                return answer.to(input);
            }
        };
    }

    @FunctionalInterface
    private interface Answer {
        Optional<byte[]> to(Input input) throws Exception;
    }

    /// What `properties` say of an authentication: the method and the data, and nothing else.
    private static Properties authenticationOf(Properties properties) {
        return new Properties(properties.entries().stream()
                .filter(property -> switch (property) {
                    case Property.StringValue named ->
                            named.id() == PropertyId.AUTHENTICATION_METHOD;
                    case Property.BinaryValue data -> data.id() == PropertyId.AUTHENTICATION_DATA;
                    default -> false;
                })
                .toList());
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
    private static Packet.ConnAck accepting(byte @Nullable [] data) {
        return new Packet.ConnAck(false, ReasonCode.SUCCESS, authentication(data));
    }

    /// Grants the subscription whose SUBSCRIBE the client sent next on `transport`.
    private static void grant(ScriptTransport transport) throws InterruptedException {
        var subscribe = (Packet.Subscribe) requireNonNull(transport.sent.poll(5, SECONDS));
        transport.receive(new Packet.SubAck(
                subscribe.packetId(),
                List.of(ReasonCode.of(subscribe.subscriptions().getFirst().qos().level())),
                EMPTY
        ));
    }

    /// A QoS 2 publication to `messages` with `packetId`, whose payload is the byte `payload`.
    private static Packet.Publish exactlyOnce(int packetId, int payload) {
        return new Packet.Publish(
                new Topic("messages"),
                new byte[] {(byte) payload},
                Qos.EXACTLY_ONCE,
                false,
                false,
                packetId,
                EMPTY
        );
    }

    private static MqttDelivery received(ReceiveResult result) {
        return assertInstanceOf(ReceiveResult.Received.class, result).delivery();
    }

    /// A QoS 0 publication of `size` bytes of payload, which a client that holds it answers
    /// with nothing.
    private static Packet.Publish heldPublication(int size) {
        return new Packet.Publish(
                new Topic("held"), new byte[size], Qos.AT_MOST_ONCE, false, false, 0, EMPTY
        );
    }

    private static byte[] bytes(String text) {
        return text.getBytes(UTF_8);
    }

    private static String text(byte @Nullable [] data) {
        return (data == null) ? "nothing" : new String(data, UTF_8);
    }

    private static void waitFor(CountDownLatch latch) {
        try {
            if (!latch.await(30, SECONDS)) {
                throw new AssertionError("Test failed to release the call");
            }
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failure);
        }
    }

    /// Waits through interruption like a call that ignores cancellation, then returns with the
    /// interrupt status set, as a call restoring it would.
    private static void awaitIgnoringInterrupts(CountDownLatch latch) {
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    if (!latch.await(30, SECONDS)) {
                        throw new AssertionError("Test failed to release the call");
                    }
                    return;
                } catch (InterruptedException _) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /// A scripted transport whose reading the client can pause. It records the pauses and the
    /// resumptions in `reader` and hands over whatever a test feeds it, as a transport does with
    /// the bytes that it had begun to hand over when the client paused it.
    private record PausableScript(ScriptTransport script, List<String> reader)
            implements Transport, PausableTransport {

        @Override
        public void start(URI endpoint, Duration timeout, Listener listener) {
            script.start(endpoint, timeout, listener);
        }

        @Override
        public SendResult send(long ticket, byte[] bytes) {
            return script.send(ticket, bytes);
        }

        @Override
        public void close() {
            script.close();
        }

        @Override
        public void pauseReading() {
            reader.add("pause");
        }

        @Override
        public void resumeReading() {
            reader.add("resume");
        }
    }
}
