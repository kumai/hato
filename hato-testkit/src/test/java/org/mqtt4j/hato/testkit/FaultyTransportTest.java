package org.mqtt4j.hato.testkit;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import org.mqtt4j.hato.MqttCapacityException;
import org.mqtt4j.hato.TimerScheduler;
import org.mqtt4j.hato.Transport;
import org.mqtt4j.hato.internal.log.Log;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mqtt4j.hato.Transport.SendResult.ACCEPTED;
import static org.mqtt4j.hato.Transport.SendResult.CLOSED;

class FaultyTransportTest {

    @ParameterizedTest
    @ValueSource(longs = {0, Long.MAX_VALUE - 1})
    void delayed_sends_reach_the_delegate_at_the_deadline_and_complete_only_when_written(
            long offset
    ) {
        // Arrange
        var clock = new ManualTimerScheduler();
        TimerScheduler shifted = new TimerScheduler() {
            @Override
            public long nanoTime() {
                return offset + clock.nanoTime();
            }

            @Override
            public Cancellable schedule(Duration delay, Runnable task) {
                return clock.schedule(delay, task);
            }
        };
        var delegate = new Delegate();
        var bytes = new byte[] {42};
        try (var sut = new FaultyTransport(delegate, shifted)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            assertThat(sut.sendDelay(Duration.ofSeconds(5))).isSameAs(sut);

            // Act
            assertThat(sut.send(1, bytes)).isEqualTo(ACCEPTED);
            assertThat(clock.pendingTaskCount()).isEqualTo(1);
            clock.advance(Duration.ofSeconds(5).minusNanos(1));

            // Assert: admission retains the original buffer without claiming successful writing.
            assertThat(delegate.sent).isEmpty();
            assertThat(receiver.sent).isEmpty();
            clock.advance(Duration.ofNanos(1));
            assertThat(delegate.sent).hasSize(1);
            assertThat(delegate.sent.getFirst().ticket()).isEqualTo(1);
            assertThat(delegate.sent.getFirst().bytes()).isSameAs(bytes);
            assertThat(clock.pendingTaskCount()).isZero();
            assertThat(receiver.sent).isEmpty();
            delegate.listener.join().onSent(1);
            assertThat(receiver.sent).containsExactly(1L);
            clock.advance(Duration.ofSeconds(10));
            assertThat(delegate.sent).hasSize(1);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void default_and_explicit_zero_delay_delegate_immediately(boolean explicit) {
        // Arrange
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        try (var sut = new FaultyTransport(delegate, clock)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            if (explicit) {
                sut.sendDelay(Duration.ofSeconds(5)).sendDelay(Duration.ZERO);
            }

            // Act
            assertThat(sut.send(1, new byte[] {42})).isEqualTo(ACCEPTED);

            // Assert
            assertThat(delegate.sent).extracting(Send::ticket).containsExactly(1L);
            assertThat(clock.pendingTaskCount()).isZero();
            assertThat(receiver.sent).isEmpty();
            delegate.listener.join().onSent(1);
            assertThat(receiver.sent).containsExactly(1L);
        }
    }

    @Test
    void one_send_stays_outstanding_until_completion_and_delay_changes_apply_to_the_next_send() {
        // Arrange
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        try (var sut = new FaultyTransport(delegate, clock)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.sendDelay(Duration.ofSeconds(5));
            assertThat(sut.send(1, new byte[] {1})).isEqualTo(ACCEPTED);

            // Act: reducing the delay cannot release or overtake an admitted send.
            sut.sendDelay(Duration.ZERO);
            assertThatThrownBy(() -> sut.send(2, new byte[] {2}))
                    .isInstanceOf(IllegalStateException.class);
            clock.advance(Duration.ofSeconds(4));
            assertThat(delegate.sent).isEmpty();
            clock.advance(Duration.ofSeconds(1));
            assertThatThrownBy(() -> sut.send(2, new byte[] {2}))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(delegate.sent).extracting(Send::ticket).containsExactly(1L);
            delegate.listener.join().onSent(1);

            // Assert: the next admitted send uses the new delay.
            assertThat(sut.send(2, new byte[] {2})).isEqualTo(ACCEPTED);
            assertThat(delegate.sent).extracting(Send::ticket).containsExactly(1L, 2L);
            assertThat(clock.pendingTaskCount()).isZero();
        }
    }

    @Test
    void receive_and_send_delays_have_independent_deadlines_and_preserve_each_direction() {
        // Arrange
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        try (var sut = new FaultyTransport(delegate, clock)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.receiveDelay(Duration.ofSeconds(2)).sendDelay(Duration.ofSeconds(5));
            delegate.listener.join().onBytes(new byte[] {1});
            assertThat(sut.send(1, new byte[] {3})).isEqualTo(ACCEPTED);
            sut.receiveDelay(Duration.ZERO).sendDelay(Duration.ofSeconds(1));
            delegate.listener.join().onBytes(new byte[] {2});

            // Act & Assert
            assertThat(clock.pendingTaskCount()).isEqualTo(2);
            clock.advance(Duration.ofSeconds(1));
            assertThat(receiver.received).isEmpty();
            assertThat(delegate.sent).isEmpty();
            clock.advance(Duration.ofSeconds(1));
            assertThat(receiver.received).containsExactly((byte) 1, (byte) 2);
            assertThat(delegate.sent).isEmpty();
            clock.advance(Duration.ofSeconds(3));
            assertThat(delegate.sent).extracting(Send::ticket).containsExactly(1L);
            delegate.listener.join().onSent(1);
            assertThat(sut.send(2, new byte[] {4})).isEqualTo(ACCEPTED);
            assertThat(delegate.sent).hasSize(1);
            clock.advance(Duration.ofSeconds(1));
            assertThat(delegate.sent).extracting(Send::ticket).containsExactly(1L, 2L);
            delegate.listener.join().onSent(2);
            assertThat(receiver.sent).containsExactly(1L, 2L);
            assertThat(clock.pendingTaskCount()).isZero();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @SuppressWarnings("try") // Explicit close is the action under test.
    void shutdown_cancels_a_delayed_send_but_ownership_waits_for_termination(boolean close)
            throws Exception {
        // Arrange
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        delegate.terminateOnClose = false;
        try (var sut = new FaultyTransport(delegate, clock)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.sendDelay(Duration.ofSeconds(5));
            assertThat(sut.send(1, new byte[] {42})).isEqualTo(ACCEPTED);
            var failure = new IOException("injected disconnect");

            // Act
            if (close) {
                sut.close();
            } else {
                sut.disconnect(failure);
            }
            assertThat(delegate.closingThread.get(5, SECONDS).join(Duration.ofSeconds(5))).isTrue();

            // Assert: neither the cancelled timer nor close returning releases the buffer.
            assertThat(clock.pendingTaskCount()).isZero();
            clock.advance(Duration.ofSeconds(10));
            assertThat(delegate.sent).isEmpty();
            assertThat(receiver.sent).isEmpty();
            assertThat(receiver.end).isNotDone();
            assertThat(sut.send(2, new byte[] {43})).isEqualTo(CLOSED);
            delegate.listener.join().onClosed(new IOException("underlying close completed"));
            Throwable ended = receiver.end.get(5, SECONDS);
            if (close) {
                assertThat(ended).isInstanceOf(IOException.class);
            } else {
                assertThat(ended).isSameAs(failure);
            }
            sut.close();
            assertThat(receiver.closures).isEqualTo(1);
        }
    }

    @Test
    void delegate_termination_cancels_sending_before_its_delayed_receive_notification()
            throws Exception {
        // Arrange
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        try (var sut = new FaultyTransport(delegate, clock)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.receiveDelay(Duration.ofSeconds(10)).sendDelay(Duration.ofSeconds(5));
            delegate.listener.join().onBytes(new byte[] {1});
            assertThat(sut.send(1, new byte[] {42})).isEqualTo(ACCEPTED);
            var failure = new IOException("peer closed");

            // Act
            delegate.listener.join().onClosed(failure);

            // Assert: only the incoming bytes and their final notification remain delayed.
            assertThat(sut.send(2, new byte[] {43})).isEqualTo(CLOSED);
            assertThat(clock.pendingTaskCount()).isEqualTo(1);
            clock.advance(Duration.ofSeconds(5));
            assertThat(delegate.sent).isEmpty();
            assertThat(receiver.end).isNotDone();
            clock.advance(Duration.ofSeconds(5));
            assertThat(receiver.received).containsExactly((byte) 1);
            assertThat(receiver.sent).isEmpty();
            assertThat(receiver.end.get(5, SECONDS)).isSameAs(failure);
            assertThat(receiver.closures).isEqualTo(1);
            assertThat(clock.pendingTaskCount()).isZero();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 5})
    void inline_callbacks_can_send_again_without_holding_the_wrapper_monitor(int nextDelay) {
        // Arrange
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        delegate.completeInline = true;
        try (var sut = new FaultyTransport(delegate, clock)) {
            delegate.beforeStart = () -> assertThat(Thread.holdsLock(sut)).isFalse();
            delegate.beforeSend = () -> assertThat(Thread.holdsLock(sut)).isFalse();
            var receiver = new Receiver();
            receiver.connected = () ->
                    assertThat(sut.send(1, new byte[] {1})).isEqualTo(ACCEPTED);
            receiver.completed = ticket -> {
                if (ticket == 1) {
                    sut.sendDelay(Duration.ofSeconds(nextDelay));
                    assertThat(sut.send(2, new byte[] {2})).isEqualTo(ACCEPTED);
                }
            };

            // Act
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);

            // Assert: returning from the first send cannot clear its reentrant successor.
            if (nextDelay > 0) {
                assertThat(delegate.sent).extracting(Send::ticket).containsExactly(1L);
                assertThat(clock.pendingTaskCount()).isEqualTo(1);
            }
            clock.advance(Duration.ofSeconds(nextDelay));
            assertThat(delegate.sent).extracting(Send::ticket).containsExactly(1L, 2L);
            assertThat(receiver.sent).containsExactly(1L, 2L);
            assertThat(clock.pendingTaskCount()).isZero();
            assertThat(receiver.end).isNotDone();
        }
    }

    @Test
    void an_inline_timer_hands_off_the_send_outside_the_wrapper_monitor() {
        // Arrange: the scheduler reaches the deadline before schedule returns its cancellation.
        TimerScheduler clock = new TimerScheduler() {
            long now;

            @Override
            public long nanoTime() {
                return now;
            }

            @Override
            public Cancellable schedule(Duration delay, Runnable task) {
                now += delay.toNanos();
                task.run();
                return () -> { };
            }
        };
        var delegate = new Delegate();
        delegate.completeInline = true;
        try (var sut = new FaultyTransport(delegate, clock)) {
            delegate.beforeSend = () -> assertThat(Thread.holdsLock(sut)).isFalse();
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.sendDelay(Duration.ofSeconds(5));

            // Act
            assertThat(sut.send(1, new byte[] {42})).isEqualTo(ACCEPTED);

            // Assert
            assertThat(delegate.sent).extracting(Send::ticket).containsExactly(1L);
            assertThat(receiver.sent).containsExactly(1L);
            assertThat(receiver.end).isNotDone();
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    void a_send_that_falls_due_while_its_timer_is_set_goes_at_once(
            boolean stoppedAgain,
            boolean relative
    ) {
        // Arrange: a test restores the transport between the send's reading of the clock and the
        // registration of its timer, and, for `stoppedAgain`, stops it again right away. The
        // timer is set on the manual clock or, for `relative`, on a scheduler that the transport
        // does not know as one.
        var clock = new ManualTimerScheduler();
        var restore = new AtomicReference<Runnable>(() -> { });
        var delegate = new Delegate();
        try (var sut = new FaultyTransport(
                delegate,
                relative ? new Relative(clock) : clock,
                () -> restore.getAndSet(() -> { }).run()
        )) {
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), new Receiver());
            sut.sendDelay(Duration.ofDays(1));
            restore.set(() -> {
                sut.sendDelay(Duration.ZERO);
                clock.advance(Duration.ofDays(1));
                if (stoppedAgain) {
                    sut.sendDelay(Duration.ofDays(1));
                }
            });

            // Act
            Transport.SendResult result = sut.send(1, new byte[] {42});

            // Assert: the send reaches the delegate without another advance, and leaves no timer.
            assertThat(result).isEqualTo(ACCEPTED);
            assertThat(delegate.sent).extracting(Send::ticket).containsExactly(1L);
            assertThat(clock.pendingTaskCount()).isZero();
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    void received_bytes_that_fall_due_while_their_timer_is_set_arrive_at_once(
            boolean stoppedAgain,
            boolean relative
    ) {
        // Arrange: as for a send, a test restores the transport while it sets the timer of
        // received bytes.
        var clock = new ManualTimerScheduler();
        var restore = new AtomicReference<Runnable>(() -> { });
        var delegate = new Delegate();
        try (var sut = new FaultyTransport(
                delegate,
                relative ? new Relative(clock) : clock,
                () -> restore.getAndSet(() -> { }).run()
        )) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.receiveDelay(Duration.ofDays(1));
            restore.set(() -> {
                sut.receiveDelay(Duration.ZERO);
                clock.advance(Duration.ofDays(1));
                if (stoppedAgain) {
                    sut.receiveDelay(Duration.ofDays(1));
                }
            });

            // Act
            delegate.listener.join().onBytes(new byte[] {42});

            // Assert
            assertThat(receiver.received).containsExactly((byte) 42);
            assertThat(clock.pendingTaskCount()).isZero();

            // Act: later bytes wait for a timer of their own.
            sut.receiveDelay(Duration.ofDays(1));
            delegate.listener.join().onBytes(new byte[] {43});

            // Assert
            assertThat(receiver.received).containsExactly((byte) 42);
            clock.advance(Duration.ofDays(1));
            assertThat(receiver.received).containsExactly((byte) 42, (byte) 43);
            assertThat(clock.pendingTaskCount()).isZero();
        }
    }

    @Test
    void a_send_whose_timer_is_set_part_way_through_a_restore_goes_at_its_deadline() {
        // Arrange: a send of a day's delay that the transport takes in at zero, and a restore
        // that, before the send's timer is set, has advanced the clock half way, where it ran
        // another task.
        var clock = new ManualTimerScheduler();
        var other = new AtomicInteger();
        clock.schedule(Duration.ofHours(12), other::incrementAndGet);
        var restore = new AtomicReference<Runnable>(() -> { });
        var delegate = new Delegate();
        try (var sut = new FaultyTransport(
                delegate,
                clock,
                () -> restore.getAndSet(() -> { }).run()
        )) {
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), new Receiver());
            sut.sendDelay(Duration.ofDays(1));
            restore.set(() -> {
                sut.sendDelay(Duration.ZERO);
                clock.advance(Duration.ofHours(12));
            });

            // Act: the send, and the rest of the restore.
            Transport.SendResult result = sut.send(1, new byte[] {42});
            clock.advance(Duration.ofHours(12));

            // Assert
            assertThat(other).hasValue(1);
            assertThat(result).isEqualTo(ACCEPTED);
            assertThat(delegate.sent).extracting(Send::ticket).containsExactly(1L);
            assertThat(clock.pendingTaskCount()).isZero();
        }
    }

    @Test
    void received_bytes_whose_timer_is_set_part_way_through_a_restore_arrive_at_their_deadline() {
        // Arrange: as for a send, received bytes of a day's delay, and a restore that is half way
        // when their timer is set.
        var clock = new ManualTimerScheduler();
        var other = new AtomicInteger();
        clock.schedule(Duration.ofHours(12), other::incrementAndGet);
        var restore = new AtomicReference<Runnable>(() -> { });
        var delegate = new Delegate();
        try (var sut = new FaultyTransport(
                delegate,
                clock,
                () -> restore.getAndSet(() -> { }).run()
        )) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.receiveDelay(Duration.ofDays(1));
            restore.set(() -> {
                sut.receiveDelay(Duration.ZERO);
                clock.advance(Duration.ofHours(12));
            });

            // Act: the bytes, and the rest of the restore.
            delegate.listener.join().onBytes(new byte[] {42});
            clock.advance(Duration.ofHours(12));

            // Assert
            assertThat(other).hasValue(1);
            assertThat(receiver.received).containsExactly((byte) 42);
            assertThat(clock.pendingTaskCount()).isZero();
        }
    }

    @Test
    void a_send_whose_deadline_is_beyond_the_manual_clock_is_refused() {
        // Arrange: a delay whose deadline the clock cannot hold once it has moved.
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        try (var sut = new FaultyTransport(delegate, clock)) {
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), new Receiver());
            clock.advance(Duration.ofNanos(1));
            sut.sendDelay(Duration.ofNanos(Long.MAX_VALUE));

            // Act & Assert: the scheduler refuses the deadline, as the wrapper requires.
            assertThatThrownBy(() -> sut.send(1, new byte[] {42}))
                    .isInstanceOf(ArithmeticException.class);
            clock.advance(Duration.ZERO);
            assertThat(delegate.sent).isEmpty();
            assertThat(clock.pendingTaskCount()).isZero();
        }
    }

    @Test
    void received_bytes_whose_deadline_is_beyond_the_manual_clock_end_the_connection() {
        // Arrange
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        try (var sut = new FaultyTransport(delegate, clock)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            clock.advance(Duration.ofNanos(1));
            sut.receiveDelay(Duration.ofNanos(Long.MAX_VALUE));

            // Act
            delegate.listener.join().onBytes(new byte[] {42});

            // Assert
            assertThat(receiver.end)
                    .succeedsWithin(Duration.ofSeconds(5))
                    .isInstanceOf(ArithmeticException.class);
            assertThat(receiver.received).isEmpty();
        }
    }

    @Test
    void a_send_whose_clock_fails_once_its_timer_is_set_is_never_written() {
        // Arrange: a scheduler whose clock fails at the first reading after a timer is set, and
        // whose timer runs while it is being cancelled, as one that has already started does.
        var failure = new IllegalStateException("The clock failed");
        TimerScheduler failing = new TimerScheduler() {
            boolean timerSet;

            @Override
            public long nanoTime() {
                if (timerSet) {
                    throw failure;
                }
                return 0;
            }

            @Override
            public Cancellable schedule(Duration delay, Runnable task) {
                timerSet = true;
                return task::run;
            }
        };
        var delegate = new Delegate();
        delegate.completeInline = true;
        var receiver = new Receiver();
        var sut = new FaultyTransport(delegate, failing);
        sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
        sut.sendDelay(Duration.ofDays(1));

        // Act & Assert: a send that the transport reports as failed reaches nothing.
        assertThatThrownBy(() -> sut.send(1, new byte[] {42})).isSameAs(failure);
        assertThat(delegate.sent).isEmpty();
        assertThat(receiver.sent).isEmpty();
    }

    @Test
    void a_send_whose_clock_fails_with_its_timer_waiting_on_the_monitor_is_never_written()
            throws Exception {
        for (int round = 0; round < 200; round++) {
            // Arrange: a scheduler whose clock, at the first reading after a timer is set, starts
            // the timer on another thread, waits until the thread is blocked on the monitor of
            // the transport, and fails. The timer and the failed send then compete for the
            // monitor as it goes.
            var failure = new IllegalStateException("The clock failed");
            var task = new AtomicReference<Runnable>();
            var timer = new AtomicReference<Thread>();
            TimerScheduler failing = new TimerScheduler() {
                @Override
                public long nanoTime() {
                    Runnable started = task.get();
                    if (started == null) {
                        return 0;
                    }
                    var thread = Thread.ofPlatform().start(started);
                    timer.set(thread);
                    while (thread.isAlive() && thread.getState() != Thread.State.BLOCKED) {
                        Thread.onSpinWait();
                    }
                    throw failure;
                }

                @Override
                public Cancellable schedule(Duration delay, Runnable scheduled) {
                    task.set(scheduled);
                    return () -> { };
                }
            };
            var delegate = new Delegate();
            var sut = new FaultyTransport(delegate, failing);
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), new Receiver());
            sut.sendDelay(Duration.ofDays(1));

            // Act
            assertThatThrownBy(() -> sut.send(1, new byte[] {42})).isSameAs(failure);
            assertThat(timer.get().join(Duration.ofSeconds(5))).isTrue();

            // Assert
            assertThat(delegate.sent).as("round %d", round).isEmpty();
        }
    }

    @Test
    void a_send_written_as_its_timer_is_set_is_accepted_though_the_clock_fails() {
        // Arrange: a scheduler that runs a timer at once, and whose clock fails afterwards.
        var failure = new IllegalStateException("The clock failed");
        TimerScheduler running = new TimerScheduler() {
            boolean ran;

            @Override
            public long nanoTime() {
                if (ran) {
                    throw failure;
                }
                return 0;
            }

            @Override
            public Cancellable schedule(Duration delay, Runnable task) {
                ran = true;
                task.run();
                return () -> { };
            }
        };
        var delegate = new Delegate();
        try (var sut = new FaultyTransport(delegate, running)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.sendDelay(Duration.ofSeconds(1));

            // Act
            Transport.SendResult result = sut.send(1, new byte[] {42});
            delegate.listener.join().onSent(1);

            // Assert: the written send is accepted, and its completion is reported.
            assertThat(result).isEqualTo(ACCEPTED);
            assertThat(delegate.sent).extracting(Send::ticket).containsExactly(1L);
            assertThat(receiver.sent).containsExactly(1L);
            assertThat(receiver.end).isNotDone();
        }
    }

    @ParameterizedTest(name = "fail on clock read = {0}, complete inline = {1}")
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void a_scheduler_failure_after_the_timer_wrote_the_send_ends_the_connection(
            boolean failOnClockRead,
            boolean completeInline
    ) throws Exception {
        // Arrange: the timer runs during registration or on the next clock read.
        var failure = new IllegalStateException("The scheduler failed");
        var clock = new ManualTimerScheduler();
        Duration sendDelay = Duration.ofSeconds(1);
        TimerScheduler failing = new TimerScheduler() {
            @Override
            public long nanoTime() {
                if (failOnClockRead && clock.pendingTaskCount() > 0) {
                    clock.advance(sendDelay);
                    throw failure;
                }
                return clock.nanoTime();
            }

            @Override
            public Cancellable schedule(Duration delay, Runnable task) {
                Cancellable handle = clock.schedule(delay, task);
                if (failOnClockRead) {
                    return handle;
                }
                clock.advance(delay);
                throw failure;
            }
        };
        var delegate = new Delegate();
        delegate.completeInline = completeInline;
        if (!completeInline) {
            delegate.beforeClose = () -> delegate.listener.join().onSent(1);
        }
        try (var sut = new FaultyTransport(delegate, failing)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.sendDelay(sendDelay);

            // Act
            Transport.SendResult result = sut.send(1, new byte[] {42});

            // Assert: the delegate has taken the bytes, so the send stays accepted.
            assertThat(result).isEqualTo(ACCEPTED);
            assertThat(delegate.sent).extracting(Send::ticket).containsExactly(1L);
            assertThat(receiver.end.get(5, SECONDS)).isSameAs(failure);
            assertThat(receiver.events).containsExactly("connected", "sent:1", "closed");
        }
    }

    @Test
    void a_send_whose_clock_fails_once_its_timer_is_set_leaves_no_timer_behind() {
        // Arrange: a scheduler whose clock fails at the first reading after a timer is set.
        var clock = new ManualTimerScheduler();
        var failure = new IllegalStateException("The clock failed");
        TimerScheduler failing = new TimerScheduler() {
            boolean timerSet;

            @Override
            public long nanoTime() {
                if (timerSet) {
                    throw failure;
                }
                return clock.nanoTime();
            }

            @Override
            public Cancellable schedule(Duration delay, Runnable task) {
                timerSet = true;
                return clock.schedule(delay, task);
            }
        };
        var delegate = new Delegate();
        var sut = new FaultyTransport(delegate, failing);
        sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), new Receiver());
        sut.sendDelay(Duration.ofDays(1));

        // Act
        assertThatThrownBy(() -> sut.send(1, new byte[] {42})).isSameAs(failure);
        sut.close();

        // Assert: no timer keeps the bytes of the send.
        assertThat(clock.pendingTaskCount()).isZero();
        assertThat(delegate.sent).isEmpty();
    }

    @Test
    @SuppressWarnings("NullAway") // Deliberately violates the non-null delay contract.
    void invalid_send_delays_leave_the_previous_setting_unchanged() {
        // Arrange
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        try (var sut = new FaultyTransport(delegate, clock)) {
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), new Receiver());
            sut.sendDelay(Duration.ofSeconds(5));

            // Act & Assert
            assertThatThrownBy(() -> sut.sendDelay(null)).isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> sut.sendDelay(Duration.ofNanos(-1)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> sut.sendDelay(Duration.ofSeconds(Long.MAX_VALUE)))
                    .isInstanceOf(ArithmeticException.class);
            assertThat(sut.send(1, new byte[] {42})).isEqualTo(ACCEPTED);
            clock.advance(Duration.ofSeconds(4));
            assertThat(delegate.sent).isEmpty();
            clock.advance(Duration.ofSeconds(1));
            assertThat(delegate.sent).extracting(Send::ticket).containsExactly(1L);
        }
    }

    @Test
    void scheduling_failure_rejects_admission_without_leaving_a_send_outstanding() {
        // Arrange
        var clock = new ManualTimerScheduler();
        var failure = new IllegalStateException("cannot schedule");
        TimerScheduler rejecting = new TimerScheduler() {
            boolean reject = true;

            @Override
            public long nanoTime() {
                return clock.nanoTime();
            }

            @Override
            public Cancellable schedule(Duration delay, Runnable task) {
                if (reject) {
                    reject = false;
                    throw failure;
                }
                return clock.schedule(delay, task);
            }
        };
        var delegate = new Delegate();
        try (var sut = new FaultyTransport(delegate, rejecting)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.sendDelay(Duration.ofSeconds(5));

            // Act & Assert: failed admission keeps ownership with the caller and permits retry.
            assertThatThrownBy(() -> sut.send(1, new byte[] {1})).isSameAs(failure);
            assertThat(delegate.sent).isEmpty();
            assertThat(clock.pendingTaskCount()).isZero();
            assertThat(receiver.end).isNotDone();
            assertThat(sut.send(2, new byte[] {2})).isEqualTo(ACCEPTED);
            clock.advance(Duration.ofSeconds(5));
            assertThat(delegate.sent).extracting(Send::ticket).containsExactly(2L);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 5})
    void delegate_send_failure_is_synchronous_before_admission_and_terminal_after_it(int delay)
            throws Exception {
        // Arrange
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        var failure = new IllegalStateException("delegate send failed");
        delegate.beforeSend = () -> {
            throw failure;
        };
        try (var sut = new FaultyTransport(delegate, clock)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.sendDelay(Duration.ofSeconds(delay));

            // Act & Assert
            if (delay == 0) {
                assertThatThrownBy(() -> sut.send(1, new byte[] {1})).isSameAs(failure);
                assertThat(receiver.end).isNotDone();
                delegate.beforeSend = () -> { };
                assertThat(sut.send(2, new byte[] {2})).isEqualTo(ACCEPTED);
                assertThat(delegate.sent).extracting(Send::ticket).containsExactly(2L);
            } else {
                assertThat(sut.send(1, new byte[] {1})).isEqualTo(ACCEPTED);
                clock.advance(Duration.ofSeconds(delay));
                assertThat(receiver.end.get(5, SECONDS)).isSameAs(failure);
                assertThat(delegate.sent).isEmpty();
                assertThat(sut.send(2, new byte[] {2})).isEqualTo(CLOSED);
            }
            assertThat(receiver.sent).isEmpty();
            assertThat(clock.pendingTaskCount()).isZero();
        }
    }

    @Test
    void a_delegate_that_fails_to_close_leaves_the_cause_of_the_disconnection_unchanged()
            throws Exception {
        // Arrange
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        delegate.beforeClose = () -> {
            throw new IllegalStateException("cannot close");
        };
        try (var sut = new FaultyTransport(delegate, clock)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            var failure = new IOException("injected disconnect");

            // Act
            sut.disconnect(failure);

            // Assert: the test's exception, which it may share, reaches the listener as given.
            assertThat(receiver.end.get(5, SECONDS)).isSameAs(failure);
            assertThat(failure.getSuppressed()).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_closed_delegate_send_rejects_later_sends_and_preserves_its_terminal_cause(boolean inline)
            throws Exception {
        // Arrange
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        delegate.sendResult = CLOSED;
        var failure = new IOException("delegate ended before delayed send");
        if (inline) {
            delegate.beforeSend = () -> delegate.listener.join().onClosed(failure);
        }
        try (var sut = new FaultyTransport(delegate, clock)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.sendDelay(Duration.ofSeconds(5));
            assertThat(sut.send(1, new byte[] {1})).isEqualTo(ACCEPTED);

            // Act
            clock.advance(Duration.ofSeconds(5));

            // Assert: CLOSED starts shutdown without inventing completion or a failure cause.
            assertThat(sut.send(2, new byte[] {2})).isEqualTo(CLOSED);
            assertThat(delegate.sent).extracting(Send::ticket).containsExactly(1L);
            assertThat(receiver.sent).isEmpty();
            if (!inline) {
                assertThat(receiver.end).isNotDone();
                delegate.listener.join().onClosed(failure);
            }
            assertThat(receiver.end.get(5, SECONDS)).isSameAs(failure);
            assertThat(receiver.closures).isEqualTo(1);
            assertThat(clock.pendingTaskCount()).isZero();
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "true, true"})
    void failed_or_late_cancellation_cannot_send_after_shutdown(
            boolean cancelFails,
            boolean loggingFails
    ) throws Exception {
        // Arrange: cancellation is best effort; the scheduler may already have dispatched work.
        var clock = new ManualTimerScheduler();
        TimerScheduler dispatched = new TimerScheduler() {
            @Override
            public long nanoTime() {
                return clock.nanoTime();
            }

            @Override
            public Cancellable schedule(Duration delay, Runnable task) {
                clock.schedule(delay, task);
                return () -> {
                    if (cancelFails) {
                        throw new IllegalStateException("cannot cancel dispatched timer");
                    }
                };
            }
        };
        var delegate = new Delegate();
        var logCalls = new AtomicInteger();
        var jul = Logger.getLogger(FaultyTransport.class.getName());
        Level previousLevel = jul.getLevel();
        boolean previousParents = jul.getUseParentHandlers();
        Handler[] previousHandlers = jul.getHandlers();
        var handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                logCalls.incrementAndGet();
                if (loggingFails) {
                    throw new IllegalStateException("logging backend failed");
                }
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        for (Handler previous : previousHandlers) {
            jul.removeHandler(previous);
        }
        jul.addHandler(handler);
        jul.setLevel(Level.ALL);
        assertThat(Log.awaitLevels(Duration.ofSeconds(10))).isTrue();
        jul.setUseParentHandlers(false);
        try (var sut = new FaultyTransport(delegate, dispatched)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.sendDelay(Duration.ofSeconds(5));
            assertThat(sut.send(1, new byte[] {42})).isEqualTo(ACCEPTED);
            var failure = new IOException("injected disconnect");

            // Act
            sut.disconnect(failure);
            assertThat(receiver.end.get(5, SECONDS)).isSameAs(failure);
            clock.advance(Duration.ofSeconds(5));

            // Assert
            assertThat(delegate.sent).isEmpty();
            assertThat(receiver.sent).isEmpty();
            assertThat(receiver.closures).isEqualTo(1);
            assertThat(clock.pendingTaskCount()).isZero();
            assertThat(Log.awaitWritten(Duration.ofSeconds(10))).isTrue();
            if (cancelFails) {
                assertThat(logCalls.get()).isPositive();
            } else {
                assertThat(logCalls.get()).isZero();
            }
        } finally {
            jul.removeHandler(handler);
            for (Handler previous : previousHandlers) {
                jul.addHandler(previous);
            }
            jul.setLevel(previousLevel);
            jul.setUseParentHandlers(previousParents);
        }
    }

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    @SuppressWarnings("try") // Explicit close is one of the reordered events.
    void reordered_deadlines_shutdown_and_write_completion_preserve_buffer_ownership(int seed)
            throws Exception {
        // Arrange: completion becomes eligible only after delegation, and EOF ends all callbacks.
        var random = new Random(seed);
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        delegate.terminateOnClose = false;
        var bytes = new byte[] {42};
        var failure = new IOException("injected disconnect");
        var eof = new IOException("delegate EOF");
        try (var sut = new FaultyTransport(delegate, clock)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.sendDelay(Duration.ofSeconds(5));
            assertThat(sut.send(1, bytes)).isEqualTo(ACCEPTED);
            var ready = new ArrayList<>(List.of(
                    SendEvent.DEADLINE, SendEvent.CLOSE, SendEvent.EOF));
            boolean delegated = false;
            boolean completed = false;
            boolean requested = false;

            // Act: each selection changes the legal successors, rather than invoking stale events.
            while (!ready.isEmpty()) {
                Collections.shuffle(ready, random);
                switch (ready.removeFirst()) {
                    case DEADLINE -> {
                        clock.advance(Duration.ofSeconds(5));
                        delegated = true;
                        ready.add(SendEvent.COMPLETE);
                    }
                    case CLOSE -> {
                        if (seed % 2 == 0) {
                            sut.close();
                        } else {
                            sut.disconnect(failure);
                        }
                        requested = true;
                        ready.remove(SendEvent.DEADLINE);
                        Thread closing = delegate.closingThread.get(5, SECONDS);
                        assertThat(closing.join(Duration.ofSeconds(5))).isTrue();
                        assertThat(receiver.end).isNotDone();
                    }
                    case COMPLETE -> {
                        delegate.listener.join().onSent(1);
                        completed = true;
                    }
                    case EOF -> {
                        delegate.listener.join().onClosed(eof);
                        ready.clear();
                    }
                }
            }

            // Assert: cancelled work cannot acquire the buffer after its final ownership return.
            Throwable ended = receiver.end.get(5, SECONDS);
            if (!requested) {
                assertThat(ended).isSameAs(eof);
            } else if (seed % 2 != 0) {
                assertThat(ended).isSameAs(failure);
            } else {
                assertThat(ended).isInstanceOf(IOException.class).isNotSameAs(eof);
            }
            clock.advance(Duration.ofSeconds(10));
            assertThat(delegate.sent).hasSize(delegated ? 1 : 0);
            if (delegated) {
                assertThat(delegate.sent.getFirst().bytes()).isSameAs(bytes);
            }
            assertThat(receiver.events).isEqualTo(completed
                    ? List.of("connected", "sent:1", "closed")
                    : List.of("connected", "closed"));
            assertThat(receiver.closures).isEqualTo(1);
            assertThat(sut.send(2, new byte[] {43})).isEqualTo(CLOSED);
            assertThat(clock.pendingTaskCount()).isZero();
        }
    }

    static IntStream seeds() {
        return IntStream.range(0, 100);
    }

    @Test
    void terminal_notification_waits_until_a_racing_delegate_send_returns() throws Exception {
        // Arrange: the delegate's send invocation still retains the admitted array.
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        delegate.terminateOnClose = false;
        var bytes = new byte[] {42};
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var observed = new CompletableFuture<Byte>();
        delegate.beforeSend = () -> {
            observed.complete(bytes[0]);
            entered.complete(null);
            release.join();
        };
        try (var sut = new FaultyTransport(delegate, clock)) {
            var receiver = new Receiver();
            receiver.closed = () -> bytes[0] = 99;
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.sendDelay(Duration.ofSeconds(5));
            assertThat(sut.send(1, bytes)).isEqualTo(ACCEPTED);
            var advancing = CompletableFuture.runAsync(() -> clock.advance(Duration.ofSeconds(5)));
            var failure = new IOException("injected disconnect");

            try {
                // Act: shutdown finishes while the already-entered delegate call has not returned.
                entered.get(5, SECONDS);
                sut.disconnect(failure);
                Thread closing = delegate.closingThread.get(5, SECONDS);
                assertThat(closing.join(Duration.ofSeconds(5))).isTrue();
                delegate.listener.join().onClosed(new IOException("delegate ended"));

                // Assert: the caller cannot reclaim and mutate the buffer before send returns.
                assertThat(receiver.end).isNotDone();
                assertThat(bytes).containsExactly((byte) 42);
            } finally {
                release.complete(null);
            }
            advancing.get(5, SECONDS);
            assertThat(receiver.end.get(5, SECONDS)).isSameAs(failure);
            assertThat(observed.get(5, SECONDS)).isEqualTo((byte) 42);
            assertThat(bytes).containsExactly((byte) 99);
            assertThat(delegate.sent).hasSize(1);
            assertThat(delegate.sent.getFirst().bytes()).isSameAs(bytes);
            assertThat(receiver.events).containsExactly("connected", "closed");
            assertThat(clock.pendingTaskCount()).isZero();
        }
    }

    @Test
    void reducing_delay_does_not_reorder_chunks_and_cancellation_releases_them() throws Exception {
        // Arrange
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        try (var sut = new FaultyTransport(delegate, clock)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);

            // Act
            sut.receiveDelay(Duration.ofSeconds(10));
            delegate.listener.join().onBytes(new byte[] {1});
            sut.receiveDelay(Duration.ZERO);
            delegate.listener.join().onBytes(new byte[] {2});
            clock.advance(Duration.ofSeconds(9));

            // Assert
            assertThat(receiver.received).isEmpty();
            clock.advance(Duration.ofSeconds(1));
            assertThat(receiver.received).containsExactly((byte) 1, (byte) 2);
            sut.receiveDelay(Duration.ofSeconds(10));
            delegate.listener.join().onBytes(new byte[] {3});
            var failure = new IOException("injected disconnect");

            // Act
            sut.disconnect(failure);

            // Assert
            assertThat(receiver.end.get(5, SECONDS)).isSameAs(failure);
            assertThat(clock.pendingTaskCount()).isZero();
            clock.advance(Duration.ofSeconds(10));
            assertThat(receiver.received).containsExactly((byte) 1, (byte) 2);
        }
    }

    @Test
    void pending_send_ownership_is_released_by_delegate_termination_not_close_returning()
            throws Exception {
        // Arrange: closing requests termination; the delegate reports completion separately.
        var delegate = new Delegate();
        delegate.terminateOnClose = false;
        try (var sut = new FaultyTransport(delegate, new ManualTimerScheduler())) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            assertThat(sut.send(1, new byte[] {42})).isEqualTo(ACCEPTED);
            var failure = new IOException("injected disconnect");

            // Act
            sut.disconnect(failure);
            Thread closeWorker = delegate.closingThread.get(5, SECONDS);
            assertThat(closeWorker.join(Duration.ofSeconds(5))).isTrue();

            // Assert
            assertThat(receiver.end).isNotDone();
            assertThat(sut.send(2, new byte[] {43})).isEqualTo(CLOSED);
            delegate.listener.join().onClosed(new IOException("underlying close completed"));

            // Assert
            assertThat(receiver.end.get(5, SECONDS)).isSameAs(failure);
            assertThat(sut.send(3, new byte[] {44})).isEqualTo(CLOSED);
        }
    }

    @Test
    void delayed_receive_overload_ends_once_and_cancels_the_timer() throws Exception {
        // Arrange
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        try (var sut = new FaultyTransport(delegate, clock)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.receiveDelay(Duration.ofSeconds(10));

            // Act: exceed the delayed-input budget without advancing the clock.
            for (int i = 0; i <= 256; i++) {
                delegate.listener.join().onBytes(new byte[] {1});
            }

            // Assert
            assertThat(receiver.end.get(5, SECONDS)).isInstanceOf(MqttCapacityException.class);
            assertThat(clock.pendingTaskCount()).isZero();
            assertThat(receiver.received).isEmpty();
        }
    }

    @Test
    void a_delegate_close_behind_held_input_at_the_bound_arrives_after_that_input()
            throws Exception {
        // Arrange
        var clock = new ManualTimerScheduler();
        var delegate = new Delegate();
        try (var sut = new FaultyTransport(delegate, clock)) {
            var receiver = new Receiver();
            sut.start(URI.create("mqtt://localhost"), Duration.ofSeconds(1), receiver);
            sut.receiveDelay(Duration.ofSeconds(10));
            for (int i = 0; i < 256; i++) {
                delegate.listener.join().onBytes(new byte[] {(byte) i});
            }
            var failure = new IOException("peer closed");

            // Act
            delegate.listener.join().onClosed(failure);

            // Assert: the close takes no room from the input, which arrives whole before it.
            assertThat(receiver.end).isNotDone();
            clock.advance(Duration.ofSeconds(10));
            assertThat(receiver.received).containsExactlyElementsOf(
                    IntStream.range(0, 256).mapToObj(i -> (byte) i).toList()
            );
            assertThat(receiver.end.get(5, SECONDS)).isSameAs(failure);
            assertThat(receiver.closures).isEqualTo(1);
            assertThat(clock.pendingTaskCount()).isZero();
        }
    }

    private static final class Delegate implements Transport {

        final CompletableFuture<Listener> listener = new CompletableFuture<>();
        final CompletableFuture<Thread> closingThread = new CompletableFuture<>();
        final List<Send> sent = new ArrayList<>();
        Runnable beforeStart = () -> { };
        Runnable beforeSend = () -> { };
        Runnable beforeClose = () -> { };
        SendResult sendResult = ACCEPTED;
        boolean completeInline;
        boolean terminateOnClose = true;

        @Override
        public void start(URI endpoint, Duration timeout, Listener receiver) {
            beforeStart.run();
            listener.complete(receiver);
            receiver.onConnected();
        }

        @Override
        public SendResult send(long ticket, byte[] bytes) {
            beforeSend.run();
            sent.add(new Send(ticket, bytes));
            if (completeInline && sendResult == ACCEPTED) {
                listener.join().onSent(ticket);
            }
            return sendResult;
        }

        @Override
        public void close() {
            beforeClose.run();
            closingThread.complete(Thread.currentThread());
            if (terminateOnClose) {
                listener.join().onClosed(new IOException("Delegate closed"));
            }
        }
    }

    private static final class Receiver implements Transport.Listener {

        final List<Byte> received = new ArrayList<>();
        final List<Long> sent = new ArrayList<>();
        final List<String> events = new ArrayList<>();
        final CompletableFuture<Throwable> end = new CompletableFuture<>();
        Runnable connected = () -> { };
        Runnable closed = () -> { };
        LongConsumer completed = _ -> { };
        int closures;

        @Override
        public void onConnected() {
            events.add("connected");
            connected.run();
        }

        @Override
        public void onBytes(byte[] bytes) {
            events.add("bytes");
            for (byte value : bytes) {
                received.add(value);
            }
        }

        @Override
        public void onSent(long ticket) {
            events.add("sent:" + ticket);
            sent.add(ticket);
            completed.accept(ticket);
        }

        @Override
        public void onClosed(Throwable cause) {
            events.add("closed");
            closures++;
            closed.run();
            assertThat(end.complete(cause)).isTrue();
        }
    }

    private record Send(long ticket, byte[] bytes) {
    }

    // A manual clock that the transport does not know as one, so that it sets each timer from
    // what is left of the delay.
    private record Relative(ManualTimerScheduler clock) implements TimerScheduler {

        @Override
        public long nanoTime() {
            return clock.nanoTime();
        }

        @Override
        public Cancellable schedule(Duration delay, Runnable task) {
            return clock.schedule(delay, task);
        }
    }

    private enum SendEvent {
        DEADLINE,
        CLOSE,
        COMPLETE,
        EOF
    }
}
