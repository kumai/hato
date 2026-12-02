package org.mqtt4j.hato.testkit;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayDeque;

import org.jspecify.annotations.Nullable;

import org.mqtt4j.hato.MqttCapacityException;
import org.mqtt4j.hato.TimerScheduler;
import org.mqtt4j.hato.Transport;
import org.mqtt4j.hato.internal.log.Log;

import static java.util.Objects.requireNonNull;

/// A wrapper that adds ordered receive delays, send delays, and disconnection to a transport.
/// Neither direction is delayed until a delay is set. The scheduler measures the delays, so
/// with [ManualTimerScheduler], delayed data moves on when the test advances it. A delay counts
/// from when the wrapper takes the data in. With [ManualTimerScheduler], that holds however the
/// test moves the clock while the wrapper sets the data's timer: an advance that reaches the
/// deadline moves the data on, and data whose deadline an advance has already passed moves on at
/// once. Another scheduler counts what is left of the delay from when the wrapper sets the
/// timer, and only data whose deadline has passed by then moves on at once.
/// Use a long delay in either direction to simulate stopped traffic. A delay must fit in
/// nanoseconds, and the scheduler must accept the resulting deadline. At most one send is
/// outstanding; admission retains its array until [onSent][Transport.Listener#onSent(long)] or
/// the final [onClosed][Transport.Listener#onClosed(Throwable)]. The input that a receive delay
/// holds back is bounded: beyond the bound, the wrapper ends the connection with
/// [MqttCapacityException], so a long delay on a connection whose peer keeps sending can end it
/// before the client's own deadlines. The wrapper owns and closes the delegate, but borrows the
/// scheduler.
public final class FaultyTransport implements Transport {

    private static final int RECEIVE_CHUNK_LIMIT = 256;
    private static final int RECEIVE_BYTE_LIMIT = 16 * 1024 * 1024;

    private static final Log log = Log.of(FaultyTransport.class);

    private final Transport delegate;
    private final TimerScheduler scheduler;
    private final Runnable beforeTimer;
    private final ArrayDeque<Incoming> incoming = new ArrayDeque<>();

    private @Nullable Listener listener;
    private long receiveDelayNanos;
    private long sendDelayNanos;
    private @Nullable Throwable ended;
    private boolean delegateEnded;
    private boolean closing;
    private boolean started;
    private boolean connected;
    private boolean connectedPending;
    private boolean notifying;
    private int sendCalls;
    private long retainedBytes;
    private @Nullable Alarm alarm;
    private @Nullable Outgoing outgoing;

    /// Wraps `delegate`, timing the delays with `scheduler`.
    ///
    /// @param delegate
    ///   the transport to wrap, which the wrapper owns and closes
    /// @param scheduler
    ///   the scheduler of the delays, which the wrapper borrows
    public FaultyTransport(Transport delegate, TimerScheduler scheduler) {
        this(delegate, scheduler, () -> { });
    }

    // For the tests of the wrapper itself: `beforeTimer` runs each time that the wrapper is about
    // to register a timer, after it has read the clock for the delay of a relative timer.
    FaultyTransport(Transport delegate, TimerScheduler scheduler, Runnable beforeTimer) {
        this.delegate = requireNonNull(delegate, "delegate");
        this.scheduler = requireNonNull(scheduler, "scheduler");
        this.beforeTimer = beforeTimer;
    }

    /// Changes the delay of subsequently received chunks. Earlier chunks keep their deadlines;
    /// later chunks never overtake them even when the delay is reduced.
    ///
    /// @param value
    ///   the receive delay
    /// @return
    ///   this transport
    /// @throws IllegalArgumentException
    ///   if `value` is negative
    /// @throws ArithmeticException
    ///   if `value` does not fit in nanoseconds, about 292 years
    public synchronized FaultyTransport receiveDelay(Duration value) {
        receiveDelayNanos = delayNanos(value);
        return this;
    }

    /// Changes the delay of subsequently admitted sends. An admitted send keeps its deadline.
    /// Zero delegates immediately; a positive delay postpones delegation, not write completion.
    /// Closing before delegation discards the send; the final
    /// [onClosed][Transport.Listener#onClosed(Throwable)] releases its array.
    ///
    /// @param value
    ///   the send delay
    /// @return
    ///   this transport
    /// @throws IllegalArgumentException
    ///   if `value` is negative
    /// @throws ArithmeticException
    ///   if `value` does not fit in nanoseconds, about 292 years
    public synchronized FaultyTransport sendDelay(Duration value) {
        sendDelayNanos = delayNanos(value);
        return this;
    }

    private static long delayNanos(Duration value) {
        if (value.isNegative()) {
            throw new IllegalArgumentException("Delay must not be negative");
        }
        return value.toNanos();
    }

    @Override
    public void start(URI endpoint, Duration timeout, Listener receiver) {
        boolean alreadyEnded;
        synchronized (this) {
            if (started) {
                throw new IllegalStateException("Transport already started");
            }
            started = true;
            listener = requireNonNull(receiver, "listener");
            alreadyEnded = ended != null;
            if (alreadyEnded) {
                delegateEnded = true;
            }
        }
        if (alreadyEnded) {
            drain();
            return;
        }
        delegate.start(endpoint, timeout, new Listener() {
            @Override
            public void onConnected() {
                synchronized (FaultyTransport.this) {
                    if (ended == null) {
                        connected = true;
                        connectedPending = true;
                    }
                }
                drain();
            }

            @Override
            public void onBytes(byte[] bytes) {
                enqueue(bytes, null);
            }

            @Override
            public void onSent(long ticket) {
                synchronized (FaultyTransport.this) {
                    Outgoing pending = outgoing;
                    if (pending != null && pending.ticket == ticket) {
                        pending.completed = true;
                    }
                }
                drain();
            }

            @Override
            public void onClosed(Throwable cause) {
                Alarm cancelled;
                synchronized (FaultyTransport.this) {
                    delegateEnded = true;
                    closing = true;
                    cancelled = stopSending();
                }
                cancel(cancelled);
                enqueue(null, cause);
                drain();
            }
        });
    }

    private void enqueue(byte @Nullable [] bytes, @Nullable Throwable cause) {
        try {
            synchronized (this) {
                if (ended != null) {
                    return;
                }
                int size = bytes == null ? 0 : bytes.length;
                // The bound counts chunks of input only, so that the delegate's close, which
                // comes once and last, still follows a full queue of held input.
                if ((bytes != null && incoming.size() == RECEIVE_CHUNK_LIMIT)
                        || size > RECEIVE_BYTE_LIMIT - retainedBytes) {
                    throw new MqttCapacityException("Delayed receive capacity");
                }
                long now = scheduler.nanoTime();
                long deadline = now + receiveDelayNanos;
                Incoming last = incoming.peekLast();
                if (last != null && last.deadline() - now > deadline - now) {
                    deadline = last.deadline();
                }
                retainedBytes += size;
                incoming.addLast(new Incoming(deadline, bytes, cause));
            }
            drain();
        } catch (Throwable failure) {
            disconnect(failure);
        }
    }

    private void drain() {
        synchronized (this) {
            if (notifying) {
                return;
            }
            notifying = true;
        }
        for (;;) {
            Runnable notification;
            synchronized (this) {
                try {
                    notification = nextNotification();
                } catch (Throwable failure) {
                    notification = () -> disconnect(failure);
                }
                if (notification == null) {
                    notifying = false;
                    return;
                }
            }
            try {
                notification.run();
            } catch (Throwable failure) {
                disconnect(failure);
            }
        }
    }

    // Select one notification without moving received bytes into another, unbounded queue.
    private @Nullable Runnable nextNotification() {
        Listener receiver = listener;
        if (receiver == null) {
            return null;
        }
        if (connectedPending) {
            connectedPending = false;
            return receiver::onConnected;
        }
        Outgoing pending = outgoing;
        if (pending != null && pending.completed) {
            // Free the slot immediately before onSent, which may send again synchronously.
            outgoing = null;
            return () -> receiver.onSent(pending.ticket);
        }
        if (ended == null) {
            Incoming item = incoming.peekFirst();
            if (item != null) {
                long remaining = item.deadline() - scheduler.nanoTime();
                if (remaining > 0) {
                    if (alarm == null) {
                        var next = new Alarm();
                        alarm = next;
                        return () -> scheduleReceive(next, item.deadline());
                    }
                } else {
                    incoming.removeFirst();
                    byte[] bytes = item.bytes();
                    if (bytes != null) {
                        retainedBytes -= bytes.length;
                        return () -> receiver.onBytes(bytes);
                    }
                    return () -> disconnect(requireNonNull(item.failure()));
                }
            }
        } else if (delegateEnded && sendCalls == 0) {
            Throwable cause = ended;
            listener = null;
            outgoing = null;
            return () -> {
                try {
                    // Only delegate termination releases a buffer handed to the delegate.
                    receiver.onClosed(cause);
                } catch (Throwable failure) {
                    log.warn("Transport termination listener failed", failure);
                }
            };
        }
        return null;
    }

    private void scheduleReceive(Alarm next, long deadline) {
        Runnable ring = () -> {
            synchronized (this) {
                if (alarm != next) {
                    return;
                }
                alarm = null;
            }
            drain();
        };
        TimerScheduler.Cancellable cancellation = setTimer(deadline, ring);
        synchronized (this) {
            next.cancellation = cancellation;
            if (alarm == next && deadline - scheduler.nanoTime() > 0) {
                return;
            }
        }
        cancel(next);
        // The alarm has rung or given way, or the clock reached the deadline while the timer was
        // being set, as when a test restores the transport meanwhile. A timer that the clock has
        // passed may wait for the next advance, so an alarm still waiting rings now, once.
        ring.run();
    }

    // Sets a timer that runs `task` once the scheduler's clock reaches `deadline`. A manual clock
    // takes the deadline itself, so that a test that moves the clock meanwhile, even part of the
    // way, does not shift the timer. Any other scheduler takes what is left of the deadline,
    // which a clock that moves while the timer is being set makes too long; the callers set
    // things right only for a deadline that the clock has passed.
    private TimerScheduler.Cancellable setTimer(long deadline, Runnable task) {
        if (scheduler instanceof ManualTimerScheduler manual) {
            beforeTimer.run();
            return manual.scheduleAt(deadline, task);
        }
        var delay = Duration.ofNanos(Math.max(0, deadline - scheduler.nanoTime()));
        beforeTimer.run();
        return scheduler.schedule(delay, task);
    }

    @Override
    public SendResult send(long ticket, byte[] bytes) {
        Outgoing pending;
        boolean delayed;
        synchronized (this) {
            if (ended != null || closing) {
                return SendResult.CLOSED;
            }
            if (!connected) {
                throw new IllegalStateException("Transport not connected");
            }
            if (outgoing != null) {
                throw new IllegalStateException("Send already outstanding");
            }
            delayed = sendDelayNanos > 0;
            pending = new Outgoing(ticket, requireNonNull(bytes, "bytes"),
                    delayed ? scheduler.nanoTime() + sendDelayNanos : 0);
            outgoing = pending;
        }
        if (!delayed) {
            return forward(pending);
        }
        TimerScheduler.Cancellable cancellation;
        try {
            cancellation = setTimer(
                    pending.deadline,
                    () -> forwardLate(pending)
            );
        } catch (RuntimeException | Error failure) {
            synchronized (this) {
                if (!pending.forwarded) {
                    if (outgoing == pending) {
                        outgoing = null;
                    }
                    throw failure;
                }
            }
            // The timer ran before the scheduler failed and handed the send to the delegate, so
            // the send stays accepted and the failure ends the connection, as after acceptance.
            disconnect(failure);
            return SendResult.ACCEPTED;
        }
        try {
            synchronized (this) {
                pending.alarm.cancellation = cancellation;
                try {
                    if (outgoing == pending && !pending.forwarded && ended == null && !closing
                            && pending.deadline - scheduler.nanoTime() > 0) {
                        return SendResult.ACCEPTED;
                    }
                } catch (RuntimeException | Error failure) {
                    // The clock is read last, only for a send still waiting. The send is given up
                    // before the monitor goes, so that a timer that has started already finds no
                    // send to forward once this call reports the failure.
                    outgoing = null;
                    throw failure;
                }
            }
        } catch (RuntimeException | Error failure) {
            // The timer would keep the send's bytes until its deadline, even after close, which
            // no longer finds the send.
            cancel(pending.alarm);
            throw failure;
        }
        cancel(pending.alarm);
        // The send has gone or been given up, or the clock reached its deadline while the timer
        // was being set, as when a test restores the transport meanwhile. A timer that the clock
        // has passed may wait for the next advance, so a send still waiting goes now, once.
        forwardLate(pending);
        return SendResult.ACCEPTED;
    }

    // Forwards a delayed send once its deadline has come, unless it has gone or been given up.
    private void forwardLate(Outgoing pending) {
        try {
            forward(pending);
        } catch (Throwable failure) {
            disconnect(failure);
        }
    }

    private SendResult forward(Outgoing pending) {
        synchronized (this) {
            if (outgoing != pending || pending.forwarded || ended != null || closing) {
                return SendResult.CLOSED;
            }
            pending.forwarded = true;
            // Inline completion may reenter send before this delegate call returns.
            sendCalls++;
        }
        try {
            SendResult result = delegate.send(pending.ticket, pending.bytes);
            if (result == SendResult.CLOSED) {
                synchronized (this) {
                    closing = true;
                }
            }
            return result;
        } catch (RuntimeException | Error failure) {
            synchronized (this) {
                if (outgoing == pending) {
                    outgoing = null;
                }
            }
            throw failure;
        } finally {
            synchronized (this) {
                sendCalls--;
            }
            drain();
        }
    }

    /// Ends the connection with `cause`: later sends are rejected, delayed and later input is
    /// discarded, and the delegate is closed. A write the delegate has already completed is
    /// still reported through [onSent][Transport.Listener#onSent(long)] before the final
    /// [onClosed][Transport.Listener#onClosed(Throwable)], which carries `cause`. No MQTT packet
    /// is sent, so the peer sees the connection fail, as on a network failure.
    ///
    /// @param cause
    ///   the cause of the disconnection
    public void disconnect(Throwable cause) {
        Alarm cancelledReceive;
        Alarm cancelledSend;
        boolean closeDelegate;
        synchronized (this) {
            if (ended != null) {
                return;
            }
            ended = requireNonNull(cause, "cause");
            connectedPending = false;
            cancelledReceive = alarm;
            alarm = null;
            cancelledSend = stopSending();
            incoming.clear();
            retainedBytes = 0;
            closeDelegate = !delegateEnded;
        }
        cancel(cancelledReceive);
        cancel(cancelledSend);
        if (closeDelegate) {
            // Closing can originate inside a delegate callback. Avoid its callback-lock order.
            Thread.ofVirtual().name("hato-faulty-transport-close").start(() -> {
                try {
                    delegate.close();
                } catch (Throwable failure) {
                    // The cause belongs to the test, which may share it among connections.
                    log.warn("Closing the delegate transport failed", failure);
                    synchronized (FaultyTransport.this) {
                        delegateEnded = true;
                    }
                    drain();
                }
            });
        }
        drain();
    }

    private @Nullable Alarm stopSending() {
        Outgoing pending = outgoing;
        return pending == null || pending.forwarded ? null : pending.alarm;
    }

    private static void cancel(@Nullable Alarm pending) {
        if (pending != null && pending.cancellation != null) {
            try {
                pending.cancellation.cancel();
            } catch (Throwable failure) {
                log.warn("Transport delay cancellation failed", failure);
            }
        }
    }

    @Override
    public void close() {
        disconnect(new IOException("Faulty transport closed"));
    }

    private record Incoming(long deadline, byte @Nullable [] bytes, @Nullable Throwable failure) {
    }

    private static final class Outgoing {

        final long ticket;
        final byte[] bytes;
        final long deadline;
        final Alarm alarm = new Alarm();
        boolean forwarded;
        boolean completed;

        Outgoing(long ticket, byte[] bytes, long deadline) {
            this.ticket = ticket;
            this.bytes = bytes;
            this.deadline = deadline;
        }
    }

    private static final class Alarm {

        volatile TimerScheduler.@Nullable Cancellable cancellation;
    }
}
