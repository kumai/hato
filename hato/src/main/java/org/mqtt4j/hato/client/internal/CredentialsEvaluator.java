package org.mqtt4j.hato.client.internal;

import java.util.Optional;
import java.util.function.Supplier;

import org.jspecify.annotations.Nullable;

import org.mqtt4j.hato.EnhancedAuthentication;
import org.mqtt4j.hato.MqttCredentials;
import org.mqtt4j.hato.internal.log.Log;

import static java.util.Objects.requireNonNull;

/// Makes the calls of the application that a connection attempt waits for: that of its
/// credentials supplier, and those of its enhanced authentication. A re-authentication of an
/// established connection waits for the latter too. One worker makes them one after the other,
/// so no two of a client run at once.
///
/// Serializes application calls even when an expired one ignores interruption.
/// Only the latest pending call is retained. While an earlier call is blocked, the connection
/// deadline of an attempt still applies, and a re-authentication waits as long as its connection
/// lasts. No new worker starts until that call returns.
///
/// The latest current result waits here until the actor takes it. Closing drops the result
/// and every reference to the client, so a call that never returns cannot keep it reachable.
/// The worker's exit is still reported to the client's termination, which holds no reference to
/// the client itself.
final class CredentialsEvaluator implements AutoCloseable {

    /// What a call gave for `requester`: the `credentials` of the supplier, the authentication
    /// `data` that the exchange returned, null for none, or the `failure` of the call.
    /// `authentication` tells which call of the authentication it was, and is null for the
    /// credentials supplier.
    record Result(
            Requester requester,
            @Nullable AuthenticationCall authentication,
            @Nullable MqttCredentials credentials,
            byte @Nullable [] data,
            @Nullable Throwable failure
    ) {}

    // A call for `requester`: `authentication` of its exchange, with the authentication data
    // `input` of the broker's packet that the call answers, null for none; or the credentials
    // supplier, without `authentication`.
    private record Request(
            Requester requester,
            @Nullable AuthenticationCall authentication,
            byte @Nullable [] input
    ) {}

    private static final Log log = Log.of(CredentialsEvaluator.class);

    // The most authentication data that a packet carries.
    private static final int MAX_DATA_BYTES = 65_535;

    private static final String RETURNED_NULL = "Enhanced authentication returned null";

    private final String threadName;
    private final @Nullable Supplier<MqttCredentials> supplier;
    private final @Nullable EnhancedAuthentication authentication;

    // Wakes the actor to take the result; null once closed.
    private @Nullable Runnable ready;

    // Called without the monitor once the worker has exited, even after close.
    private final Runnable onIdle;

    private @Nullable Request requested;

    // Held here rather than on the worker's stack, so closing also releases it.
    private @Nullable Request evaluating;

    // The application's exchange of the latest requester, from the call that began it until the
    // exchange ends: with `accepted`, with a call that fails, or with its requester.
    private EnhancedAuthentication.@Nullable Exchange exchange;

    private @Nullable Result completed;

    private @Nullable Thread worker;

    /// An evaluator of the client's `supplier` and `authentication`, each of which it may not
    /// have; only the calls of what it has are asked for.
    CredentialsEvaluator(
            String threadName,
            @Nullable Supplier<MqttCredentials> supplier,
            @Nullable EnhancedAuthentication authentication,
            Runnable ready,
            Runnable onIdle
    ) {
        this.threadName = threadName;
        this.supplier = supplier;
        this.authentication = authentication;
        this.ready = ready;
        this.onIdle = onIdle;
    }

    /// Asks for the credentials of `attempt`.
    void evaluate(ConnectionAttempt attempt) {
        request(new Request(attempt, null, null));
    }

    /// Asks for `call` of the authentication of `requester`, with the authentication `data` of
    /// the broker's packet that the call answers, null for none.
    void authenticate(Requester requester, AuthenticationCall call, byte @Nullable [] data) {
        request(new Request(requester, call, data));
    }

    private synchronized void request(Request request) {
        if (ready == null) {
            return;
        }
        requested = request;
        if (worker == null) {
            worker = Thread.ofVirtual().name(threadName).start(this::run);
        }
    }

    /// Ends what `requester` has here as it ends: its exchange, the call that it waits for, if
    /// any, which is interrupted and whose result is dropped, and the result of a call of its
    /// that the actor has not taken yet. A later requester begins only after this.
    synchronized void cancel(Requester requester) {
        exchange = null;
        Request pending = requested;
        if (pending != null && pending.requester == requester) {
            requested = null;
            if (worker != null) {
                worker.interrupt();
            }
        }
        Result kept = completed;
        if (kept != null && kept.requester == requester) {
            completed = null;
        }
    }

    /// Returns the latest result of a still requested call once.
    synchronized @Nullable Result take() {
        Result result = completed;
        completed = null;
        return result;
    }

    @Override
    public synchronized void close() {
        ready = null;
        requested = null;
        evaluating = null;
        exchange = null;
        completed = null;
        if (worker != null) {
            worker.interrupt();
        }
    }

    /// No call is running.
    synchronized boolean idle() {
        return worker == null;
    }

    private void run() {
        while (true) {
            synchronized (this) {
                if (requested == null) {
                    worker = null;
                    break;
                }
                evaluating = requested;
                // Interrupt status left by an abandoned call must not reach the next one.
                boolean _ = Thread.interrupted();
            }
            call();
        }
        onIdle.run();
    }

    /// Makes the call that the worker took up, and keeps its result if the call is still
    /// requested. A separate frame ends before the next call, so the worker's stack keeps no
    /// reference to what a call used.
    private void call() {
        Request request;
        EnhancedAuthentication.Exchange current;
        synchronized (this) {
            request = evaluating;
            current = exchange;
            // Closed, or its requester ended, since the worker took it up.
            if (request == null || requested != request) {
                evaluating = null;
                return;
            }
        }
        MqttCredentials credentials = null;
        EnhancedAuthentication.Exchange begun = null;
        byte[] data = null;
        Throwable failure = null;
        try {
            switch (request.authentication) {
                case null -> credentials = requireNonNull(
                        requireNonNull(supplier).get(),
                        "Credentials supplier returned null"
                );
                case FIRST -> {
                    begun = requireNonNull(
                            requireNonNull(authentication).begin(),
                            "Enhanced authentication began no exchange"
                    );
                    // Closed, or its requester ended, while the exchange began: it gets no
                    // call.
                    if (requested(request)) {
                        data = data(requireNonNull(begun.first(), RETURNED_NULL).orElse(null));
                    }
                }
                case ANSWER -> {
                    Optional<byte[]> answer = requireNonNull(current).answer(input(request.input));
                    data = data(requireNonNull(answer, RETURNED_NULL).orElse(null));
                }
                case ACCEPTED -> requireNonNull(current).accepted(input(request.input));
            }
        } catch (Throwable cause) {
            failure = cause;
        }
        complete(request, begun, credentials, data, failure);
    }

    private synchronized boolean requested(Request request) {
        return requested == request;
    }

    /// Keeps the result of the call `request`, if it is still requested, and wakes the actor.
    /// `begun` is the exchange that the call began, which stays for the requester's later
    /// calls unless the call failed.
    private void complete(
            Request request,
            EnhancedAuthentication.@Nullable Exchange begun,
            @Nullable MqttCredentials credentials,
            byte @Nullable [] data,
            @Nullable Throwable failure
    ) {
        Runnable wake;
        synchronized (this) {
            evaluating = null;
            if (requested != request) {
                return;
            }
            requested = null;
            if (failure != null || request.authentication == AuthenticationCall.ACCEPTED) {
                exchange = null;
            } else if (begun != null) {
                exchange = begun;
            }
            completed = new Result(
                    request.requester,
                    request.authentication,
                    credentials,
                    data,
                    failure
            );
            wake = requireNonNull(ready);
        }
        try {
            wake.run();
        } catch (Throwable cause) {
            // Keep the single worker. An attempt's deadline reports the lost wake; a
            // re-authentication stays under way until its connection ends.
            log.warn("Notification of an application call's result failed", cause);
        }
    }

    // A copy of the authentication data that a call `returned`, or null for none.
    private static byte @Nullable [] data(byte @Nullable [] returned) {
        if (returned == null) {
            return null;
        }
        if (returned.length > MAX_DATA_BYTES) {
            throw new IllegalArgumentException("Authentication data exceeds 65535 bytes");
        }
        return returned.clone();
    }

    // What the application learns of a packet of the broker's with the authentication `data`,
    // null for none: a copy of the data each time.
    private static EnhancedAuthentication.Input input(byte @Nullable [] data) {
        return data == null ? Optional::empty : () -> Optional.of(data.clone());
    }
}
