package org.mqtt4j.hato.broker.internal;

import java.time.Duration;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicReference;

import org.jspecify.annotations.Nullable;

import org.mqtt4j.hato.ReasonCode;
import org.mqtt4j.hato.broker.BrokerListener.DisconnectReason;
import org.mqtt4j.hato.broker.EnhancedAuthenticator;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.RenewalStep;
import org.mqtt4j.hato.internal.concurrent.Timer;
import org.mqtt4j.hato.internal.log.Log;
import org.mqtt4j.hato.internal.protocol.Packet;
import org.mqtt4j.hato.internal.protocol.PacketDecodeException;
import org.mqtt4j.hato.internal.protocol.Properties;

import static java.util.Objects.requireNonNull;

// The re-authentications of a client on a connection that the broker accepted with an enhanced
// authenticator (MQTT 5.0 section 4.12.1): the exchanges between the application and the client
// that the client begins with an AUTH that asks to authenticate again, one at a time.
//
// A step is one call of the application with the authentication data of one AUTH of the
// client's, as in the client's first authentication (see InitialAuthentication). It runs on the
// threads that the broker keeps for these steps, apart from those of the first authentications.
// The connection goes on meanwhile: it reads the client's other packets, which the session
// handles within the scope that accepted the client, and no result changes that scope. A step
// that challenges the client has the broker send an AUTH and wait for the AUTH with which the
// client answers, which goes to the next step; no thread waits for it. A step that renews the
// authentication has the broker tell the client so with an AUTH, which ends the
// re-authentication, and a step that refuses it ends the connection.
//
// Only the client's answer has a deadline, which counts from the broker's AUTH: a step waits for
// its thread and runs for as long as it takes. A connection that ends meanwhile takes the step
// that waits for a thread out of the queue, and a step that runs finds its result dropped. A
// result is for the connection whose client asked, and for no later one of its identifier, which
// authenticates from the start.
//
// What a packet of the client's is to a re-authentication is decided as the packet arrives: by
// the state of the re-authentication then, and by the time that the connection notes for the
// arrival. The state changes with what the client can know, which is the arrival of its packets
// and the broker's handing an AUTH to the connection's send, and the connection's monitor guards
// it together with that note, against the timer of the deadline too. The session's actor comes
// to the packet later, and to the results of the steps in whatever order they reach it: it acts
// on what the arrival decided. A client whose DISCONNECT has arrived has left, though the
// session comes to that packet later: the result of a step that the session comes to in between
// is dropped, as for a connection that has begun to end, so that the DISCONNECT decides how the
// connection of that client ends. The connection's reader has reserved room for the answer to
// each AUTH that it hands over, as for any request, and the room of an AUTH that goes to a step
// goes back once the step's result has had its answer.
final class Reauthentications {

    private static final Log log = Log.of(Reauthentications.class);

    private final Connection connection;

    private final Routing routing;

    private final AuthenticationSteps steps;

    private final Timer scheduler;

    // The Authentication Method of the CONNECT, which every AUTH on the connection names.
    private final String method;

    // What begins the exchange of a re-authentication, as the step that accepted the client gave
    // it; null if that step gave none, and the broker then refuses to authenticate the client
    // again.
    private final EnhancedAuthenticator.@Nullable Reauthentication entry;

    // Whether a re-authentication goes on, guarded by the connection's monitor: from the
    // arrival of the AUTH with which the client asks for it until the broker hands the AUTH that
    // ends it to the connection's send.
    private boolean underWay;

    // Whether the client's DISCONNECT has arrived, guarded by the connection's monitor. From
    // then on the result of a step sends no AUTH, begins no wait and ends no connection.
    private boolean left;

    // The application's exchange of the re-authentication that goes on, from the step that
    // begins it until the step that ends it. Only the thread that runs a step uses it, and the
    // steps run one after the other.
    private EnhancedAuthenticator.@Nullable Exchange<RenewalStep> exchange;

    // The step that waits for a thread, or null. The connection takes it out of the queue as it
    // begins to end, so that the queue holds a step for no connection that has ended.
    private final AtomicReference<@Nullable Step> waiting = new AtomicReference<>();

    // The wait for the client's answer to the AUTH of a step that challenged it, guarded by the
    // connection's monitor: whether the connection waits for the answer, when the wait began by
    // the broker's clock, from which the time for the answer counts, and the timer that looks
    // once that time has passed.
    private boolean awaiting;

    private long challengedAt;

    private Timer.@Nullable Cancellable deadline;

    // The AUTH that may go to a step, until the actor takes it up; null otherwise. It is the
    // AUTH that asked to authenticate again when it arrived while no re-authentication went on,
    // or the AUTH that answered when it arrived in time while the connection waited for the
    // client's answer. It goes to a step unless the actor refuses it for what it carries. Any
    // other AUTH goes to no step, whenever the actor comes to it. Guarded by the connection's
    // monitor.
    private Packet.@Nullable Auth admitted;

    // The re-authentications of the client of `connection`, which names `method` in each of
    // them and begins each with `entry`, if the application gave one.
    Reauthentications(
            Connection connection,
            Routing routing,
            String method,
            EnhancedAuthenticator.@Nullable Reauthentication entry
    ) {
        this.connection = connection;
        this.routing = routing;
        steps = requireNonNull(routing.reauthentications, "threads for the steps");
        scheduler = routing.settings.scheduler();
        this.method = method;
        this.entry = entry;
    }

    // Takes `auth`, which the client sent on its accepted connection, on the actor of `owner`.
    // An AUTH that asks to authenticate again begins a re-authentication, unless the application
    // gave the connection no way to, which refuses it. An AUTH that answers the AUTH of a step
    // goes to the next step. Anything else breaks the protocol: an AUTH that names another
    // method than the CONNECT's or none, one that asked to authenticate again while a
    // re-authentication went on, one that answered nothing, and one with Success, which only the
    // server sends. What went on and what the connection waited for is what did when the AUTH
    // arrived (see arrived), not what does now.
    void received(Session owner, Packet.Auth auth) {
        // Name no field of the packet; the INFO end log must not carry authentication data.
        if (!method.equals(InitialAuthentication.methodOf(auth.properties()))) {
            throw new PacketDecodeException(
                    ReasonCode.PROTOCOL_ERROR,
                    "AUTH without the Authentication Method of the CONNECT"
            );
        }
        switch (auth.reasonCode()) {
            case RE_AUTHENTICATE -> {
                if (entry == null) {
                    connection.disconnect(
                            ReasonCode.NOT_AUTHORIZED,
                            "re-authentication, for which the authenticator of method '"
                                    + method + "' gave no way",
                            DisconnectReason.REAUTHENTICATION_REFUSED
                    );
                    return;
                }
                if (!take(auth)) {
                    throw new PacketDecodeException(
                            ReasonCode.PROTOCOL_ERROR,
                            "AUTH that asks to authenticate again during a re-authentication"
                    );
                }
                execute(new Step(false, owner, InitialAuthentication.input(auth.properties())));
            }
            case CONTINUE_AUTHENTICATION -> {
                if (!take(auth)) {
                    throw new PacketDecodeException(
                            ReasonCode.PROTOCOL_ERROR,
                            "AUTH that answers no AUTH of the broker"
                    );
                }
                execute(new Step(true, owner, InitialAuthentication.input(auth.properties())));
            }
            // An AUTH has no other reason code than Success, with which a server ends a
            // re-authentication.
            default -> throw new PacketDecodeException(
                    ReasonCode.PROTOCOL_ERROR,
                    "AUTH with Success from a client"
            );
        }
    }

    // Notes that `packet` has arrived on the connection at `at` by the broker's clock, on the
    // selector. The connection calls this under its monitor as it notes that time, so that the
    // timer of the deadline comes before both or after both.
    //
    // While the connection waits for the client's answer, a packet that arrives after the time
    // for it ends the connection here, whatever it is, as the timer would have. In time, an AUTH
    // ends the wait, and so does a DISCONNECT, with which the client leaves instead of
    // answering: the session comes to either in its order, however late. An AUTH that answers
    // goes to the next step then. A DISCONNECT drops what the steps return from then on (see
    // act), so that no wait begins after it either.
    //
    // An AUTH that asks to authenticate again while no re-authentication goes on begins one
    // here, and goes to its first step once the session comes to it, unless the session refuses
    // it then, which ends the connection.
    void arrived(Packet packet, long at) {
        if (awaiting && at - challengedAt >= routing.settings.authenticationTimeout()) {
            expire();
            return;
        }
        switch (packet) {
            case Packet.Auth auth -> {
                if (awaiting) {
                    awaiting = false;
                    cancelDeadline();
                    if (auth.reasonCode() == ReasonCode.CONTINUE_AUTHENTICATION) {
                        admitted = auth;
                    }
                } else if (!underWay && auth.reasonCode() == ReasonCode.RE_AUTHENTICATE) {
                    underWay = true;
                    admitted = auth;
                }
            }
            // The timer of the deadline goes with the connection, which the DISCONNECT ends.
            case Packet.Disconnect _ -> {
                left = true;
                awaiting = false;
            }
            default -> { }
        }
    }

    // Takes the step that waits for a thread out of the queue, if one does, and stops the timer
    // of the client's answer, as the connection begins to end. A step that a thread has taken up
    // already finds its result dropped. Any thread, under the connection's monitor.
    void letGo() {
        Step step = waiting.getAndSet(null);
        if (step != null) {
            steps.remove(step);
        }
        cancelDeadline();
    }

    // Whether `auth` is the AUTH that goes to a step, by what the connection was at when it
    // arrived. The actor takes it up with this.
    private boolean take(Packet.Auth auth) {
        synchronized (connection) {
            if (admitted != auth) {
                return false;
            }
            admitted = null;
            return true;
        }
    }

    // Has a thread run `step`, which waits in the queue while as many steps run as may. The room
    // that the reader reserved for the answer to the client's AUTH stays with the step from then
    // on. A step that finds no thread to wait for ends the connection, and a connection that has
    // begun to end has no step wait: it has let go already.
    private void execute(Step step) {
        synchronized (connection) {
            if (connection.isEnded()) {
                return;
            }
            waiting.set(step);
        }
        try {
            steps.execute(step);
        } catch (RejectedExecutionException | OutOfMemoryError _) {
            waiting.set(null);
            connection.disconnect(
                    ReasonCode.SERVER_BUSY,
                    "re-authentication without a thread for its step",
                    DisconnectReason.BROKER_ERROR
            );
            return;
        }
        // The connection may have begun to end before the queue had the step, and found nothing
        // to take out then.
        if (waiting.get() != step) {
            steps.remove(step);
        }
        step.owner.answerLater();
    }

    // Runs `step` on a thread for the steps and hands its result to the session's actor. A step
    // that its connection let go of as it began to end, too late to take it out of the queue, is
    // not put to the application.
    private void run(Step step) {
        RenewalStep result = null;
        if (waiting.compareAndSet(step, null)) {
            try {
                EnhancedAuthenticator.Exchange<RenewalStep> current = exchange;
                if (current == null) {
                    current = requireNonNull(entry, "a way to authenticate again").begin();
                    exchange = current;
                }
                // An application that breaks its contract may have returned no exchange.
                if (current != null) {
                    result = current.next(step.input);
                }
            } catch (Throwable failure) {
                // The failure is the application's. The log gets the client and the method, and
                // no authentication data, though what the application put into its exception is
                // beyond the broker. A failure while the broker closes, as when closing interrupts
                // the step, is no cause for a warning.
                if (routing.closed) {
                    log.debug("Broker on port {} closed while it authenticated client {} again",
                            routing.port, connection.clientId, failure);
                } else {
                    log.warn("Broker on port {} could not authenticate client {} from {} again"
                            + " with method {}", routing.port, connection.clientId,
                            connection.peer(), method, failure);
                }
            } finally {
                // Interrupt status that the step leaves must not reach the next one.
                boolean _ = Thread.interrupted();
            }
        }
        if (!(result instanceof RenewalStep.Challenge)) {
            // The exchange ends with this step, and the next re-authentication begins another.
            exchange = null;
        }
        RenewalStep returned = result;
        step.owner.post(() -> act(returned), Session.ELSEWHERE);
    }

    // Acts on `result`, the step that the application returned, null for none: an exception, or
    // a step that broke the application's contract. Runs on the session's actor, and gives back
    // the room for the answer to the client's AUTH that the step was for. A connection that has
    // begun to end sends nothing more, which drops the result, and so does a client that has
    // left with a DISCONNECT, to which the session comes later. A failure in acting on a result
    // ends the connection, as one in handling a packet does.
    //
    // The state changes in the same hold of the connection's monitor that hands the AUTH to the
    // connection's send (see Connection.respond): an AUTH or a DISCONNECT of the client's has
    // arrived either before both, by the state that the result found, or after both.
    private void act(@Nullable RenewalStep result) {
        try {
            switch (result) {
                case RenewalStep.Challenge challenge -> connection.respond(
                        auth(ReasonCode.CONTINUE_AUTHENTICATION, challenge.data().orElse(null)),
                        this::awaitsAnswer
                );
                case RenewalStep.Renewed renewed -> connection.respond(
                        auth(ReasonCode.SUCCESS, renewed.data().orElse(null)),
                        this::ends
                );
                case RenewalStep.Refused _ -> end(
                        ReasonCode.NOT_AUTHORIZED,
                        "re-authentication refused by the authenticator of method '" + method + "'",
                        DisconnectReason.REAUTHENTICATION_REFUSED
                );
                case null -> end(
                        ReasonCode.UNSPECIFIED_ERROR,
                        "re-authentication without a step from the authenticator of method '"
                                + method + "'",
                        DisconnectReason.BROKER_ERROR
                );
            }
        } catch (Throwable failure) {
            connection.failed("re-authentication", failure);
        } finally {
            connection.responseSettled();
        }
    }

    private Packet.Auth auth(ReasonCode reasonCode, byte @Nullable [] data) {
        return new Packet.Auth(
                reasonCode,
                new Properties(InitialAuthentication.properties(method, data))
        );
    }

    // Has the connection wait for the client's answer to the AUTH of a step that challenged it,
    // for as long as an authentication may take, and returns false if the client has left or
    // the connection has ended, which sends no AUTH. Called under the connection's monitor as
    // that AUTH goes to the connection's send.
    private boolean awaitsAnswer() {
        if (left || connection.isEnded()) {
            return false;
        }
        awaiting = true;
        challengedAt = scheduler.nanoTime();
        deadline = scheduler.schedule(
                Duration.ofNanos(routing.settings.authenticationTimeout()),
                this::answerDue
        );
        return true;
    }

    // Ends the re-authentication, and returns false if the client has left, which sends no
    // AUTH. Called under the connection's monitor as the AUTH that tells the client of the
    // renewal goes to the connection's send.
    private boolean ends() {
        if (left) {
            return false;
        }
        underWay = false;
        return true;
    }

    // Ends the connection for a step that did not renew the authentication, unless the client
    // has left.
    private void end(ReasonCode reasonCode, String reason, DisconnectReason kind) {
        synchronized (connection) {
            if (!left) {
                connection.disconnect(reasonCode, reason, kind);
            }
        }
    }

    // Looks at the wait for the client's answer once its time has passed, on the timer's thread.
    // The time decides, not the timer: one that comes after an answer in time, or during the
    // wait for a later answer, changes nothing, and what arrives after its time while the timer
    // is late ends the connection as it arrives (see arrived).
    private void answerDue() {
        try {
            synchronized (connection) {
                if (awaiting && scheduler.nanoTime() - challengedAt
                        >= routing.settings.authenticationTimeout()) {
                    expire();
                }
            }
        } catch (Throwable failure) {
            connection.failed("re-authentication", failure);
        }
    }

    // Ends the connection, which waited for the client's answer for too long. The end lets go
    // of the wait. Called under the connection's monitor.
    private void expire() {
        connection.disconnect(
                ReasonCode.UNSPECIFIED_ERROR,
                "no answer to an AUTH of its re-authentication in time",
                DisconnectReason.PROTOCOL_ERROR
        );
    }

    // Called under the connection's monitor.
    private void cancelDeadline() {
        Timer.Cancellable task = deadline;
        deadline = null;
        if (task != null) {
            connection.cancel(task);
        }
    }

    // One step, as it waits for a thread and runs on it: the session whose actor takes its
    // result, and what the client sent for it.
    private final class Step extends AuthenticationSteps.Step {

        private final Session owner;

        private final EnhancedAuthenticator.Input input;

        Step(boolean continues, Session owner, EnhancedAuthenticator.Input input) {
            super(continues);
            this.owner = owner;
            this.input = input;
        }

        @Override
        public void run() {
            Reauthentications.this.run(this);
        }
    }
}
