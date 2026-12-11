package org.mqtt4j.hato.broker.internal;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.jspecify.annotations.Nullable;

import org.mqtt4j.hato.ReasonCode;
import org.mqtt4j.hato.broker.EnhancedAuthenticator;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.InitialStep;
import org.mqtt4j.hato.internal.log.Log;
import org.mqtt4j.hato.internal.protocol.Packet;
import org.mqtt4j.hato.internal.protocol.Properties;
import org.mqtt4j.hato.internal.protocol.Property;
import org.mqtt4j.hato.internal.protocol.PropertyId;

import static java.util.Objects.requireNonNull;

// The first authentication of a client whose CONNECT names an Authentication Method that the
// application registered an enhanced authenticator for (MQTT 5.0 section 4.12): the exchange
// between that authenticator and the client, which takes as many steps as the method needs.
//
// A step is one call of the application with the authentication data of one packet of the
// client's, that of the CONNECT first. It runs on the threads that the broker keeps for these
// steps, and the connection reads nothing meanwhile. A step that challenges the client has the
// broker send an AUTH and read the one packet with which the client answers, which goes to the
// next step; no thread waits for it. A step that accepts the client has the broker accept the
// CONNECT as it accepts one that an authenticator decided on, and one that refuses it has the
// broker refuse the CONNECT.
//
// The deadline of the CONNECT bounds all of it, from the CONNECT to the step that accepts or
// refuses the client (see Connection.awaitDecision). A connection that stops waiting meanwhile,
// at its deadline or its end, takes the step that waits for a thread out of the queue, and a step
// that runs finds its result too late: the exchange ends there, and the application hears no more
// of it.
final class InitialAuthentication {

    private static final Log log = Log.of(InitialAuthentication.class);

    private final Client client;

    private final Connection connection;

    private final Routing routing;

    private final AuthenticationSteps steps;

    private final EnhancedAuthenticator authenticator;

    // The Authentication Method of the CONNECT, which every packet of the exchange names.
    private final String method;

    private final Packet.Connect request;

    // What the application learns of the CONNECT, with the identifier that the client will have.
    private final ConnectRequest asked;

    private final Capabilities offered;

    private final long expiry;

    private final Consumer<Boolean> done;

    // The application's exchange, once the first step has begun it. Only the thread that runs a
    // step uses it, and the steps run one after the other.
    private EnhancedAuthenticator.@Nullable Exchange<InitialStep> exchange;

    // The step that waits for a thread, or null. The connection takes it out of the queue as it
    // stops waiting for the authentication and as it ends, so that the queue holds a step for
    // no connection that has ended (see Client.waiting).
    private final AtomicReference<@Nullable Step> waiting = new AtomicReference<>();

    // The authentication of `request`, whose client `asked` describes to the application, with
    // the enhanced authenticator of its `method`. `offered`, `expiry`, and `done` are what the
    // acceptance of the CONNECT needs, as for a CONNECT that an authenticator decides on.
    InitialAuthentication(
            Client client,
            Connection connection,
            Routing routing,
            EnhancedAuthenticator authenticator,
            String method,
            Packet.Connect request,
            ConnectRequest asked,
            Capabilities offered,
            long expiry,
            Consumer<Boolean> done
    ) {
        this.client = client;
        this.connection = connection;
        this.routing = routing;
        steps = requireNonNull(routing.initialAuthentications, "threads for the steps");
        this.authenticator = authenticator;
        this.method = method;
        this.request = request;
        this.asked = asked;
        this.offered = offered;
        this.expiry = expiry;
        this.done = done;
    }

    // The Authentication Method that `properties` name, or null if they name none.
    static @Nullable String methodOf(Properties properties) {
        return switch (properties.find(PropertyId.AUTHENTICATION_METHOD).orElse(null)) {
            case Property.StringValue(var _, var value) -> value;
            case null, default -> null;
        };
    }

    // Begins the authentication with the step for the CONNECT, on the selector, once the CONNECT
    // has passed the checks of every CONNECT. The connection's deadline from now on is that of
    // the authentication.
    void begin() {
        var first = new Step(false, input(request.properties()));
        waiting.set(first);
        if (!connection.awaitDecision(
                asked.clientId(),
                routing.settings.authenticationTimeout()
        )) {
            waiting.set(null);
            done.accept(false);
            return;
        }
        execute(first);
    }

    // Takes `packet`, which the client sent in answer to the AUTH of the last step, on the
    // selector. An AUTH that continues the authentication with the method of the CONNECT goes to
    // the next step. Anything else ends the authentication: a DISCONNECT closes the connection,
    // and another packet refuses the client with CONNACK, before which a server sends no
    // DISCONNECT.
    void answered(Packet packet) {
        switch (packet) {
            case Packet.Auth answer -> {
                String named = methodOf(answer.properties());
                if (named == null) {
                    // Only the AUTH without a reason code names none, which stands for Success.
                    refuse(ReasonCode.PROTOCOL_ERROR, "which sent an AUTH without a method");
                } else if (!named.equals(method)) {
                    refuse(
                            ReasonCode.BAD_AUTHENTICATION_METHOD,
                            "which sent an AUTH of another method than '" + method + "'"
                    );
                } else if (answer.reasonCode() != ReasonCode.CONTINUE_AUTHENTICATION) {
                    refuse(
                            ReasonCode.PROTOCOL_ERROR,
                            "which sent an AUTH that does not continue its authentication"
                    );
                } else {
                    var next = new Step(true, input(answer.properties()));
                    waiting.set(next);
                    execute(next);
                }
            }
            case Packet.Disconnect _ -> {
                if (connection.decided()) {
                    connection.close("DISCONNECT before the end of the authentication", null);
                }
                done.accept(false);
            }
            default -> refuse(
                    ReasonCode.PROTOCOL_ERROR,
                    "which sent " + packet.getClass().getSimpleName() + " in place of an AUTH"
            );
        }
    }

    // Takes the step that waits for a thread out of the queue, if one does, as the connection
    // stops waiting for the authentication, and again as it ends: an answer that the selector
    // took up while the deadline refused the client has its step only after the refusal. A step
    // that a thread has taken up already finds its result too late. Any thread.
    void letGo() {
        Step step = waiting.getAndSet(null);
        if (step != null) {
            steps.remove(step);
        }
    }

    // Has a thread run `step`, which waits in the queue while as many steps run as may. A step
    // that finds no thread to wait for refuses the client at once.
    private void execute(Step step) {
        try {
            steps.execute(step);
        } catch (RejectedExecutionException | OutOfMemoryError _) {
            waiting.set(null);
            refuse(ReasonCode.SERVER_BUSY, "for whose authentication no thread could start");
            return;
        }
        // The connection may have stopped waiting before the queue had the step, as when its
        // deadline has passed by the time the wait begins, and found nothing to take out then.
        if (waiting.get() != step) {
            steps.remove(step);
        }
    }

    // Runs `step` on a thread for the steps and acts on its result. A step that waited in the
    // queue until the deadline passed, or whose connection ended meanwhile, is not put to the
    // application: acting on no result then finds it late, and refuses the client unless its
    // deadline has already. A failure in acting on a result ends the connection, as a failure in
    // handling a CONNECT on the selector does.
    private void run(Step step) {
        InitialStep result = null;
        if (waiting.compareAndSet(step, null) && connection.awaitsDecision()) {
            try {
                EnhancedAuthenticator.Exchange<InitialStep> current = exchange;
                if (current == null) {
                    current = authenticator.begin(asked);
                    exchange = current;
                }
                // An authenticator that breaks its contract may have returned no exchange.
                if (current != null) {
                    result = current.next(step.input);
                }
            } catch (Throwable failure) {
                // The failure is the application's. The log gets the client and the method, and
                // no authentication data, though what the application put into its exception is
                // beyond the broker. A failure while the broker closes, as when closing interrupts
                // the step, is no cause for a warning: the client goes unanswered along with
                // every other.
                if (routing.closed) {
                    log.debug("Broker on port {} closed while it authenticated client {}",
                            routing.port, asked.clientId(), failure);
                } else {
                    log.warn("Broker on port {} could not authenticate client {} from {} with"
                            + " method {}", routing.port, asked.clientId(), connection.peer(),
                            method, failure);
                }
            } finally {
                // Interrupt status that the step leaves must not reach the next one.
                boolean _ = Thread.interrupted();
            }
        }
        try {
            act(result);
        } catch (Throwable failure) {
            connection.failed("authentication", failure);
        }
    }

    // Acts on `result`, the step that the application returned, null for none: an exception, or
    // a step that broke the authenticator's contract.
    private void act(@Nullable InitialStep result) {
        switch (result) {
            case InitialStep.Challenge challenge -> {
                var packet = new Packet.Auth(
                        ReasonCode.CONTINUE_AUTHENTICATION,
                        new Properties(properties(method, challenge.data().orElse(null)))
                );
                if (!connection.challenge(packet)) {
                    done.accept(false);
                }
            }
            case InitialStep.Accepted accepted -> {
                if (!connection.decided()) {
                    done.accept(false);
                    return;
                }
                var again = new Reauthentications(
                        connection,
                        routing,
                        method,
                        accepted.reauthentication().orElse(null)
                );
                // The first of the checks on an acceptance: an authentication that is valid no
                // longer accepts no client.
                Instant validUntil = accepted.validUntil().orElse(null);
                if (validUntil != null && !again.validUntil(validUntil)) {
                    connection.refuse(
                            ReasonCode.NOT_AUTHORIZED,
                            "client '" + asked.clientId() + "' for an authentication with its"
                                    + " method '" + method + "' that had expired"
                    );
                    done.accept(false);
                    return;
                }
                client.accept(
                        accepted.scope(),
                        properties(method, accepted.data().orElse(null)),
                        again,
                        request,
                        asked.clientId(),
                        offered,
                        expiry,
                        done
                );
            }
            case InitialStep.Refused refused -> refuse(
                    switch (refused) {
                        case BAD_CREDENTIALS -> ReasonCode.BAD_USER_NAME_OR_PASSWORD;
                        case NOT_AUTHORIZED -> ReasonCode.NOT_AUTHORIZED;
                    },
                    "by the authenticator of its method '" + method + "'"
            );
            case null -> refuse(
                    ReasonCode.SERVER_UNAVAILABLE,
                    "for want of a step of its authentication with method '" + method + "'"
            );
        }
    }

    // Refuses the client with `reasonCode`, for `why`, unless the connection waits for the
    // authentication no more: it has ended, or its deadline has refused the client or does so
    // here.
    private void refuse(ReasonCode reasonCode, String why) {
        if (connection.decided()) {
            connection.refuse(reasonCode, "client '" + asked.clientId() + "' " + why);
        }
        done.accept(false);
    }

    // What an AUTH or a CONNACK of the broker's tells the client of an authentication with
    // `method`: the method, and `data` if the step has some.
    static List<Property> properties(String method, byte @Nullable [] data) {
        var entries = new ArrayList<Property>(2);
        entries.add(new Property.StringValue(PropertyId.AUTHENTICATION_METHOD, method));
        if (data != null) {
            entries.add(new Property.BinaryValue(PropertyId.AUTHENTICATION_DATA, data));
        }
        return entries;
    }

    // What the application learns of a packet of the client's with `properties`: a copy of its
    // authentication data each time, if it has some.
    static EnhancedAuthenticator.Input input(Properties properties) {
        return switch (properties.find(PropertyId.AUTHENTICATION_DATA).orElse(null)) {
            case Property.BinaryValue(var _, var data) -> () -> Optional.of(data.clone());
            case null, default -> Optional::empty;
        };
    }

    // One step, as it waits for a thread and runs on it: what the client sent for it.
    private final class Step extends AuthenticationSteps.Step {

        private final EnhancedAuthenticator.Input input;

        Step(boolean continues, EnhancedAuthenticator.Input input) {
            super(continues);
            this.input = input;
        }

        @Override
        public void run() {
            InitialAuthentication.this.run(this);
        }
    }
}
