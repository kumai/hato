package org.mqtt4j.hato.client.internal;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

import org.jspecify.annotations.Nullable;

import org.mqtt4j.hato.CapacityLimit;
import org.mqtt4j.hato.ClientStats.OverloadCause;
import org.mqtt4j.hato.ConnAck;
import org.mqtt4j.hato.Disconnection;
import org.mqtt4j.hato.MqttBrokerDisconnectException;
import org.mqtt4j.hato.MqttCapacityException;
import org.mqtt4j.hato.MqttConnectException;
import org.mqtt4j.hato.MqttConnectionLostException;
import org.mqtt4j.hato.MqttCredentials;
import org.mqtt4j.hato.MqttMessage;
import org.mqtt4j.hato.MqttNotConnectedException;
import org.mqtt4j.hato.MqttProtocolException;
import org.mqtt4j.hato.MqttSubscriptionRefusedException;
import org.mqtt4j.hato.MqttVersion;
import org.mqtt4j.hato.Qos;
import org.mqtt4j.hato.ReasonCode;
import org.mqtt4j.hato.Subscribe;
import org.mqtt4j.hato.Subscription;
import org.mqtt4j.hato.client.internal.ConnectionEstablishment.Outcome;
import org.mqtt4j.hato.client.internal.ConnectionEstablishment.Step;
import org.mqtt4j.hato.client.internal.DeliveryToken.Origin;
import org.mqtt4j.hato.internal.io.SendQueue;
import org.mqtt4j.hato.internal.log.Log;
import org.mqtt4j.hato.internal.protocol.Packet;
import org.mqtt4j.hato.internal.protocol.PacketCodec;
import org.mqtt4j.hato.internal.protocol.PacketDecodeException;
import org.mqtt4j.hato.internal.protocol.PacketIds;
import org.mqtt4j.hato.internal.protocol.Properties;
import org.mqtt4j.hato.internal.protocol.Property;
import org.mqtt4j.hato.internal.protocol.PropertyId;

import static java.util.Objects.requireNonNull;
import static org.mqtt4j.hato.internal.protocol.Properties.EMPTY;

/// A single-owner state machine. Time is input; outputs are nonblocking commands.
/// Operation tokens belong to the shell, which alone owns and completes futures.
///
/// The core keeps the connection's lifecycle and decides the order across three parts:
/// [Publications] for outgoing exchanges, [Subscriptions] for registrations, and [Receptions]
/// for incoming publications. The parts never call one another. They reach the core through
/// [Context], and each replaces its own state of a connection or session that the core ends.
/// A fourth part, [ConnectionEstablishment], keeps no state: it builds each connection's CONNECT
/// and tells the core what its CONNACK means for the attempt.
final class SessionCore {

    /// DISCONNECTING follows an accepted disconnect(), both while its attempt still waits for
    /// CONNACK or for the DISCONNECT of a connection that it abandoned, and while the
    /// established connection writes DISCONNECT.
    enum State {
        DISCONNECTED,
        CONNECTING,
        CONNECTED,
        DISCONNECTING,
        RECONNECT_WAIT,
        CLOSED
    }

    enum Timer {
        CONNECT,
        KEEP_ALIVE,
        PING,
        DISCONNECT,
        RECONNECT,
        STABLE,
        RESPONSE
    }

    private enum EndReason {
        CONNECTION_FAILURE,
        // Another client object took the stored session over, as only a writer that ignores the
        // store's hold can. The request stops, as when the broker hands the session to another
        // client.
        SESSION_CLAIMED,
        DISCONNECT_WRITTEN,
        HANDLER_FAILURE,
        SCHEDULER_FAILURE,
        CLIENT_CLOSE
    }

    /// Where a client with a store stands with the stored session.
    private enum Claim {
        /// The client must claim the session before it connects: it has not claimed it yet, it
        /// saved its state, which ends its ownership, or another client object holds the store or
        /// has taken the session over.
        UNCLAIMED,
        CLAIMING,
        /// The client holds the store, which marks the session as this client object's. Each
        /// connection checks that it still does before it sends CONNECT.
        OWNED,
        /// The client saves its state over the session, and disconnections wait for the save.
        SAVING
    }

    interface Port {

        void beginAttempt(long generation, ConnectionAttempt attempt, long attemptNumber);

        /// Moves the current attempt to its next connection, numbered `generation`, without
        /// announcing the end of the previous one. The previous connection's queued and late
        /// events no longer reach the core. It started no session and handed nothing to the
        /// application, so none of the cleanup that [#end] performs is due.
        void continueAttempt(long generation);

        /// Closes the current connection, which the attempt gave up and whose DISCONNECT is
        /// written, while its end still reaches the core through [SessionCore#failed] once its
        /// transport has closed. A transport that closes gracefully first leaves the broker
        /// some time to close the connection too.
        void finishConnection();

        void connectionRequested(boolean requested);

        void evaluateCredentials(ConnectionAttempt attempt);

        /// Has the application make `call` of the authentication of `requester`, with the
        /// authentication `data` of the broker's packet that the call answers, null for none.
        /// [SessionCore#authentication] then reports what the call gave for an attempt, and
        /// [SessionCore#reauthentication] for a re-authentication. Called only for a client with
        /// an Authentication Method.
        void authenticate(
                Requester requester,
                AuthenticationCall call,
                byte @Nullable [] data
        );

        /// Called when the attempt ends before its credentials arrive, and when the
        /// authentication of the attempt ends otherwise than with the application accepting the
        /// connection: a call of the application's that the attempt waits for is interrupted and
        /// its result dropped, and the application's exchange is let go. An attempt may call it
        /// more than once. A re-authentication calls it likewise when it goes on no more: the
        /// broker does not take its first data, or its connection writes DISCONNECT, or ends.
        void cancelCalls(Requester requester);

        void openTransport(long generation, Duration timeout);

        /// Stops reading from the connection, where its transport can stop, until [#admit] opens
        /// admission for it. What the transport had begun to hand over still arrives.
        void stopReading(long generation);

        /// Counts a QoS 0 publication that the core dropped for want of room, as the shell
        /// counts one that its mailbox has no room for.
        void droppedPublication();

        /// Opens admission for the connection a CONNACK established. Continued subscriptions are
        /// reconciled next, so observers completed there can already use the connection. A
        /// connection that [#stopReading] stopped reads on.
        void admit(long generation);

        /// Announces the admitted connection once continued subscriptions are reconciled.
        void connected(long generation, ConnAck ack);

        /// A requested disconnect is pending; established observations wait for a later
        /// connection.
        void disconnecting();

        /// Releases lanes paused by a stop that a withdrawn reconnect wait discarded.
        void stopDiscarded();

        void resubscribeFailed(Subscription handle, MqttSubscriptionRefusedException failure);

        /// Reports queue admission, not write completion. The core handles refusal per operation.
        SendQueue.OfferResult send(
                long generation,
                long ticket,
                Packet packet,
                @Nullable SendReceipt receipt
        );

        /// Reports admission at the exact wire size, not write completion. The payload is copied
        /// only after admission. `bodySize` is what [MessageProperties#bodySize] gives for
        /// `message`. DUP comes from `receipt` when the packet is encoded, and `alias` decides
        /// whether the packet sets or uses a Topic Alias.
        SendQueue.OfferResult publish(
                long generation,
                long ticket,
                MqttMessage message,
                int bodySize,
                int packetId,
                @Nullable SendReceipt receipt,
                TopicAlias alias
        );

        void schedule(long generation, Timer timer, Duration delay);

        void cancel(Timer timer);

        void ignoredPingResponse();

        void complete(long operation, @Nullable Object result, @Nullable Throwable failure);

        Optional<Subscription> registerSubscription(long id);

        void subscribed(Subscription handle, Qos granted);

        /// Delivers the application message that `publish` carries to the subscriptions `ids`.
        /// The actor builds the message, with the factories that the builder handed it.
        boolean deliver(
                DeliveryToken token,
                List<Long> ids,
                Packet.Publish publish,
                int bytes
        );

        void releaseDelivery(long token);

        void forgetDelivery(long token);

        /// Maps each reception handed to at least one recipient to whether every recipient has
        /// met its acknowledgement condition. Receptions handed to no recipient are omitted.
        Map<Long, Boolean> receiveState();

        boolean readyDelivery(long token);

        /// The receptions of the session with the number before `session` ended, and with them
        /// what the application still does with their deliveries: no acknowledgement of one
        /// counts any longer, and no failure of one stops the client.
        void sessionChanged(long session);

        void removeSubscription(long id, Subscription handle, @Nullable Throwable cause);

        /// Returns [#receiveState()] after discarding queued deliveries. Without
        /// `preserveSession` no reception remains; a stop also invalidates unmet conditions.
        /// `disconnection` describes the ended connection when `established`, and otherwise the
        /// failed attempt, or the attempt that a stop while waiting to reconnect cancelled.
        Map<Long, Boolean> end(
                long generation,
                boolean established,
                Disconnection disconnection,
                boolean preserveSession,
                boolean stopped
        );

        /// Claims the session that the store keeps, which [SessionCore#claimed] then reports.
        /// Called only for a client with a store.
        void claimSession();

        /// Checks that the store still marks the session as this client object's, for the
        /// connection numbered `connection`, which [SessionCore#checked] then reports. Called
        /// only for a client with a store.
        void checkSession(long connection);

        /// Saves `state` as the stored session, which [SessionCore#saved] then reports with
        /// `disconnections`. Called only for a client with a store.
        void saveSession(SessionState state, List<Completion> disconnections);
    }

    /// A disconnect() call for the core to complete, with the failure, if any, that it completes
    /// with.
    record Completion(long operation, @Nullable Throwable failure) {}

    /// The core's values in [ClientSnapshot], read at one point.
    ///
    /// @param state the connection's state
    /// @param attempt the number of the latest attempt, or 0 before the first
    /// @param establishedAttempt the number of the attempt that established the latest
    ///     connection, or 0 if none has
    /// @param receiving the receptions' values
    /// @param sending the publications' values
    /// @param quota the MQTT 5.0 send quota left on the established connection, or null without
    ///     one
    /// @param oldestResponseWait how long the oldest awaited response has been awaited, or null
    ///     if none is
    /// @param subscribing the registrations' values
    /// @param refusals the core's lifetime counts of operations refused for capacity
    /// @param overloads the lifetime counts of connections ended for overload
    record Values(
            State state,
            long attempt,
            long establishedAttempt,
            Receptions.Values receiving,
            Publications.Values sending,
            @Nullable Integer quota,
            @Nullable Duration oldestResponseWait,
            Subscriptions.Values subscribing,
            Map<CapacityLimit, Long> refusals,
            Map<OverloadCause, Long> overloads
    ) {}

    /// What the core lends its parts. The core owns every value behind it; a part keeps no value
    /// that a connection end or a new session replaces.
    interface Context {

        State state();

        long generation();

        /// What the receptions of the current connection share in their tokens: its
        /// session, its number, and the attempt that established it.
        Origin origin();

        /// Numbers a write; tickets identify write completions across the client.
        long nextTicket();

        /// Ends the current connection with `cause`.
        void fail(Throwable cause);

        /// Ends the current connection as overloaded by `cause`, with `failure`, and counts it.
        void overloaded(OverloadCause cause, MqttCapacityException failure);

        /// Counts an operation refused for capacity by `limit`.
        void refused(CapacityLimit limit);

        /// The time of the event that the core is processing, on the client's clock.
        long now();

        /// The response deadlines of the current connection.
        ResponseDeadlines responses();

        /// Takes a session packet identifier that no unknown PUBREC still holds.
        OptionalInt allocatePacketId();

        void releasePacketId(int packetId);

        /// Sends queued exchanges, PUBREC responses, and registrations, in that order.
        void drain();

        /// Lets acknowledgements, removals, and other queued work use returned send capacity.
        void sendCapacityAvailable();

        /// An acknowledgement took the reserved send quota, so PUBREL goes first next time.
        void acknowledgementAdmitted();

        /// A PUBREL took the reserved send quota, so acknowledgements go first next time.
        void releaseAdmitted();

        /// The registrations to which `publish` goes, except those being removed; see
        /// [Subscriptions#matching(Packet.Publish)].
        List<Long> matching(Packet.Publish publish);

        /// The limits that the broker announced for the established connection. Only valid
        /// while a connection is established.
        ConnAck limits();

        /// How many QoS 1 and QoS 2 publications the broker takes at once on the established
        /// connection: its Receive Maximum, which is 65,535 when it announced none. Only valid
        /// while a connection is established.
        int receiveMaximum();

        /// Whether the broker accepts Subscription Identifiers on the established connection:
        /// an MQTT 5.0 connection whose broker did not announce them unavailable. Only valid
        /// while a connection is established.
        boolean subscriptionIdentifiers();

        /// How many Topic Aliases the client may set on the established connection: the
        /// broker's Topic Alias Maximum, which is 0 when it announced none and on MQTT 3.1.1.
        /// Only valid while a connection is established.
        int topicAliasMaximum();
    }

    private static final Log log = Log.of(SessionCore.class);

    private static final Duration STABLE_CONNECTION = Duration.ofSeconds(30);

    // What the DISCONNECT of a connection that an attempt hands off says when the CONNECT
    // started a session of the broker's that would outlive the connection: the session ends
    // with the connection.
    private static final Properties SESSION_ENDS = new Properties(List.of(
            new Property.FourByteValue(PropertyId.SESSION_EXPIRY_INTERVAL, 0)
    ));

    // The bytes of the DISCONNECT that says so, and of the one that says nothing, which the
    // broker's Maximum Packet Size may not allow.
    private static final int SESSION_ENDS_BYTES = PacketCodec.of(MqttVersion.V5)
            .size(new Packet.Disconnect(ReasonCode.SUCCESS, SESSION_ENDS));

    private static final int DISCONNECT_BYTES = PacketCodec.of(MqttVersion.V5)
            .size(new Packet.Disconnect(ReasonCode.SUCCESS, EMPTY));

    private final Port port;

    private final String clientId;

    private final Duration timeout;

    private final Duration responseTimeout;

    // Only the API package creates the endings that the core reports; the builder passes their
    // package-private factory.
    private final ClientActor.DisconnectionOf disconnectionOf;

    // Zero session expiry starts a new session with every connection.
    private final boolean cleanStart;

    private final MqttVersion version;

    private final boolean credentialsRequired;

    // Whether the client authenticates with an Authentication Method (MQTT 5.0 section 4.12),
    // in calls of the application's that each attempt makes.
    private final boolean authenticates;

    // The most bytes of received packets that a connection keeps while the application accepts
    // its CONNACK, as the mailbox admits them; see Acceptance.
    private final long heldByteLimit;

    private final ConnectionRequest request;

    private final ConnectionEstablishment establishment;

    private final Receptions receptions;

    private final Subscriptions subscriptions;

    private final Publications publications;

    private State state = State.DISCONNECTED;

    private long generation;

    // The core's state of the current connection, including one that its attempt is still
    // opening. Ending the connection replaces it, so the next one starts from fresh values; the
    // parts replace their own. The attempt's credentials stay outside, because an attempt can
    // outlive a connection.
    private Connection current;

    // The attempt that has not established a connection yet, including while it closes a
    // connection that it abandoned, and null once a CONNACK establishes its connection or the
    // attempt ends.
    private @Nullable ConnectionAttempt connecting;

    // The connecting attempt's credentials. Every connection of the attempt sends the same
    // value, and the attempt's end drops it.
    private boolean credentialsReady;

    private @Nullable MqttCredentials attemptCredentials;

    // The call of the application's authentication that the connecting attempt waits for, or
    // null while it waits for none.
    private @Nullable AuthenticationCall calling;

    // The authentication data that the connecting attempt's CONNECT carries, which the call that
    // began the authentication returned; null for none.
    private byte @Nullable [] attemptAuthentication;

    private long nextTicket;

    // When the current connection of the attempt must have been established, on the client's
    // clock. Each connection of the attempt has the whole connection timeout.
    private long connectionDeadline;

    private Session session = new Session();

    // Identifies the session of the receptions to delivery and mailbox code, which run outside
    // the actor and must not reach its state. Whatever ends those receptions advances it: a
    // replacement of the session, and a CONNACK that starts a session of the broker's.
    private long sessionNumber = 1;

    // Incoming acknowledgements and outgoing PUBREL share the reserved send quota. Returned
    // room goes first to the side that did not take the last slot, so neither can starve.
    private boolean releasesFirst;

    // The time of the event that the core is processing, on the client's clock. An event that
    // brings no time, such as a delivery's readiness, keeps the latest one.
    private long eventTime;

    // The number of the attempt that established the latest connection, or 0 if none has.
    private long establishedAttempt;

    // Whether an MQTT 5.0 broker ended the latest established connection because another client
    // took the session over. The local state then no longer describes the broker's session, so
    // it is not handed to a later client object.
    private boolean takenOver;

    // Whether a store keeps the persistent session between client objects.
    private final boolean stored;

    // Where the client stands with the stored session. It claims the session before it sends
    // CONNECT, which marks the session as its own in the store and may hand it an earlier client
    // object's state; owning the session lets a disconnection save the client's state over it.
    private Claim claim = Claim.UNCLAIMED;

    // The disconnect() calls that completed while a claim or a save was in flight. A claim may
    // hand the client the stored session, which they then save; a save completes them.
    private final List<Completion> heldDisconnections = new ArrayList<>();

    // Lifetime counts of operations that the core refused for capacity, and of connections that
    // it ended for overload.
    private final long[] refusals = new long[CapacityLimit.values().length];

    private final long[] overloads = new long[OverloadCause.values().length];

    SessionCore(
            Port port,
            String clientId,
            Duration timeout,
            Duration keepAlive,
            MqttVersion version,
            Duration sessionExpiry,
            int maxPacketSize,
            Packet.@Nullable Will will,
            boolean credentialsRequired,
            ReconnectBackoff backoff,
            RetryRules rules,
            Duration responseTimeout,
            ClientActor.DisconnectionOf disconnectionOf,
            ClientLimits limits
    ) {
        this(
                port,
                clientId,
                timeout,
                keepAlive,
                version,
                sessionExpiry,
                maxPacketSize,
                will,
                credentialsRequired,
                backoff,
                rules,
                responseTimeout,
                disconnectionOf,
                limits,
                false
        );
    }

    /// A core whose persistent session a store keeps between client objects when
    /// `sessionStored`; a nonpersistent session is never stored.
    SessionCore(
            Port port,
            String clientId,
            Duration timeout,
            Duration keepAlive,
            MqttVersion version,
            Duration sessionExpiry,
            int maxPacketSize,
            Packet.@Nullable Will will,
            boolean credentialsRequired,
            ReconnectBackoff backoff,
            RetryRules rules,
            Duration responseTimeout,
            ClientActor.DisconnectionOf disconnectionOf,
            ClientLimits limits,
            boolean sessionStored
    ) {
        this(
                port,
                clientId,
                timeout,
                keepAlive,
                version,
                sessionExpiry,
                maxPacketSize,
                will,
                credentialsRequired,
                null,
                backoff,
                rules,
                responseTimeout,
                disconnectionOf,
                limits,
                sessionStored
        );
    }

    /// A core like that of the other constructors, which authenticates with
    /// `authenticationMethod` unless that is null. Only an MQTT 5.0 client has a method.
    SessionCore(
            Port port,
            String clientId,
            Duration timeout,
            Duration keepAlive,
            MqttVersion version,
            Duration sessionExpiry,
            int maxPacketSize,
            Packet.@Nullable Will will,
            boolean credentialsRequired,
            @Nullable String authenticationMethod,
            ReconnectBackoff backoff,
            RetryRules rules,
            Duration responseTimeout,
            ClientActor.DisconnectionOf disconnectionOf,
            ClientLimits limits,
            boolean sessionStored
    ) {
        this.port = port;
        this.clientId = clientId;
        this.timeout = timeout;
        this.responseTimeout = responseTimeout;
        this.disconnectionOf = disconnectionOf;
        cleanStart = sessionExpiry.isZero();
        stored = sessionStored && !cleanStart;
        this.version = version;
        this.credentialsRequired = credentialsRequired;
        authenticates = authenticationMethod != null;
        heldByteLimit = ClientActor.receiveByteLimit(maxPacketSize);
        request = new ConnectionRequest(backoff, rules);
        current = new Connection(responseTimeout, Step.FIRST);
        establishment = new ConnectionEstablishment(
                clientId,
                version,
                keepAlive,
                sessionExpiry,
                maxPacketSize,
                will,
                authenticationMethod
        );
        var context = new PartContext();
        PacketCodec codec = PacketCodec.of(version);
        receptions = new Receptions(port, context, clientId, version == MqttVersion.V5);
        subscriptions = new Subscriptions(
                port,
                context,
                clientId,
                cleanStart,
                codec,
                limits.subscriptions()
        );
        publications = new Publications(
                port,
                context,
                clientId,
                cleanStart,
                codec,
                limits.inflightPublishes()
        );
    }

    State state() {
        return state;
    }

    /// Whether an attempt has not established its connection yet, possibly with a requested
    /// disconnect pending.
    private boolean attempting() {
        return connecting != null;
    }

    /// Whether a successful CONNACK established the current connection, which may be
    /// disconnecting.
    private boolean established() {
        return current.ack != null;
    }

    /// Whether the current generation has an attempt or connection that input can still reach.
    private boolean connectionActive() {
        return state == State.CONNECTING
                || state == State.CONNECTED
                || state == State.DISCONNECTING;
    }

    long sessionNumber() {
        return sessionNumber;
    }

    /// The time of the latest event that brought one, on the client's clock.
    long eventTime() {
        return eventTime;
    }

    /// The local state of the persistent session, for a later client object to continue, or empty
    /// when there is none to hand over: without a persistent session, while a connection or an
    /// attempt is open, once the client is closed, after the broker ended the connection because
    /// another client took the session over, or while outgoing QoS 1 or QoS 2 exchanges remain,
    /// whose messages the state does not carry.
    Optional<SessionState> sessionState() {
        if (cleanStart || !session.established || connectionActive() || state == State.CLOSED
                || takenOver || !publications.idle()) {
            return Optional.empty();
        }
        return Optional.of(new SessionState(
                subscriptions.registrations(),
                subscriptions.nextIdentifier(),
                receptions.acknowledged()
        ));
    }

    /// Continues the persistent session that `saved` describes, which an earlier client object
    /// left: the next connection asks the broker to continue it, and a CONNACK without Session
    /// Present discards it as any lost session. `now` is the time on the client's clock; the
    /// restored receptions await PUBREL from then on. Only a disconnected client without a
    /// session of its own can take one over. A saved state that does not fit the client's limits
    /// is refused with [IllegalArgumentException], and the client stays as it was.
    void restore(SessionState saved, long now) {
        if (cleanStart || session.established || state != State.DISCONNECTED) {
            throw new IllegalStateException(
                    "Only a disconnected client without a session can continue a saved one"
            );
        }
        eventTime = now;
        takeOver(saved);
    }

    /// Takes `saved` over as the local session, which the client has none of yet. Every check
    /// precedes every change, so that a refusal with [IllegalArgumentException] leaves no part
    /// half restored.
    private void takeOver(SessionState saved) {
        subscriptions.checkRestore(saved.registrations());
        receptions.checkRestore(saved.receptions());
        session.established = true;
        subscriptions.restore(saved.registrations(), saved.nextIdentifier());
        receptions.restore(saved.receptions());
        log.info("Restored session for {}", clientId);
    }

    /// The claim of the stored session finished. `failure` left the session unclaimed; otherwise
    /// the client owns it, and `saved` is the state that an earlier client object saved, if the
    /// store held one for this client. `ownSave` tells that the store still held this client
    /// object's own latest save, which its local state matches.
    ///
    /// The claim applies even when the connection that requested it has ended, because the store
    /// already marks the session as this client object's. The connection that waits for it, if
    /// any, sends CONNECT, and disconnections that completed meanwhile save the session now.
    void claimed(
            @Nullable SessionState saved,
            boolean ownSave,
            @Nullable Throwable failure,
            long now
    ) {
        eventTime = now;
        if (state == State.CLOSED || claim != Claim.CLAIMING) {
            return;
        }
        if (failure != null) {
            unclaimed(new MqttConnectException("Cannot take over the session file", failure));
            return;
        }
        claim = Claim.OWNED;
        if (!ownSave) {
            takeOverStored(saved);
        }
        completeHeldDisconnections();
        if (awaitingClaim()) {
            confirmClaim(now);
        }
    }

    /// The store refused the claim, because another client object holds it. The connection that
    /// waits for the claim fails without CONNECT, and the reconnect policy decides when the client
    /// claims the session again.
    void claimRefused(long now) {
        eventTime = now;
        if (state == State.CLOSED || claim != Claim.CLAIMING) {
            return;
        }
        unclaimed(new MqttConnectException("Another client object holds the session file"));
    }

    /// The claim in flight took nothing. Disconnections that waited for it complete, and the
    /// connection that waits for it, if any, fails with `failure`.
    private void unclaimed(MqttConnectException failure) {
        claim = Claim.UNCLAIMED;
        completeHeldDisconnections();
        if (awaitingClaim()) {
            failed(generation, failure);
        }
    }

    private void completeHeldDisconnections() {
        List<Completion> held = List.copyOf(heldDisconnections);
        heldDisconnections.clear();
        completeDisconnections(held);
    }

    /// Sends CONNECT on the connection that waited for the store, unless the connection's
    /// deadline passed before the store answered: the timer that ends the attempt then may not
    /// have run yet.
    private void confirmClaim(long now) {
        if (connectionDeadline - now <= 0) {
            failed(generation, new TimeoutException("Session claim deadline expired"));
            return;
        }
        current.claimConfirmed = true;
        sendConnect();
    }

    /// The check of the claim for the connection numbered `connection` finished. `held` tells
    /// that the store still marks the session as this client object's, so the connection sends
    /// CONNECT. Otherwise a writer that ignores the store's hold, as a network file system may
    /// let one, has taken the session over and may already have changed the broker's session:
    /// the client lets the other one continue it, and stops without sending CONNECT, as when the
    /// broker hands the session to another client. A `failure` fails the attempt and keeps the
    /// claim, which the next connection checks again.
    void checked(long connection, boolean held, @Nullable Throwable failure, long now) {
        eventTime = now;
        if (connection != generation || claim != Claim.OWNED || !awaitingClaim()) {
            return;
        }
        if (failure != null) {
            failed(generation, new MqttConnectException("Cannot check the session file", failure));
            return;
        }
        if (!held) {
            claim = Claim.UNCLAIMED;
            end(
                    new MqttConnectException("Another client object took over the session file"),
                    EndReason.SESSION_CLAIMED
            );
            return;
        }
        confirmClaim(now);
    }

    /// Replaces the local session, if any, with `saved`, the stored session that another client
    /// object left, or with none when the store held none for this client.
    private void takeOverStored(@Nullable SessionState saved) {
        if (session.established) {
            // Another client object continued the session after this one saved it, so the local
            // state no longer describes the broker's session.
            discardSession();
        }
        if (saved != null) {
            try {
                takeOver(saved);
            } catch (IllegalArgumentException refused) {
                log.warn("Starting a new session for {}: {}", clientId, refused.getMessage());
            }
        }
    }

    /// A save of the session finished, whether or not it reached the store. `disconnections`
    /// waited for it, and so did those that completed while it ran, unless a connection has
    /// claimed the session again since: the claim, which follows the save, completes them.
    void saved(List<Completion> disconnections) {
        finish(disconnections);
        if (claim == Claim.SAVING) {
            claim = Claim.UNCLAIMED;
            List<Completion> held = List.copyOf(heldDisconnections);
            heldDisconnections.clear();
            finish(held);
        }
    }

    /// Completes `disconnections`. A client that owns the stored session first saves its state
    /// over it, and the next connection claims the session again. While a claim is in flight,
    /// they wait for it, because it may hand the client the stored session; while a save is,
    /// they wait for it, so that no disconnect() completes before the session is saved.
    private void completeDisconnections(List<Completion> disconnections) {
        if (disconnections.isEmpty()) {
            return;
        }
        if (claim == Claim.CLAIMING || claim == Claim.SAVING) {
            heldDisconnections.addAll(disconnections);
            return;
        }
        Optional<SessionState> local = claim == Claim.OWNED ? sessionState() : Optional.empty();
        if (local.isPresent()) {
            claim = Claim.SAVING;
            port.saveSession(local.orElseThrow(), disconnections);
        } else {
            finish(disconnections);
        }
    }

    private void finish(List<Completion> disconnections) {
        for (Completion disconnection : disconnections) {
            port.complete(disconnection.operation(), null, disconnection.failure());
        }
    }

    private static List<Completion> completions(
            List<Long> operations,
            @Nullable Throwable failure
    ) {
        return operations.stream()
                .map(operation -> new Completion(operation, failure))
                .toList();
    }

    void connect(ConnectionAttempt attempt, long now) {
        eventTime = now;
        // Reporting a failure is the client's own disconnect, not a pending disconnect().
        boolean reporting = current.reported != null;
        if (state == State.CLOSED || (state == State.DISCONNECTING && !reporting)) {
            if (attempt.operation != 0) {
                port.complete(
                        attempt.operation,
                        null,
                        new IllegalStateException(
                                state == State.CLOSED ? "Client is closed" : "Disconnect is pending"
                        )
                );
            }
            return;
        }
        if (state == State.CONNECTED) {
            if (attempt.operation != 0) {
                port.complete(attempt.operation, requireNonNull(current.ack), null);
            }
            return;
        }
        if (attempt.operation != 0) {
            request.awaitConnection(attempt.operation);
        }
        // The standing request decides what follows a connection that ends for what it reports.
        if (state == State.CONNECTING || reporting) {
            return;
        }
        if (state == State.RECONNECT_WAIT) {
            port.cancel(Timer.RECONNECT);
        }
        request.raise();
        port.connectionRequested(true);
        startAttempt(attempt, now);
    }

    private void startAttempt(ConnectionAttempt attempt, long now) {
        state = State.CONNECTING;
        generation++;
        long number = request.nextAttempt();
        connecting = attempt;
        credentialsReady = !credentialsRequired;
        attemptCredentials = null;
        current.lastSent = now;
        connectionDeadline = now + timeout.toNanos();
        port.beginAttempt(generation, attempt, number);
        port.schedule(generation, Timer.CONNECT, timeout);
        if (credentialsReady) {
            authenticateOrOpen(timeout);
        } else {
            port.evaluateCredentials(attempt);
        }
    }

    /// Goes on with the connecting attempt once it has its credentials, with `remaining` of its
    /// connection deadline. A client with an Authentication Method begins its authentication
    /// first, whose first data the CONNECT carries: like the credentials, the application gives
    /// it before the transport opens.
    private void authenticateOrOpen(Duration remaining) {
        if (authenticates) {
            calling = AuthenticationCall.FIRST;
            port.authenticate(requireNonNull(connecting), AuthenticationCall.FIRST, null);
        } else {
            port.openTransport(generation, remaining);
        }
    }

    /// Opens the attempt's next connection after the previous one wrote its DISCONNECT. The
    /// attempt keeps its number, credentials, and waiting calls, and neither the application nor
    /// the listener sees the replaced connection. The parts keep no state of a connection before
    /// a CONNACK establishes it, so the replaced connection leaves them nothing to settle.
    private void openNextConnection(long now) {
        Step next = current.step.next();
        port.cancel(Timer.DISCONNECT);
        current = new Connection(responseTimeout, next);
        current.lastSent = now;
        generation++;
        port.continueAttempt(generation);
        // Each connection of the attempt has the whole connection timeout.
        connectionDeadline = now + timeout.toNanos();
        port.schedule(generation, Timer.CONNECT, timeout);
        port.openTransport(generation, timeout);
    }

    void opened(long connection) {
        if (connection == generation && attempting()) {
            current.transportConnected = true;
            if (stored) {
                awaitClaim();
            }
            sendConnect();
        }
    }

    /// Asks the store, once the connection's transport is open, whether the client owns the
    /// stored session, and holds CONNECT until it answers. A client that does not own the session
    /// claims it, which holds the store until the client no longer owns the session and none of
    /// its transports is open, so that no other client object claims the session, or connects
    /// with it, however late this CONNECT goes out. One that owns the session checks that no
    /// writer that ignores the hold has taken it over since.
    private void awaitClaim() {
        switch (claim) {
            case UNCLAIMED, SAVING -> {
                // A claim during a save follows it in the store, so it finds the save.
                claim = Claim.CLAIMING;
                port.claimSession();
            }
            case CLAIMING -> {
                // The claim in flight, which may have outlived an earlier connection, answers
                // this one too.
            }
            case OWNED -> port.checkSession(generation);
        }
    }

    /// Whether the current connection has opened its transport and waits for the store before
    /// it sends CONNECT.
    private boolean awaitingClaim() {
        return stored && attempting() && current.transportConnected && !current.claimConfirmed;
    }

    void credentials(
            ConnectionAttempt attempt,
            @Nullable MqttCredentials value,
            @Nullable Throwable failure,
            long now
    ) {
        eventTime = now;
        if (connecting != attempt || credentialsReady) {
            return;
        }
        if (failure != null) {
            failed(generation, new MqttConnectException("Cannot obtain credentials", failure));
            return;
        }
        long remaining = connectionDeadline - now;
        if (remaining <= 0) {
            failed(generation, new TimeoutException("Credentials deadline expired"));
            return;
        }
        attemptCredentials = requireNonNull(value);
        credentialsReady = true;
        authenticateOrOpen(Duration.ofNanos(remaining));
    }

    /// Takes what the call of the application's authentication gave that `attempt` waits for:
    /// the authentication `data` that it returned, null for none, or its `failure`, which fails
    /// the attempt. The first call opens the transport, an answer goes to the broker in an AUTH,
    /// and the acceptance of the CONNACK establishes the connection.
    void authentication(
            ConnectionAttempt attempt,
            byte @Nullable [] data,
            @Nullable Throwable failure,
            long now
    ) {
        eventTime = now;
        AuthenticationCall returned = calling;
        if (connecting != attempt || returned == null) {
            return;
        }
        calling = null;
        if (failure != null) {
            failed(generation, new MqttConnectException("Enhanced authentication failed", failure));
            return;
        }
        // The timer that ends the attempt at its deadline may not have run yet.
        long remaining = connectionDeadline - now;
        if (remaining <= 0) {
            failed(generation, new TimeoutException("Authentication call deadline expired"));
            return;
        }
        switch (returned) {
            case FIRST -> {
                attemptAuthentication = data;
                port.openTransport(generation, Duration.ofNanos(remaining));
            }
            case ANSWER -> sendRequired(++nextTicket, establishment.answer(data));
            case ACCEPTED -> accepted(now);
        }
    }

    /// Begins a re-authentication of the established connection for the reauthenticate() call
    /// `operation` (MQTT 5.0 section 4.12.1), which completes once the application has accepted
    /// the AUTH with which the broker completes it. A connection has one re-authentication at a
    /// time, and one that writes DISCONNECT begins none. Publications, subscriptions and the
    /// keep-alive go on meanwhile. Only for a client with an Authentication Method.
    ///
    /// To the application a re-authentication lasts until the future of its call has completed,
    /// which `completed` tells for this call. The core ends it before that, so the one that the
    /// connection ended last counts as under way until then.
    void reauthenticate(long operation, BooleanSupplier completed) {
        Reauthentication ended = current.renewed;
        if (state != State.CONNECTED) {
            port.complete(operation, null, new MqttNotConnectedException());
        } else if (current.renewing != null
                || (ended != null && !ended.completed.getAsBoolean())) {
            port.complete(
                    operation,
                    null,
                    new IllegalStateException("A re-authentication is under way")
            );
        } else {
            current.renewing = new Reauthentication(operation, completed);
            call(AuthenticationCall.FIRST, null);
        }
    }

    private void call(AuthenticationCall call, byte @Nullable [] data) {
        current.renewalCall = call;
        port.authenticate(requireNonNull(current.renewing), call, data);
    }

    /// Takes what the call of the application's authentication gave that the re-authentication
    /// `renewing` waits for: the authentication `data` that it returned, null for none, or its
    /// `failure`. The first call sends the AUTH that begins the re-authentication, an answer goes
    /// to the broker in an AUTH, and the acceptance completes the reauthenticate() call.
    ///
    /// Until the client has sent its first AUTH, the broker knows nothing of the
    /// re-authentication: a first call that fails, or whose data no AUTH can carry to the
    /// broker, fails the reauthenticate() call with that failure and leaves the connection as
    /// it is. From then on a failure ends the connection, with a DISCONNECT that lets the broker
    /// publish the Will.
    void reauthentication(
            Reauthentication renewing,
            byte @Nullable [] data,
            @Nullable Throwable failure,
            long now
    ) {
        eventTime = now;
        AuthenticationCall returned = current.renewalCall;
        if (current.renewing != renewing || returned == null) {
            return;
        }
        current.renewalCall = null;
        switch (returned) {
            case FIRST -> {
                if (failure != null) {
                    endRenewal(failure);
                    return;
                }
                Packet.Auth auth = establishment.reauthenticate(data);
                IllegalArgumentException refusal = unsendable(auth);
                if (refusal != null) {
                    // The exchange that the call began ends with its re-authentication.
                    port.cancelCalls(renewing);
                    endRenewal(refusal);
                } else {
                    sendAuth(auth);
                }
            }
            case ANSWER -> {
                if (failure != null) {
                    report(failure, ReasonCode.UNSPECIFIED_ERROR);
                    return;
                }
                Packet.Auth auth = establishment.answer(data);
                IllegalArgumentException refusal = unsendable(auth);
                if (refusal != null) {
                    report(refusal, ReasonCode.UNSPECIFIED_ERROR);
                } else {
                    sendAuth(auth);
                }
            }
            case ACCEPTED -> {
                if (failure != null) {
                    report(failure, ReasonCode.UNSPECIFIED_ERROR);
                } else {
                    endRenewal(null);
                }
            }
        }
    }

    // Why the client cannot send `auth`, whose size the application decides, or null if it can:
    // the broker takes no packet of its size.
    private @Nullable IllegalArgumentException unsendable(Packet.Auth auth) {
        int limit = requireNonNull(current.ack).maximumPacketSize();
        return PacketCodec.of(version).size(auth) > limit
                ? new IllegalArgumentException(
                        "Authentication data exceeds the broker's Maximum Packet Size"
                )
                : null;
    }

    // Sends `auth` of the re-authentication, which then waits for the broker's next AUTH, from
    // the hand-over to the send on: the broker may answer before the write is reported. The
    // response deadline counts from the completed write. An AUTH takes reserved send room, and
    // one without room overloads the connection.
    private void sendAuth(Packet.Auth auth) {
        long ticket = ++nextTicket;
        if (sendRequired(ticket, auth)) {
            current.awaitingAuth = true;
            current.responses.add(ticket, ResponseDeadlines.Kind.AUTH, 0);
        }
    }

    /// Takes the AUTH that the re-authentication of the connection waits for. One that continues
    /// the authentication goes to the application, whose answer the client sends back in an
    /// AUTH; one that completes it goes to the application too, which accepts it.
    private void renewed(Packet.Auth auth) {
        current.awaitingAuth = false;
        current.responses.answered(ResponseDeadlines.Kind.AUTH, 0);
        PacketDecodeException violation = establishment.violationOfRenewal(auth);
        if (violation != null) {
            failed(generation, violation);
            return;
        }
        call(
                auth.reasonCode() == ReasonCode.SUCCESS
                        ? AuthenticationCall.ACCEPTED
                        : AuthenticationCall.ANSWER,
                ConnectionEstablishment.authenticationData(auth.properties())
        );
    }

    // Ends the re-authentication of the connection, which goes on, and completes its
    // reauthenticate() call, with `failure` unless that is null.
    private void endRenewal(@Nullable Throwable failure) {
        Reauthentication renewing = requireNonNull(current.renewing);
        current.renewing = null;
        current.renewed = renewing;
        port.complete(renewing.operation, null, failure);
    }

    private void sendConnect() {
        if (current.transportConnected
                && credentialsReady
                && (!stored || current.claimConfirmed)
                && !current.connectSent) {
            current.connectSent = true;
            sendRequired(++nextTicket, establishment.connect(
                    current.step,
                    attemptCredentials,
                    attemptAuthentication,
                    session.established,
                    receptions.announceReceiveMaximum()
            ));
        }
    }

    void received(long connection, Packet packet, long now, int bytes) {
        received(connection, packet, now, bytes, DeliveryToken.UNTIMED);
    }

    /// Like [#received(long, Packet, long, int)]; `receivedAt` is when the transport handed a
    /// PUBLISH to the client, for the timing of its deliveries, or [DeliveryToken#UNTIMED].
    void received(long connection, Packet packet, long now, int bytes, long receivedAt) {
        eventTime = now;
        if (connection != generation || !connectionActive()) {
            return;
        }
        if (current.abandoned) {
            // The attempt has given this connection up; only its DISCONNECT may progress, so
            // nothing it receives is delivered or acknowledged.
            return;
        }
        if (attempting()) {
            Acceptance accepting = current.accepting;
            if (!credentialsReady) {
                failed(connection, protocolError("Received packet before credentials were ready"));
            } else if (accepting != null) {
                hold(accepting, packet, bytes, receivedAt);
            } else if (authenticates && current.connectSent && packet instanceof Packet.Auth auth) {
                challenged(auth);
            } else if (!(packet instanceof Packet.ConnAck ack)) {
                failed(connection, protocolError("Expected CONNACK"));
            } else {
                acknowledged(ack, now);
            }
        } else if (packet instanceof Packet.PubAck ack) {
            // Publication responses neither send nor close while disconnecting, so they can
            // progress without disturbing a pending shutdown.
            publications.acknowledged(ack);
        } else if (packet instanceof Packet.PubRec ack) {
            publications.release(ack);
        } else if (packet instanceof Packet.PubComp ack) {
            publications.completed(ack.packetId());
        } else if (state == State.DISCONNECTING) {
            // Other input already in flight cannot change a local shutdown's write/close sequence.
            return;
        } else if (packet instanceof Packet.PingResp) {
            if (current.awaitingPing) {
                current.awaitingPing = false;
                port.cancel(Timer.PING);
            } else {
                port.ignoredPingResponse();
            }
        } else if (packet instanceof Packet.SubAck ack) {
            subscriptions.subscribed(ack);
        } else if (packet instanceof Packet.UnsubAck ack) {
            subscriptions.unsubscribed(ack);
        } else if (packet instanceof Packet.Publish publish) {
            // The connection has resolved any Topic Alias, and the other MQTT 5.0 properties do
            // not change how the message is delivered.
            receptions.deliver(publish, bytes, receivedAt);
        } else if (packet instanceof Packet.PubRel release) {
            receptions.released(release.packetId());
        } else if (packet instanceof Packet.Disconnect ending && version == MqttVersion.V5) {
            // An MQTT 5.0 broker ends the connection with a reason, which decides whether the
            // client reconnects. MQTT 3.1.1 brokers never send DISCONNECT.
            failed(connection, brokerDisconnect(ending));
        } else if (packet instanceof Packet.Auth auth && current.awaitingAuth) {
            // Any other AUTH breaks the protocol below: one without a re-authentication, one
            // that arrives before the answer to the one before, and one after the AUTH that
            // completed the re-authentication.
            renewed(auth);
        } else {
            failed(connection, protocolError("Unexpected " + packet.getClass().getSimpleName()));
        }
        // Acknowledgements can return packet identifiers or the close exchange window.
        subscriptions.drainClosures();
        drainDeferred();
    }

    /// Takes the CONNACK `ack` of the connecting attempt's connection. A CONNACK that accepts the
    /// connection of a client with an Authentication Method establishes it only once the
    /// application has accepted it too, and what breaks the protocol in such a CONNACK hands the
    /// connection off instead of closing it: the broker treats the connection as accepted from
    /// that CONNACK on, and would publish its Will.
    private void acknowledged(Packet.ConnAck ack, long now) {
        boolean accepts = ack.reasonCode() == ReasonCode.SUCCESS;
        if (accepts) {
            if (!ack.sessionPresent()) {
                // The CONNECT started a session of the broker's, which holds none of the
                // client's subscriptions and knows none of its receptions, and the broker may
                // keep it even if this connection never gets established: nothing confirms
                // that a DISCONNECT ended it. A later connection that continues a session may
                // so continue that one. A reception kept until then would take another
                // publication with its packet identifier for a repetition, or for a change of
                // QoS that breaks the protocol.
                //
                // Ceiling: the CONNACK may come from another broker than the one that holds
                // the session of those receptions, and nothing tells the client so. That
                // broker then resends a QoS 2 publication for which no PUBREC reached it, and
                // the application gets it again, as it may any QoS 1 publication. Receptions
                // kept as doubtful, which only a PUBLISH that could not continue them
                // replaces, would avoid that, and would lose a new publication that arrives
                // as a resend.
                subscriptions.sessionStarted();
                endReceptions();
            }
            current.leaving = leaving(ack);
        }
        if (accepts && calling != null) {
            // An exchange takes turns: the broker accepts only after the answer to its AUTH.
            handOff(protocolError("CONNACK before the answer to an AUTH"));
            return;
        }
        switch (establishment.accept(ack, current.step, session.established, request.attempt())) {
            case Outcome.Failed(var cause) -> {
                if (accepts && authenticates) {
                    handOff(cause);
                } else {
                    failed(generation, cause);
                }
            }
            case Outcome.Abandoned(var refusal) -> abandon(refusal, EMPTY);
            case Outcome.Established established -> {
                if (authenticates) {
                    awaitAcceptance(established, ack);
                } else {
                    establish(established, now);
                }
            }
        }
    }

    /// What the DISCONNECT carries with which a hand-off gives up the connection that `ack`
    /// accepted, or null if even the smallest DISCONNECT exceeds the broker's Maximum Packet
    /// Size. Where the CONNECT started a session of the broker's that would outlive the
    /// connection, the DISCONNECT has that session end with the connection, if the broker
    /// takes a packet of its size.
    private @Nullable Properties leaving(Packet.ConnAck ack) {
        long limit = ConnectionEstablishment
                .number(ack.properties(), PropertyId.MAXIMUM_PACKET_SIZE)
                .orElse(ConnectionEstablishment.LARGEST_PACKET_SIZE);
        if (!ack.sessionPresent() && !cleanStart && SESSION_ENDS_BYTES <= limit) {
            return SESSION_ENDS;
        }
        return DISCONNECT_BYTES <= limit ? EMPTY : null;
    }

    /// Takes an AUTH that the broker sent to a client with an Authentication Method before its
    /// CONNACK (MQTT 5.0 section 4.12). One that continues the authentication of the method goes
    /// to the application, whose answer the client sends back in an AUTH. An exchange takes
    /// turns, so an AUTH that arrives before the answer to the one before breaks the protocol.
    private void challenged(Packet.Auth auth) {
        PacketDecodeException violation = calling != null
                ? protocolError("AUTH before the answer to the one before")
                : establishment.violationOf(auth);
        if (violation != null) {
            failed(generation, violation);
            return;
        }
        calling = AuthenticationCall.ANSWER;
        port.authenticate(
                requireNonNull(connecting),
                AuthenticationCall.ANSWER,
                ConnectionEstablishment.authenticationData(auth.properties())
        );
    }

    /// Has the application accept the connection, whose CONNACK `ack` would establish it as
    /// `established` describes: a method may have the broker prove itself with the authentication
    /// data of that CONNACK. The connection is established once the call returns. Until then
    /// the client sends nothing, reads no more where its transport can stop, and keeps what
    /// still arrives; see [Acceptance].
    private void awaitAcceptance(Outcome.Established established, Packet.ConnAck ack) {
        current.accepting = new Acceptance(established);
        calling = AuthenticationCall.ACCEPTED;
        port.stopReading(generation);
        port.authenticate(
                requireNonNull(connecting),
                AuthenticationCall.ACCEPTED,
                ConnectionEstablishment.authenticationData(ack.properties())
        );
    }

    /// Keeps `packet`, which arrived while the application accepts the CONNACK of `accepting`,
    /// with the `bytes` and the time `receivedAt` that it arrived with. The connection has as
    /// much room for these packets as the mailbox has for received ones, and treats a packet
    /// without room as the mailbox does: a QoS 0 publication is dropped, and any other packet
    /// overloads the connection, which the attempt then hands off.
    private void hold(Acceptance accepting, Packet packet, int bytes, long receivedAt) {
        boolean atMostOnce = packet instanceof Packet.Publish publish
                && publish.qos() == Qos.AT_MOST_ONCE;
        if ((atMostOnce ? accepting.atMostOnce : accepting.others).take(bytes, heldByteLimit)) {
            accepting.held.addLast(new Held(packet, bytes, receivedAt));
        } else if (atMostOnce) {
            port.droppedPublication();
        } else {
            overloaded(
                    generation,
                    OverloadCause.EVENTS,
                    new MqttCapacityException("Incoming mailbox capacity")
            );
        }
    }

    /// Establishes the connection whose CONNACK the application has accepted, and then takes
    /// what the connection received meanwhile, in the order of its arrival and by the rules of
    /// an established connection: the packets, and last the end of its transport, if it has
    /// ended.
    private void accepted(long now) {
        Acceptance accepted = requireNonNull(current.accepting);
        current.accepting = null;
        establish(accepted.established, now);
        // What waited for the connection goes out, as after a CONNACK that establishes one.
        subscriptions.drainClosures();
        drainDeferred();
        for (Held held : accepted.held) {
            received(generation, held.packet(), now, held.bytes(), held.receivedAt());
        }
        Throwable closed = accepted.closed;
        if (closed != null) {
            failed(generation, closed);
        }
    }

    /// The transport of `connection` has closed for `cause`. A connection that waits for the
    /// application to accept its CONNACK keeps the end behind what it has received, and ends
    /// with it once it is established, as a connection does that the broker closes right after
    /// its CONNACK; any other connection ends now.
    void closed(long connection, Throwable cause) {
        Acceptance accepting = current.accepting;
        if (connection == generation && accepting != null) {
            accepting.closed = cause;
        } else {
            failed(connection, cause);
        }
    }

    /// Establishes the current connection as `established` describes: its CONNACK continues the
    /// session when it has Session Present and otherwise starts a new one.
    private void establish(Outcome.Established established, long now) {
        establishedAttempt = request.attempt();
        takenOver = false;
        ConnAck result = established.ack();
        boolean sessionPresent = result.sessionPresent();
        if (!sessionPresent) {
            // Ceiling: the CONNACK ended the receptions already, so this ends none, and takes
            // a pass over the delivery lanes to say so. Replacing only the rest of the session
            // here would save the pass, and would rest on the CONNACK having done its part.
            discardSession();
            session.established = true;
            if (!cleanStart) {
                log.info("Started session for {}", clientId);
            }
        } else {
            receptions.reconcile(port.receiveState(), false);
            publications.resume();
        }
        if (state == State.CONNECTING) {
            state = State.CONNECTED;
        }
        current.ack = result;
        current.keepAlive = established.keepAlive();
        current.receiveMaximum = established.receiveMaximum();
        current.subscriptionIdentifiers = established.subscriptionIdentifiers();
        current.topicAliasMaximum = established.topicAliasMaximum();
        current.origin = new Origin(sessionNumber, generation, establishedAttempt);
        request.establish();
        port.admit(generation);
        // Reconcile before announcing, so connect() and onConnected already find continued
        // subscriptions established on this connection.
        subscriptions.connectionEstablished(sessionPresent);
        port.connected(generation, result);
        port.cancel(Timer.CONNECT);
        connecting = null;
        attemptCredentials = null;
        attemptAuthentication = null;
        if (state == State.DISCONNECTING) {
            beginDisconnect(ReasonCode.SUCCESS);
        } else {
            completeConnections(result, null);
            if (!current.keepAlive.isZero()) {
                scheduleKeepAlive(now);
            }
            if (request.reconnects()) {
                current.stableDeadline = now + STABLE_CONNECTION.toNanos();
                port.schedule(generation, Timer.STABLE, STABLE_CONNECTION);
            }
        }
    }

    void sent(long connection, long ticket, long now) {
        sent(connection, ticket, now, now);
    }

    void sent(long connection, long ticket, long writtenAt, long now) {
        eventTime = now;
        if (connection != generation || !connectionActive()) {
            return;
        }
        current.lastSent = writtenAt;
        if (state == State.CONNECTED) {
            current.responses.written(ticket, writtenAt, now).ifPresent(delay -> {
                port.schedule(generation, Timer.RESPONSE, delay);
            });
        }
        if (publications.written(ticket)) {
            drainDeferred();
        }
        if (ticket == current.disconnectTicket) {
            Throwable reported = current.reported;
            if (reported != null) {
                // This DISCONNECT lets the broker publish the Will, so it cannot also satisfy a
                // disconnect() requested meanwhile; the end fails that call.
                end(reported, EndReason.CONNECTION_FAILURE);
                return;
            }
            // Only a connection that the attempt gave up has its DISCONNECT written with a
            // refusal, or while the client still connects. The attempt goes on, or fails with
            // that refusal, once the transport has closed the connection, which leaves the
            // broker the time that the transport allows it to close the connection first. A
            // broker that took the next connection's CONNECT before this DISCONNECT would end
            // this connection as taken over, publish its Will, and keep the session that the
            // DISCONNECT ends. The wait makes that less likely and cannot rule it out: the end
            // of the transport does not tell that the broker has handled the DISCONNECT. The
            // DISCONNECT deadline still bounds the wait. Without a refusal, a disconnect()
            // requested meanwhile ends the connection now, as it does any other.
            if (current.sessionRefusal != null || state == State.CONNECTING) {
                current.closing = true;
                port.finishConnection();
                return;
            }
            disconnectWritten(null);
        }
    }

    /// Ends the connection whose DISCONNECT is written: the refusal, if any, fails the attempt,
    /// and the written DISCONNECT satisfies a pending disconnect(), even with a refusal.
    private void disconnectWritten(@Nullable MqttConnectException refusal) {
        List<Long> operations = request.takeDisconnections();
        if (refusal != null) {
            // The refusal fails the attempt, which the policy may retry like other failures.
            end(refusal, EndReason.CONNECTION_FAILURE);
        } else {
            end(null, EndReason.DISCONNECT_WRITTEN);
        }
        completeDisconnections(completions(operations, null));
    }

    /// Write completion retires PUBACK/PUBCOMP, while PUBREC retains the id for PUBREL. `now`
    /// is when the actor processes the completion.
    void written(long connection, long ticket, long now) {
        eventTime = now;
        if (connection == generation && established()) {
            receptions.written(ticket);
            sendCapacityAvailable(connection);
        }
    }

    /// Publishes `message` for `operation` after measuring its payload and properties, for tests
    /// that drive the core without the shell.
    void publish(long operation, MqttMessage message) {
        publish(operation, message, MessageProperties.bodySize(message));
    }

    /// Publishes `message` for `operation`. `bodySize` is what [MessageProperties#bodySize] gives
    /// for `message`, which the shell measured when it admitted the publication; measuring the
    /// properties again would copy and encode them again.
    void publish(long operation, MqttMessage message, int bodySize) {
        publications.publish(operation, message, bodySize);
    }

    void subscribe(long operation, Subscribe request) {
        subscriptions.subscribe(operation, request);
    }

    void unsubscribe(long operation, long subscriptionId) {
        subscriptions.unsubscribe(operation, subscriptionId);
    }

    /// Sends queued work in order: the session's queued exchanges, then PUBREC responses, then
    /// registrations, which use no application operation slots and resume when capacity returns.
    private void drainDeferred() {
        if (state != State.CONNECTED) {
            return;
        }
        // An exchange waiting for capacity holds back everything after it, unlike publications
        // that wait only for the broker's Receive Maximum. PUBREC responses use the reserved
        // quota, so registrations in the regular quota proceed even when they wait.
        if (publications.sendQueued()) {
            publications.sendReleases();
            subscriptions.sendRegistrations();
        }
    }

    private OptionalInt allocatePacketId() {
        // Skip the ids that an unknown PUBREC holds until its PUBCOMP. The cursor advances on
        // every attempt, so the 65,535-id space bounds the scan; move exclusions into PacketIds
        // if that adversarial bound becomes a throughput concern.
        for (int remaining = 65_535; remaining > 0; remaining--) {
            OptionalInt allocated = session.packetIds.allocate();
            if (allocated.isEmpty() || !publications.holds(allocated.getAsInt())) {
                return allocated;
            }
            session.packetIds.release(allocated.getAsInt());
        }
        return OptionalInt.empty();
    }

    void deliveryReady(long token) {
        deliveriesReady(new long[] {token});
    }

    /// QoS 0 deliveries and receptions whose PUBACK or PUBCOMP was written have no table entry.
    void deliveryFailed(DeliveryToken token, Throwable cause) {
        // A stop also reaches a pending disconnect, whose request is already withdrawn.
        boolean admitted = request.requested() || state == State.DISCONNECTING;
        if (token.session() == sessionNumber && admitted) {
            end(cause, EndReason.HANDLER_FAILURE);
        }
    }

    /// Tokens belong to the client lifetime; only entries still in the receive table can advance.
    void deliveriesReady(long[] tokens) {
        if (state == State.CLOSED) {
            return;
        }
        receptions.ready(tokens);
        sendCapacityAvailable(generation);
    }

    void sendCapacityAvailable(long connection) {
        if (connection != generation || state != State.CONNECTED) {
            return;
        }
        // Incoming acknowledgements and PUBREL take turns at returned room in the reserved quota.
        // Removals and the rest of the queued work use the regular quota.
        if (releasesFirst) {
            drainDeferred();
        }
        receptions.sendAcknowledgements();
        subscriptions.drainClosures();
        drainDeferred();
    }

    void timer(long connection, Timer timer, long now) {
        eventTime = now;
        if (timer == Timer.RECONNECT) {
            if (connection == 0 && state == State.RECONNECT_WAIT && request.requested()) {
                startAttempt(new ConnectionAttempt(0), now);
            }
            return;
        }
        if (connection != generation) {
            return;
        }
        switch (timer) {
            case CONNECT -> {
                if (attempting()) {
                    failed(connection, new TimeoutException(awaited() + " deadline expired"));
                }
            }
            case KEEP_ALIVE -> {
                if (state == State.CONNECTED) {
                    long remaining = current.keepAlive.toNanos() - (now - current.lastSent);
                    if (current.awaitingPing) {
                        port.schedule(generation, Timer.KEEP_ALIVE, current.keepAlive);
                    } else if (remaining > 0) {
                        port.schedule(generation, Timer.KEEP_ALIVE, Duration.ofNanos(remaining));
                    } else {
                        current.awaitingPing = true;
                        current.pingTicket = ++nextTicket;
                        // Include a stalled write in the deadline; otherwise it can wait forever.
                        port.schedule(generation, Timer.PING, current.keepAlive);
                        if (sendRequired(current.pingTicket, new Packet.PingReq())) {
                            port.schedule(generation, Timer.KEEP_ALIVE, current.keepAlive);
                        }
                    }
                }
            }
            case PING -> {
                if (state == State.CONNECTED && current.awaitingPing) {
                    failed(connection, new TimeoutException("PINGRESP deadline expired"));
                }
            }
            case DISCONNECT -> {
                if (state == State.DISCONNECTING || current.abandoned) {
                    failed(connection, new TimeoutException("DISCONNECT write deadline expired"));
                }
            }
            case STABLE -> {
                if (state == State.CONNECTED) {
                    long remaining = current.stableDeadline - now;
                    if (remaining > 0) {
                        port.schedule(generation, Timer.STABLE, Duration.ofNanos(remaining));
                    } else {
                        request.stable();
                    }
                }
            }
            case RESPONSE -> {
                if (state == State.CONNECTED) {
                    current.responses.expired(now).ifPresent(delay -> {
                        if (delay.isZero()) {
                            failed(connection, new TimeoutException(
                                    current.responses.headKind() + " deadline expired"
                            ));
                        } else {
                            port.schedule(generation, Timer.RESPONSE, delay);
                        }
                    });
                }
            }
            case RECONNECT -> throw new AssertionError("Reconnect timer handled above");
        }
    }

    /// What the connecting attempt waits for, for the message of its expired deadline: a call of
    /// the application's, or a step of the connection, the last of which is a packet of the
    /// broker's.
    private String awaited() {
        if (!credentialsReady) {
            return "Credentials";
        }
        if (calling != null) {
            return "Authentication call";
        }
        if (!current.transportConnected) {
            return "Transport connection";
        }
        if (awaitingClaim()) {
            return "Session claim";
        }
        return authenticates ? "AUTH or CONNACK" : "CONNACK";
    }

    private void scheduleKeepAlive(long now) {
        long remaining = current.keepAlive.toNanos() - (now - current.lastSent);
        port.schedule(generation, Timer.KEEP_ALIVE, Duration.ofNanos(Math.max(0, remaining)));
    }

    void disconnect(long operation) {
        if (state == State.CLOSED) {
            port.complete(operation, null, new IllegalStateException("Client is closed"));
        } else {
            // Withdrawal prevents retry immediately; stop admission stays open until the
            // outstanding attempt or graceful disconnect has ended.
            request.withdraw();
            if (state == State.DISCONNECTED || state == State.RECONNECT_WAIT) {
                port.connectionRequested(false);
                if (state == State.RECONNECT_WAIT) {
                    // Closing admission discards a stop admitted while waiting, and no
                    // connection end follows to release the lanes its failure paused.
                    port.stopDiscarded();
                }
                port.cancel(Timer.RECONNECT);
                state = State.DISCONNECTED;
                completeConnections(null, new MqttConnectException("Connection request withdrawn"));
                // Publications held for the withdrawn reconnection keep an unknown outcome; a
                // persistent session retains their exchanges.
                publications.failPublications(new MqttConnectionLostException());
                completeDisconnections(List.of(new Completion(operation, null)));
                return;
            }
            request.awaitDisconnection(operation);
            if (state == State.DISCONNECTING) {
                return;
            }
            boolean connected = state == State.CONNECTED;
            state = State.DISCONNECTING;
            port.disconnecting();
            if (connected) {
                beginDisconnect(ReasonCode.SUCCESS);
            }
        }
    }

    /// Gives up the attempt's connection after its successful CONNACK, closing it with
    /// DISCONNECT so that the broker discards its Will. Once the transport has closed the
    /// connection after that DISCONNECT, the attempt continues on its next connection, or fails
    /// with `refusal` if there is one. The DISCONNECT carries `properties`.
    private void abandon(@Nullable MqttConnectException refusal, Properties properties) {
        current.abandoned = true;
        current.sessionRefusal = refusal;
        port.cancel(Timer.CONNECT);
        beginDisconnect(ReasonCode.SUCCESS, properties);
    }

    /// Hands off the connection of a client with an Authentication Method, which the broker's
    /// CONNACK accepted, because the attempt fails for `cause` before the application has
    /// accepted the connection too. The client gives the connection up with DISCONNECT, so that
    /// the broker discards its Will, and the attempt fails with `cause` once the transport has
    /// closed the connection after it.
    ///
    /// Where the CONNECT started a session of the broker's that would outlive the connection,
    /// the DISCONNECT has that session end with the connection, if the broker takes a packet
    /// of its size: a later attempt need not find a session that is not the client's own. One
    /// that still finds it subscribes again, and takes what it receives for new publications,
    /// since the client keeps no reception from that CONNACK on; see
    /// [#acknowledged(Packet.ConnAck, long)]. The client's own session stays as it is
    /// otherwise, since the application did not accept the CONNACK, and what the connection
    /// received since is dropped. A connection whose transport has closed meanwhile takes no
    /// DISCONNECT, and neither does one whose broker takes no packet of a DISCONNECT's size:
    /// the client closes it, and the attempt fails at once. The broker may then publish the
    /// Will.
    private void handOff(Throwable cause) {
        Acceptance accepting = current.accepting;
        current.accepting = null;
        calling = null;
        port.cancelCalls(requireNonNull(connecting));
        MqttConnectException refusal = attemptFailure(published(cause));
        Throwable closed = accepting == null ? null : accepting.closed;
        Properties properties = current.leaving;
        if (closed == null && properties != null) {
            abandon(refusal, properties);
        } else {
            current.abandoned = true;
            current.sessionRefusal = refusal;
            end(closed, EndReason.CONNECTION_FAILURE);
        }
    }

    /// Tells an MQTT 5.0 broker why the client ends the established connection: DISCONNECT with
    /// `reason`, for `cause`, which is a violation that the client found in what the broker sent
    /// (MQTT 5.0 section 4.13), or the failure of the application's re-authentication (section
    /// 4.12.1). Nothing else is sent after it, as during a requested disconnect, but the
    /// application's connection request stands. The completed write, its deadline, a full or
    /// closed send queue, or any other failure ends the connection with `cause`.
    private void report(Throwable cause, ReasonCode reason) {
        current.reported = cause;
        state = State.DISCONNECTING;
        beginDisconnect(reason);
    }

    private void beginDisconnect(ReasonCode reason) {
        beginDisconnect(reason, EMPTY);
    }

    private void beginDisconnect(ReasonCode reason, Properties properties) {
        port.cancel(Timer.KEEP_ALIVE);
        port.cancel(Timer.PING);
        port.cancel(Timer.STABLE);
        port.cancel(Timer.RESPONSE);
        Reauthentication renewing = current.renewing;
        if (renewing != null) {
            // A connection that writes DISCONNECT goes on with no re-authentication: what a
            // call returns from now on counts for nothing, and no further AUTH or DISCONNECT
            // follows. The end of the connection fails the reauthenticate() call.
            current.renewalCall = null;
            port.cancelCalls(renewing);
        }
        current.disconnectTicket = ++nextTicket;
        port.schedule(generation, Timer.DISCONNECT, timeout);
        sendRequired(current.disconnectTicket, new Packet.Disconnect(reason, properties));
    }

    private boolean sendRequired(long ticket, Packet packet) {
        return switch (port.send(generation, ticket, packet, null)) {
            case ACCEPTED -> true;
            case FULL -> {
                overloaded(
                        generation,
                        OverloadCause.RESERVED_SENDS,
                        new MqttCapacityException("Reserved send queue capacity")
                );
                yield false;
            }
            // Wait for the connection's terminal notification to preserve its original cause.
            case CLOSED -> false;
        };
    }

    void failed(long connection, Throwable cause) {
        if (connection != generation || !connectionActive()) {
            return;
        }
        Acceptance accepting = current.accepting;
        if (accepting != null) {
            // The broker has accepted the connection, so whatever fails the attempt before the
            // application has accepted it too hands the connection off.
            handOff(cause);
            return;
        }
        if (current.closing) {
            // The connection that the attempt gave up has ended after its DISCONNECT, or its
            // DISCONNECT deadline has expired first. The attempt fails with its refusal, or
            // goes on without one unless a disconnect() arrived meanwhile.
            MqttConnectException refusal = current.sessionRefusal;
            if (refusal == null && state == State.CONNECTING) {
                openNextConnection(eventTime);
            } else {
                disconnectWritten(refusal);
            }
            return;
        }
        Throwable reported = current.reported;
        if (reported != null) {
            // While the DISCONNECT that reports a failure is written, more input that breaks the
            // protocol changes nothing; any other failure closes the connection at once, as the
            // first.
            if (!(cause instanceof PacketDecodeException)) {
                end(reported, EndReason.CONNECTION_FAILURE);
            }
        } else if (cause instanceof PacketDecodeException violation
                && version == MqttVersion.V5
                && state == State.CONNECTED) {
            report(violation, violation.reasonCode());
        } else {
            end(cause, EndReason.CONNECTION_FAILURE);
        }
    }

    /// Ends the connection as overloaded by `cause`, with `failure`, and counts it if it is the
    /// current one.
    void overloaded(long connection, OverloadCause cause, MqttCapacityException failure) {
        if (connection != generation || !connectionActive()) {
            return;
        }
        // While the DISCONNECT that reports a failure is written, that failure stays the
        // connection's cause, so the overload does not end it.
        if (current.reported == null) {
            overloads[cause.ordinal()]++;
        }
        failed(connection, failure);
    }

    void schedulerFailed(long connection, Throwable cause) {
        if ((connection == generation || connection == 0) && state != State.CLOSED) {
            end(cause, EndReason.SCHEDULER_FAILURE);
        }
    }

    void close(@Nullable Throwable cause) {
        end(cause, EndReason.CLIENT_CLOSE);
    }

    private void end(@Nullable Throwable cause, EndReason reason) {
        if (state == State.CLOSED) {
            return;
        }
        // A failure during a pending disconnect still belongs to that shutdown request.
        // Decide before replacing the cause with a session refusal below.
        // Only a pending disconnect(), which withdraws the request, makes an ending requested. The
        // DISCONNECT with which an attempt abandons a connection, or with which the client
        // reports a violation, is the client's own.
        boolean disconnectRequested = state == State.DISCONNECTING && !request.requested();
        boolean shutdownRequested = switch (reason) {
            case CLIENT_CLOSE -> cause == null || disconnectRequested;
            case DISCONNECT_WRITTEN, CONNECTION_FAILURE, SESSION_CLAIMED, HANDLER_FAILURE,
                 SCHEDULER_FAILURE -> disconnectRequested;
        };
        boolean permanent = reason == EndReason.CLIENT_CLOSE;
        // The ended connection keeps only what this end still settles; the core sees fresh
        // connection state from here on, and the parts replace theirs as they settle it below.
        Connection ended = current;
        current = new Connection(responseTimeout, Step.FIRST);
        if (cause != null) {
            cause = published(cause);
        }
        // What the client reported is its own finding, whatever the application threw.
        if (ended.reported == null
                && cause instanceof MqttBrokerDisconnectException ending
                && ending.reasonCode() == ReasonCode.SESSION_TAKEN_OVER) {
            takenOver = true;
        }
        MqttConnectException refusal = ended.sessionRefusal;
        // A clock or handler failure stops the request with its own cause, while the policy
        // would retry the refusal; the refusal then only accompanies the attempt's failure.
        boolean stop = reason == EndReason.SCHEDULER_FAILURE || reason == EndReason.HANDLER_FAILURE;
        if (refusal != null && !stop) {
            // A failed DISCONNECT must not replace the reason this session was refused.
            if (cause != null && cause != refusal) {
                refusal.addSuppressed(cause);
            }
            cause = refusal;
        }
        // Pending connect() calls that this end gives up fail with this exception, and a failed
        // attempt reports the same instance to the listener.
        MqttConnectException attemptFailure = cause == null
                // Only a requested disconnect or close ends without a cause.
                ? new MqttConnectException("Connection request withdrawn")
                : attemptFailure(cause);
        if (refusal != null && stop) {
            attemptFailure.addSuppressed(refusal);
        }
        try {
            boolean retry = endConnection(ended, cause, attemptFailure, reason, shutdownRequested);
            finishOperations(ended, cause, attemptFailure, permanent, retry);
        } finally {
            // Shell teardown or a logging backend must not retain a closed client's payloads.
            if (permanent || cleanStart) {
                discardSession();
            }
        }
    }

    /// The cause of an ending as the application sees it: both listener notifications and
    /// pending operations expose a violation that the client found as the same public
    /// exception.
    private static Throwable published(Throwable cause) {
        return cause instanceof PacketDecodeException violation
                ? new MqttProtocolException(
                        requireNonNull(violation.getMessage()),
                        violation.reasonCode(),
                        violation
                )
                : cause;
    }

    /// The exception with which an attempt fails for `cause`.
    private static MqttConnectException attemptFailure(Throwable cause) {
        return cause instanceof MqttConnectException failure
                ? failure
                : new MqttConnectException("Connection failed", cause);
    }

    private boolean endConnection(
            Connection ended,
            @Nullable Throwable cause,
            MqttConnectException attemptFailure,
            EndReason reason,
            boolean shutdownRequested
    ) {
        boolean established = ended.ack != null;
        boolean waiting = state == State.RECONNECT_WAIT;
        // A wait ends silently only when the application withdraws the request. A stop, a clock
        // failure, or an internal failure that closes the client reports the cancelled attempt.
        boolean notifyEnd = switch (state) {
            case CONNECTING, CONNECTED, DISCONNECTING -> true;
            case RECONNECT_WAIT -> reason == EndReason.HANDLER_FAILURE
                    || reason == EndReason.SCHEDULER_FAILURE
                    || reason == EndReason.CLIENT_CLOSE && cause != null;
            case DISCONNECTED, CLOSED -> false;
        };
        for (var timer : Timer.values()) {
            port.cancel(timer);
        }
        boolean retry = reason == EndReason.CONNECTION_FAILURE
                && !shutdownRequested
                && request.retries(cause, ended.reported != null);
        boolean permanent = reason == EndReason.CLIENT_CLOSE;
        Duration delay = null;
        if (retry) {
            delay = request.nextDelay();
            try {
                // Reserve before announcing the end, so the reported delay is a scheduled attempt.
                port.schedule(0, Timer.RECONNECT, delay);
            } catch (SpiException failure) {
                // A TimerScheduler failure stops the request. Unwinding here would leave this end
                // half done, so stop now and keep the connection's own cause primary.
                requireNonNull(cause).addSuppressed(requireNonNull(failure.getCause()));
                retry = false;
                delay = null;
            }
        }
        if (retry) {
            state = State.RECONNECT_WAIT;
        } else {
            state = permanent ? State.CLOSED : State.DISCONNECTED;
            request.withdraw();
            port.connectionRequested(false);
        }
        if (notifyEnd) {
            if (waiting) {
                // The stopped wait reports and consumes the reserved next attempt number.
                request.nextAttempt();
            }
            // A connection reports its own cause, and so does a stop by a handler failure. Other
            // failed attempts report the exception that fails their connect() calls.
            boolean stopped = reason == EndReason.HANDLER_FAILURE;
            @Nullable Throwable reported = established || stopped ? cause : attemptFailure;
            Disconnection disconnection = disconnectionOf.of(
                    reported,
                    shutdownRequested,
                    request.attempt(),
                    delay
            );
            // Retire queued recipients before removing subscriptions, without acknowledging
            // work that never reached the application. Persistent handed work keeps its state.
            Map<Long, Boolean> handedReadiness = port.end(
                    generation,
                    established,
                    disconnection,
                    !permanent && !cleanStart,
                    stopped
            );
            receptions.reconcile(handedReadiness, true);
        }
        if (permanent || cleanStart) {
            receptions.clear();
        }
        return retry;
    }

    private void finishOperations(
            Connection ended,
            @Nullable Throwable cause,
            MqttConnectException attemptFailure,
            boolean permanent,
            boolean retry
    ) {
        var pendingFailure = (cause == null)
                ? new MqttConnectionLostException()
                : new MqttConnectionLostException(cause);
        // Each part settles its state of the ended connection: registrations first, then
        // publications, which a scheduled reconnection of a persistent session holds instead of
        // failing.
        subscriptions.connectionEnded(permanent, cause);
        publications.connectionEnded(retry && !cleanStart, pendingFailure);
        receptions.connectionEnded();
        Reauthentication renewing = ended.renewing;
        if (renewing != null) {
            // A re-authentication ends with its connection; no later connection takes it up.
            port.cancelCalls(renewing);
            port.complete(renewing.operation, null, pendingFailure);
        }
        if (connecting != null) {
            if (!credentialsReady || authenticates) {
                port.cancelCalls(connecting);
            }
            connecting = null;
            attemptCredentials = null;
            attemptAuthentication = null;
            calling = null;
        }
        if (!retry) {
            completeConnections(null, attemptFailure);
        }
        // A disconnect requested during an attempt that established no connection is satisfied,
        // unless the broker accepted the connection and its DISCONNECT was not written: the
        // broker may then publish the connection's Will. That holds too for a connection that
        // ends while the application has yet to accept it, which a stop closes at once.
        boolean accepted = ended.ack != null || ended.accepting != null || ended.abandoned;
        @Nullable Throwable disconnectFailure = accepted || permanent ? pendingFailure : null;
        completeDisconnections(completions(request.takeDisconnections(), disconnectFailure));
    }

    private void completeConnections(@Nullable ConnAck ack, @Nullable Throwable failure) {
        for (long operation : request.takeConnections()) {
            port.complete(operation, ack, failure);
        }
    }

    /// Ends the receptions of the session and, with a new session number, their deliveries:
    /// whatever the application does with one from now on counts for nothing, be it an
    /// acknowledgement or a failure that would stop the client, and even if it was on its way
    /// to the core before this.
    private void endReceptions() {
        receptions.sessionDiscarded();
        port.sessionChanged(++sessionNumber);
    }

    private void discardSession() {
        publications.sessionDiscarded();
        endReceptions();
        boolean established = session.established;
        session = new Session();
        // Every clean connection starts and discards a session; only persistent ones are news.
        if (established && !cleanStart) {
            log.info("Discarded session for {}", clientId);
        }
    }

    /// The core's part of a statistics snapshot at `now` on the client's clock.
    Values values(long now) {
        boolean established = established();
        return new Values(
                state,
                request.attempt(),
                establishedAttempt,
                receptions.values(now),
                publications.values(),
                established && version == MqttVersion.V5 ? publications.quota() : null,
                established ? current.responses.oldestWait(now).orElse(null) : null,
                subscriptions.values(),
                ClientSnapshot.counts(refusals, CapacityLimit.class),
                ClientSnapshot.counts(overloads, OverloadCause.class)
        );
    }

    static PacketDecodeException protocolError(String message) {
        return new PacketDecodeException(ReasonCode.PROTOCOL_ERROR, message);
    }

    /// The failure with which `ending`, an MQTT 5.0 broker's DISCONNECT, ends the connection.
    private static MqttBrokerDisconnectException brokerDisconnect(Packet.Disconnect ending) {
        return new MqttBrokerDisconnectException(
                ending.reasonCode(),
                ConnectionEstablishment.text(ending.properties(), PropertyId.REASON_STRING)
                        .orElse(null),
                ConnectionEstablishment.text(ending.properties(), PropertyId.SERVER_REFERENCE)
                        .orElse(null)
        );
    }

    /// Whether an acknowledgement's `code` reports a failure: MQTT 5.0 gives failures values of
    /// 0x80 or greater, and MQTT 3.1.1's only failure, a refused SUBACK, maps to 0x80.
    static boolean isFailure(ReasonCode code) {
        return code.value() >= 0x80;
    }

    private final class PartContext implements Context {

        @Override
        public State state() {
            return state;
        }

        @Override
        public long generation() {
            return generation;
        }

        @Override
        public Origin origin() {
            return requireNonNull(current.origin);
        }

        @Override
        public long nextTicket() {
            return ++nextTicket;
        }

        @Override
        public void fail(Throwable cause) {
            failed(generation, cause);
        }

        @Override
        public void overloaded(OverloadCause cause, MqttCapacityException failure) {
            SessionCore.this.overloaded(generation, cause, failure);
        }

        @Override
        public void refused(CapacityLimit limit) {
            refusals[limit.ordinal()]++;
        }

        @Override
        public long now() {
            return eventTime;
        }

        @Override
        public ResponseDeadlines responses() {
            return current.responses;
        }

        @Override
        public OptionalInt allocatePacketId() {
            return SessionCore.this.allocatePacketId();
        }

        @Override
        public void releasePacketId(int packetId) {
            session.packetIds.release(packetId);
        }

        @Override
        public void drain() {
            drainDeferred();
        }

        @Override
        public void sendCapacityAvailable() {
            SessionCore.this.sendCapacityAvailable(generation);
        }

        @Override
        public void acknowledgementAdmitted() {
            releasesFirst = true;
        }

        @Override
        public void releaseAdmitted() {
            releasesFirst = false;
        }

        @Override
        public List<Long> matching(Packet.Publish publish) {
            return subscriptions.matching(publish);
        }

        @Override
        public ConnAck limits() {
            return requireNonNull(current.ack);
        }

        @Override
        public int receiveMaximum() {
            return current.receiveMaximum;
        }

        @Override
        public boolean subscriptionIdentifiers() {
            return current.subscriptionIdentifiers;
        }

        @Override
        public int topicAliasMaximum() {
            return current.topicAliasMaximum;
        }
    }

    // State owned by one connection. Its attempt, the session, and the parts' own state can
    // outlive it.
    private static final class Connection {

        // Present once a successful CONNACK has established this connection.
        @Nullable ConnAck ack;
        // Set with the CONNACK: the configured interval, or the broker's Server Keep Alive,
        // which lasts for this connection only.
        Duration keepAlive = Duration.ZERO;
        // Set with the CONNACK: how many QoS 1 and QoS 2 publications the broker takes at once.
        int receiveMaximum;
        // Set with the CONNACK: whether the broker accepts Subscription Identifiers.
        boolean subscriptionIdentifiers;
        // Set with the CONNACK: how many Topic Aliases the broker takes from the client.
        int topicAliasMaximum;
        // Set with the CONNACK: what the tokens of this connection's receptions share.
        @Nullable Origin origin;
        // Set when the client writes a DISCONNECT that tells an MQTT 5.0 broker why it ends the
        // connection, before closing: the violation that it found in what the broker sent, or
        // the failure of the application's re-authentication. It decides how the connection
        // ends.
        @Nullable Throwable reported;
        // The re-authentication of this connection that the core goes on with: from the
        // reauthenticate() call that it takes up until it completes or fails that call, which
        // it does with the connection at the latest.
        @Nullable Reauthentication renewing;
        // The re-authentication that the core ended last while this connection went on. The
        // future of its call completes later, and it counts as under way until then.
        @Nullable Reauthentication renewed;
        // The call of the application's authentication that the re-authentication waits for.
        // Null while it waits for an AUTH of the broker's, and once the connection writes
        // DISCONNECT, from when the re-authentication goes on no more.
        @Nullable AuthenticationCall renewalCall;
        // Whether the re-authentication waits for an AUTH of the broker's: from when the client
        // hands its own AUTH to the send until the broker's next AUTH arrives. A connection that
        // writes DISCONNECT reads no more packets, so nothing clears it then.
        boolean awaitingAuth;
        long stableDeadline;
        long pingTicket;
        long disconnectTicket;
        long lastSent;
        boolean transportConnected;
        // For a client with a store: set once the store has answered that the client owns the
        // stored session, after which the connection may send CONNECT.
        boolean claimConfirmed;
        boolean connectSent;
        boolean awaitingPing;
        // Set when the attempt gives this connection up after its CONNACK. Once DISCONNECT is
        // written, the refusal, if any, fails the attempt; otherwise the attempt continues on
        // its next connection unless a disconnect() is pending. Only an abandoned connection
        // has a refusal.
        boolean abandoned;
        // Set once the DISCONNECT of an abandoned connection without a refusal is written, while
        // the attempt waits for the connection to end before it opens the next one.
        boolean closing;
        @Nullable MqttConnectException sessionRefusal;
        // Set with the CONNACK that accepts this connection: what the DISCONNECT carries with
        // which a hand-off gives the connection up, or null if the broker takes none.
        @Nullable Properties leaving;
        // For a client with an Authentication Method: set from the CONNACK that accepts the
        // connection until the application has accepted it too, or the attempt hands the
        // connection off.
        @Nullable Acceptance accepting;
        final ResponseDeadlines responses;
        // This connection's place in its attempt. Ending a connection replaces it with a first
        // connection, so every attempt starts with one.
        final Step step;

        Connection(Duration responseTimeout, Step step) {
            responses = new ResponseDeadlines(responseTimeout);
            this.step = step;
        }
    }

    // A CONNACK that accepted a connection, which the application's authentication has yet to
    // accept too, and what the connection receives meanwhile. Once the application has accepted
    // it, the connection is established as the CONNACK describes and takes what it received, in
    // order. The reader stops with the CONNACK where the transport can stop, so what arrives is
    // what the transport had begun to hand over; another transport hands over what the broker
    // sends, up to the room that the mailbox has for received packets, which the packets leave
    // as the actor takes them out.
    private static final class Acceptance {

        final Outcome.Established established;

        final ArrayDeque<Held> held = new ArrayDeque<>();

        // The room for QoS 0 publications, which are dropped without it, and for the other
        // packets: the mailbox counts the two apart, so that neither takes the other's.
        final Room atMostOnce = new Room();

        final Room others = new Room();

        // Why the transport closed, if it has. Nothing arrives after it.
        @Nullable Throwable closed;

        Acceptance(Outcome.Established established) {
            this.established = established;
        }
    }

    // A received packet that waits for its connection to be established, with what it arrived
    // with: the bytes that it counts as, and the time of a PUBLISH's arrival.
    private record Held(Packet packet, int bytes, long receivedAt) {}

    // The room that held packets of one kind take, in number and in bytes.
    private static final class Room {

        private int count;

        private long bytes;

        // Takes room for a packet of `size` bytes if `byteLimit` and the number of packets that
        // the mailbox admits leave some, and returns whether it did.
        boolean take(int size, long byteLimit) {
            if (count >= ClientActor.MAILBOX_INCOMING_LIMIT || size > byteLimit - bytes) {
                return false;
            }
            count++;
            bytes += size;
            return true;
        }
    }

    // State owned by one session. The establishment of a connection whose CONNACK had no
    // Session Present, permanent closure, or the end of a nonpersistent connection replaces it.
    // SUBSCRIBE and UNSUBSCRIBE borrow its identifiers only until their connection ends.
    private static final class Session {

        final PacketIds packetIds = new PacketIds();
        // A CONNACK without Session Present started this session, except the one that answers
        // the connection discarding a broker session; only then can a later Session Present
        // continue it.
        boolean established;
    }
}
