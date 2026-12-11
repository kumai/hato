package org.mqtt4j.hato.broker.internal;

import java.security.cert.X509Certificate;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

import org.mqtt4j.hato.MqttVersion;
import org.mqtt4j.hato.Qos;
import org.mqtt4j.hato.ReasonCode;
import org.mqtt4j.hato.TopicFilter;
import org.mqtt4j.hato.broker.Authenticator;
import org.mqtt4j.hato.broker.BrokerListener;
import org.mqtt4j.hato.broker.BrokerListener.DisconnectReason;
import org.mqtt4j.hato.broker.EnhancedAuthenticator;
import org.mqtt4j.hato.internal.log.Log;
import org.mqtt4j.hato.internal.protocol.IncomingAliases;
import org.mqtt4j.hato.internal.protocol.Packet;
import org.mqtt4j.hato.internal.protocol.PacketCodec;
import org.mqtt4j.hato.internal.protocol.PacketDecodeException;
import org.mqtt4j.hato.internal.protocol.Properties;
import org.mqtt4j.hato.internal.protocol.Property;
import org.mqtt4j.hato.internal.protocol.PropertyId;
import org.mqtt4j.hato.internal.protocol.SharedTopicFilter;

import static java.util.Objects.requireNonNull;

// The client on one connection, as the broker sees it: it accepts the CONNECT that opens the
// connection, then handles each packet that the client sends. Once the CONNECT is accepted, its
// state belongs to the actor of the session that the CONNECT attached: what CONNACK announced,
// the Will, and the Topic Aliases. The responses that a test holds back are guarded by the
// connection's monitor, under which the test controls read and release them.
final class Client {

    private static final Log log = Log.of(Client.class);

    // The refusal of a publication outside the client's scope.
    private static final Reason OUTSIDE_SCOPE = new Reason(ReasonCode.NOT_AUTHORIZED, null, null);

    private final Connection connection;

    private final Routing routing;

    private final BrokerSettings settings;

    // What the client may publish and subscribe to: what the authenticator's decision allowed,
    // or everything without an authenticator. Set before the client is accepted, and read only
    // by the actor of its session, which learns of the client after that.
    private Authenticator.Scope scope = Authenticator.Scope.all();

    // The certificates that the client presented in its TLS handshake, its own first, or none.
    // Taken on the selector when the CONNECT comes, since the selector alone works the TLS engine.
    // The authenticator's request gets them there, and the actor of the session reads them for
    // the report of the connection after the acceptance has handed the client over, which
    // publishes them. The certificates are those of the connection's TLS session, which holds
    // them anyway.
    private List<X509Certificate> clientCertificates = List.of();

    // The session that the CONNECT attached, written under the connection's monitor, under which
    // the end of the connection reads it.
    @Nullable Session session;

    // The Will of the accepted connection, until the connection's end publishes it or a
    // normal DISCONNECT discards it.
    private Packet.@Nullable Will will;

    // What CONNACK announced to the client, which the broker holds it to for the connection's
    // life; nothing for MQTT 3.1.1 or before acceptance.
    private Capabilities limits = Capabilities.UNANNOUNCED;

    // The Topic Aliases that the client has set on this connection, from its acceptance; none
    // without an announced Topic Alias Maximum, as in MQTT 3.1.1.
    private @Nullable IncomingAliases aliases;

    // The responses that a test holds back from this connection, in the order held. They end
    // with the connection. Guarded by the connection's monitor.
    private final ArrayDeque<Packet> held = new ArrayDeque<>();

    // The publications that the client sent on this connection and that have no response yet,
    // for an announced Receive Maximum: QoS 2 publications until PUBREL, and the PUBACKs,
    // PUBCOMPs, and failing PUBRECs that a test holds back. A response in the send queue counts
    // as sent, so the count never exceeds the client's own, and a client that keeps to the
    // maximum is never closed.
    private final BitSet unreleased = new BitSet();

    // The held responses that answer publications, guarded by the connection's monitor.
    private int heldAcknowledgements;

    // Whether the client takes a Reason String on acknowledgements: an MQTT 5.0 client can ask
    // for none with Request Problem Information 0 [MQTT-3.1.2-29].
    private boolean problemInformation = true;

    // What the client announced in its CONNECT, which the session keeps to on this connection.
    // The send quota is its Receive Maximum: how many QoS 1 and QoS 2 publications the broker
    // may send it unanswered at once (MQTT 5.0 section 4.9). The send limit is its Maximum
    // Packet Size, which no packet of the broker's exceeds [MQTT-3.1.2-24]; it holds from the
    // CONNECT on, for the packets that refuse the client too, so the selector sets it as the
    // connection takes the CONNECT as received, under the connection's monitor, and any thread
    // that ends the connection reads it. MQTT 3.1.1 announces neither, which leaves the broker's
    // own window and limits.
    int sendQuota = 65_535;

    volatile int sendLimit = Connection.MAX_PACKET_SIZE;

    // Whether the connection has a place among the broker's clients: from its acceptance until
    // its end comes to the session, or until another connection takes the session over and the
    // place with it. Only the session's actor uses it.
    private boolean holdsPlace;

    // The connection as the broker reports it, to the application's listener and in the list of
    // clients: made as the broker accepts the connection, and null before that. Only the
    // session's actor writes it. The application's threads read it to list the clients and to
    // find the connection that they ask to close by the object that the broker reported.
    private volatile @Nullable ClientConnection reported;

    // When the broker accepted the connection, by its clock: written before `reported`, which
    // publishes it to the threads that read the list of clients.
    private long acceptedAt;

    // Whether the listener has heard that this connection connected and has yet to hear that it
    // ended. Only the session's actor uses it, which tells the listener of all the connections
    // of the client in their order.
    private boolean told;

    // What the client sends on this connection, for the list of clients, on a broker that records
    // the activity of its clients; null on one that does not, so that such a broker does no work
    // for it as it handles a publication. The session's actor writes it.
    private final @Nullable ClientActivity activity;

    // The task in the queue of the authentication pool that is to decide on the client's
    // CONNECT, or null. The connection takes it out of the queue as soon as it stops waiting for
    // the decision, at its deadline or its end, so that the queue holds the CONNECTs that still
    // wait and no others: a peer that the broker knows nothing of can make a CONNECT much larger
    // in memory than on the wire, and the queue has room for as many as may wait.
    private final AtomicReference<@Nullable Waiting> waiting = new AtomicReference<>();

    // The first authentication of the client, whose CONNECT names an Authentication Method, from
    // the CONNECT until a step accepts the client; null otherwise. A connection that ends before
    // that goes with it. The selector sets it, and the thread that has the accepting step lets
    // go of it, and so of the application's exchange.
    private volatile @Nullable InitialAuthentication authenticating;

    // The re-authentications of the client, from the step of its first authentication that
    // accepted it; null for a client whose CONNECT named no Authentication Method, which cannot
    // authenticate again. The thread that has the accepting step sets it before the acceptance
    // goes to the actor of the session. That actor hands the client's AUTHs to it, the selector
    // tells it when one arrives, and any thread that ends the connection has it let go.
    private volatile @Nullable Reauthentications reauthentications;

    Client(Connection connection, Routing routing) {
        this.connection = connection;
        this.routing = routing;
        settings = routing.settings;
        activity = settings.recordsActivity() ? new ClientActivity() : null;
    }

    // Checks CONNECT on the selector and reports through `done` whether the session attached.
    // The connection pauses reads while the application's authenticator decides, if there is
    // one, and while its session actor takes the connection over. No selector thread waits for
    // the decision or the acceptance to finish.
    void connect(Packet.Connect request, Consumer<Boolean> done) {
        // MQTT 3.1.1 refuses an empty identifier for a persistent session [MQTT-3.1.3-8];
        // MQTT 5.0 assigns one below whatever the session.
        if (request.version() == MqttVersion.V3_1_1
                && !request.cleanStart()
                && request.clientId().isEmpty()) {
            connection.refuse(
                    ReasonCode.CLIENT_IDENTIFIER_NOT_VALID,
                    "an empty persistent identifier"
            );
            done.accept(false);
            return;
        }
        // A CONNECT that names an Authentication Method goes to the enhanced authenticator of
        // that method, below, once it has passed the checks of every CONNECT. The broker has
        // nothing to say to a method that the application registered no authenticator for.
        String method = InitialAuthentication.methodOf(request.properties());
        EnhancedAuthenticator enhanced = (method == null)
                ? null
                : settings.enhancedAuthenticators().get(method);
        if (method != null && enhanced == null) {
            connection.refuse(
                    ReasonCode.BAD_AUTHENTICATION_METHOD,
                    "authentication for client '" + request.clientId() + "'"
            );
            done.accept(false);
            return;
        }
        if (connection.isEnded()) {
            done.accept(false);
            return;
        }
        // A broker that shuts down accepts no further client; see also takeOver.
        if (routing.stopping) {
            refuseWhileStopping(request.clientId());
            done.accept(false);
            return;
        }
        Packet.Will requestedWill = request.will();
        long expiry = Math.min(requestedExpiry(request), settings.maxSessionExpiry());
        // A test rule can refuse the client before anything else, which leaves the session and
        // the Will of its identifier as they were.
        Reason refusal = routing.connectionRefusal(request.clientId());
        if (refusal != null) {
            Packet.ConnAck answer = switch (request.version()) {
                case V3_1_1 -> new Packet.ConnAck(false, refusal.code(), Properties.EMPTY);
                case V5 -> refusal.fitted(
                        properties -> new Packet.ConnAck(false, refusal.code(), properties),
                        sendLimitOf(request)
                );
            };
            connection.refuse(answer, "client '" + request.clientId() + "' by a test rule");
            done.accept(false);
            return;
        }
        // The connection keeps what its CONNACK announces. MQTT 3.1.1 announces nothing.
        Capabilities offered = switch (request.version()) {
            case V3_1_1 -> Capabilities.UNANNOUNCED;
            case V5 -> connection.inProcess()
                    ? routing.capabilities.withoutTopicAliases()
                    : routing.capabilities;
        };
        // A Will that the announced capabilities cannot carry is refused [MQTT-3.2.2-12]
        // [MQTT-3.2.2-13].
        if (requestedWill != null
                && requestedWill.qos().level() > offered.maximumQos().level()) {
            connection.refuse(
                    ReasonCode.QOS_NOT_SUPPORTED,
                    "a Will above the maximum QoS for client '" + request.clientId() + "'"
            );
            done.accept(false);
            return;
        }
        if (requestedWill != null && requestedWill.retain() && !offered.retainAvailable()) {
            connection.refuse(
                    ReasonCode.RETAIN_NOT_SUPPORTED,
                    "a retained Will for client '" + request.clientId() + "'"
            );
            done.accept(false);
            return;
        }
        // The identifier is settled before the application decides, which then learns the one
        // that the client will have.
        String id = request.clientId();
        if (id.isEmpty()) {
            do {
                id = "hato" + UUID.randomUUID().toString().replace("-", "");
            } while (routing.sessions.containsKey(id));
        }
        // A client whose Maximum Packet Size cannot take the CONNACK that would accept it is
        // refused here, before anything touches its session.
        if (!takesConnAck(request, id, offered, expiry, List.of())) {
            done.accept(false);
            return;
        }
        clientCertificates = connection.clientCertificates();
        if (enhanced != null) {
            var first = new InitialAuthentication(
                    this,
                    connection,
                    routing,
                    enhanced,
                    requireNonNull(method),
                    request,
                    new ConnectRequest(
                            request,
                            id,
                            connection.remoteAddress(),
                            connection.overTls(),
                            clientCertificates
                    ),
                    offered,
                    expiry,
                    done
            );
            authenticating = first;
            first.begin();
            return;
        }
        // The CONNECT names no Authentication Method here. The authenticator decides on it if
        // there is one. Without one, a broker accepts it, unless the application registered
        // enhanced authenticators: such a broker checks its clients, and accepts one that offers
        // nothing to check only where the application allowed anonymous clients.
        Authenticator authenticator = settings.authenticator();
        if (authenticator != null) {
            authenticate(authenticator, request, id, offered, expiry, done);
        } else if (settings.enhancedAuthenticators().isEmpty() || settings.anonymousAllowed()) {
            admit(request, id, offered, expiry, List.of(), done);
        } else {
            connection.refuse(
                    ReasonCode.NOT_AUTHORIZED,
                    "client '" + id + "', which names no authentication method"
            );
            done.accept(false);
        }
    }

    // Asks the application's authenticator about the client `id` on the broker's authentication
    // pool, and admits the client if the decision accepts it in time. The connection's deadline
    // meanwhile is the decision's. A CONNECT that finds as many decisions running as the pool
    // allows waits in the pool's queue, which has room for every connection that may wait for
    // its CONNECT, and leaves it as the connection stops waiting (see waiting). One that finds no
    // thread for another decision is refused at once.
    private void authenticate(
            Authenticator authenticator,
            Packet.Connect request,
            String id,
            Capabilities offered,
            long expiry,
            Consumer<Boolean> done
    ) {
        var task = new Waiting(
                authenticator,
                request,
                new ConnectRequest(
                        request,
                        id,
                        connection.remoteAddress(),
                        connection.overTls(),
                        clientCertificates
                ),
                offered,
                expiry,
                done
        );
        waiting.set(task);
        if (!connection.awaitDecision(id, settings.authenticationTimeout())) {
            waiting.set(null);
            done.accept(false);
            return;
        }
        ThreadPoolExecutor pool = requireNonNull(routing.authentications, "an authentication pool");
        try {
            pool.execute(task);
        } catch (RejectedExecutionException | OutOfMemoryError _) {
            waiting.set(null);
            if (connection.decided()) {
                // MQTT 3.1.1 has no return code for a busy server.
                connection.refuse(
                        (request.version() == MqttVersion.V5)
                                ? ReasonCode.SERVER_BUSY
                                : ReasonCode.SERVER_UNAVAILABLE,
                        "client '" + id + "' while as many others waited for their decisions"
                );
            }
            done.accept(false);
            return;
        }
        // The connection may have stopped waiting before the queue had the task, as when its
        // deadline has passed by the time the wait begins, and found nothing to take out then.
        if (waiting.get() != task) {
            pool.remove(task);
        }
    }

    // Takes the task that is to decide on the client's CONNECT out of the queue of the
    // authentication pool, if it waits there, as the connection stops waiting for the decision.
    // A task that a thread has taken up already finds the decision too late. The same goes for
    // the step of the client's first authentication that waits for a thread, and, as an accepted
    // connection begins to end, for the step of its re-authentication. Any thread, under the
    // connection's monitor.
    void letGoOfWaiting() {
        Waiting task = waiting.getAndSet(null);
        ThreadPoolExecutor pool = routing.authentications;
        if (task != null && pool != null) {
            pool.remove(task);
        }
        InitialAuthentication first = authenticating;
        if (first != null) {
            first.letGo();
        }
        Reauthentications again = reauthentications;
        if (again != null) {
            again.letGo();
        }
    }

    // Takes `packet`, which the client sent in answer to an AUTH of its first authentication.
    // Runs on the selector, which reads no more from the connection until the authentication
    // has gone on.
    void answered(Packet packet) {
        requireNonNull(authenticating, "a first authentication").answered(packet);
    }

    // Notes that `packet` has arrived on the accepted connection at `at` by the broker's clock,
    // on the selector and under the connection's monitor: what a packet is to the client's
    // re-authentication is decided as it arrives (see Reauthentications.arrived).
    void arrived(Packet packet, long at) {
        Reauthentications again = reauthentications;
        if (again != null) {
            again.arrived(packet, at);
        }
    }

    // Runs the authenticator on a thread of the authentication pool and acts on its decision.
    // A CONNECT that waited in the pool's queue until its deadline passed, or whose connection
    // ended meanwhile, is not put to the authenticator: acting on no decision then finds it late,
    // and refuses the client unless its deadline has already. A failure in acting on a decision
    // ends the connection, as a failure in handling a CONNECT on the selector does, which frees
    // its place among the connections that wait for their CONNECT.
    private void decide(Waiting task) {
        Authenticator.Decision decision = null;
        if (waiting.compareAndSet(task, null) && connection.awaitsDecision()) {
            try {
                decision = task.authenticator.authenticate(task.asked);
            } catch (Throwable failure) {
                // The failure is the application's. The request leaves the credentials out of
                // the log, though what the application put into its exception is beyond the
                // broker. A failure while the broker closes, as when closing interrupts the
                // decision, is no cause for a warning: the client goes unanswered along with
                // every other.
                if (routing.closed) {
                    log.debug("Broker on port {} closed while it decided on client {}",
                            routing.port, task.asked.clientId(), failure);
                } else {
                    log.warn("Broker on port {} could not decide on client {} from {}",
                            routing.port, task.asked.clientId(), connection.peer(),
                            failure);
                }
            } finally {
                // Interrupt status that the decision leaves must not reach the next one.
                boolean _ = Thread.interrupted();
            }
        }
        try {
            act(
                    decision,
                    task.asked.clientId(),
                    task.request,
                    task.offered,
                    task.expiry,
                    task.done
            );
        } catch (Throwable failure) {
            connection.failed("acceptance", failure);
        }
    }

    // Acts on the authenticator's decision on the client `id`, null for none, unless the
    // connection has ended or its deadline has passed meanwhile.
    private void act(
            Authenticator.@Nullable Decision decision,
            String id,
            Packet.Connect request,
            Capabilities offered,
            long expiry,
            Consumer<Boolean> done
    ) {
        if (!connection.decided()) {
            done.accept(false);
            return;
        }
        switch (decision) {
            case Authenticator.Decision.Accepted accepted ->
                    accept(accepted.scope(), List.of(), null, request, id, offered, expiry, done);
            case Authenticator.Decision.Refused refused -> {
                connection.refuse(
                        switch (refused) {
                            case BAD_CREDENTIALS -> ReasonCode.BAD_USER_NAME_OR_PASSWORD;
                            case NOT_AUTHORIZED -> ReasonCode.NOT_AUTHORIZED;
                        },
                        "client '" + id + "' by its authenticator"
                );
                done.accept(false);
            }
            case null -> {
                // An exception, or a decision that broke the authenticator's contract.
                connection.refuse(
                        ReasonCode.SERVER_UNAVAILABLE,
                        "client '" + id + "' for want of a decision"
                );
                done.accept(false);
            }
        }
    }

    // Admits the client `id` within `granted`, as the application accepted it: with the decision
    // of its authenticator, or with a step of the client's first authentication, whose
    // `authentication` the CONNACK then carries: the method, and the authentication data of the
    // step if it has some. A CONNACK that has grown with it beyond the client's Maximum Packet
    // Size refuses the client, and so does a Will outside the scope; a CONNACK for which the
    // connection has no room ends the connection. The session of the identifier is untouched
    // then. `again` is what authenticates the client again on the connection, null for one that
    // an authenticator decided on.
    void accept(
            Authenticator.Scope granted,
            List<Property> authentication,
            @Nullable Reauthentications again,
            Packet.Connect request,
            String id,
            Capabilities offered,
            long expiry,
            Consumer<Boolean> done
    ) {
        authenticating = null;
        if (!authentication.isEmpty()
                && !takesConnAck(request, id, offered, expiry, authentication)) {
            done.accept(false);
            return;
        }
        Packet.Will will = request.will();
        if (will != null && !granted.permitsPublish(will.topic())) {
            connection.refuse(
                    ReasonCode.NOT_AUTHORIZED,
                    "client '" + id + "' for a Will outside its scope"
            );
            done.accept(false);
            return;
        }
        // Set before the acceptance goes to the actor of the session; the hand-off publishes
        // it to that actor, which alone handles the client's packets.
        scope = granted;
        reauthentications = again;
        admit(request, id, offered, expiry, authentication, done);
    }

    // Whether the client `id` can take the CONNACK that would accept it, which tells it
    // `authentication` of its enhanced authentication. The CONNACK carries the capabilities
    // that the connection keeps to, of which none can be left out. A client whose Maximum
    // Packet Size does not take it is refused here [MQTT-3.1.2-24]; the refusal goes out only
    // if it fits. After an authentication in steps, the AUTHs that the client has yet to read
    // may leave the CONNACK no room among the responses; the connection then ends here, without
    // CONNACK.
    private boolean takesConnAck(
            Packet.Connect request,
            String id,
            Capabilities offered,
            long expiry,
            List<Property> authentication
    ) {
        // Only a client of an enhanced authentication can have AUTHs ahead of its CONNACK.
        boolean enhanced = !authentication.isEmpty();
        if (request.version() != MqttVersion.V5
                || (sendLimit >= Connection.MAX_PACKET_SIZE && !enhanced)) {
            return true;
        }
        int size = sizeOf(new Packet.ConnAck(
                false,
                ReasonCode.SUCCESS,
                acceptanceV5(request, id, offered, expiry, authentication)
        ));
        if (size > sendLimit) {
            connection.refuse(
                    ReasonCode.IMPLEMENTATION_SPECIFIC_ERROR,
                    "client '" + request.clientId() + "', whose Maximum Packet Size of "
                            + sendLimit + " bytes takes no CONNACK of " + size
            );
            return false;
        }
        return !enhanced || connection.hasRoomForConnAck(size);
    }

    // Has the actor of the client `id` accept the connection, once the CONNECT has passed every
    // check and decision. The CONNACK carries `authentication`, which is empty for a client that
    // named no method; the client keeps none of it once the CONNACK is made.
    private void admit(
            Packet.Connect request,
            String id,
            Capabilities offered,
            long expiry,
            List<Property> authentication,
            Consumer<Boolean> done
    ) {
        // Inline expiry or a scheduling failure must happen before taking over a peer.
        // A Server Keep Alive replaces the client's own [MQTT-3.2.2-21] [MQTT-3.2.2-22].
        Integer serverKeepAlive = offered.serverKeepAlive();
        connection.keepAlive(
                (serverKeepAlive == null) ? request.keepAliveSeconds() : serverKeepAlive
        );
        if (connection.isEnded()) {
            done.accept(false);
            return;
        }
        var acceptance = new Acceptance(request, id, offered, expiry, authentication);
        acceptance.post(Session.ELSEWHERE);
        acceptance.accepted.thenAccept(accepted -> {
            if (!accepted) {
                done.accept(false);
                return;
            }
            // The CONNECT had a limit of its own. An MQTT 5.0 client has learned of its limit
            // from CONNACK; MQTT 3.1.1 cannot tell a client, and the broker's limit holds for
            // it all the same.
            Integer announced = offered.maximumPacketSize();
            connection.limitPacketSize(
                    (announced == null) ? settings.maxPacketSize() : announced
            );
            log.info("Broker accepted client {} from {} on port {}",
                    acceptance.id, connection.peer(), routing.port);
            done.accept(true);
        });
    }

    // Has the connection take over the session of `id` on `actor`, which continues the session or
    // starts a new one, ends the connection that had it, and sends CONNACK and what the session
    // sends again. Returns whether it accepted the connection. Runs on the actor.
    private boolean takeOver(
            Session actor,
            Packet.Connect request,
            String id,
            Capabilities offered,
            long expiry,
            List<Property> authentication
    ) {
        if (connection.isEnded()) {
            actor.leaveIfUnused();
            return false;
        }
        // A broker that began to shut down after the CONNECT came, while the authenticator
        // decided or the acceptance waited for the actor, accepts the client no more, and says
        // so also once the shutdown has come to closing the broker.
        if (routing.stopping) {
            refuseWhileStopping(id);
            actor.leaveIfUnused();
            return false;
        }
        if (routing.closed) {
            actor.leaveIfUnused();
            return false;
        }
        long now = settings.scheduler().nanoTime();
        // Before the session changes: a client that hears of its acceptance has the time of its
        // authentication counted, and one whose time finds no timer takes nothing over.
        Reauthentications again = reauthentications;
        if (again != null && !again.accepted(actor, now)) {
            actor.leaveIfUnused();
            return false;
        }
        // An expired session is gone, for resuming and for the limit alike, and the Will that
        // waits with it goes out, even if its timer has not come yet.
        if (actor.expired(now)) {
            Packet.Will expiredWill = actor.expire();
            if (expiredWill != null) {
                routing.publishWill(expiredWill, actor);
            }
        }
        // The connection that has the session now, whose end may not have come to the session
        // yet. This one takes its place among the clients over with the session, and so needs
        // no room of its own: a client can always come back for its session, even if the
        // connection that it lost still counts.
        Connection previous = actor.connection;
        if (previous == null && !routing.takeClientPlace()) {
            connection.refuse(
                    noRoom(request.version()),
                    "client '" + id + "' beyond the client limit"
            );
            actor.leaveIfUnused();
            return false;
        }
        boolean keep = expiry > 0;
        boolean present = !request.cleanStart()
                && actor.kept()
                && actor.version == request.version();
        // A session that resumes or replaces a kept one takes over its place in the limit, and a
        // new kept session takes one here. Whether the session keeps the place is settled once
        // it has changed, below.
        boolean placed = actor.kept();
        if (keep && !placed && !routing.takePersistentPlace()) {
            if (previous == null) {
                routing.freeClientPlace();
            }
            connection.refuse(
                    noRoom(request.version()),
                    "persistent session capacity for client '" + id + "'"
            );
            actor.leaveIfUnused();
            return false;
        }
        // From here on this connection takes the session over. A failure on the way, as on an
        // OutOfMemoryError, ends this connection alone, and gives back what it took.
        Packet.Will waited;
        boolean attached;
        try {
            if (previous != null) {
                // The old peer ends before the session changes: its writer marks a delivery as
                // sent only until then, and that mark decides how the scope below ends a
                // delivery and whether the resend carries the DUP flag.
                previous.disconnect(
                        ReasonCode.SESSION_TAKEN_OVER,
                        "taken over by " + connection.peer(),
                        DisconnectReason.TAKEN_OVER
                );
                previous.client.holdsPlace = false;
                // The old connection's end reaches the session after this one's CONNACK, but the
                // listener hears of it first, so that the client's notices keep their order.
                previous.client.tellEnded();
            }
            holdsPlace = true;
            // The Will that waits with the session goes out after CONNACK when this CONNECT
            // ends the session, or when it continues the session after the Will's delay has
            // passed; a connection within the delay cancels it [MQTT-3.1.3-9].
            if (present) {
                if (previous != null) {
                    actor.detach(previous);
                    previous.client.cancelDelayedWill();
                }
                // The timer may not have come yet for a Will whose delay has passed.
                if (actor.willDue(now)) {
                    waited = actor.takeWill();
                } else {
                    waited = null;
                    actor.cancelWill();
                }
                actor.expiry = expiry;
                // The session goes on within this connection's scope, which can allow less
                // than the scopes of the connections that made it.
                actor.limitTo(scope);
            } else {
                // A new session ends the old one, and with it the delay of its Will (MQTT 5.0
                // sections 3.1.3.2.2 and 3.1.4).
                waited = actor.takeWill();
                actor.reset(request.version(), expiry);
            }
            connection.clientId = id;
            will = request.will();
            limits = offered;
            sendQuota = sendQuotaOf(request);
            problemInformation = problemInformationOf(request);
            if (offered.topicAliasMaximum() > 0) {
                aliases = new IncomingAliases(offered.topicAliasMaximum());
            }
            Properties properties = switch (request.version()) {
                case V3_1_1 -> Properties.EMPTY;
                case V5 -> acceptanceV5(request, id, offered, expiry, authentication);
            };
            var connAck = new Packet.ConnAck(present, ReasonCode.SUCCESS, properties);
            settings.beforeAttach().accept(id);
            attached = actor.attach(connection, connAck);
            if (attached) {
                reportConnected(id, request);
            } else {
                // The connection ends before its CONNACK, as when it has ended already or a
                // shutdown has refused the client meanwhile. The broker has not accepted the
                // client, so it reports neither, and the end comes to the session now.
                actor.post(this::connectionEnded, Session.ALONE);
            }
        } catch (Throwable failure) {
            abandon(actor);
            throw failure;
        } finally {
            // A session keeps its place among the persistent sessions only while it is kept:
            // one that this connection does not keep gives it back, and so does a new one that
            // a failure left before it was kept.
            if ((placed || keep) && !actor.kept()) {
                routing.freePersistentPlace();
            }
        }
        // A connection whose authentication was valid no longer as the session came to it ends
        // behind its CONNACK, ahead of what the session would send it.
        if (again != null) {
            again.attached(now);
        }
        // CONNACK, retransmissions, and queued deliveries stay ahead of later publications,
        // including the Will of the connection that this one took over and the Will that
        // waited with the session.
        actor.resume();
        if (previous != null) {
            previous.client.publishWill();
        }
        if (waited != null) {
            routing.publishWill(waited, actor);
        }
        return attached;
    }

    // Settles what a takeover that failed before the session had this connection leaves of it.
    // Its place among the clients goes back, since no end of an accepted connection will come
    // for it, and the session, if it has no connection now, waits for its next one as if this
    // one had ended. Once the session had this connection, the connection's end settles it like
    // any other. Runs on the actor.
    private void abandon(Session actor) {
        if (session != null) {
            return;
        }
        if (holdsPlace) {
            holdsPlace = false;
            routing.freeClientPlace();
        }
        actor.abandoned();
    }

    // The properties of an MQTT 5.0 CONNACK that accepts `request` for the client `id` with a
    // session that outlives its connection by `expiry` seconds. A client that asked for longer
    // learns the interval that the broker uses instead (MQTT 5.0 section 3.2.2.3.2). It announces
    // the capabilities that differ from what a client assumes without them, and only MQTT 5.0
    // can tell a client the identifier assigned to it. `authentication` is what it tells the
    // client of its enhanced authentication, nothing for a client that named no method.
    private static Properties acceptanceV5(
            Packet.Connect request,
            String id,
            Capabilities offered,
            long expiry,
            List<Property> authentication
    ) {
        var entries = new ArrayList<Property>();
        if (expiry != requestedExpiry(request)) {
            entries.add(new Property.FourByteValue(PropertyId.SESSION_EXPIRY_INTERVAL, expiry));
        }
        if (!offered.subscriptionIdentifiersAvailable()) {
            entries.add(new Property.ByteValue(PropertyId.SUBSCRIPTION_IDENTIFIER_AVAILABLE, 0));
        }
        if (!offered.sharedSubscriptionAvailable()) {
            entries.add(new Property.ByteValue(PropertyId.SHARED_SUBSCRIPTION_AVAILABLE, 0));
        }
        int topicAliasMaximum = offered.topicAliasMaximum();
        if (topicAliasMaximum > 0) {
            entries.add(new Property.TwoByteValue(
                    PropertyId.TOPIC_ALIAS_MAXIMUM,
                    topicAliasMaximum
            ));
        }
        Qos maximumQos = offered.maximumQos();
        if (maximumQos != Qos.EXACTLY_ONCE) {
            entries.add(new Property.ByteValue(PropertyId.MAXIMUM_QOS, maximumQos.level()));
        }
        if (!offered.retainAvailable()) {
            entries.add(new Property.ByteValue(PropertyId.RETAIN_AVAILABLE, 0));
        }
        if (!offered.wildcardSubscriptionAvailable()) {
            entries.add(new Property.ByteValue(PropertyId.WILDCARD_SUBSCRIPTION_AVAILABLE, 0));
        }
        Integer receiveMaximum = offered.receiveMaximum();
        if (receiveMaximum != null) {
            entries.add(new Property.TwoByteValue(PropertyId.RECEIVE_MAXIMUM, receiveMaximum));
        }
        Integer maximumPacketSize = offered.maximumPacketSize();
        if (maximumPacketSize != null) {
            entries.add(new Property.FourByteValue(
                    PropertyId.MAXIMUM_PACKET_SIZE,
                    maximumPacketSize
            ));
        }
        Integer serverKeepAlive = offered.serverKeepAlive();
        if (serverKeepAlive != null) {
            entries.add(new Property.TwoByteValue(PropertyId.SERVER_KEEP_ALIVE, serverKeepAlive));
        }
        if (request.clientId().isEmpty()) {
            entries.add(new Property.StringValue(PropertyId.ASSIGNED_CLIENT_IDENTIFIER, id));
        }
        entries.addAll(authentication);
        return new Properties(entries);
    }

    // How long the client of `request` asks its session to outlive its connection, in seconds.
    // MQTT 3.1.1 leaves the retention of a Clean Session 0 session to the broker, and such a
    // session asks for as long as the broker keeps any.
    private static long requestedExpiry(Packet.Connect request) {
        return switch (request.version()) {
            case V3_1_1 -> request.cleanStart() ? 0 : Session.NEVER;
            case V5 -> expiryOf(request.properties()).orElse(0);
        };
    }

    // Why the broker refuses a CONNECT that one of its limits leaves no room for. MQTT 3.1.1
    // has no return code for a limit, and its "Server unavailable" has a client try again
    // later, as it should.
    private static ReasonCode noRoom(MqttVersion version) {
        return switch (version) {
            case V3_1_1 -> ReasonCode.SERVER_UNAVAILABLE;
            case V5 -> ReasonCode.QUOTA_EXCEEDED;
        };
    }

    // The Subscription Identifier that a SUBSCRIBE gives every subscription that it makes or
    // replaces, and without one 0, which no identifier takes (MQTT 5.0 section 3.8.2.1.2). MQTT
    // 3.1.1 has no properties.
    private static int identifierOf(Packet.Subscribe request) {
        Property identifier = request.properties()
                .find(PropertyId.SUBSCRIPTION_IDENTIFIER)
                .orElse(null);
        return switch (identifier) {
            case Property.VariableByteValue(var _, var value) -> value;
            case null, default -> 0;
        };
    }

    // The Session Expiry Interval in `properties` of a CONNECT or DISCONNECT, in seconds.
    private static OptionalLong expiryOf(Properties properties) {
        return switch (properties.find(PropertyId.SESSION_EXPIRY_INTERVAL).orElse(null)) {
            case Property.FourByteValue(var _, var value) -> OptionalLong.of(value);
            case null, default -> OptionalLong.empty();
        };
    }

    // The QoS 1 and QoS 2 publications that the client takes unanswered at once: the Receive
    // Maximum of its CONNECT, 65,535 without one [MQTT-3.3.4-9].
    private static int sendQuotaOf(Packet.Connect request) {
        return switch (request.properties().find(PropertyId.RECEIVE_MAXIMUM).orElse(null)) {
            case Property.TwoByteValue(var _, var value) -> value;
            case null, default -> 65_535;
        };
    }

    // The largest packet that the client takes: the Maximum Packet Size of its CONNECT, and
    // without one, or above it, the largest that MQTT allows [MQTT-3.1.2-24].
    static int sendLimitOf(Packet.Connect request) {
        return switch (request.properties().find(PropertyId.MAXIMUM_PACKET_SIZE).orElse(null)) {
            case Property.FourByteValue(var _, var value) ->
                    (int) Math.min(value, Connection.MAX_PACKET_SIZE);
            case null, default -> Connection.MAX_PACKET_SIZE;
        };
    }

    // Whether the client cannot take `answer`, the smallest answer to its request, which no
    // Reason String or User Property makes larger. If so, the connection ends with DISCONNECT
    // Packet too large instead, before the request is carried out [MQTT-3.1.2-24], and the
    // DISCONNECT goes out only if it fits. Runs on the actor.
    private boolean beyondSendLimit(Packet answer) {
        if (sendLimit == Connection.MAX_PACKET_SIZE) {
            return false;
        }
        int size = sizeOf(answer);
        if (size <= sendLimit) {
            return false;
        }
        connection.disconnect(
                ReasonCode.PACKET_TOO_LARGE,
                "a request whose " + answer.getClass().getSimpleName() + " of " + size
                        + " bytes the client's Maximum Packet Size of " + sendLimit
                        + " bytes does not take",
                DisconnectReason.PROTOCOL_ERROR
        );
        return true;
    }

    // The bytes that `packet` takes in MQTT 5.0, the version in which a client has a Maximum
    // Packet Size.
    private static int sizeOf(Packet packet) {
        return PacketCodec.of(MqttVersion.V5).encode(packet).length;
    }

    // Whether the CONNECT leaves the client's Request Problem Information at 1, as it is without
    // one; MQTT 3.1.1 has none.
    private static boolean problemInformationOf(Packet.Connect request) {
        return switch (request.properties()
                .find(PropertyId.REQUEST_PROBLEM_INFORMATION)
                .orElse(null)) {
            case Property.ByteValue(var _, var value) -> value != 0;
            case null, default -> true;
        };
    }

    // Refuses the client `id`, which comes while the broker shuts down, as a broker that cannot
    // serve it: the client may find a broker that can later.
    private void refuseWhileStopping(String id) {
        connection.refuse(
                ReasonCode.SERVER_UNAVAILABLE,
                "client '" + id + "' while the broker shuts down"
        );
    }

    // Reports this connection of the client `id`, which `request` opened and the broker has just
    // accepted: from now on the list of clients shows it, as accepted now by the broker's clock,
    // and the application's listener, if there is one, hears that it connected. Runs on the
    // actor, once the session has the connection.
    private void reportConnected(String id, Packet.Connect request) {
        Packet.Will requestedWill = request.will();
        var connected = new ClientConnection(
                id,
                request.username(),
                connection.remoteAddress(),
                request.version(),
                (requestedWill == null) ? null : requestedWill.topic(),
                connection.overTls(),
                clientCertificates
        );
        acceptedAt = settings.scheduler().nanoTime();
        reported = connected;
        Notices notices = routing.notices;
        if (notices != null) {
            told = true;
            notices.connected(connected);
        }
    }

    // The connection as the broker reports it, or null until the broker has accepted it. Any
    // thread may ask.
    @Nullable ClientConnection reported() {
        return reported;
    }

    // When the broker accepted the connection, by its clock. A thread that has found the
    // connection reported finds the time as well.
    long acceptedAt() {
        return acceptedAt;
    }

    // Whether the broker reported this connection as `object`, to the listener or in the list of
    // clients. Any thread may ask.
    boolean reportedAs(BrokerListener.Connection object) {
        return reported == object;
    }

    // What the client has sent on this connection, or null on a broker that does not record it.
    @Nullable ClientActivity activity() {
        return activity;
    }

    // Tells the listener that this connection has ended, once, if it heard that the connection
    // connected. A closing broker tells nothing. Runs on the actor, after the connection's end:
    // as the end reaches the session, or as another connection takes the session over.
    void tellEnded() {
        ClientConnection connected = reported;
        Notices notices = routing.notices;
        if (!told || connected == null || notices == null) {
            return;
        }
        told = false;
        if (routing.closed) {
            return;
        }
        DisconnectReason reason = connection.endKind();
        // Every end of an accepted connection has its kind; one without would be a defect of
        // the broker's, as the listener hears.
        notices.disconnected(
                connected,
                (reason == null) ? DisconnectReason.BROKER_ERROR : reason
        );
    }

    // Publishes the Will of this connection, which ended without a DISCONNECT that discards
    // it. Runs on the actor; taking the Will means that no later end publishes it again.
    void publishWill() {
        Packet.Will last = will;
        Session owner = session;
        will = null;
        if (last != null && owner != null) {
            routing.publishWill(last, owner);
        }
    }

    // Drops the Will of this connection if it has a delay, because the connection that takes
    // over continues the session before the delay could pass [MQTT-3.1.3-9]. A Will without a
    // delay still goes out as this connection ends. Runs on the actor.
    void cancelDelayedWill() {
        Packet.Will last = will;
        if (last != null && delayOf(last) > 0) {
            will = null;
        }
    }

    // Handles one packet that the client sent on its accepted connection, which the broker
    // received at `received` by its clock. Runs on the actor of `owner`.
    void process(Session owner, Packet packet, long received) {
        switch (packet) {
            case Packet.Subscribe request -> {
                int identifier = identifierOf(request);
                // Where CONNACK announced that Subscription Identifiers are not supported, one
                // is a Protocol Error that subscribes to nothing (MQTT 5.0 section 3.2.2.3.12).
                if (identifier != 0 && !limits.subscriptionIdentifiersAvailable()) {
                    connection.disconnect(
                            ReasonCode.SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED,
                            "Subscription Identifier although none are supported",
                            DisconnectReason.PROTOCOL_ERROR
                    );
                    return;
                }
                // So is a shared filter when CONNACK announced that shared subscriptions are not
                // supported (MQTT 5.0 section 3.2.2.3.13), which ends the connection
                // [MQTT-4.13.1-1]. An MQTT 3.1.1 connection learns of no capability and is held
                // to none.
                if (!limits.sharedSubscriptionAvailable() && request.subscriptions().stream()
                        .anyMatch(requested -> SharedTopicFilter.isShared(requested.filter()))) {
                    connection.disconnect(
                            ReasonCode.SHARED_SUBSCRIPTIONS_NOT_SUPPORTED,
                            "shared subscription although none are supported",
                            DisconnectReason.PROTOCOL_ERROR
                    );
                    return;
                }
                // So is a wildcard when CONNACK announced that none are available (MQTT 5.0
                // section 3.2.2.3.11).
                if (!limits.wildcardSubscriptionAvailable() && request.subscriptions().stream()
                        .anyMatch(requested -> hasWildcard(requested.filter()))) {
                    connection.disconnect(
                            ReasonCode.WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED,
                            "wildcard subscription although none are supported",
                            DisconnectReason.PROTOCOL_ERROR
                    );
                    return;
                }
                // SUBACK carries a reason code for each filter, which no Reason String can make
                // room for, so a request whose SUBACK the client cannot take subscribes to
                // nothing.
                if (beyondSendLimit(new Packet.SubAck(
                        request.packetId(),
                        Collections.nCopies(request.subscriptions().size(), ReasonCode.SUCCESS),
                        Properties.EMPTY
                ))) {
                    return;
                }
                int count = request.subscriptions().size();
                var grants = new ReasonCode[count];
                // The subscriptions that the request makes, which the session makes at once
                // below, and where each stands in the request.
                var making = new ArrayList<Session.Subscribed>();
                var makingAt = new ArrayList<Integer>();
                // The first refusal with a Reason String, which SUBACK carries; it has room for
                // one.
                Reason described = null;
                for (int index = 0; index < count; index++) {
                    Packet.Subscription requested = request.subscriptions().get(index);
                    // MQTT 3.1.1 gives `$share/` no meaning, but the broker takes it as a shared
                    // subscription, as widely used brokers do (see SharedTopicFilter). A filter
                    // with the prefix that is no valid shared subscription subscribes to nothing
                    // rather than match as written, as a client that means a shared subscription
                    // would wait for nothing; the MQTT 5.0 decoder refuses such a filter already.
                    if (malformedShare(requested.filter())) {
                        grants[index] = ReasonCode.UNSPECIFIED_ERROR;
                        continue;
                    }
                    // The client's scope must hold the whole filter. One that only overlaps it
                    // subscribes to nothing, as one that a test rule refuses below.
                    if (!scope.permitsSubscribe(requested.filter())) {
                        grants[index] = switch (owner.version) {
                            case V3_1_1 -> ReasonCode.UNSPECIFIED_ERROR;
                            case V5 -> ReasonCode.NOT_AUTHORIZED;
                        };
                        if (activity != null) {
                            activity.refusedSubscription(requested.filter());
                        }
                        continue;
                    }
                    // A test rule can refuse the filter, which then subscribes to nothing
                    // and leaves an earlier subscription to it as it was, or grant it less
                    // than the requested QoS. A refusal gives MQTT 5.0 the rule's reason, and
                    // MQTT 3.1.1 the only failure that it has [MQTT-3.9.3-2]. The announced
                    // Maximum QoS lowers the grant too, as a broker without QoS 1 or 2 still
                    // accepts every SUBSCRIBE [MQTT-3.2.2-10].
                    Routing.SubscriptionRule rule = routing.subscriptionRule(requested.filter());
                    if (rule instanceof Routing.SubscriptionRule.Refusal(Reason refusal)) {
                        grants[index] = switch (owner.version) {
                            case V3_1_1 -> ReasonCode.UNSPECIFIED_ERROR;
                            case V5 -> refusal.code();
                        };
                        if (described == null && refusal.reasonString() != null) {
                            described = refusal;
                        }
                        continue;
                    }
                    Qos allowed = (rule instanceof Routing.SubscriptionRule.Limit(Qos limit))
                            ? limit
                            : requested.qos();
                    Qos maximum = Qos.of(
                            Math.min(allowed.level(), limits.maximumQos().level())
                    );
                    boolean lowered = maximum.level() < requested.qos().level();
                    Packet.Subscription subscription = lowered
                            ? new Packet.Subscription(
                                    requested.filter(),
                                    maximum,
                                    requested.noLocal(),
                                    requested.retainAsPublished(),
                                    requested.retainHandling()
                            )
                            : requested;
                    making.add(new Session.Subscribed(subscription, identifier));
                    makingAt.add(index);
                    grants[index] = switch (subscription.qos()) {
                        case AT_MOST_ONCE -> ReasonCode.SUCCESS;
                        case AT_LEAST_ONCE -> ReasonCode.GRANTED_QOS_1;
                        case EXACTLY_ONCE -> ReasonCode.GRANTED_QOS_2;
                    };
                }
                // The broker bounds the subscriptions of a session. One beyond its limits
                // subscribes to nothing, as a refused one, and the others of the request go
                // on. The session answers once it has made them, which can take later turns of
                // its actor when they queue many retained messages.
                Reason firstRefusal = described;
                owner.subscribe(making, subscribed -> {
                    for (int made = 0; made < subscribed.length; made++) {
                        if (!subscribed[made]) {
                            grants[makingAt.get(made)] = switch (owner.version) {
                                case V3_1_1 -> ReasonCode.UNSPECIFIED_ERROR;
                                case V5 -> ReasonCode.QUOTA_EXCEEDED;
                            };
                        }
                    }
                    send(acknowledgement(
                            owner,
                            firstRefusal,
                            properties -> new Packet.SubAck(
                                    request.packetId(),
                                    List.of(grants),
                                    properties
                            )
                    ));
                    // The retained messages that the subscriptions queued follow SUBACK.
                    owner.drain();
                });
            }
            case Packet.Unsubscribe request -> {
                // So does an MQTT 5.0 UNSUBACK, and a request whose UNSUBACK the client cannot
                // take ends none of its subscriptions.
                if (owner.version == MqttVersion.V5 && beyondSendLimit(new Packet.UnsubAck(
                        request.packetId(),
                        Collections.nCopies(request.filters().size(), ReasonCode.SUCCESS),
                        Properties.EMPTY
                ))) {
                    return;
                }
                boolean[] existed = owner.unsubscribe(request.filters());
                var results = new ArrayList<ReasonCode>(existed.length);
                for (boolean ended : existed) {
                    results.add(ended ? ReasonCode.SUCCESS : ReasonCode.NO_SUBSCRIPTION_EXISTED);
                }
                // MQTT 3.1.1 UNSUBACK carries no results.
                List<ReasonCode> reasonCodes = switch (owner.version) {
                    case V3_1_1 -> List.of();
                    case V5 -> results;
                };
                send(new Packet.UnsubAck(request.packetId(), reasonCodes, Properties.EMPTY));
            }
            case Packet.Publish publish -> receive(owner, resolved(publish), received);
            case Packet.AliasPublish publish -> receive(owner, resolved(publish), received);
            case Packet.PubAck ack -> owner.acknowledge(ack.packetId(), false);
            case Packet.PubRec ack -> owner.release(ack.packetId(), ack.reasonCode());
            case Packet.PubRel ack -> {
                owner.received.clear(ack.packetId());
                unreleased.clear(ack.packetId());
                send(new Packet.PubComp(ack.packetId(), ReasonCode.SUCCESS, Properties.EMPTY));
            }
            case Packet.PubComp ack -> owner.acknowledge(ack.packetId(), true);
            case Packet.PingReq _ -> send(new Packet.PingResp());
            case Packet.Disconnect disconnect -> {
                // The client may change the Session Expiry Interval as it leaves, but not from
                // 0, which makes the DISCONNECT invalid (MQTT 5.0 section 3.14.2.2.2).
                OptionalLong expiry = expiryOf(disconnect.properties());
                if (expiry.isPresent()) {
                    if (owner.expiry == 0 && expiry.getAsLong() != 0) {
                        throw new PacketDecodeException(
                                ReasonCode.PROTOCOL_ERROR,
                                "Session Expiry Interval on DISCONNECT after none on CONNECT"
                        );
                    }
                    // A session that ends with its connection frees its place in the limit.
                    if (owner.expiry != 0 && expiry.getAsLong() == 0) {
                        routing.freePersistentPlace();
                    }
                    // A DISCONNECT has no answer, so a client that asks for longer than the
                    // broker keeps a session does not learn of the shorter time.
                    owner.expiry = Math.min(expiry.getAsLong(), settings.maxSessionExpiry());
                }
                // Only a normal disconnection discards the Will [MQTT-3.14.4-3]; MQTT 5.0
                // publishes it for any other reason code, Disconnect with Will Message
                // among them (MQTT 5.0 section 3.1.2.5).
                boolean normal = disconnect.reasonCode() == ReasonCode.SUCCESS;
                if (normal) {
                    will = null;
                }
                connection.close(
                        normal
                                ? "client sent DISCONNECT"
                                : "client sent DISCONNECT with " + disconnect.reasonCode(),
                        DisconnectReason.CLIENT_DISCONNECT
                );
            }
            case Packet.Auth auth -> {
                // Only a client that authenticated with an Authentication Method can do so
                // again (MQTT 5.0 section 4.12.1). From any other, an AUTH is as unexpected as
                // the packets below.
                Reauthentications again = reauthentications;
                if (again == null) {
                    throw unexpected(auth);
                }
                again.received(owner, auth);
            }
            case Packet.Connect _,
                 Packet.ConnAck _,
                 Packet.SubAck _,
                 Packet.UnsubAck _,
                 Packet.PingResp _ -> throw unexpected(packet);
        }
    }

    // The failure for `packet`, which no client sends on an accepted connection. It names only
    // the type; the INFO end log must not carry fields such as AUTH data.
    private static PacketDecodeException unexpected(Packet packet) {
        return new PacketDecodeException(
                ReasonCode.PROTOCOL_ERROR,
                "Unexpected " + packet.getClass().getSimpleName() + " packet"
        );
    }

    // `publish` without its Topic Alias, after the alias, if any, takes its topic. The aliases
    // last for this connection [MQTT-3.3.2-7]; without them, as in MQTT 3.1.1, none is valid.
    private Packet.Publish resolved(Packet.Publish publish) {
        IncomingAliases table = aliases;
        if (table != null) {
            return table.set(publish);
        }
        if (publish.properties().find(PropertyId.TOPIC_ALIAS).isPresent()) {
            throw noAliases();
        }
        return publish;
    }

    // The PUBLISH that a Topic Alias without a topic stands for.
    private Packet.Publish resolved(Packet.AliasPublish publish) {
        IncomingAliases table = aliases;
        if (table == null) {
            throw noAliases();
        }
        return table.resolve(publish);
    }

    private static PacketDecodeException noAliases() {
        return new PacketDecodeException(
                ReasonCode.TOPIC_ALIAS_INVALID,
                "Topic Alias without an announced maximum"
        );
    }

    // Forwards a publication from the client, which the broker received at `received` by its
    // clock, and acknowledges it. The record of the client's activity, if the broker keeps one,
    // notes the publication first, whatever becomes of it. Only a server sets Subscription
    // Identifiers. MQTT 3.1.1 has no properties.
    private void receive(Session owner, Packet.Publish publish, long received) {
        if (activity != null) {
            activity.received(publish.topic(), received);
        }
        if (publish.properties().find(PropertyId.SUBSCRIPTION_IDENTIFIER).isPresent()) {
            throw new PacketDecodeException(
                    ReasonCode.PROTOCOL_ERROR,
                    "Subscription Identifier from a client"
            );
        }
        // A PUBLISH beyond what CONNACK announced is a Protocol Error (MQTT 5.0 sections
        // 3.2.2.3.4 and 3.2.2.3.5, and 3.3.4 for the Receive Maximum). The first two end the
        // connection here, as the SUBSCRIBE checks do, because a PacketDecodeException carries
        // only the reasons for a packet that cannot be accepted as read.
        if (publish.qos().level() > limits.maximumQos().level()) {
            connection.disconnect(
                    ReasonCode.QOS_NOT_SUPPORTED,
                    "PUBLISH above the announced Maximum QoS",
                    DisconnectReason.PROTOCOL_ERROR
            );
            return;
        }
        if (publish.retain() && !limits.retainAvailable()) {
            connection.disconnect(
                    ReasonCode.RETAIN_NOT_SUPPORTED,
                    "retained PUBLISH although retained messages are not supported",
                    DisconnectReason.PROTOCOL_ERROR
            );
            return;
        }
        Integer receiveMaximum = limits.receiveMaximum();
        boolean unanswered = publish.qos() == Qos.AT_LEAST_ONCE
                || (publish.qos() == Qos.EXACTLY_ONCE && !unreleased.get(publish.packetId()));
        if (receiveMaximum != null && unanswered
                && unreleased.cardinality() + heldAcknowledgements() >= receiveMaximum) {
            throw new PacketDecodeException(
                    ReasonCode.RECEIVE_MAXIMUM_EXCEEDED,
                    "more unanswered QoS 1 and 2 publications than the Receive Maximum"
            );
        }
        if (publish.qos() == Qos.EXACTLY_ONCE && owner.received.get(publish.packetId())) {
            unreleased.set(publish.packetId());
            send(new Packet.PubRec(
                    publish.packetId(),
                    ReasonCode.SUCCESS,
                    Properties.EMPTY
            ));
            return;
        }
        if (publish.qos() == Qos.AT_LEAST_ONCE) {
            // Reusing the identifier abandons a QoS 2 exchange still waiting for
            // PUBREL, as a client that lost its state does. Its message was already
            // forwarded on PUBLISH, so nothing is lost.
            owner.received.clear(publish.packetId());
            unreleased.clear(publish.packetId());
        }
        // The client's scope, and then a test rule, can refuse the publication, which then
        // reaches no subscriber and is not retained. The broker keeps no receipt of a refused
        // QoS 2 publication, whose exchange ends with the refusal [MQTT-4.3.3-9].
        if (!scope.permitsPublish(publish.topic())) {
            routing.refusedPublication();
            if (activity != null) {
                activity.refusedPublication(publish.topic());
            }
            refuse(owner, publish, OUTSIDE_SCOPE);
            return;
        }
        Reason refusal = routing.publicationRefusal(publish.topic());
        if (refusal != null) {
            refuse(owner, publish, refusal);
            return;
        }
        if (publish.qos() == Qos.EXACTLY_ONCE) {
            unreleased.set(publish.packetId());
            owner.received.set(publish.packetId());
        }
        routing.route(publish, owner, received);
        // Acknowledge only after every delivery was enqueued or its target closed.
        if (publish.qos() == Qos.AT_LEAST_ONCE) {
            send(new Packet.PubAck(
                    publish.packetId(),
                    ReasonCode.SUCCESS,
                    Properties.EMPTY
            ));
        } else if (publish.qos() == Qos.EXACTLY_ONCE) {
            send(new Packet.PubRec(
                    publish.packetId(),
                    ReasonCode.SUCCESS,
                    Properties.EMPTY
            ));
        }
    }

    // Answers a publication that a test rule refuses: MQTT 5.0 with the rule's reason in PUBACK
    // or PUBREC, MQTT 3.1.1 with an ordinary acknowledgement, the only one that it has, and QoS
    // 0 not at all.
    private void refuse(Session owner, Packet.Publish publish, Reason refusal) {
        ReasonCode code = switch (owner.version) {
            case V3_1_1 -> ReasonCode.SUCCESS;
            case V5 -> refusal.code();
        };
        int packetId = publish.packetId();
        switch (publish.qos()) {
            case AT_MOST_ONCE -> { }
            case AT_LEAST_ONCE -> send(acknowledgement(
                    owner,
                    refusal,
                    properties -> new Packet.PubAck(packetId, code, properties)
            ));
            case EXACTLY_ONCE -> send(acknowledgement(
                    owner,
                    refusal,
                    properties -> new Packet.PubRec(packetId, code, properties)
            ));
        }
    }

    // The acknowledgement that `build` makes with the Reason String of `reason`, if any. Only
    // an MQTT 5.0 client that did not ask for no problem information gets one
    // [MQTT-3.1.2-29], and only as far as its Maximum Packet Size allows.
    private <P extends Packet> P acknowledgement(
            Session owner,
            @Nullable Reason reason,
            Function<Properties, P> build
    ) {
        if (reason == null || owner.version == MqttVersion.V3_1_1 || !problemInformation) {
            return build.apply(Properties.EMPTY);
        }
        return reason.fitted(build, sendLimit);
    }

    // A response that a test holds back waits outside the send queue, and so do the later ones of
    // its kind, until the test releases them. One that comes as the test releases them still
    // queues behind those held, so that none overtakes them. Runs on the actor.
    private void send(Packet packet) {
        Class<? extends Packet> type = packet.getClass();
        boolean overLimit;
        synchronized (connection) {
            boolean holding = routing.holdsBack(type, connection.clientId) || holds(type);
            overLimit = holding && held.size() >= settings.maxHeld();
            if (holding && !overLimit) {
                held.addLast(packet);
                if (answersPublication(packet)) {
                    heldAcknowledgements++;
                }
                return;
            }
        }
        // Closing takes the session's inbox, which comes before the connection's monitor.
        if (overLimit) {
            connection.close("held responses over their limit", DisconnectReason.BROKER_ERROR);
            return;
        }
        connection.respond(packet);
    }

    // Whether a response of `type` is held. Called under the connection's monitor.
    private boolean holds(Class<? extends Packet> type) {
        for (Packet response : held) {
            if (type.isInstance(response)) {
                return true;
            }
        }
        return false;
    }

    // Moves the held responses of `type` behind any released before, in the order held, and
    // sends what fits. Called by the test controls.
    void release(Class<? extends Packet> type) {
        synchronized (connection) {
            var released = new ArrayList<Packet>();
            for (Iterator<Packet> responses = held.iterator(); responses.hasNext(); ) {
                Packet response = responses.next();
                if (type.isInstance(response)) {
                    responses.remove();
                    released.add(response);
                    if (answersPublication(response)) {
                        heldAcknowledgements--;
                    }
                }
            }
            connection.release(released);
        }
    }

    // The responses that a test holds back from this connection, in the order held; none once
    // the connection has ended, which they end with.
    List<Packet> heldResponses() {
        synchronized (connection) {
            return connection.ended ? List.of() : List.copyOf(held);
        }
    }

    private int heldAcknowledgements() {
        synchronized (connection) {
            return heldAcknowledgements;
        }
    }

    // Whether `response` ends the client's QoS 1 or 2 publication, as far as the client's
    // Receive Maximum counts it: a PUBREC does only with a failure (MQTT 5.0 section 4.9).
    private static boolean answersPublication(Packet response) {
        return switch (response) {
            case Packet.PubAck _, Packet.PubComp _ -> true;
            case Packet.PubRec rec -> rec.reasonCode().value() >= 0x80;
            default -> false;
        };
    }

    private static boolean hasWildcard(TopicFilter filter) {
        return filter.pattern().contains("+") || filter.pattern().contains("#");
    }

    // Whether `filter` starts with `$share/` but is no valid shared subscription, as MQTT 3.1.1
    // lets a client send.
    private static boolean malformedShare(TopicFilter filter) {
        if (!SharedTopicFilter.isShared(filter)) {
            return false;
        }
        try {
            Optional<SharedTopicFilter> _ = SharedTopicFilter.parse(filter);
            return false;
        } catch (IllegalArgumentException _) {
            return true;
        }
    }

    // Tells the listener of the end, detaches the session from the connection, which has ended,
    // sets the session's timer, and publishes the Will. A Will with a delay waits with the
    // session instead when the session outlives the connection, and never goes out when another
    // connection has already continued the session [MQTT-3.1.3-9]. Runs on the actor, once the
    // connection's end reaches it.
    void connectionEnded() {
        Session owner = session;
        if (owner == null) {
            return;
        }
        // The session has handled what the connection handed to it, and the CONNECTs that wait
        // for that take the session over first, as they would have if they had come now.
        owner.takeOversGoOn(connection);
        if (holdsPlace) {
            holdsPlace = false;
            routing.freeClientPlace();
        }
        // The listener hears of the end first: a session that ends with its connection leaves
        // the session table as it detaches, and a CONNECT for the identifier then makes a new
        // actor, which could otherwise tell of the next connection before this end.
        tellEnded();
        owner.detach(connection);
        Packet.Will last = will;
        long delay = (last == null) ? 0 : delayOf(last);
        if (last != null && delay > 0 && routing.sessions.get(owner.clientId) == owner) {
            will = null;
            if (owner.connection == null) {
                owner.awaitWill(last, delay);
            }
        }
        // The session's one timer serves its expiry and the Will that now waits with it, if any.
        owner.armTimer();
        // The Will follows the end of the network connection ([MQTT-3.1.2-8] in MQTT
        // 3.1.1), so a persistent session that subscribes to it receives it as an
        // absent client.
        publishWill();
    }

    // The acceptance of CONNECT, which the session actor runs while the connection pauses
    // reads; completing it reserves a task on the connection's selector.
    private final class Acceptance implements Runnable {

        private final Packet.Connect request;

        private final String id;

        private final Capabilities offered;

        private final long expiry;

        private final List<Property> authentication;

        final CompletableFuture<Boolean> accepted = new CompletableFuture<>();

        private @Nullable Session actor;

        // The connection that had the session when this acceptance last waited for its input.
        private @Nullable Connection awaited;

        Acceptance(
                Packet.Connect request,
                String id,
                Capabilities offered,
                long expiry,
                List<Property> authentication
        ) {
            this.request = request;
            this.id = id;
            this.offered = offered;
            this.expiry = expiry;
            this.authentication = authentication;
        }

        // Posts the acceptance to the actor that serves the identifier now, which may be new.
        void post(int inPlace) {
            try {
                Session next = routing.sessions.computeIfAbsent(
                        id,
                        key -> new Session(routing, key, request.version())
                );
                actor = next;
                next.post(this, inPlace);
            } catch (RuntimeException | Error failure) {
                accepted.complete(false);
                throw failure;
            }
        }

        @Override
        public void run() {
            Session current = requireNonNull(actor);
            // A session that ended before this came to it left the table, and the identifier's
            // next actor takes the connection over.
            if (current.hasEnded()) {
                post(Session.ALONE);
                return;
            }
            settings.beforeTakeOver().accept(id);
            if (current.takeOverBehindOthers(this)) {
                return;
            }
            // A connection that still has the session hands what has arrived on it to the
            // session first: a client that disconnected and connected again at once has sent its
            // last packets there, the DISCONNECT that discards its Will among them, and its new
            // connection can come to the session before them. This waits for each connection
            // once, so a CONNECT that waited goes on even while its client still sends there.
            Connection previous = current.connection;
            if (previous != null && previous != awaited && !previous.isEnded()) {
                awaited = previous;
                current.takeOverAfterInput(previous, this);
                return;
            }
            boolean result = false;
            try {
                result = takeOver(current, request, id, offered, expiry, authentication);
            } finally {
                accepted.complete(result);
            }
        }
    }

    // The Will Delay Interval of `will` in seconds, 0 without one (MQTT 5.0 section 3.1.3.2.2).
    private static long delayOf(Packet.Will will) {
        return switch (will.properties().find(PropertyId.WILL_DELAY_INTERVAL).orElse(null)) {
            case Property.FourByteValue(var _, var value) -> value;
            case null, default -> 0;
        };
    }

    // The task that decides on a CONNECT, which waits for a thread of the authentication pool: the
    // CONNECT, what the authenticator learns of it, and what acting on the decision needs.
    private final class Waiting implements Runnable {

        final Authenticator authenticator;

        final Packet.Connect request;

        final ConnectRequest asked;

        final Capabilities offered;

        final long expiry;

        final Consumer<Boolean> done;

        Waiting(
                Authenticator authenticator,
                Packet.Connect request,
                ConnectRequest asked,
                Capabilities offered,
                long expiry,
                Consumer<Boolean> done
        ) {
            this.authenticator = authenticator;
            this.request = request;
            this.asked = asked;
            this.offered = offered;
            this.expiry = expiry;
            this.done = done;
        }

        @Override
        public void run() {
            decide(this);
        }
    }
}
