package org.mqtt4j.hato.broker.internal;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;

import org.jspecify.annotations.Nullable;

import org.mqtt4j.hato.MqttVersion;
import org.mqtt4j.hato.Qos;
import org.mqtt4j.hato.ReasonCode;
import org.mqtt4j.hato.Topic;
import org.mqtt4j.hato.TopicFilter;
import org.mqtt4j.hato.broker.Authenticator;
import org.mqtt4j.hato.internal.concurrent.Timer;
import org.mqtt4j.hato.internal.io.SendQueue;
import org.mqtt4j.hato.internal.log.Log;
import org.mqtt4j.hato.internal.protocol.Packet;
import org.mqtt4j.hato.internal.protocol.PacketDecodeException;
import org.mqtt4j.hato.internal.protocol.PacketIds;
import org.mqtt4j.hato.internal.protocol.SharedTopicFilter;

import static java.util.Objects.requireNonNull;

// The session of one client identifier, with its actor: the thread that holds the session's turn
// runs the events posted to the session, one at a time and in the order posted, and only that
// thread touches the session's state and the clients of its connections. The monitor of this
// object is the session's inbox. It guards the events and the turn, what waits for the window,
// the attached connection, and the subscriptions, so that publishers can queue deliveries for
// the session without its turn.
//
// The selector and timers normally post work for the actor pool. A publisher can take a
// subscriber's idle turn to drain it in place. A thread holding a turn never waits for another,
// and the selector pauses reads when the inbox has no room. Lock order is
// topic lock -> inbox -> Connection; the monitor of the routing's index of subscriptions, which
// the subscriptions enter and leave under the inbox, is taken last, with nothing under it.
//
// One actor serves a client identifier while the session table holds it: a CONNECT that starts
// a new session resets the state in place. The actor leaves the table only as its session ends,
// and a later CONNECT for the identifier makes a new one.
final class Session implements Subscriber {

    private static final Log log = Log.of(Session.class);

    // How many events a thread that takes a free turn runs in place. A publisher that takes a
    // subscriber's turn runs only the drain that it came for, and the broker's selectors and
    // timers run none: they leave the turn to the pool.
    static final int ALONE = 1;

    static final int ELSEWHERE = 0;

    // How many events a pool thread runs before it lets the turns that wait in the pool go
    // first, so that a session with events without end does not keep the thread. A turn whose
    // events have queued RETAINED_PER_HOLD deliveries of retained messages ends there too,
    // whatever the number of its events: one SUBSCRIBE can copy retained messages for seconds,
    // while copying that many takes about as long as a turn of other events. So does a turn
    // whose event leaves deliveries to members of shared subscriptions for a later turn, as the
    // members keep changing (see passLater).
    // Ceiling: an event that routes a publication to many sessions counts as one, so the time of a
    // turn has no bound. A limit on the deliveries of a turn would give it one, as the deliveries
    // of retained messages have.
    private static final int TURN_EVENTS = 256;

    // How many deliveries of retained messages one SUBSCRIBE queues at most under one hold of the
    // topic lock, beyond those of the first copy there, a copy being what one entry queues of the
    // retained messages of its filter: the subscriptions made so far then take effect, and the
    // lock is let go before the next copy. So a SUBSCRIBE of many entries, of many filters or of
    // one, holds up the retained publications and the subscriptions of other clients about as
    // long as one filter that matches every retained message does, and its subscriptions are
    // copied once for this many deliveries at most. The actor's turn ends there too (see
    // TURN_EVENTS), so that the turns of other sessions come between the parts of a SUBSCRIBE
    // (see subscribe).
    private static final int RETAINED_PER_HOLD = 1024;

    // The received packets that may wait in the inbox. A reader that finds no room waits until
    // the actor takes one, which holds its client back through TCP; one packet always fits,
    // whatever its size.
    //
    // A selector hands over the packets of a whole read, and each wait costs it a wake and the
    // actor a turn of its own. So the limit is as large as a connection's other queues, which a
    // read seldom exceeds.
    private static final int RECEIVED_COUNT = 128;

    // The limit that a QoS 0 publication finds instead. A client's other packets are bounded
    // elsewhere: the broker answers them within the room that it keeps for its responses, or
    // they acknowledge deliveries that its window let out. Only this limit and TCP hold back
    // QoS 0 publications, and a publisher that gets far ahead of the actor overruns the queues
    // of its subscribers, which drop what they cannot take.
    private static final int UNACKNOWLEDGED_COUNT = 16;

    private static final long RECEIVED_BYTES = 1024 * 1024;

    // A Session Expiry Interval of 0xFFFFFFFF, which keeps a session without end.
    static final long NEVER = 0xFFFF_FFFFL;

    // Why a delivery is dropped that the broker's memory for deliveries has no room for.
    private static final String MEMORY_USED_UP = "the broker's memory for deliveries is used up";

    // Why a retained message is dropped that the cursors of the session hold beyond their room.
    private static final String RETAINED_BEYOND_ROOM =
            "its retained messages wait beyond what the broker retains";

    // What one level of a filter holds in the index of subscriptions at most, beside its
    // characters, by the estimates of PublicationMemory: its node with three references, the
    // entry that leads to it in its parent's map, a map of its own children with the first table
    // of a ConcurrentHashMap, and the string of the level.
    private static final long INDEX_LEVEL_BYTES = PublicationMemory.OBJECT_BYTES
            + PublicationMemory.REFERENCE_BYTES
            + PublicationMemory.OBJECT_BYTES + 2L * PublicationMemory.REFERENCE_BYTES
            + 2L * PublicationMemory.OBJECT_BYTES
            + PublicationMemory.ARRAY_BYTES + 16L * PublicationMemory.REFERENCE_BYTES
            + PublicationMemory.OBJECT_BYTES + PublicationMemory.ARRAY_BYTES;

    // The entry of a session among those of a filter in the index of subscriptions.
    private static final long INDEX_ENTRY_BYTES =
            PublicationMemory.OBJECT_BYTES + 2L * PublicationMemory.REFERENCE_BYTES;

    private final Routing routing;

    private final BrokerSettings settings;

    final String clientId;

    // A session continues only with the protocol version that created it, so its deliveries
    // are sized and encoded for one version. A new session sets it as it replaces the
    // subscriptions, which publishers check under the inbox.
    volatile MqttVersion version;

    // How long the session outlives a connection, in seconds, which is never longer than the
    // broker keeps a session: 0 ends it with its connection, and NEVER keeps it. MQTT 3.1.1
    // Clean Session 0 leaves retention to the broker, and so gets the longest that the broker
    // gives. A connection that resumes the session sets it again from its own CONNECT, and
    // the client's DISCONNECT can change it (MQTT 5.0 section 3.14.2.2.2). An actor without a
    // session has 0.
    volatile long expiry;

    // The broker's time at which the session lost its connection, from which its expiry and the
    // delay of its Will count.
    private volatile long detachedAt;

    // The Will of the connection that ended last, which waits `willDelay` seconds before it goes
    // out, or less if the session ends first [MQTT-3.1.2-8]; none waits while a connection is
    // attached.
    private Packet.@Nullable Will will;

    private long willDelay;

    // The timer of the session while no connection has it, which comes when the delay of its
    // Will or its expiry passes, whichever is earlier. A session that lasts without end and has
    // no Will waiting has none.
    private Timer.@Nullable Cancellable timer;

    // Each filter's subscription with the options that the client requested, by the pattern of
    // the filter, in the order the client made them. A change replaces the map under the inbox,
    // and the map is never changed once set. The keys are strings, whose order the map's bins
    // fall back on when their hash codes collide, which filters chosen to collide would make
    // slow to look up otherwise.
    private volatile Map<String, Subscribed> subscriptions = Map.of();

    // What the subscriptions hold on the heap in all, as sizeOf(TopicFilter) counts each, which
    // the subscription limits bound with their number.
    private long subscriptionBytes;

    // Whether the session has logged a refused subscription at warning level yet.
    private boolean refusalLogged;

    private PacketIds packetIds = new PacketIds();

    private final LinkedHashMap<Integer, Outgoing> inflight = new LinkedHashMap<>();

    // What the deliveries in the window hold on the heap, which the window's byte limit
    // bounds.
    private long inflightBytes;

    // Replays and PUBRELs waiting for space in the current connection's send queue, at most
    // one per inflight identifier. It lives for one connection: resume() rebuilds it from
    // inflight, and detaching the connection drops it.
    private final LinkedHashMap<Integer, Outgoing> deferred = new LinkedHashMap<>();

    // The identifiers of the QoS 1 and QoS 2 PUBLISH packets that went to the current
    // connection and await their PUBACK, PUBCOMP, or failing PUBREC: the client's send quota in
    // use [MQTT-3.3.4-9]. An exchange that continues from an earlier connection with a PUBREL
    // takes none of it (MQTT 5.0 section 4.9). Like deferred, it lives for one connection; the
    // count saves counting the bits for each delivery.
    private final BitSet outstanding = new BitSet();

    private int outstandingCount;

    // Only identifiers are retained for inbound QoS 2. The set grows by doubling on first use,
    // so the 16-bit identifier space bounds it to 16 KiB.
    final BitSet received = new BitSet();

    // What the inbox guards from here on, besides the subscriptions.

    // What waits for the window or for room in the connection's send queue: deliveries, and the
    // cursors of the retained messages that new subscriptions matched. It goes out in the order
    // it came, but each kind waits in a queue of its own: QoS 0 deliveries, acknowledged ones,
    // and the cursors. The session numbers what it queues, and what goes out next is the
    // earliest among the heads of the three queues. So the oldest delivery of a kind is at the
    // head of its queue, and dropping it takes no longer when more waits. The two kinds of
    // delivery have limits of their own, so that QoS 0 deliveries that a client falls behind on
    // cannot push out acknowledged ones.
    private final DeliveryQueue atMostOnceQueue;

    private final DeliveryQueue acknowledgedQueue;

    // Few sessions ever have a cursor, so the queue starts small. A cursor leaves it with its
    // last retained message, whichever way that one goes, so every cursor here has one left.
    //
    // Ceiling: the queue's array keeps the length that the most cursors at once gave it until
    // the session ends, and the memory for deliveries does not count it. The session's limits
    // on waiting retained messages bound that length, at about one element for each message
    // that may wait, which is a small part of what the subscription limits let a session hold
    // anyway. The queues of deliveries keep their longest length in the same way. Making a
    // queue again once it holds a small part of its length would lift this.
    private final ArrayDeque<RetainedCursor> cursors = new ArrayDeque<>(1);

    // How many of the cursors have room in the broker's memory, for themselves and for the
    // retained messages that they hold. They are the oldest: those that came later have none
    // until the session has sent what it could.
    private int cursorsWithRoom;

    // The number that the next delivery or cursor to wait gets.
    private long nextOrder;

    // How many of the session's deliveries have room in the broker's memory for deliveries:
    // those that have waited in its queues, those that were unanswered in its window when it
    // lost a connection, and the retained messages that have waited in its cursors, with those
    // cursors themselves. Each gives its room back as it leaves the session, so the number is
    // zero once the session is cleared; if not, one of them left without giving its room back.
    private int withRoom;

    // The retained messages that the cursors still hold, each as often as cursors hold it. Their
    // room is as large as the retained limits, so that one subscription can take everything that
    // the broker retains, while the cursors of a client that subscribes again and again without
    // taking them never hold more. Overlapping subscriptions, such as `#` and `a/#`, give up the
    // messages that they share first when the room overflows (see dropOldestRetained).
    private final Room retainedRoom;

    // Whether a cursor may hold a note of a copy that a later cursor brings as well (see
    // noteSharedRetained): set as a note is made, and cleared once every note has been through
    // dropSharedRetained, so that the cursors are not looked through for notes that none has.
    private boolean notedRetained;

    // What the cursors that have room in the broker's memory hold on the heap, themselves and
    // their retained messages with room: what they could give back at most.
    private long retainedWithRoom;

    // Whether the session has logged a dropped delivery at warning level yet.
    private boolean dropLogged;

    // The selector paused on a full packet inbox and needs a wake when it has room.
    private @Nullable Connection waitingReader;

    // At most one log statement per session waits for the pool, even if many deliveries are
    // dropped. It takes the deliveries dropped since the last one, by QoS level, to the log and
    // to the broker's counts.
    private @Nullable String dropCause;

    private final long[] droppedByLevel = new long[3];

    // Where the session counts the QoS 1 and 2 deliveries that the limits keep from it, for the
    // application to hear of: the count that it got for the first of them since its client's
    // last report. Null before any, and while the reports have no place for the client.
    private Notices.@Nullable Count unreported;

    // The connection attached to the session, which publishers and the test controls read.
    volatile @Nullable Connection connection;

    // The events that wait for the actor, in the order posted, and the received packets among
    // them, which their limits bound.
    private final ArrayDeque<Runnable> events = new ArrayDeque<>();

    private int receivedCount;

    private long receivedBytes;

    // Whether a drain waits among the events: one drain serves every request made before it
    // runs.
    private boolean drainDue;

    private final Runnable drainEvent = this::drain;

    private final Runnable passingEvent = this::passOnShared;

    // Who has the turn. It is free, held by the thread that runs the events, or promised to a
    // task that waits for a thread of the pool: the two fields below say which, and are never
    // both set.

    // The thread that holds the turn, or null while none does.
    private @Nullable Thread runner;

    // Whether a task that will run the events waits in the pool. No thread holds the turn then,
    // and none can take it.
    private boolean turnQueued;

    // Set once the session has ended and left the session table: deliveries pass it by, and a
    // CONNECT that comes to it goes to the table again.
    private boolean ended;

    // What only the thread that holds the turn touches, from here on.

    // How many deliveries of retained messages the events of the current turn have queued, which
    // end the turn once they reach RETAINED_PER_HOLD (see run).
    private long retainedThisTurn;

    // The deliveries of shared subscriptions that the actor hands on to members, in their order:
    // those that the session lets go of (see handOff), and publications of its client that found
    // the members of their shared subscription changing in every round (see share). One that had
    // room within the memory's limit keeps it until it goes on, and each leaves as it goes on or
    // goes, so that nothing holds it on the heap beyond its room (see passOnShared).
    private final ArrayDeque<Delivery> passing = new ArrayDeque<>();

    // Whether the event that hands the deliveries in `passing` on waits among the events, ahead
    // of the others, for a later turn (see passLater).
    private boolean passingDue;

    // The received packet whose event runs now, while it runs. A SUBSCRIBE that goes on in later
    // turns takes it along, and the answer's room goes back once the last part has answered (see
    // Subscribing). An AUTH that goes to a step of a re-authentication leaves the room to the
    // step's result (see answerLater).
    private @Nullable Received handling;

    // The acceptances of the CONNECTs that wait to take the session over, in the order that they
    // came, while the session's connection reads the input that has arrived on it, and that
    // connection; null while none waits (see takeOverAfterInput).
    private final ArrayDeque<Runnable> takeOvers = new ArrayDeque<>();

    private @Nullable Connection takeOversAwait;

    Session(Routing routing, String clientId, MqttVersion version) {
        this.routing = routing;
        settings = routing.settings;
        this.clientId = clientId;
        this.version = version;
        atMostOnceQueue = new DeliveryQueue(
                settings.maxQueuedAtMostOnce(),
                settings.maxQueuedAtMostOnceBytes()
        );
        acknowledgedQueue = new DeliveryQueue(settings.maxQueued(), settings.maxQueuedBytes());
        retainedRoom = new Room(settings.maxRetained(), settings.maxRetainedBytes());
    }

    // Whether the session outlives its connection: Clean Session 0 in MQTT 3.1.1, or a
    // positive Session Expiry Interval in MQTT 5.0.
    boolean kept() {
        return expiry > 0;
    }

    // Whether the session has lost its connection for longer than its expiry, so that the
    // broker must discard it [MQTT-4.1.0-2].
    boolean expired(long now) {
        long seconds = expiry;
        return connection == null
                && seconds > 0
                && seconds != NEVER
                && now - detachedAt >= seconds * 1_000_000_000L;
    }

    // Whether the session has ended and left the session table.
    synchronized boolean hasEnded() {
        return ended;
    }

    // Whether no thread runs the session's events and none is to. What only the actor touches
    // is then as the last turn left it, which handed it over as it let go of the turn under the
    // inbox, and it stays so while the caller holds the inbox, which taking the turn needs.
    synchronized boolean idle() {
        return runner == null && !turnQueued && events.isEmpty();
    }

    // Whether the session is idle and has nothing for its client: no delivery or retained
    // message waits to go out, and none that went out awaits the client's answer. As the
    // session is idle, reading its window, which only the actor touches, is safe here.
    synchronized boolean settled() {
        return idle()
                && atMostOnceQueue.deliveries.isEmpty()
                && acknowledgedQueue.deliveries.isEmpty()
                && cursors.isEmpty()
                && inflight.isEmpty()
                && deferred.isEmpty();
    }

    // How many deliveries wait for the client: in the queues, and as the retained messages that
    // the cursors of new subscriptions still hold. Read without the inbox, which the counts are
    // written under, so that the application's threads, virtual ones among them, take no lock
    // that the broker's threads wait for: each count is as it was a moment ago.
    int queued() {
        return atMostOnceQueue.count + acknowledgedQueue.count + retainedRoom.count;
    }

    // The subscriptions of the session, each with the QoS that the broker granted, in the order
    // that the client made them. Read without the inbox, as queued() is: a change replaces the
    // map of subscriptions as a whole, which is never changed once set.
    List<Packet.Subscription> subscriptions() {
        Map<String, Subscribed> current = subscriptions;
        var made = new ArrayList<Packet.Subscription>(current.size());
        for (Subscribed subscribed : current.values()) {
            made.add(subscribed.subscription());
        }
        return made;
    }

    // Posts `event`, which the actor runs after those posted before. If the turn is free, the
    // calling thread takes it and runs up to `inPlace` events here, and a pool thread runs the
    // rest, or all of them for ELSEWHERE. While the turn is taken, also by the calling thread,
    // the event is only queued.
    void post(Runnable event, int inPlace) {
        boolean claimed;
        synchronized (this) {
            events.addLast(event);
            claimed = claimTurn(inPlace);
        }
        if (claimed) {
            start(inPlace);
        }
    }

    // Posts a packet that `from` received at `at` by the broker's clock, as post() does for a
    // connection's reader, which reserved room for its response if `answered`. The selector
    // pauses reads while received packets fill their limits.
    boolean receive(Connection from, Packet packet, boolean answered, int bytes, long at) {
        var event = new Received(from, packet, answered, bytes, at);
        boolean unacknowledged = !answered
                && (packet instanceof Packet.Publish || packet instanceof Packet.AliasPublish);
        int limit = unacknowledged ? UNACKNOWLEDGED_COUNT : RECEIVED_COUNT;
        boolean claimed;
        synchronized (this) {
            if (receivedCount >= limit
                    || (receivedCount > 0 && bytes > RECEIVED_BYTES - receivedBytes)) {
                waitingReader = from;
                return false;
            }
            events.addLast(event);
            receivedCount++;
            receivedBytes += bytes;
            claimed = claimTurn(ELSEWHERE);
        }
        if (claimed) {
            start(ELSEWHERE);
        }
        return true;
    }

    // Asks the actor to send what waits, as post() does with a drain for the pool.
    void requestDrain() {
        boolean claimed;
        synchronized (this) {
            queueDrain();
            claimed = claimTurn(ELSEWHERE);
        }
        if (claimed) {
            start(ELSEWHERE);
        }
    }

    // Queues a drain behind the events posted so far, unless one waits already. Called under the
    // inbox.
    private void queueDrain() {
        if (!drainDue) {
            drainDue = true;
            events.addLast(drainEvent);
        }
    }

    // Whether the turn is free. Called under the inbox.
    private boolean turnFree() {
        return runner == null && !turnQueued;
    }

    // Takes the turn if it is free: for the calling thread when it runs events in place, and
    // else for a task of the pool. Returns whether it took the turn, which the caller then
    // starts outside the inbox. Called under the inbox.
    private boolean claimTurn(int inPlace) {
        if (!turnFree()) {
            return false;
        }
        if (inPlace > 0) {
            runner = Thread.currentThread();
        } else {
            turnQueued = true;
        }
        return true;
    }

    // Starts the turn that the calling thread has just claimed with the same `inPlace`: runs
    // it here, or submits the task that runs it to the pool.
    private void start(int inPlace) {
        if (inPlace > 0) {
            run(inPlace);
        } else {
            submitTurn();
        }
    }

    private void submitTurn() {
        try {
            routing.actors.execute(this::runQueued);
        } catch (RejectedExecutionException failure) {
            if (!routing.closed) {
                throw failure;
            }
            // A reserved turn can reach the executor after shutdown. Drain its queued
            // cleanup on the submitting thread.
            runQueued();
        }
    }

    // The task that waits in the pool for a queued turn: the thread that runs it holds the turn
    // from here on.
    private void runQueued() {
        synchronized (this) {
            turnQueued = false;
            runner = Thread.currentThread();
        }
        run(TURN_EVENTS);
    }

    // Runs the events while the calling thread holds the turn: at most `budget` of them, or fewer
    // once they have queued RETAINED_PER_HOLD deliveries of retained messages, or once one has
    // left deliveries to members of shared subscriptions for a later turn (see passLater), after
    // which it hands the rest over to the pool, and lets go of the turn once none is left. A
    // broker that has closed has its events run to their end here.
    private void run(int budget) {
        retainedThisTurn = 0;
        for (int ran = 0; ran < budget || routing.closed; ran++) {
            Runnable next;
            Connection reader = null;
            synchronized (this) {
                next = events.pollFirst();
                if (next == null) {
                    runner = null;
                    return;
                }
                if (next == drainEvent) {
                    drainDue = false;
                } else if (next == passingEvent) {
                    passingDue = false;
                } else if (next instanceof Received taken) {
                    receivedCount--;
                    receivedBytes -= taken.bytes;
                    if (waitingReader != null) {
                        reader = waitingReader;
                        waitingReader = null;
                    }
                }
            }
            if (reader != null) {
                // The reader fills the inbox again while this turn goes on.
                reader.wakeNow();
            }
            perform(next);
            if ((retainedThisTurn >= RETAINED_PER_HOLD || passingDue) && !routing.closed) {
                break;
            }
        }
        synchronized (this) {
            runner = null;
            if (events.isEmpty()) {
                return;
            }
            turnQueued = true;
        }
        submitTurn();
    }

    private void perform(Runnable event) {
        try {
            event.run();
        } catch (Throwable failure) {
            // One event's failure must not stop the session's others.
            log.warn("Broker on port {} failed to handle an event of client {}",
                    routing.port, clientId, failure);
        }
    }

    // Handles a packet that `from` received, while `from` is still the session's connection;
    // one from a connection that the session has left goes unhandled. A packet that breaks the
    // protocol ends the connection, as one that cannot be read does. The room for the answer goes
    // back once the packet has been handled, or, for a SUBSCRIBE that goes on in later turns,
    // once its last part has answered.
    private void handle(Received received) {
        Connection from = received.from;
        handling = received;
        try {
            if (connection == from && !from.isEnded()) {
                settings.beforeHandle().accept(received.packet);
                from.client.process(this, received.packet, received.at);
            }
        } catch (Throwable failure) {
            from.failed("packet handling", failure);
        } finally {
            boolean goesOn = handling != received;
            handling = null;
            if (received.answered && !goesOn) {
                from.responseSettled();
            }
        }
    }

    // Leaves the room that the reader reserved for the answer to the packet that the actor
    // handles now with whoever answers it later, as the step of a re-authentication does for
    // an AUTH: the room goes back with that answer (see Connection.responseSettled), not with
    // the end of the packet's event. Runs on the actor, while it handles the packet.
    void answerLater() {
        handling = null;
    }

    // Keeps the Will of the connection that just ended until `delay` seconds have passed since
    // the session lost it, or until the session ends if that comes first [MQTT-3.1.2-8]. Called
    // after the detachment from which both count, before the timer is set.
    void awaitWill(Packet.Will lastWill, long delay) {
        will = lastWill;
        willDelay = delay;
    }

    // Whether a Will waits with the session and its delay has passed by `now`, so that a
    // connection that continues the session comes too late to cancel it [MQTT-3.1.3-9].
    boolean willDue(long now) {
        return will != null && now - detachedAt >= willDelay * 1_000_000_000L;
    }

    // Takes the Will that waits with the session, to publish it; null when none waits.
    Packet.@Nullable Will takeWill() {
        Packet.Will waiting = will;
        will = null;
        return waiting;
    }

    // Drops the Will that waits with the session, if any, as a connection that continues the
    // session within the delay does [MQTT-3.1.3-9].
    void cancelWill() {
        will = null;
    }

    // Sets the session's timer anew if no connection has the session: it comes when the delay of
    // the Will that waits or the session's expiry passes, whichever is earlier. Both count from
    // the detachment, so a timer set late still comes on time.
    //
    // The broker decides from the time whether the Will goes out and the session ends: when a
    // connection continues the session, when the session ends, and when the timer comes. The
    // timer only makes sure that someone looks once the time has come, so a timer that comes
    // late, or after its cancellation, changes nothing. Runs on the actor.
    void armTimer() {
        cancelTimer();
        if (connection != null || ended || !kept()) {
            return;
        }
        Packet.Will waiting = will;
        long seconds = expiry;
        if (waiting == null && seconds == NEVER) {
            return;
        }
        // Seconds from the detachment. A Session Expiry Interval of NEVER is at least any delay.
        long due = (waiting == null) ? seconds : Math.min(willDelay, seconds);
        try {
            long left = due * 1_000_000_000L - (settings.scheduler().nanoTime() - detachedAt);
            timer = settings.scheduler().schedule(
                    Duration.ofNanos(Math.max(left, 0)),
                    this::timeUp
            );
        } catch (RuntimeException failure) {
            // Publishing the Will early beats never publishing it. The session lasts until a
            // connection for it finds it expired.
            log.warn("Broker on port {} could not set the timer of client {}",
                    routing.port, clientId, failure);
            if (waiting != null) {
                will = null;
                routing.publishWill(waiting, this);
            }
        }
    }

    private void cancelTimer() {
        Timer.Cancellable set = timer;
        timer = null;
        if (set == null) {
            return;
        }
        try {
            set.cancel();
        } catch (Throwable failure) {
            // A failing injected timer must not keep the session from ending.
            log.warn("Cancelling the timer of client {} on port {} failed",
                    clientId, routing.port, failure);
        }
    }

    // The session's timer, which only posts, so that the shared timer thread, which the other
    // timers of the brokers share, waits for no session.
    private void timeUp() {
        try {
            post(this::checkExpiry, ELSEWHERE);
        } catch (Throwable failure) {
            log.warn("Broker on port {} failed to look at the session of client {}",
                    routing.port, clientId, failure);
        }
    }

    // Ends the session if its expiry has passed, which publishes its Will, and otherwise
    // publishes a Will whose delay has passed and sets the timer again for the expiry.
    private void checkExpiry() {
        long now = settings.scheduler().nanoTime();
        if (expired(now)) {
            discard();
        } else if (willDue(now)) {
            Packet.Will due = requireNonNull(takeWill());
            armTimer();
            routing.publishWill(due, this);
        }
    }

    // Delivers `publication` from `publisher` for the subscriptions that match it.
    // Overlapping subscriptions share one copy at their highest QoS [MQTT-3.3.4-2], which
    // carries the Subscription Identifiers of them all [MQTT-3.3.4-4]. A retained publication
    // takes a second copy when only some of them keep its retain flag, so that each
    // subscription gets the flag it asked for [MQTT-3.3.1-12] [MQTT-3.3.1-13]; each copy then
    // carries the identifiers of the subscriptions that receive it [MQTT-3.3.4-5].
    //
    // The subscriptions are matched without the inbox and checked under it: a change made
    // meanwhile, such as an UNSUBSCRIBE, has the publication matched again, so that none goes to
    // a subscription once the client has learned that it ended [MQTT-3.10.4-2]. That second
    // match is made under the inbox, where the subscriptions cannot change, so that a client
    // that changes them without pause cannot keep a publisher matching. Called by the
    // publisher's actor, which drains the session here if it can take its turn, or holds it as
    // the publisher's own; otherwise the actor that holds the turn drains it.
    void deliverMatching(
            Packet.Publish publication,
            PublicationMemory room,
            Session publisher,
            long received
    ) {
        // A session without a connection takes no QoS 0 delivery, and one that ends with its
        // connection takes none at all (see admit), so it is passed over before its
        // subscriptions are matched. A connection that attaches meanwhile comes as late for the
        // publication as one that attaches just after it.
        if (connection == null && (publication.qos() == Qos.AT_MOST_ONCE || !kept())) {
            return;
        }
        Map<String, Subscribed> matchedOn = subscriptions;
        MqttVersion sized = version;
        List<Delivery> deliveries = deliveries(
                publication,
                room,
                publisher,
                received,
                matchedOn,
                sized
        );
        if (deliveries.isEmpty()) {
            return;
        }
        boolean claimed = false;
        synchronized (this) {
            if (subscriptions != matchedOn || version != sized) {
                deliveries = deliveries(
                        publication,
                        room,
                        publisher,
                        received,
                        subscriptions,
                        version
                );
            }
            if (ended || deliveries.isEmpty()) {
                return;
            }
            boolean here = turnFree() || runner == Thread.currentThread();
            boolean waits = false;
            for (Delivery delivery : deliveries) {
                waits |= admit(delivery, received, here) == Admission.SENDS;
            }
            if (!waits) {
                return;
            }
            if (!here) {
                // The thread that holds the turn drains the session.
                queueDrain();
                return;
            }
            if (turnFree()) {
                queueDrain();
                claimed = claimTurn(ALONE);
            }
        }
        if (claimed) {
            run(ALONE);
        } else {
            // This thread holds the turn already, as for the publisher's own session.
            drain();
        }
    }

    // The deliveries of `publication` from `publisher` that `matchedOn`, the subscriptions of the
    // session, call for, sized for `sized`: none if no subscription matches.
    private List<Delivery> deliveries(
            Packet.Publish publication,
            PublicationMemory room,
            Session publisher,
            long received,
            Map<String, Subscribed> matchedOn,
            MqttVersion sized
    ) {
        // The highest QoS granted by the matching subscriptions with Retain As Published, and by
        // the other matching subscriptions; -1 while none matches. Their identifiers repeat one
        // that several of them have, as MQTT 5.0 section 3.3.4 describes.
        int asPublished = -1;
        int cleared = -1;
        List<Integer> asPublishedIdentifiers = List.of();
        List<Integer> clearedIdentifiers = List.of();
        for (Subscribed subscribed : matchedOn.values()) {
            // A shared subscription hands the publication to one of its members on its own (see
            // deliverShared), so the session's own matching passes it by. Its filter as written
            // starts with `$share/`, and so matches no topic that an ordinary subscription brings
            // the session here for: none of those can select a topic that starts with `$share/`.
            if (subscribed.shared() != null) {
                continue;
            }
            Packet.Subscription subscription = subscribed.subscription();
            // No Local withholds a client's own publications [MQTT-3.8.3-3].
            boolean withheld = subscription.noLocal() && publisher == this;
            if (withheld || !subscription.filter().matches(publication.topic())) {
                continue;
            }
            int level = subscription.qos().level();
            if (subscription.retainAsPublished()) {
                asPublished = Math.max(asPublished, level);
                asPublishedIdentifiers = withIdentifier(asPublishedIdentifiers, subscribed);
            } else {
                cleared = Math.max(cleared, level);
                clearedIdentifiers = withIdentifier(clearedIdentifiers, subscribed);
            }
        }
        int published = publication.qos().level();
        if (publication.retain() && asPublished >= 0 && cleared >= 0) {
            return List.of(
                    new Delivery(
                            publication,
                            room,
                            received,
                            Qos.of(Math.min(asPublished, published)),
                            true,
                            asPublishedIdentifiers,
                            sized,
                            null
                    ),
                    new Delivery(
                            publication,
                            room,
                            received,
                            Qos.of(Math.min(cleared, published)),
                            false,
                            clearedIdentifiers,
                            sized,
                            null
                    )
            );
        }
        if (asPublished < 0 && cleared < 0) {
            return List.of();
        }
        Qos qos = Qos.of(Math.min(Math.max(asPublished, cleared), published));
        var identifiers = new ArrayList<>(asPublishedIdentifiers);
        identifiers.addAll(clearedIdentifiers);
        boolean retain = publication.retain() && asPublished >= 0;
        return List.of(
                new Delivery(
                        publication,
                        room,
                        received,
                        qos,
                        retain,
                        identifiers,
                        sized,
                        null
                )
        );
    }

    // `identifiers` with the identifier of `subscribed`, if it has one. The list is created for
    // the first identifier, so that a session without them allocates none.
    private static List<Integer> withIdentifier(List<Integer> identifiers, Subscribed subscribed) {
        if (subscribed.identifier() == 0) {
            return identifiers;
        }
        List<Integer> added = identifiers.isEmpty() ? new ArrayList<>() : identifiers;
        added.add(subscribed.identifier());
        return added;
    }

    // Takes `publication` for `shared`, a shared subscription that chose this session among its
    // members, unless the session declines it, and returns whether the session took it. The
    // session declines what it cannot queue: a publication for a shared subscription that it has
    // left meanwhile, by an UNSUBSCRIBE or as it ended, so that none goes to a subscription once
    // the client has learned that it ended [MQTT-3.10.4-2] while the shared subscription hands it
    // to another member; and a delivery that admit() turns away before the queue, as at QoS 0
    // without a connection or once the session's expiry has passed by `now`, or one larger than
    // the client takes, which another member may take (MQTT 5.0 section 3.1.2.11.4). Once the
    // delivery has come to the queue, where it waits, also for the session's next connection, or
    // where the session's limits or the delivery's lifetime have it go, the session has taken it,
    // and no other member gets it. So has one that could never fit through the session's send
    // window, which admit() drops at once: that limit is the broker's, and other members could
    // take such a delivery only as their versions or Subscription Identifiers make it a little
    // smaller. Called by the actor that hands the publication over, which drains the session
    // here as a publisher's actor does in deliverMatching().
    boolean deliverShared(
            Packet.Publish publication,
            PublicationMemory room,
            long received,
            long now,
            SharedSubscription shared
    ) {
        boolean claimed = false;
        synchronized (this) {
            Subscribed subscribed = subscriptions.get(shared.name);
            if (ended || subscribed == null || subscribed.shared() != shared) {
                return false;
            }
            Delivery delivery = sharedDelivery(publication, room, received, subscribed, version);
            boolean here = turnFree() || runner == Thread.currentThread();
            Admission admission = admit(delivery, now, here);
            if (admission == Admission.DECLINED) {
                return false;
            }
            if (admission != Admission.SENDS) {
                return true;
            }
            if (!here) {
                // The thread that holds the turn drains the session.
                queueDrain();
                return true;
            }
            if (turnFree()) {
                queueDrain();
                claimed = claimTurn(ALONE);
            }
        }
        if (claimed) {
            run(ALONE);
        } else {
            // This thread holds the turn already, as for the publisher's own session.
            drain();
        }
        return true;
    }

    // The delivery of `publication` for `subscribed`, a shared subscription of the session, sized
    // for `sized`: at the lower of the publication's QoS and the one granted [MQTT-4.8.2-3], with
    // the publisher's retain flag only if the subscription keeps it [MQTT-3.3.1-12], and with
    // the subscription's own Subscription Identifier alone (MQTT 5.0 section 3.3.4).
    private static Delivery sharedDelivery(
            Packet.Publish publication,
            PublicationMemory room,
            long received,
            Subscribed subscribed,
            MqttVersion sized
    ) {
        Packet.Subscription subscription = subscribed.subscription();
        return new Delivery(
                publication,
                room,
                received,
                Qos.of(Math.min(subscription.qos().level(), publication.qos().level())),
                publication.retain() && subscription.retainAsPublished(),
                withIdentifier(List.of(), subscribed),
                sized,
                subscribed.shared()
        );
    }

    // Queues `delivery` behind what waits, unless the session goes without it, and returns what
    // became of it. The queue's limits and the memory's apply to what still waits once the drain
    // that `drainsNext` promises has sent what it can; without that promise they apply at once
    // if the session has no connection or the queue is full. Called under the inbox.
    private Admission admit(Delivery delivery, long now, boolean drainsNext) {
        Connection peer = connection;
        boolean online = peer != null && !peer.isEnded();
        // Only acknowledged deliveries wait for a session's next connection, and only while the
        // session lasts by `now`: the time at which the broker received a publication that the
        // publisher's actor hands over as it routes it, and the clock for one that goes on later
        // (see passOnShared), as one that another member hands on or one that waited for a later
        // turn, which may have come to the broker before this session's expiry passed while its
        // timer has not come yet. A publication that the publisher's actor hands over reads no
        // clock here: that costs a delivery that waits for a session without a connection a
        // noticeable part of its time.
        if (!online && (!kept()
                || delivery.qos == Qos.AT_MOST_ONCE
                || expired(now))) {
            return Admission.DECLINED;
        }
        // A connected client that takes no packet this large loses this delivery before it
        // takes room in the queue.
        if (peer != null && online && tooLargeFor(peer, delivery)) {
            return Admission.DECLINED;
        }
        // A frame that can never fit must not block the head indefinitely, so it goes alone.
        if (neverFits(delivery)) {
            dropped(delivery.qos, "it is larger than the send window");
            return Admission.DROPPED;
        }
        DeliveryQueue queue = queueOf(delivery);
        delivery.order = nextOrder++;
        queue.add(delivery);
        if (!online) {
            // Nothing sends for a session without a connection, so the delivery waits from
            // now on.
            trim(queue);
        } else if (!drainsNext && queue.overflows()) {
            // The thread that has the session's turn sends what it can soon, and what waits
            // then takes its room. A queue that is full cannot leave it at that: its limits
            // have something go now, and which one depends on whether the memory has room
            // for what came, so what came waits from now on.
            trim(queue);
        }
        return online ? Admission.SENDS : Admission.WAITS;
    }

    // Takes room in the broker's memory for `delivery` within its limit: for itself, and for its
    // publication unless deliveries of it hold that within the limit already. Returns false when
    // the memory has none. Called under the inbox.
    private boolean takeRoom(Delivery delivery) {
        MemoryBudget memory = routing.memory;
        if (!memory.take(delivery.ownBytes)) {
            return false;
        }
        if (!delivery.memory.hold(memory)) {
            memory.give(delivery.ownBytes);
            return false;
        }
        delivery.hasRoom = true;
        withRoom++;
        return true;
    }

    // Takes room in the broker's memory for `delivery` whatever the memory has left, which the
    // delivery then has as room taken so (see giveRoom). Called under the inbox.
    private void takeRoomAnyway(Delivery delivery) {
        MemoryBudget memory = routing.memory;
        memory.takeAnyway(delivery.ownBytes);
        delivery.memory.holdAnyway(memory);
        delivery.hasRoom = true;
        delivery.roomTakenAnyway = true;
        withRoom++;
    }

    // Gives the room of `delivery` in the broker's memory back. Room that it took whatever the
    // memory had left goes back to the memory's shared count, past the room that this thread
    // keeps, both its own and its publication's, which it held apart from the deliveries that
    // hold that publication within the limit (see PublicationMemory): it lets nothing else past
    // the limit once the delivery has let go of it. Called under the inbox.
    private void giveRoom(Delivery delivery) {
        MemoryBudget memory = routing.memory;
        delivery.hasRoom = false;
        withRoom--;
        if (delivery.roomTakenAnyway) {
            delivery.roomTakenAnyway = false;
            delivery.memory.releaseAnyway(memory);
            memory.giveShared(delivery.ownBytes);
        } else {
            delivery.memory.release(memory);
            memory.give(delivery.ownBytes);
        }
    }

    // Drops `delivery`, which has just left its queue, for `cause`. Called under the inbox.
    private void drop(Delivery delivery, String cause) {
        if (delivery.hasRoom) {
            giveRoom(delivery);
        }
        dropped(delivery.qos, cause);
    }

    // Sees to the deliveries of `queue` that have come to wait since the last time: those
    // that are still there once what could go out has gone, which stand at its end in the
    // order they came and are the ones without room in the broker's memory. One whose lifetime
    // has passed by now goes at once, as it would go without being sent [MQTT-3.3.2-5], before
    // it takes room or has any other go for it: such a delivery has a Message Expiry Interval
    // of 0, comes from a publisher whose actor was slow to route it, or expired on its way from
    // another member of a shared subscription (see passOnShared). Each other one takes its room
    // there first. Without room, the session's oldest deliveries of the kind make room for the new
    // one; they stay if they could not make enough, and the session then goes without the new
    // one alone, as it does when none waits. Only then do the queue's own limits apply to a
    // delivery that has its room: the oldest go until the queue holds its limits again, so
    // that a client that falls behind gets the newest ones. In this order the queue gives up
    // nothing for a delivery that the memory then refuses. One larger than the whole queue
    // would never fit, so it goes alone rather than with the older ones. Deliveries in the
    // connection's send queue or in flight are on their way and stay. Called under the inbox.
    private void trim(DeliveryQueue queue) {
        int arrived = queue.deliveries.size() - queue.withRoom;
        if (arrived == 0) {
            return;
        }
        // They leave the queue for the moment, so that what the queue holds is what has room,
        // oldest first, and come back in their order as they get theirs.
        var waiting = new Delivery[arrived];
        for (int index = arrived - 1; index >= 0; index--) {
            waiting[index] = queue.deliveries.removeLast();
            queue.left(waiting[index]);
        }
        // The clock now, which only a delivery with a lifetime needs: most publications have none,
        // and reading the clock is a noticeable part of what a delivery that comes to wait for a
        // session without a connection costs.
        long now = 0;
        for (Delivery delivery : waiting) {
            if (delivery.hasLifetime()) {
                now = settings.scheduler().nanoTime();
                break;
            }
        }
        for (Delivery delivery : waiting) {
            if (delivery.expired(now)) {
                continue;
            }
            if (delivery.memoryBytes > queue.maxBytes) {
                dropped(delivery.qos, "it is larger than the delivery queue");
                continue;
            }
            if (!makeRoom(queue, delivery)) {
                continue;
            }
            queue.add(delivery);
            while (queue.overflows()) {
                drop(queue.removeOldest(), "its delivery queue is full");
            }
        }
    }

    // Takes room for `delivery`, which is to wait in `queue`, at the cost of the queue's
    // oldest deliveries if need be. Returns false if the session goes without `delivery`, and
    // then none of the others has gone for it.
    private boolean makeRoom(DeliveryQueue queue, Delivery delivery) {
        if (takeRoom(delivery)) {
            return true;
        }
        int oldest = oldestThatMakeRoom(queue, delivery);
        if (oldest < 0 || !handOver(queue, oldest, delivery)) {
            dropped(delivery.qos, MEMORY_USED_UP);
            return false;
        }
        return true;
    }

    // Has the `oldest` oldest deliveries of `queue` hand their room in the broker's memory
    // over to `delivery`, and takes them out of the queue: as many as the count before found
    // to make enough room. That count was of its moment. Other sessions take room and come to
    // hold publications meanwhile, so the room is made sure of before any delivery goes, and
    // none goes unless `delivery` stays. Returns false if the room is not to be had now, and
    // then nothing has changed.
    //
    // The new delivery joins the holders of its publication if there are any, and then needs
    // room for itself alone. Each of the oldest brings what it holds itself, and the room of
    // its publication if it lets go of that as the last holder: the session keeps this room
    // in hand instead of giving it back to the memory, where another session could take it
    // first. What is still missing comes from the memory in one piece. If the memory has not
    // got it, the publications get their holders back with the room in hand, which cannot
    // fail. Called under the inbox.
    private boolean handOver(DeliveryQueue queue, int oldest, Delivery delivery) {
        settings.beforeHandOver().accept(clientId);
        MemoryBudget memory = routing.memory;
        boolean joined = delivery.memory.holdIfHeld();
        long needed = delivery.ownBytes + (joined ? 0 : delivery.memory.bytes());
        // The publications that the oldest deliveries let go of as their last holders, each
        // at the place of its delivery among them.
        var released = new @Nullable PublicationMemory[oldest];
        long inHand = 0;
        Iterator<Delivery> oldestFirst = queue.deliveries.iterator();
        for (int index = 0; index < oldest; index++) {
            Delivery waiting = oldestFirst.next();
            inHand += waiting.ownBytes;
            if (waiting.memory.letGoAsLast()) {
                released[index] = waiting.memory;
                inHand += waiting.memory.bytes();
            }
        }
        long missing = needed - inHand;
        if (missing > 0 && !memory.take(missing)) {
            holdAgain(released);
            if (joined) {
                delivery.memory.release(memory);
            }
            return false;
        }
        for (int index = 0; index < oldest; index++) {
            Delivery gone = queue.removeOldest();
            gone.hasRoom = false;
            withRoom--;
            if (released[index] == null) {
                gone.memory.release(memory);
            }
            dropped(gone.qos, MEMORY_USED_UP);
        }
        if (!joined) {
            delivery.memory.holdWithRoom(memory);
        }
        if (missing < 0) {
            memory.give(-missing);
        }
        delivery.hasRoom = true;
        withRoom++;
        return true;
    }

    // Gives the publications in `released` their holders back, which let go of them as the
    // last ones and kept the room in hand for a hand-over that does not come about.
    private void holdAgain(@Nullable PublicationMemory[] released) {
        for (PublicationMemory publication : released) {
            if (publication != null) {
                publication.holdWithRoom(routing.memory);
            }
        }
    }

    // How many of the oldest deliveries of `queue`, all of which have room, must go for
    // `delivery` to find room in the broker's memory: none if it finds room as things are
    // now, and -1 if they do not make it, so that none of them goes in vain.
    //
    // A delivery gives back what it holds itself, and its publication's room only if no
    // other delivery holds that too: the room of a shared publication stays taken until the
    // last holder lets go. For the same reason `delivery` needs its publication's room only
    // if nothing holds it yet. A publication that two deliveries of this queue hold counts
    // for neither of them, which errs towards keeping what waits. Nor does the publication of
    // `delivery` count for a waiting delivery that holds it, as a session's delivery of the
    // publication for another of its subscriptions may: `delivery` joins the holders and so
    // keeps its room (see handOver).
    //
    // No further one goes once those before it count for as much in the queue as the new one
    // does. Without that, a session would give up many deliveries that give little back, as
    // those of shared publications do, for a single new one: all that waits for it, if the
    // one that gives enough back happens to be its newest.
    //
    // Other sessions take and give room meanwhile, so the answer is of this moment, and nothing
    // goes on the strength of it alone: handOver() makes sure of the room first. Called under
    // the inbox.
    private int oldestThatMakeRoom(DeliveryQueue queue, Delivery delivery) {
        long needed = delivery.ownBytes + (delivery.memory.held() ? 0 : delivery.memory.bytes());
        long missing = routing.memory.shortOf(needed);
        // What the queue counts is the most that its deliveries could give back.
        if (missing > queue.bytes) {
            return -1;
        }
        long given = 0;
        int count = 0;
        for (Delivery waiting : queue.deliveries) {
            if (missing <= 0) {
                break;
            }
            if (given >= delivery.memoryBytes) {
                return -1;
            }
            missing -= waiting.ownBytes;
            if (waiting.memory != delivery.memory && waiting.memory.heldOnce()) {
                missing -= waiting.memory.bytes();
            }
            given += waiting.memoryBytes;
            count++;
        }
        return (missing <= 0) ? count : -1;
    }

    // What a subscription to `filter` counts for against the subscription limits: the string of
    // its filter, the entry of the session in the index of subscriptions, and what the filter's
    // levels hold in the index at most, with two bytes for each character. Filters that share
    // levels share their nodes in the index, which this counts for each of them.
    static long sizeOf(TopicFilter filter) {
        String pattern = filter.pattern();
        return PublicationMemory.sizeOf(pattern)
                + INDEX_ENTRY_BYTES
                + TopicTree.levelsOf(pattern) * INDEX_LEVEL_BYTES
                + 2L * pattern.length();
    }

    // Makes or replaces the subscriptions of one SUBSCRIBE, which `requested` lists in its order,
    // and has `done` take for each of them whether it subscribes, to answer the client: one that
    // the subscription limits leave no room for subscribes to nothing; replacing a subscription
    // takes no room. Retain Handling 0 queues the retained messages that a subscription matches
    // for every SUBSCRIBE, 1 only for a new subscription, and 2, the only other value, never
    // [MQTT-3.3.1-9] [MQTT-3.3.1-10] [MQTT-3.3.1-11]; MQTT 3.1.1 uses 0. A shared subscription
    // queues none, and joins the broker's shared subscription of its name instead of the index.
    // They wait for the next drain, which follows SUBACK. Under the topic lock, a retained
    // publication either is among them or is delivered to the subscription, and the deliveries
    // after the subscription queue behind them. Runs on the actor, in the event of the received
    // SUBSCRIBE.
    //
    // MQTT has a SUBSCRIBE of several filters handled as a sequence of SUBSCRIBEs, and only the
    // end of that sequence matters to anyone else. So the subscriptions change at once rather
    // than filter by filter: a filter that the SUBSCRIBE lists more than once ends as its last
    // entry has it, while each entry that asks for its retained messages queues them, which the
    // filter's messages are matched once for. The work then grows with the filters of the
    // SUBSCRIBE and the subscriptions of the session, and not with their product. Copies of an
    // older entry beyond what the room for retained messages takes beside the newer ones would
    // go as soon as those came (see dropOldestRetained), so they are not made: they count as
    // dropped at once. The subscriptions take effect in parts, though, so that the topic lock
    // is let go between copies of many retained messages, of one filter or of several (see
    // RETAINED_PER_HOLD), and the cursors of each part take their room in the broker's memory
    // before the next part makes more.
    //
    // Different filters that each match many retained messages still cost the copies of each,
    // and a part that leaves more ends the actor's turn: the next part comes as the session's next
    // event, in a later turn (see Subscribing). The client's later packets wait for the SUBSCRIBE
    // as before, while the turns of other sessions come between its parts.
    void subscribe(List<Subscribed> requested, Consumer<boolean[]> done) {
        var subscribes = new boolean[requested.size()];
        Map<String, Subscribed> current = subscriptions;
        // What the SUBSCRIBE does to each filter, in the order in which it first lists them.
        var changes = new LinkedHashMap<String, Change>();
        int count = current.size();
        long bytes = subscriptionBytes;
        for (int index = 0; index < requested.size(); index++) {
            Subscribed subscribed = requested.get(index);
            Packet.Subscription subscription = subscribed.subscription();
            TopicFilter filter = subscription.filter();
            Change change = changes.get(filter.pattern());
            boolean exists = change != null || current.containsKey(filter.pattern());
            if (!exists) {
                long size = sizeOf(filter);
                if (count >= settings.maxSubscriptions()
                        || size > settings.maxSubscriptionBytes() - bytes) {
                    logRefusal(filter);
                    continue;
                }
                count++;
                bytes += size;
            }
            boolean sendsRetained = switch (subscription.retainHandling()) {
                case 0 -> true;
                case 1 -> !exists;
                default -> false;
            };
            // A shared subscription gets no retained messages as it is made or joined, whatever
            // its Retain Handling (MQTT 5.0 sections 3.8.4 and 4.8.2).
            if (SharedTopicFilter.isShared(filter)) {
                sendsRetained = false;
            }
            if (change == null) {
                change = new Change(subscribed, !exists);
                changes.put(filter.pattern(), change);
            } else {
                change.subscribed = subscribed;
            }
            if (sendsRetained) {
                change.retained.add(subscribed);
            }
            subscribes[index] = true;
        }
        new Subscribing(changes.values().iterator(), subscribes, done).next();
    }

    // Makes the next part of the SUBSCRIBE that `subscribing` makes (see subscribe), and counts
    // the deliveries of retained messages that it queues for the actor's turn. Runs on the actor.
    private void makePart(Subscribing subscribing) {
        // The session's number for the first cursor of the part.
        long firstOrder;
        long matchedCount = 0;
        synchronized (routing.retained) {
            var changed = new LinkedHashMap<>(subscriptions);
            var added = new ArrayList<TopicFilter>();
            // The new shared subscriptions of the part, which join the broker's shared
            // subscriptions of their names below, under the inbox.
            var joining = new ArrayList<Subscribed>();
            var queued = new ArrayList<Matched>();
            // The deliveries that copies not made would have had, by QoS level.
            var skipped = new long[3];
            long addedBytes = 0;
            while (subscribing.goesOn() && matchedCount < RETAINED_PER_HOLD) {
                Change change = subscribing.continuing;
                if (change != null) {
                    subscribing.continuing = null;
                } else {
                    change = subscribing.pending.next();
                    Subscribed subscribed = change.subscribed;
                    TopicFilter filter = subscribed.subscription().filter();
                    if (!SharedTopicFilter.isShared(filter)) {
                        changed.put(filter.pattern(), subscribed);
                        if (change.added) {
                            added.add(filter);
                        }
                    } else if (change.added) {
                        // It takes its place in the order made now, and its shared subscription
                        // as it joins below.
                        changed.put(filter.pattern(), subscribed);
                        joining.add(subscribed);
                    } else {
                        // Making it again changes its options alone: the session stays one
                        // member of the shared subscription (MQTT 5.0 section 4.8.2).
                        Subscribed made = requireNonNull(changed.get(filter.pattern()));
                        changed.put(
                                filter.pattern(),
                                subscribed.sharing(requireNonNull(made.shared()))
                        );
                    }
                    if (change.added) {
                        addedBytes += sizeOf(filter);
                    }
                }
                if (change.copied < change.retained.size()) {
                    TopicFilter filter = change.subscribed.subscription().filter();
                    List<RetainedMessages.Message> matched = routing.retained.matching(filter);
                    matchedCount += copies(change, matched, queued, skipped, matchedCount);
                    if (change.copied < change.retained.size()) {
                        subscribing.continuing = change;
                    }
                }
            }
            synchronized (this) {
                // Into the index before the table: should the index fail to take them, no
                // subscription stays that publications cannot find.
                for (TopicFilter filter : added) {
                    routing.subscribed(filter, this);
                }
                for (Subscribed subscribed : joining) {
                    TopicFilter filter = subscribed.subscription().filter();
                    SharedSubscription joined = routing.joined(
                            filter.pattern(),
                            SharedTopicFilter.parse(filter).orElseThrow(),
                            this
                    );
                    changed.put(filter.pattern(), subscribed.sharing(joined));
                }
                firstOrder = nextOrder;
                long storedBefore = routing.retained.nextPlace();
                for (Matched matched : queued) {
                    queueRetained(matched.subscribed(), matched.messages(), storedBefore);
                }
                for (int level = 0; level < skipped.length; level++) {
                    dropped(Qos.of(level), skipped[level], RETAINED_BEYOND_ROOM);
                }
                subscriptions = changed;
                subscriptionBytes += addedBytes;
            }
        }
        // A part that leaves more has queued RETAINED_PER_HOLD deliveries at least, which ends
        // the turn after this event.
        retainedThisTurn += matchedCount;
        // Outside the topic lock, which the retained messages and subscriptions of every client
        // wait for. The cursors of the part note the copies that they bring again first, whether
        // or not the room overflows now, so that the copies can go first whenever it does. The
        // session's limits on what its cursors hold apply now if they overflow, and the cursors of
        // a part take their room in the broker's memory before the next part makes more, so that
        // what the cursors hold besides their messages stays within that memory however many
        // entries the SUBSCRIBE lists. Otherwise the cursors take their room as the session sends
        // what it can, after SUBACK, so that a message that goes out at once needs none. If the
        // cursors that came find no room, a message goes alone, and only then do the oldest go
        // until the room holds its limits again: in this order the session gives up no older
        // message for one that the memory then refuses.
        synchronized (this) {
            noteSharedRetained(firstOrder);
            if (subscribing.goesOn() || retainedRoom.overflows()) {
                takeRoomForRetained();
                dropOldestRetained();
            }
        }
    }

    // Adds to `queued` copies of `matched`, the retained messages that the filter of `change`
    // matches now, for the entries of the change that ask for them, from the first one not yet
    // dealt with on: one copy at least, and more while the deliveries of the part, `count` before
    // these, stay below RETAINED_PER_HOLD. The next part goes on with the entries left, and
    // matches the filter again for them. At the first look at the change, the oldest entries
    // whose copies the room for retained messages could not hold beside those of the newer ones
    // are passed over, and their deliveries added to `skipped` by QoS level instead. Returns how
    // many deliveries the copies have.
    private long copies(
            Change change,
            List<RetainedMessages.Message> matched,
            List<Matched> queued,
            long[] skipped,
            long count
    ) {
        List<Subscribed> asking = change.retained;
        if (matched.isEmpty()) {
            change.copied = asking.size();
            return 0;
        }
        if (change.copied == 0) {
            long bytes = 0;
            // The messages by the QoS of their publications.
            var atLevel = new long[3];
            for (RetainedMessages.Message message : matched) {
                bytes += message.memory().bytes();
                atLevel[message.publication().qos().level()]++;
            }
            // One copy more than fits whole may still fit in part.
            long fit = 1 + Math.min(
                    retainedRoom.maxCount / matched.size(),
                    (bytes == 0) ? Long.MAX_VALUE : retainedRoom.maxBytes / bytes
            );
            var made = (int) Math.min(asking.size(), fit);
            int first = asking.size() - made;
            for (int index = 0; index < first; index++) {
                int granted = asking.get(index).subscription().qos().level();
                for (int level = 0; level < atLevel.length; level++) {
                    skipped[Math.min(granted, level)] += atLevel[level];
                }
            }
            change.copied = first;
        }
        long deliveries = 0;
        do {
            queued.add(new Matched(asking.get(change.copied), matched));
            change.copied++;
            deliveries += matched.size();
        } while (change.copied < asking.size() && count + deliveries < RETAINED_PER_HOLD);
        return deliveries;
    }

    // Logs that the subscription limits refused `filter`: the first time for the session as a
    // warning, because the client now misses what it asked for.
    private void logRefusal(TopicFilter filter) {
        if (!refusalLogged) {
            refusalLogged = true;
            log.warn("Broker on port {} refused the subscription of client {} to {}: its"
                    + " subscription limits are reached; later ones are logged at debug level",
                    routing.port, clientId, filter.pattern());
        } else {
            log.debug("Broker on port {} refused the subscription of client {} to {}: its"
                    + " subscription limits are reached", routing.port, clientId, filter.pattern());
        }
    }

    // Ends the subscriptions to the filters of one UNSUBSCRIBE, which `filters` lists in its
    // order, and returns for each of them whether a subscription to it ended: a filter that the
    // UNSUBSCRIBE lists again finds none, as in a sequence of UNSUBSCRIBEs. The retained messages
    // that still wait for them go too: the broker completes only the deliveries that it has
    // started [MQTT-3.10.4-3], and they have not started. As for a SUBSCRIBE, the subscriptions
    // change at once. Runs on the actor.
    boolean[] unsubscribe(List<TopicFilter> filters) {
        var ended = new boolean[filters.size()];
        synchronized (this) {
            Map<String, Subscribed> current = subscriptions;
            var gone = new HashSet<String>();
            for (int index = 0; index < filters.size(); index++) {
                String pattern = filters.get(index).pattern();
                ended[index] = current.containsKey(pattern) && gone.add(pattern);
            }
            if (gone.isEmpty()) {
                return ended;
            }
            dropRetained(gone);
            var changed = new LinkedHashMap<>(current);
            changed.keySet().removeAll(gone);
            subscriptions = changed;
            for (String pattern : gone) {
                Subscribed subscribed = requireNonNull(current.get(pattern));
                unindex(subscribed);
                subscriptionBytes -= sizeOf(subscribed.subscription().filter());
            }
        }
        return ended;
    }

    // Queues `matched`, the retained messages that match `subscribed`, which the client is
    // making or replacing. Each one arrives with RETAIN 1, whatever Retain As Published says, at
    // the lower of its QoS and the granted one ([MQTT-3.3.1-8] in MQTT 3.1.1). No Local does not
    // withhold the retained messages of the subscriber's own client: brokers differ here,
    // and Mosquitto and HiveMQ CE send them while EMQX withholds them.
    //
    // They take the window like every other delivery, but wait as one cursor in the queue,
    // which no delivery queue limit drops, so the subscription receives all of them, however
    // many it matches, unless more wait than the broker retains (see dropOldestRetained). A
    // cursor that still waits for the same filter stays: replacing the subscription must lose
    // none of its messages, while Retain Handling 0 sends the retained ones again
    // [MQTT-3.8.4-3]. The session's limits on what its cursors hold apply right after, once the
    // topic lock is free (see subscribe). `storedBefore` is the place in the order stored that
    // the next message takes now. Called under the topic lock and the inbox.
    private void queueRetained(
            Subscribed subscribed,
            List<RetainedMessages.Message> matched,
            long storedBefore
    ) {
        if (matched.isEmpty()) {
            return;
        }
        for (RetainedMessages.Message message : matched) {
            retainedRoom.add(message.memory().bytes());
        }
        Packet.Subscription subscription = subscribed.subscription();
        // They result from this subscription alone, and carry its identifier [MQTT-3.3.4-3].
        List<Integer> identifiers = subscribed.identifier() == 0
                ? List.of()
                : List.of(subscribed.identifier());
        cursors.addLast(new RetainedCursor(
                subscription,
                identifiers,
                matched,
                version,
                nextOrder++,
                storedBefore
        ));
    }

    // Drops retained messages that the cursors hold until their room holds its limits again.
    // First go, from the oldest cursor on, those that a later cursor holds as well: the client
    // receives each of them from the later one, so overlapping subscriptions, such as `#` and
    // `a/#`, give up the copies that they share before any message that one of them alone
    // holds. Then the oldest go. The newest cursor holds part of what the broker retains and
    // fits the room alone, so only older cursors lose any, which takes SUBSCRIBEs faster than
    // the client takes their retained messages. Called under the inbox.
    private void dropOldestRetained() {
        if (!retainedRoom.overflows()) {
            return;
        }
        if (notedRetained) {
            dropSharedRetained();
        }
        Iterator<RetainedCursor> oldest = cursors.iterator();
        while (retainedRoom.overflows() && oldest.hasNext()) {
            RetainedCursor cursor = oldest.next();
            while (retainedRoom.overflows() && cursor.hasNext()) {
                Qos qos = cursor.nextQos();
                pass(cursor);
                dropped(qos, RETAINED_BEYOND_ROOM);
            }
            if (!cursor.hasNext()) {
                oldest.remove();
                left(cursor);
            }
        }
    }

    // Drops, from the oldest cursor on, the retained messages that a later cursor holds as
    // well, by the notes of the cursors (see noteSharedRetained), while their room overflows.
    // A note whose later copies have all gone since, as with an UNSUBSCRIBE or for want of
    // memory, is forgotten instead, and its copy stays. Called under the inbox.
    private void dropSharedRetained() {
        // The cursors in their order, for those after each to be looked through.
        RetainedCursor[] queue = cursors.toArray(new RetainedCursor[0]);
        Iterator<RetainedCursor> oldest = cursors.iterator();
        for (int index = 0; index < queue.length - 1 && retainedRoom.overflows(); index++) {
            RetainedCursor cursor = oldest.next();
            int position = cursor.nextShared(0);
            while (position >= 0 && retainedRoom.overflows()) {
                RetainedMessages.Message message = cursor.at(position);
                if (heldAfter(queue, index, message)) {
                    Qos qos = cursor.qosOf(message);
                    if (cursor.dropAt(position)) {
                        giveRoom(message);
                    }
                    retainedRoom.remove(message.memory().bytes());
                    dropped(qos, RETAINED_BEYOND_ROOM);
                } else {
                    cursor.forgetShared(position);
                }
                position = cursor.nextShared(position + 1);
            }
            if (!cursor.hasNext()) {
                oldest.remove();
                left(cursor);
            }
        }
        // Through every cursor but the newest without room enough: no note is left before the
        // newest, and one in the newest has no later copy.
        if (retainedRoom.overflows()) {
            notedRetained = false;
        }
    }

    // Whether a cursor after the one at `index` of `queue`, the session's cursors in their
    // order, holds `message`. The newest comes first, as the one that most often brought the
    // message again.
    // Ceiling: a copy whose later holder came long before the newest cursor has each cursor in
    // between looked at by its places. A note of the holder with each note would save that.
    private static boolean heldAfter(
            RetainedCursor[] queue,
            int index,
            RetainedMessages.Message message
    ) {
        for (int later = queue.length - 1; later > index; later--) {
            RetainedCursor cursor = queue[later];
            if (cursor.mayHold(message) && cursor.positionOf(message) >= 0) {
                return true;
            }
        }
        return false;
    }

    // Notes the copies of retained messages that the cursors from `firstOrder` on, which came
    // with one part of a SUBSCRIBE, bring again, in the cursors that hold the earlier copies:
    // for each message that they bring, the copy of every one of them that holds it but the
    // newest, and the copy of the newest cursor before them that held it. That copy was the
    // newest one, and every older copy had its note already, so all copies of a message but the
    // newest have one, and they can go first when the cursors hold more than the broker retains
    // without a count of what waits (see dropSharedRetained). The cursors before them are
    // looked at newest first, each by the places of the messages in the order stored, from the
    // side that has fewer of them, until each message brought has found its last holder there,
    // or until a cursor was made before every message left to find was stored, as with new
    // versions of messages that the earlier cursors hold: none from there on holds those. A
    // note goes with its copy. Called under the inbox.
    private void noteSharedRetained(long firstOrder) {
        // The cursors that came, newest first.
        var arrived = new ArrayList<RetainedCursor>();
        Iterator<RetainedCursor> newest = cursors.descendingIterator();
        while (newest.hasNext()) {
            RetainedCursor cursor = newest.next();
            if (cursor.order < firstOrder) {
                break;
            }
            arrived.add(cursor);
        }
        if (arrived.isEmpty() || (arrived.size() == 1 && cursors.size() == 1)) {
            return;
        }
        RetainedMessages.Message[] brought = noteAmong(arrived);
        Iterator<RetainedCursor> before = cursors.descendingIterator();
        for (int skipped = 0; skipped < arrived.size(); skipped++) {
            before.next();
        }
        // Which messages brought have found their last holder before them, and the first that
        // has not.
        var found = new boolean[brought.length];
        int unfound = brought.length;
        int first = 0;
        while (unfound > 0 && before.hasNext()) {
            RetainedCursor cursor = before.next();
            // A cursor holds no message stored after it was made, and the cursors before it
            // were made no later.
            if (brought[first].place() >= cursor.storedBefore) {
                break;
            }
            if (!cursor.hasNext()) {
                continue;
            }
            // The messages brought whose places lie among those of the cursor's messages.
            int from = firstFrom(brought, cursor.firstPlace());
            int to = firstFrom(brought, cursor.lastPlace() + 1);
            if (to - from >= cursor.remainingCount()) {
                // Through the cursor's messages, alongside those brought.
                int index = from;
                int position = cursor.firstLeft();
                while (position >= 0 && index < to) {
                    long place = cursor.at(position).place();
                    while (index < to && brought[index].place() < place) {
                        index++;
                    }
                    if (index < to && brought[index].place() == place && !found[index]) {
                        noteShared(cursor, position);
                        found[index] = true;
                        unfound--;
                    }
                    position = cursor.nextLeft(position);
                }
            } else {
                // Each message brought, looked for among the cursor's messages.
                for (int index = from; index < to; index++) {
                    if (found[index]) {
                        continue;
                    }
                    int position = cursor.positionOf(brought[index]);
                    if (position >= 0) {
                        noteShared(cursor, position);
                        found[index] = true;
                        unfound--;
                    }
                }
            }
            while (unfound > 0 && found[first]) {
                first++;
            }
        }
    }

    // Notes that a later cursor holds the retained message at `position` of `cursor` as well.
    // Called under the inbox.
    private void noteShared(RetainedCursor cursor, int position) {
        cursor.noteShared(position);
        notedRetained = true;
    }

    // Notes, among `arrived`, the cursors that came last, newest first, the copies of each
    // message that they hold but that of the newest of them, and returns the messages that they
    // hold, each once, in the order stored.
    private RetainedMessages.Message[] noteAmong(List<RetainedCursor> arrived) {
        if (arrived.size() == 1) {
            return arrived.getFirst().left();
        }
        // A copy that one of them holds: the message, the index of the cursor among them, and
        // the position of the message in the cursor.
        record Held(RetainedMessages.Message message, int cursor, int position) {
        }
        var held = new ArrayList<Held>();
        for (int index = 0; index < arrived.size(); index++) {
            RetainedCursor cursor = arrived.get(index);
            int position = cursor.firstLeft();
            while (position >= 0) {
                held.add(new Held(cursor.at(position), index, position));
                position = cursor.nextLeft(position);
            }
        }
        // By place, and the copies of one message from the newest cursor on.
        Comparator<Held> byPlace = Comparator.comparingLong(each -> each.message().place());
        held.sort(byPlace.thenComparingInt(Held::cursor));
        var brought = new ArrayList<RetainedMessages.Message>();
        RetainedMessages.Message last = null;
        for (Held each : held) {
            if (each.message() == last) {
                noteShared(arrived.get(each.cursor()), each.position());
            } else {
                last = each.message();
                brought.add(last);
            }
        }
        return brought.toArray(new RetainedMessages.Message[0]);
    }

    // The index of the first of `messages`, which stand in the order stored, whose place there
    // is `place` or later, or their number if none is.
    private static int firstFrom(RetainedMessages.Message[] messages, long place) {
        int low = 0;
        int high = messages.length;
        while (low < high) {
            int middle = (low + high) >>> 1;
            if (messages[middle].place() < place) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        return low;
    }

    // Drops the retained messages that still wait for the filters whose patterns `patterns`
    // holds. Called under the inbox.
    private void dropRetained(Set<String> patterns) {
        Iterator<RetainedCursor> queued = cursors.iterator();
        while (queued.hasNext()) {
            RetainedCursor cursor = queued.next();
            if (patterns.contains(cursor.filter.pattern())) {
                queued.remove();
                retainedRoom.remove(cursor.remainingCount(), cursor.remainingBytes());
                cursor.eachWithRoom(this::giveRoom);
                left(cursor);
            }
        }
    }

    // Takes account of `cursor` having left the session's cursors, whichever way: it gives
    // back the room that it had for itself in the broker's memory, if it had waited. Called
    // under the inbox.
    private void left(RetainedCursor cursor) {
        long room = letGoOfOwnRoom(cursor);
        if (room > 0) {
            routing.memory.give(room);
        }
    }

    // Has `cursor`, which leaves the session's cursors, let go of the room that it had for
    // itself in the broker's memory, and returns that room for the caller to give back or to
    // hand on: none if the cursor had not waited. Called under the inbox.
    private long letGoOfOwnRoom(RetainedCursor cursor) {
        if (!cursor.hasRoom) {
            return 0;
        }
        cursor.hasRoom = false;
        cursorsWithRoom--;
        withRoom--;
        retainedWithRoom -= cursor.ownBytes;
        return cursor.ownBytes;
    }

    // Moves `cursor` past its next retained message, which goes out or is dropped: the message
    // leaves the retained room, and gives back the room that it had in the broker's memory if
    // it had waited. Called under the inbox, only while the cursor has a message left.
    private void pass(RetainedCursor cursor) {
        boolean hadRoom = cursor.nextHasRoom();
        RetainedMessages.Message message = cursor.advance();
        retainedRoom.remove(message.memory().bytes());
        if (hadRoom) {
            giveRoom(message);
        }
    }

    // Gives the room of `message`, which a cursor held, in the broker's memory back. Called
    // under the inbox.
    private void giveRoom(RetainedMessages.Message message) {
        withRoom--;
        retainedWithRoom -= message.memory().bytes();
        message.memory().release(routing.memory);
    }

    // Takes room in the broker's memory for the cursors that have none yet, and for the
    // retained messages that they hold: the cursors that came since the last time and still
    // wait once the session has sent what it could, which stand at the end in the order they
    // came. A cursor holds its messages whatever becomes of them in the store, so they are
    // memory that waits for the session like its deliveries, and so is the cursor itself.
    // Without room, the session's oldest waiting retained messages make room for a later one,
    // as its deliveries do for one another; they stay if they could not make enough, and the
    // session then goes without that one alone. A cursor takes its own room with the first
    // of its messages that finds room, so nothing older goes for a cursor whose messages then
    // find none: such a cursor leaves without having taken anything, while its subscription
    // stays. Called under the inbox.
    private void takeRoomForRetained() {
        int arrived = cursors.size() - cursorsWithRoom;
        if (arrived == 0) {
            return;
        }
        // They leave the queue for the moment, and each comes back as the queue's last one
        // while it and its messages take their room, so that the queue holds what has room,
        // oldest first, and what is without room finds the oldest ones before it.
        var waiting = new RetainedCursor[arrived];
        for (int index = arrived - 1; index >= 0; index--) {
            waiting[index] = cursors.removeLast();
        }
        for (RetainedCursor cursor : waiting) {
            cursors.addLast(cursor);
            RetainedMessages.Message message;
            while ((message = cursor.withoutRoom()) != null) {
                if (makeRoom(cursor, message)) {
                    cursor.roomTaken();
                } else {
                    Qos qos = cursor.qosOf(message);
                    cursor.dropWithoutRoom();
                    retainedRoom.remove(message.memory().bytes());
                    dropped(qos, MEMORY_USED_UP);
                }
            }
            // A cursor that lost every message has nothing to wait for. It has no room of its
            // own to give back: that comes with a message that finds room, and such a message
            // stays, or makes room for a later one of the cursor that does.
            if (!cursor.hasNext()) {
                cursors.removeLast();
            }
        }
    }

    // Takes room in the broker's memory for `message`, which waits in `cursor`, and for what
    // the cursor holds itself if it has none yet: both or neither. Returns false when the
    // memory has none. Called under the inbox.
    private boolean takeRoom(RetainedCursor cursor, RetainedMessages.Message message) {
        MemoryBudget memory = routing.memory;
        long own = cursor.hasRoom ? 0 : cursor.ownBytes;
        if (own > 0 && !memory.take(own)) {
            return false;
        }
        if (!message.memory().hold(memory)) {
            if (own > 0) {
                memory.give(own);
            }
            return false;
        }
        roomTaken(cursor, message);
        return true;
    }

    // Notes that `message` has its room in the broker's memory now, and with it `cursor`, in
    // which it waits, if that had none yet. Called under the inbox.
    private void roomTaken(RetainedCursor cursor, RetainedMessages.Message message) {
        if (!cursor.hasRoom) {
            cursor.hasRoom = true;
            cursorsWithRoom++;
            withRoom++;
            retainedWithRoom += cursor.ownBytes;
        }
        withRoom++;
        retainedWithRoom += message.memory().bytes();
    }

    // Takes room for `message`, which waits in `cursor`, the queue's last one, and with it
    // for the cursor itself if that has none yet, at the cost of the oldest retained messages
    // that wait with room if need be. The two count as one, so that no older message goes for
    // a cursor whose message then finds no room. Returns false if the session goes without
    // `message`, and then nothing older has gone for it.
    private boolean makeRoom(RetainedCursor cursor, RetainedMessages.Message message) {
        if (takeRoom(cursor, message)) {
            return true;
        }
        PublicationMemory memory = message.memory();
        long own = cursor.hasRoom ? 0 : cursor.ownBytes;
        int oldest = oldestRetainedThatMakeRoom(
                memory,
                own + (memory.held() ? 0 : memory.bytes()),
                own + memory.bytes()
        );
        return oldest >= 0 && handOver(oldest, cursor, message);
    }

    // Has the `oldest` oldest retained messages that wait with room hand their room in the
    // broker's memory over to `message`, which waits in `cursor`, and to the cursor itself if
    // it has none yet, and drops them. It makes sure of the room before any of them goes, as
    // handOver() does for deliveries, so that none goes unless `message` stays. A cursor that
    // loses its last message this way brings the room that it had for itself as well. Returns
    // false if the room is not to be had now, and then nothing has changed. Called under the
    // inbox.
    private boolean handOver(int oldest, RetainedCursor cursor, RetainedMessages.Message message) {
        settings.beforeHandOver().accept(clientId);
        MemoryBudget memory = routing.memory;
        PublicationMemory publication = message.memory();
        boolean joined = publication.holdIfHeld();
        long needed = (cursor.hasRoom ? 0 : cursor.ownBytes) + (joined ? 0 : publication.bytes());
        // The publications that the oldest messages' cursors let go of as their last holders,
        // each at the place of its message among them.
        var released = new @Nullable PublicationMemory[oldest];
        long inHand = 0;
        int index = 0;
        for (RetainedCursor waiting : cursors) {
            if (index == oldest) {
                break;
            }
            int left = waiting.remainingCount();
            int position = waiting.firstWithRoom();
            while (position >= 0 && index < oldest) {
                PublicationMemory held = waiting.at(position).memory();
                if (held.letGoAsLast()) {
                    released[index] = held;
                    inHand += held.bytes();
                }
                index++;
                left--;
                // The cursor whose message is taking its room keeps that message, so only
                // cursors that have waited lose their last one here.
                if (left == 0) {
                    inHand += waiting.ownBytes;
                }
                position = waiting.nextWithRoom(position);
            }
        }
        long missing = needed - inHand;
        if (missing > 0 && !memory.take(missing)) {
            holdAgain(released);
            if (joined) {
                publication.release(memory);
            }
            return false;
        }
        for (index = 0; index < oldest; index++) {
            // The oldest message that waits with room is the next one of the first cursor in
            // the queue, because the cursors take their room in the order in which their
            // messages go out.
            RetainedCursor first = cursors.getFirst();
            Qos qos = first.nextQos();
            RetainedMessages.Message gone = first.advance();
            retainedRoom.remove(gone.memory().bytes());
            withRoom--;
            retainedWithRoom -= gone.memory().bytes();
            if (released[index] == null) {
                gone.memory().release(memory);
            }
            dropped(qos, MEMORY_USED_UP);
            if (!first.hasNext()) {
                cursors.removeFirst();
                // The room that the cursor had for itself is in hand already.
                long _ = letGoOfOwnRoom(first);
            }
        }
        if (!joined) {
            publication.holdWithRoom(memory);
        }
        if (missing < 0) {
            memory.give(-missing);
        }
        roomTaken(cursor, message);
        return true;
    }

    // How many of the oldest retained messages that wait with room must go for `needed` bytes
    // to find room in the broker's memory, for a new message that counts for `counted` bytes
    // together with its cursor if that has no room yet: none if they find room as things are
    // now, and -1 if the oldest ones do not make it, so that none of them goes in vain.
    //
    // A message gives its room back only if nothing else holds it: the room of one that
    // another cursor or a delivery holds as well, of this session or of another, stays taken
    // until the last holder lets go. So a message that several of these cursors hold counts
    // for none of them, which errs towards keeping what waits. Nor does the new message
    // itself give anything back where it waits for an earlier subscription too: `arriving` is
    // its room, which the new holder keeps. A cursor gives back its own room with its last
    // message. And as with deliveries, no further message goes once those before it count for
    // as much as the new one does.
    //
    // The answer is of this moment, and nothing goes on the strength of it alone: handOver()
    // makes sure of the room first. Called under the inbox.
    private int oldestRetainedThatMakeRoom(PublicationMemory arriving, long needed, long counted) {
        long missing = routing.memory.shortOf(needed);
        // What the cursors count is the most that they and their messages could give back.
        if (missing > retainedWithRoom) {
            return -1;
        }
        long given = 0;
        int count = 0;
        for (RetainedCursor cursor : cursors) {
            int left = cursor.remainingCount();
            int position = cursor.firstWithRoom();
            while (position >= 0) {
                if (missing <= 0) {
                    return count;
                }
                if (given >= counted) {
                    return -1;
                }
                PublicationMemory memory = cursor.at(position).memory();
                if (memory != arriving && memory.heldOnce()) {
                    missing -= memory.bytes();
                }
                given += memory.bytes();
                count++;
                left--;
                // The cursor whose message is taking its room keeps that message, so only
                // cursors that have waited lose their last one here.
                if (left == 0) {
                    missing -= cursor.ownBytes;
                    given += cursor.ownBytes;
                }
                position = cursor.nextWithRoom(position);
            }
        }
        return (missing <= 0) ? count : -1;
    }

    // Whether `delivery` is larger than the send queue or, if acknowledged, the window ever
    // takes: as a packet for the send queue, and by what it holds on the heap for both.
    private boolean neverFits(Delivery delivery) {
        return delivery.byteCount > settings.sendBytes()
                || delivery.memoryBytes > settings.sendBytes()
                || (delivery.qos != Qos.AT_MOST_ONCE
                        && delivery.memoryBytes > settings.maxInflightBytes());
    }

    private DeliveryQueue queueOf(Delivery delivery) {
        return (delivery.qos == Qos.AT_MOST_ONCE) ? atMostOnceQueue : acknowledgedQueue;
    }

    // What goes out next: the delivery or cursor that came first among those that wait, or null
    // if nothing waits. Called under the inbox.
    private @Nullable Pending head() {
        Delivery delivery = atMostOnceQueue.deliveries.peekFirst();
        Delivery other = acknowledgedQueue.deliveries.peekFirst();
        if (delivery == null || (other != null && other.order < delivery.order)) {
            delivery = other;
        }
        RetainedCursor cursor = cursors.peekFirst();
        if (cursor == null || (delivery != null && delivery.order < cursor.order)) {
            return delivery;
        }
        return cursor;
    }

    // Records under the inbox that the broker's limits kept a delivery at `qos` from the
    // session. The log statement runs without the inbox or topic lock, and adds what it logs to
    // the broker's counts. A QoS 1 or 2 delivery is also counted for the application's listener,
    // which hears of the client's count on a thread of its own. The session adds to the count
    // that it has; once the report has taken that one, or if it has none, it gets the next from
    // the reports.
    private void dropped(Qos qos, String cause) {
        dropped(qos, 1, cause);
    }

    // Records `deliveries` such deliveries at once, as dropped(Qos, String) records one.
    private void dropped(Qos qos, long deliveries, String cause) {
        if (deliveries == 0) {
            return;
        }
        Notices notices = routing.notices;
        if (qos != Qos.AT_MOST_ONCE && notices != null) {
            Notices.Count count = unreported;
            if (count == null || !count.add(deliveries)) {
                unreported = notices.add(clientId, deliveries);
            }
        }
        droppedByLevel[qos.level()] += deliveries;
        if (dropCause == null && !routing.closed) {
            dropCause = cause;
            try {
                routing.actors.execute(this::logDrops);
            } catch (RejectedExecutionException failure) {
                if (!routing.closed) {
                    throw failure;
                }
            }
        }
    }

    private void logDrops() {
        String cause;
        long count = 0;
        boolean first;
        synchronized (this) {
            cause = requireNonNull(dropCause);
            dropCause = null;
            for (int level = 0; level < droppedByLevel.length; level++) {
                count += droppedByLevel[level];
                routing.countDropped(level, droppedByLevel[level]);
                droppedByLevel[level] = 0;
            }
            first = !dropLogged;
            dropLogged = true;
        }
        if (first) {
            log.warn("Broker on port {} dropped a delivery for client {}: {}; later ones are"
                    + " logged at debug level", routing.port, clientId, cause);
        }
        if (!first || count > 1) {
            log.debug("Broker on port {} dropped {} deliveries for client {}; first cause: {}",
                    routing.port, first ? count - 1 : count, clientId, cause);
        }
    }

    // Holds the session that a client resumes to `scope`, the scope of the connection that
    // resumes it, which may allow less than those of the connections that made the session.
    // The subscriptions outside the scope end, with the retained messages that wait for them,
    // in one change of the map, which has publishers that matched the old one match again. The
    // deliveries that wait, and those in the window that await their answer, go unless the
    // scope lets the client receive their topics; otherwise a message that waits for a
    // subscription that ends stays, as after an UNSUBSCRIBE. One in the window is withdrawn,
    // as withdraw() describes. One of a shared subscription that goes passes on to another
    // member, as when the session ends (see passesOn). A PUBREL that awaits its PUBCOMP stays,
    // as the client has that message already, and QoS 0 deliveries ended with the connection
    // that they waited for. A scope without limits, which every client of a broker without an
    // authenticator has, leaves the session as it is. Runs on the actor before the connection
    // attaches, once the connection that had the session can send no more, so that whether a
    // delivery went out stays as read.
    void limitTo(Authenticator.Scope scope) {
        if (scope == Authenticator.Scope.all()) {
            return;
        }
        int dropped = 0;
        int passedOn = 0;
        var ended = new ArrayList<Subscribed>();
        // The waiting deliveries of shared subscriptions that the scope keeps from the client,
        // which go on to other members behind those in the window (see passesOn).
        var fromQueue = new ArrayList<Delivery>();
        synchronized (this) {
            var kept = new LinkedHashMap<String, Subscribed>();
            var gone = new HashSet<String>();
            for (Map.Entry<String, Subscribed> entry : subscriptions.entrySet()) {
                TopicFilter filter = entry.getValue().subscription().filter();
                if (scope.permitsSubscribe(filter)) {
                    kept.put(entry.getKey(), entry.getValue());
                } else {
                    gone.add(entry.getKey());
                    subscriptionBytes -= sizeOf(filter);
                    ended.add(entry.getValue());
                }
            }
            if (!ended.isEmpty()) {
                dropRetained(gone);
                subscriptions = kept;
                for (Subscribed subscribed : ended) {
                    unindex(subscribed);
                }
            }
            Iterator<Delivery> waiting = acknowledgedQueue.deliveries.iterator();
            while (waiting.hasNext()) {
                Delivery delivery = waiting.next();
                if (!receives(scope, delivery)) {
                    waiting.remove();
                    acknowledgedQueue.left(delivery);
                    if (passesOn(delivery)) {
                        fromQueue.add(handOff(delivery));
                        passedOn++;
                    } else {
                        if (delivery.hasRoom) {
                            giveRoom(delivery);
                        }
                        dropped++;
                    }
                }
            }
        }
        for (Map.Entry<Integer, Outgoing> entry : new LinkedHashMap<>(inflight).entrySet()) {
            if (entry.getValue() instanceof Delivery delivery && !receives(scope, delivery)) {
                if (passesOn(delivery)) {
                    synchronized (this) {
                        passing.addLast(handOff(delivery));
                    }
                    passedOn++;
                } else {
                    dropped++;
                }
                withdraw(entry.getKey(), delivery);
            }
        }
        passing.addAll(fromQueue);
        // Only `passing` holds them as they go on, so that each leaves the heap as it goes.
        fromQueue.clear();
        passOnShared();
        if (!ended.isEmpty() || dropped > 0 || passedOn > 0) {
            log.info("Broker on port {} ended {} subscriptions and dropped {} deliveries of"
                    + " client {} outside the scope of its new connection, and offered {} to"
                    + " other members of their shared subscriptions",
                    routing.port, ended.size(), dropped, clientId, passedOn);
        }
    }

    // Whether `scope` lets the client receive `delivery`: whether it would let the client
    // subscribe to the name of the delivery's topic, a filter that matches that topic alone, or,
    // for a delivery of a shared subscription, make a shared subscription of that group to the
    // topic, whether or not the client still has the one that the delivery came from. The group
    // and the topic are checked apart, as no filter could hold both a long group and a long
    // topic.
    private static boolean receives(Authenticator.Scope scope, Delivery delivery) {
        Topic topic = delivery.topic();
        SharedSubscription shared = delivery.shared;
        if (shared == null) {
            return scope.permitsSubscribe(new TopicFilter(topic.name()));
        }
        return ScopeChecks.permitsShare(scope, shared.group(), topic);
    }

    // Takes `subscribed`, which the session's table no longer holds, out of the routing's index,
    // or, for a shared subscription, lets the session go as its member. Called under the inbox.
    private void unindex(Subscribed subscribed) {
        SharedSubscription shared = subscribed.shared();
        if (shared == null) {
            routing.unsubscribed(subscribed.subscription().filter(), this);
        } else {
            routing.left(shared, this);
        }
    }

    // Takes `delivery`, which awaits its answer under the identifier `id`, out of the window
    // without sending it again. A QoS 2 delivery that went out goes on to its PUBREL, as after
    // a PUBREC, which the session sends in its place as it resumes: the client may hold the
    // identifier, and would take the next PUBLISH with it for a duplicate. Any other ends as
    // if answered. Runs on the actor, once the connections that had the delivery can send no
    // more.
    private void withdraw(int id, Delivery delivery) {
        if (delivery.qos == Qos.EXACTLY_ONCE && delivery.sent) {
            inflightBytes -= delivery.memoryBytes;
            leaveWindow(delivery);
            inflight.replace(id, new Release(id));
        } else {
            end(id, delivery);
        }
    }

    // Has `acceptance`, of a CONNECT that comes to take the session over, wait behind the
    // CONNECTs that wait already, if any, so that they take the session over in the order that
    // they came. Returns whether it waits. Runs on the actor.
    boolean takeOverBehindOthers(Runnable acceptance) {
        if (takeOversAwait == null) {
            return false;
        }
        takeOvers.addLast(acceptance);
        return true;
    }

    // Has `acceptance`, of a CONNECT, wait ahead of those that came after it until `peer`, the
    // session's connection, has read the input that has arrived on it, which the session then
    // handles first: the end of a client that disconnected and connected again at once may still
    // wait there. The CONNECTs go on once the connection's loop says that it has read that input,
    // or once the connection's end reaches the session, whichever comes first (see takeOversGoOn).
    // Runs on the actor.
    void takeOverAfterInput(Connection peer, Runnable acceptance) {
        takeOversAwait = peer;
        takeOvers.addFirst(acceptance);
        peer.loop.execute(peer, peer::readBeforeTakeOver);
    }

    // Has the CONNECTs that wait for the input of `peer` take the session over in the order that
    // they came, unless none waits for it. One that finds a connection whose input it has yet to
    // wait for, as the one that the CONNECT before it attached, waits for that in turn, and the
    // others wait behind it again. Runs on the actor.
    void takeOversGoOn(Connection peer) {
        if (takeOversAwait != peer) {
            return;
        }
        takeOversAwait = null;
        Runnable next;
        while (takeOversAwait == null && (next = takeOvers.pollFirst()) != null) {
            perform(next);
        }
    }

    // Attaches `peer`, which a CONNECT accepted, and queues its CONNACK, so that publishers find
    // the connection only behind it. The session's timer stops, because a session with a
    // connection neither expires nor has a Will waiting. Returns false if the connection ends
    // before its CONNACK, whose end the caller then hands to the session.
    boolean attach(Connection peer, Packet.ConnAck connAck) {
        cancelTimer();
        synchronized (this) {
            connection = peer;
            return peer.attach(this, connAck);
        }
    }

    void resume() {
        deferred.clear();
        outstanding.clear();
        outstandingCount = 0;
        Connection peer = connection;
        // A connection that has begun to end takes nothing more, so what an earlier connection
        // sent first stays as it is for a later one, whatever this one would have taken.
        if (peer == null || peer.isEnded()) {
            return;
        }
        // A publication that an earlier connection sent first can be larger than the new one
        // takes; it is withdrawn, and what remains goes out again in its order.
        for (Map.Entry<Integer, Outgoing> entry : new LinkedHashMap<>(inflight).entrySet()) {
            int id = entry.getKey();
            if (entry.getValue() instanceof Delivery replay && tooLargeFor(peer, replay)) {
                withdraw(id, replay);
            }
            Outgoing remaining = inflight.get(id);
            if (remaining != null) {
                deferred.put(id, remaining);
            }
        }
        drain();
    }

    // Sends what the window and the connection's send queue take now, and applies the queue
    // limits to what still waits. Runs on the actor.
    void drain() {
        sendWaiting();
        synchronized (this) {
            trim(atMostOnceQueue);
            trim(acknowledgedQueue);
            takeRoomForRetained();
        }
    }

    private void sendWaiting() {
        Connection peer = connection;
        if (peer == null || peer.isEnded()) {
            return;
        }
        // Replays and PUBRELs precede new deliveries in the regular queue. A PUBREL goes out
        // whatever the client's send quota [MQTT-3.3.4-10], while a replayed PUBLISH waits for
        // room in it, and new deliveries wait behind the replays. When the queue is full,
        // draining pauses here and the writer resumes it after freeing space.
        boolean replaysWait = false;
        Iterator<Outgoing> waiting = deferred.values().iterator();
        while (waiting.hasNext()) {
            Outgoing outgoing = waiting.next();
            Delivery replay = outgoing instanceof Delivery value ? value : null;
            if (replay != null && outstandingCount >= peer.client.sendQuota) {
                replaysWait = true;
                continue;
            }
            if (peer.enqueue(outgoing) != SendQueue.OfferResult.ACCEPTED) {
                return;
            }
            waiting.remove();
            if (replay != null) {
                countOutstanding(replay.packetId);
            }
        }
        if (replaysWait) {
            return;
        }
        // A delivery that waited its whole Message Expiry Interval before it could start goes
        // without being sent [MQTT-3.3.2-5]. Expired ones are found here rather than with a
        // timer each, so they keep their place in the queue limits until the queue moves; a timer
        // would release them at once, if productization needs that.
        long now = settings.scheduler().nanoTime();
        // Publishers queue for the session meanwhile only behind what this takes, which hands
        // the deliveries over as they are: the connection's writer prepares their packets.
        synchronized (this) {
            Pending head;
            while ((head = head()) != null) {
                Delivery delivery = switch (head) {
                    case Delivery queued -> queued;
                    case RetainedCursor cursor -> cursor.current();
                };
                // A retained QoS 0 message whose connection ended goes, like a queued QoS 0
                // delivery.
                if (head instanceof RetainedCursor cursor && cursor.leavesOut(delivery)) {
                    consume(head);
                    continue;
                }
                if (delivery.expired(now)) {
                    consume(head);
                    continue;
                }
                // A delivery queued for an earlier connection, or a retained one, can be larger
                // than this one takes. It goes as if sent and answered, without an identifier or
                // a place in the window.
                if (tooLargeFor(peer, delivery)) {
                    consume(head);
                    continue;
                }
                // A retained message can also be larger than the broker ever sends; a queued
                // delivery cannot, as it was dropped before it was queued.
                if (neverFits(delivery)) {
                    consume(head);
                    dropped(delivery.qos, "it is larger than the send window");
                    continue;
                }
                boolean acknowledged = delivery.qos != Qos.AT_MOST_ONCE;
                if (acknowledged && (inflight.size() == settings.maxInflight()
                        || delivery.memoryBytes > settings.maxInflightBytes() - inflightBytes
                        || outstandingCount >= peer.client.sendQuota)) {
                    return;
                }
                if (acknowledged) {
                    delivery.packetId = packetIds.allocate().orElseThrow();
                }
                SendQueue.OfferResult result = peer.enqueue(delivery);
                if (result != SendQueue.OfferResult.ACCEPTED) {
                    if (acknowledged) {
                        packetIds.release(delivery.packetId);
                        delivery.packetId = 0;
                    }
                    // An ACK can free the logical window before the writer frees physical space.
                    return;
                }
                if (!acknowledged) {
                    consume(head);
                    continue;
                }
                // A delivery that had waited keeps its room in the broker's memory as it moves
                // from the queue into the window. A retained message gives the room that it
                // had in its cursor back: its delivery is new to the window.
                switch (head) {
                    case Delivery queued -> queueOf(queued).removeOldest();
                    case RetainedCursor cursor -> passFirst(cursor);
                }
                inflight.put(delivery.packetId, delivery);
                inflightBytes += delivery.memoryBytes;
                countOutstanding(delivery.packetId);
            }
        }
    }

    // Moves past the delivery at `head`, which leaves the session here: it went to the
    // connection's send queue as a QoS 0 delivery, or goes without being sent. A queued
    // delivery, the oldest of its kind, leaves its queue and gives back the room that it had
    // in the broker's memory if it had waited, and a cursor moves on to its next retained
    // message, which leaves the retained room. Called under the inbox.
    private void consume(Pending head) {
        switch (head) {
            case Delivery queued -> {
                queueOf(queued).removeOldest();
                if (queued.hasRoom) {
                    giveRoom(queued);
                }
            }
            case RetainedCursor cursor -> passFirst(cursor);
        }
    }

    // Moves the first cursor in the queue past its next retained message, as pass() does, and
    // takes the cursor out of the queue with its last one. Called under the inbox.
    private void passFirst(RetainedCursor cursor) {
        pass(cursor);
        if (!cursor.hasNext()) {
            cursors.removeFirst();
            left(cursor);
        }
    }

    private void countOutstanding(int id) {
        outstanding.set(id);
        outstandingCount++;
    }

    // Whether `delivery` is larger than the client on `peer` takes. The broker discards such a
    // delivery and behaves as if it had sent it [MQTT-3.1.2-25]; this logs that.
    private boolean tooLargeFor(Connection peer, Delivery delivery) {
        int limit = peer.client.sendLimit;
        if (delivery.byteCount <= limit) {
            return false;
        }
        log.debug(
                "Broker on port {} discarded a {}-byte delivery for client {}, which takes at most"
                        + " {} bytes",
                routing.port,
                delivery.byteCount,
                clientId,
                limit
        );
        return true;
    }

    void acknowledge(int id, boolean complete) {
        Outgoing outgoing = inflight.get(id);
        if (outgoing == null) {
            return;
        }
        boolean expected = complete
                ? outgoing instanceof Release
                : outgoing instanceof Delivery delivery && delivery.qos == Qos.AT_LEAST_ONCE;
        if (!expected) {
            throw new PacketDecodeException(
                    ReasonCode.PROTOCOL_ERROR,
                    "Acknowledgement does not match the outgoing QoS stage"
            );
        }
        end(id, outgoing);
        drain();
    }

    void release(int id, ReasonCode reason) {
        Outgoing outgoing = inflight.get(id);
        if (outgoing == null) {
            return;
        }
        // Drop the body on PUBREC, but retain the identifier and count until PUBCOMP.
        // Moving to the end preserves PUBREC order for both initial and replayed PUBREL.
        switch (outgoing) {
            case Delivery delivery -> {
                if (delivery.qos != Qos.EXACTLY_ONCE) {
                    throw new PacketDecodeException(
                            ReasonCode.PROTOCOL_ERROR,
                            "PUBREC does not match the outgoing QoS stage"
                    );
                }
                if (reason.value() >= 0x80) {
                    // An MQTT 5.0 receiver that refuses the message ends the exchange here;
                    // only a successful PUBREC leads to PUBREL.
                    end(id, delivery);
                } else {
                    inflightBytes -= delivery.memoryBytes;
                    leaveWindow(delivery);
                    var release = new Release(id);
                    inflight.putLast(id, release);
                    deferred.putLast(id, release);
                }
            }
            // Duplicate PUBREC shares an unsent response without moving it behind later ids.
            case Release release -> deferred.putIfAbsent(id, release);
        }
        drain();
    }

    // Forgets an outgoing exchange and returns its identifier, its window share, and its place
    // in the client's send quota.
    private void end(int id, Outgoing outgoing) {
        inflight.remove(id);
        deferred.remove(id);
        packetIds.release(id);
        if (outgoing instanceof Delivery delivery) {
            inflightBytes -= delivery.memoryBytes;
            leaveWindow(delivery);
        }
        if (outstanding.get(id)) {
            outstanding.clear(id);
            outstandingCount--;
        }
    }

    // Gives back the room that `delivery` has in the broker's memory, if any, as the window
    // lets go of it: its exchange ended, or went on to the PUBREL, which needs the delivery no
    // more. Runs on the actor, which alone sees the deliveries in the window.
    private void leaveWindow(Delivery delivery) {
        if (delivery.hasRoom) {
            synchronized (this) {
                giveRoom(delivery);
            }
        }
    }

    // Empties `queue`, whose deliveries give back the room that they have in the broker's
    // memory. Called under the inbox.
    private void empty(DeliveryQueue queue) {
        for (Delivery delivery : queue.deliveries) {
            if (delivery.hasRoom) {
                giveRoom(delivery);
            }
        }
        queue.clear();
    }

    // Detaches `peer` if it is the session's connection. A session that does not outlive the
    // connection ends with it.
    void detach(Connection peer) {
        synchronized (this) {
            if (connection != peer) {
                return;
            }
            connection = null;
            if (kept()) {
                detachedAt = settings.scheduler().nanoTime();
                // QoS 0 belongs to the connection; only acknowledged deliveries survive it.
                empty(atMostOnceQueue);
                for (RetainedCursor cursor : cursors) {
                    cursor.keepAcknowledgedOnly();
                }
                // From here on the session waits for a connection with everything that it
                // holds, so all of it takes room in the broker's memory: the unanswered
                // deliveries too, which the session cannot go without. Each takes room within
                // the limit if the memory has it, joining the deliveries that hold its
                // publication there already, and whatever room is left only if the memory has
                // none, rather than pushing out what waits to make room.
                for (Outgoing outgoing : inflight.values()) {
                    if (outgoing instanceof Delivery delivery
                            && !delivery.hasRoom
                            && !takeRoom(delivery)) {
                        takeRoomAnyway(delivery);
                    }
                }
                trim(acknowledgedQueue);
                takeRoomForRetained();
            }
        }
        deferred.clear();
        outstanding.clear();
        outstandingCount = 0;
        if (!kept()) {
            leave();
            clear();
        }
    }

    // Takes the actor out of the session table if it has no session, as after a CONNECT that
    // made it and was refused.
    void leaveIfUnused() {
        if (connection == null && !kept()) {
            leave();
        }
    }

    // Has the session, which a takeover that failed on the way left without a connection, wait
    // as if its connection had just ended: a kept session expires its expiry from now, with
    // its timer set anew, and one that is not kept ends. A session that still has the
    // connection that the takeover meant to end waits for that one's end instead.
    void abandoned() {
        if (connection != null) {
            return;
        }
        if (kept()) {
            detachedAt = settings.scheduler().nanoTime();
            armTimer();
        } else {
            leave();
            clear();
        }
    }

    // Marks the session as ended and takes it out of the session table, so that deliveries pass
    // it by and a CONNECT for its identifier makes a new actor.
    private void leave() {
        synchronized (this) {
            ended = true;
        }
        routing.sessions.remove(clientId, this);
        settings.afterLeave().accept(clientId);
    }

    // Drops the session state, the Will that waits with it and the timer included, which leaves
    // the actor without a session.
    void clear() {
        int unaccounted;
        synchronized (this) {
            // The connection goes first, so that a thread that reads the session without the
            // inbox, as the list of clients does, never finds it with the subscriptions that the
            // clearing drops below, as if its client had dropped them.
            connection = null;
            Map<String, Subscribed> ended = subscriptions;
            subscriptions = Map.of();
            for (Subscribed subscribed : ended.values()) {
                unindex(subscribed);
            }
            // The deliveries of shared subscriptions go on to other members once the session has
            // left the shared subscriptions, in the order that they would have gone out: those in
            // the window first (see passesOn).
            for (Outgoing outgoing : inflight.values()) {
                if (outgoing instanceof Delivery delivery && passesOn(delivery)) {
                    passing.addLast(handOff(delivery));
                }
            }
            for (Delivery delivery : acknowledgedQueue.deliveries) {
                if (passesOn(delivery)) {
                    passing.addLast(handOff(delivery));
                }
            }
            empty(atMostOnceQueue);
            empty(acknowledgedQueue);
            for (RetainedCursor cursor : cursors) {
                cursor.eachWithRoom(this::giveRoom);
                left(cursor);
            }
            cursors.clear();
            retainedRoom.clear();
            notedRetained = false;
            for (Outgoing outgoing : inflight.values()) {
                if (outgoing instanceof Delivery delivery && delivery.hasRoom) {
                    giveRoom(delivery);
                }
            }
            // Every delivery that the session held has given its room back by now. A number
            // that is left tells of deliveries that left the session without doing so.
            unaccounted = withRoom;
            withRoom = 0;
        }
        if (unaccounted != 0) {
            routing.memory.lost(unaccounted);
        }
        subscriptionBytes = 0;
        expiry = 0;
        received.clear();
        inflight.clear();
        deferred.clear();
        outstanding.clear();
        outstandingCount = 0;
        inflightBytes = 0;
        cancelWill();
        cancelTimer();
        passOnShared();
    }

    // Whether `delivery`, which the session lets go of before its client has acknowledged it,
    // goes on to another member of its shared subscription: one that has not started to go out,
    // which the client has not seen, and one at QoS 1, which the specification has go to another
    // member as the session ends, though the client may have taken it already (MQTT 5.0 section
    // 4.8.2). A QoS 2 delivery that has started to go out stays with the client, which may hold
    // its identifier [MQTT-4.8.2-5], and a QoS 0 one goes as without a shared subscription. Read
    // once the connections that had the delivery can send no more, so that whether it started
    // stays as read.
    private static boolean passesOn(Delivery delivery) {
        return delivery.shared != null
                && (delivery.qos == Qos.AT_LEAST_ONCE
                        || (delivery.qos == Qos.EXACTLY_ONCE && !delivery.sent));
    }

    // `delivery`, which leaves the session to go on to another member (see passesOn), as one
    // that the session counts no more. Room that it had within the memory's limit goes on with
    // it, for the member's delivery to take over (see passOnShared): what it holds itself, and
    // its hold on its publication, which the publication's other deliveries share, so that the
    // publication counts once however many of its deliveries go on. Room that it took whatever
    // the memory had left goes back at once, as the session gives such room back (see
    // giveRoom), and the member's delivery takes room as any delivery does, as it does for one
    // that had none, such as one on its way through a connection. Called under the inbox.
    private Delivery handOff(Delivery delivery) {
        if (!delivery.hasRoom) {
            return delivery;
        }
        if (delivery.roomTakenAnyway) {
            giveRoom(delivery);
        } else {
            delivery.hasRoom = false;
            withRoom--;
            delivery.carriesOwnRoom = true;
            delivery.carriesPublication = true;
        }
        return delivery;
    }

    // Hands `publication`, which this session's client published and the broker received at
    // `received` by its clock, to a member of `shared` (see SharedSubscription.deliver). One that
    // finds the members of `shared` changing in every round waits to go on with the deliveries
    // that the actor hands on (see passOnShared), as a delivery of `shared`, until the actor
    // offers it again in a later turn (see passLater). It takes no room in the broker's memory
    // meanwhile, as a publication on its way to its subscribers takes none, and the member's
    // delivery then takes room as any delivery does. Runs on the actor, as Routing.route does.
    void share(
            SharedSubscription shared,
            Packet.Publish publication,
            PublicationMemory room,
            long received
    ) {
        if (shared.deliver(publication, room, received, received)
                != SharedSubscription.Outcome.LATER) {
            return;
        }
        var waiting = new Delivery(
                publication,
                room,
                received,
                publication.qos(),
                false,
                List.of(),
                version,
                shared
        );
        passing.addLast(waiting);
        passLater();
    }

    // Passes the deliveries in `passing` on to members of their shared subscriptions, in their
    // order, unless the broker closes. One that has waited its whole lifetime by now goes to
    // none, rather than to a member that would only drop it (see trim), and so does one that no
    // member takes, as it would with the session. One whose shared subscription finds its
    // members changing in every round stops the passing: it waits with those behind it for a
    // later turn (see passLater), and deliveries that come meanwhile wait behind them.
    //
    // A delivery that carries the room that it had within the memory's limit (see handOff)
    // keeps it until it goes on, rather than giving it back as the session lets go of it, so
    // that other sessions cannot take it meanwhile. As it goes on, what it holds itself goes to
    // this thread alone (see MemoryBudget.keep), and it holds its publication until the member
    // has its delivery: if that delivery waits and takes its room on this thread, as for a
    // member without a connection, it takes the room from there and joins the holders of the
    // publication, so that the room passes from one delivery to the other. Each delivery leaves
    // `passing` as it goes on or goes, so that nothing holds it on the heap once its room is
    // back. Runs on the actor, outside the inbox, as a publisher's actor delivers.
    // Ceiling: a session that ends hands all that it held on in one event, as it gives the room
    // of the rest back in one, which takes time in its queue limits; the event could end the
    // turn after a number of deliveries as well, as it does when the members keep changing.
    private void passOnShared() {
        MemoryBudget memory = routing.memory;
        Delivery delivery;
        while ((delivery = passing.peekFirst()) != null) {
            if (delivery.carriesOwnRoom) {
                memory.keep(delivery.ownBytes);
            }
            SharedSubscription.Outcome outcome = tryPassOn(delivery);
            if (outcome == SharedSubscription.Outcome.LATER) {
                // No member has taken the room that the delivery left with this thread. It takes
                // that room back to wait with if the memory still has it, and else waits without
                // it, as one that had none does, rather than past the limit.
                if (delivery.carriesOwnRoom && !memory.take(delivery.ownBytes)) {
                    delivery.carriesOwnRoom = false;
                }
                memory.settle();
                passLater();
                return;
            }
            passing.pollFirst();
            if (delivery.carriesPublication) {
                delivery.memory.release(memory);
            }
            memory.settle();
        }
    }

    // Hands `delivery` on to a member of its shared subscription (see Delivery.passOn), unless the
    // broker closes or the delivery has waited its whole lifetime by now, and returns what became
    // of it. A failure on the way, as an OutOfMemoryError, loses this delivery alone, which goes
    // to none, so that the room that it holds still goes back and those behind it still go on.
    private SharedSubscription.Outcome tryPassOn(Delivery delivery) {
        try {
            long now = settings.scheduler().nanoTime();
            if (routing.closed || delivery.expired(now)) {
                return SharedSubscription.Outcome.NONE;
            }
            return delivery.passOn(now);
        } catch (Throwable failure) {
            log.warn("Broker on port {} failed to pass a delivery of a shared subscription on for"
                    + " client {}", routing.port, clientId, failure);
            return SharedSubscription.Outcome.NONE;
        }
    }

    // Has the deliveries in `passing` go on as the session's next event, ahead of those that
    // wait, and ends the turn after the event that runs now (see run), so that the turns of other
    // sessions come in between while the members of a shared subscription keep changing. The
    // session's later packets wait for them, as for the parts of a SUBSCRIBE (see Subscribing).
    // Runs on the actor.
    // Ceiling: members that keep changing without end hold those packets back for as long, one
    // turn of ROUNDS rounds after another (see SharedSubscription.ROUNDS); letting the packets go
    // first would give up the order of the client's publications behind the one that waits.
    private void passLater() {
        if (passingDue) {
            return;
        }
        passingDue = true;
        synchronized (this) {
            events.addFirst(passingEvent);
        }
    }

    // Starts a new session of `newVersion` that outlives its connection for `newExpiry` seconds
    // in place of this one, whose Will the caller has taken.
    void reset(MqttVersion newVersion, long newExpiry) {
        clear();
        synchronized (this) {
            version = newVersion;
            dropLogged = false;
        }
        refusalLogged = false;
        expiry = newExpiry;
        packetIds = new PacketIds();
    }

    // Ends the session as its expiry has passed, but keeps the actor for the CONNECT that found
    // it so: its place among the persistent sessions and its state go, and the Will that waits
    // with it is returned to go out now, because the session ends before the delay
    // [MQTT-3.1.2-8].
    Packet.@Nullable Will expire() {
        routing.freePersistentPlace();
        Packet.Will waiting = takeWill();
        clear();
        return waiting;
    }

    // Ends the session, which no connection continues, as its expiry passes, and publishes the
    // Will that waits with it. Discarding it again does nothing.
    private void discard() {
        if (ended) {
            return;
        }
        Packet.Will waiting = expire();
        leave();
        if (waiting != null) {
            routing.publishWill(waiting, this);
        }
    }

    // Ends the session as the broker closes. Its state goes, the Will that waits with it
    // included, which a closing broker does not publish.
    void close() {
        routing.sessionClearing();
        post(() -> {
            try {
                leave();
                clear();
            } finally {
                routing.sessionCleared();
            }
        }, ALONE);
    }

    // A packet that `from` received at `at` by the broker's clock, which the actor handles;
    // `answered` says whether its reader reserved room for the response.
    private final class Received implements Runnable {

        final Connection from;

        final Packet packet;

        final boolean answered;

        final int bytes;

        final long at;

        Received(Connection from, Packet packet, boolean answered, int bytes, long at) {
            this.from = from;
            this.packet = packet;
            this.answered = answered;
            this.bytes = bytes;
            this.at = at;
        }

        @Override
        public void run() {
            handle(this);
        }
    }

    // A subscription with the Subscription Identifier that its SUBSCRIBE gave it, or 0, which no
    // identifier takes, for none, and the shared subscription that it makes the session a member
    // of, or null for an ordinary one. Making the subscription again replaces the first two
    // (MQTT 5.0 section 3.8.4), and the session stays the member that it was.
    record Subscribed(
            Packet.Subscription subscription,
            int identifier,
            @Nullable SharedSubscription shared
    ) {

        // An ordinary subscription, or a shared one that has yet to join its shared subscription.
        Subscribed(Packet.Subscription subscription, int identifier) {
            this(subscription, identifier, null);
        }

        // This subscription as a member of `joined`.
        Subscribed sharing(SharedSubscription joined) {
            return new Subscribed(subscription, identifier, joined);
        }
    }

    // What admit() did with a delivery.
    private enum Admission {

        // The session goes without it, before the queue: without a connection the session takes
        // no such delivery for its next one, or the client takes no packet this large.
        DECLINED,

        // The session dropped it, as one larger than the session ever sends.
        DROPPED,

        // It waits for the session's next connection.
        WAITS,

        // It waits for the connection that the session has, which a drain sends it to.
        SENDS
    }

    // What one SUBSCRIBE does to the subscription to one filter that it lists, once or more: the
    // subscription that it ends with, whether that one is new to the session, the entries that
    // queue the filter's retained messages, in their order, and how many of those have been
    // dealt with, queued or passed over (see copies).
    private static final class Change {

        Subscribed subscribed;

        final boolean added;

        final List<Subscribed> retained = new ArrayList<>(1);

        int copied;

        Change(Subscribed subscribed, boolean added) {
            this.subscribed = subscribed;
            this.added = added;
        }
    }

    // One SUBSCRIBE that the session makes part by part (see subscribe): the changes that are
    // still to come, the results of its entries, and what answers the client once the last part
    // has been made. A part that leaves more has the next one come as the session's next event,
    // ahead of those that wait, so that no other packet of the client and no other event of the
    // session comes between the parts, while the turns of other sessions do: that part has
    // queued enough retained messages to end the actor's turn.
    private final class Subscribing implements Runnable {

        // The changes that are still to come, in their order.
        final Iterator<Change> pending;

        // The change whose entries have copies left for the next part, if one has.
        @Nullable Change continuing;

        // Whether each entry of the SUBSCRIBE subscribes.
        private final boolean[] subscribes;

        // What answers the client with those results, once the last part has been made.
        private final Consumer<boolean[]> done;

        // The received SUBSCRIBE, once a part has gone on to a later event: the event of the
        // packet leaves the room for the answer to the part that answers. Null until then.
        private @Nullable Received packet;

        Subscribing(Iterator<Change> pending, boolean[] subscribes, Consumer<boolean[]> done) {
            this.pending = pending;
            this.subscribes = subscribes;
            this.done = done;
        }

        // Whether a part is still to come.
        boolean goesOn() {
            return continuing != null || pending.hasNext();
        }

        // Makes the next part, and answers the client once none is left; otherwise has the next
        // part come as the session's next event. Runs on the actor.
        void next() {
            makePart(this);
            if (!goesOn()) {
                done.accept(subscribes);
                return;
            }
            if (packet == null) {
                packet = requireNonNull(handling, "the received SUBSCRIBE");
                handling = null;
            }
            synchronized (Session.this) {
                events.addFirst(this);
            }
        }

        // The next part, as an event of its own. A failure ends the connection that the
        // SUBSCRIBE came in, as one in the event of the packet does, and the room for the answer
        // goes back once the SUBSCRIBE has answered or failed.
        @Override
        public void run() {
            Received received = requireNonNull(packet, "the received SUBSCRIBE");
            boolean ended = true;
            try {
                next();
                ended = !goesOn();
            } catch (Throwable failure) {
                received.from.failed("packet handling", failure);
            } finally {
                if (ended && received.answered) {
                    received.from.responseSettled();
                }
            }
        }
    }

    // The retained messages that a subscription queues.
    private record Matched(Subscribed subscribed, List<RetainedMessages.Message> messages) {
    }

    // The deliveries of one kind that wait, oldest first, with what they hold on the heap in
    // bytes and the limits on their number and on those bytes.
    private static final class DeliveryQueue {

        final ArrayDeque<Delivery> deliveries = new ArrayDeque<>();

        final int maxCount;

        final long maxBytes;

        long bytes;

        // How many of the deliveries have room in the broker's memory for deliveries. They
        // are the oldest: those that came later have none until the limits are applied again.
        int withRoom;

        // How many deliveries wait, as queued() reads them without the inbox; written under it.
        volatile int count;

        DeliveryQueue(int maxCount, long maxBytes) {
            this.maxCount = maxCount;
            this.maxBytes = maxBytes;
        }

        // Whether more waits than the limits allow.
        boolean overflows() {
            return deliveries.size() > maxCount || bytes > maxBytes;
        }

        void add(Delivery delivery) {
            deliveries.addLast(delivery);
            count++;
            bytes += delivery.memoryBytes;
            if (delivery.hasRoom) {
                withRoom++;
            }
        }

        // Takes the oldest delivery out, and returns it.
        Delivery removeOldest() {
            Delivery oldest = deliveries.removeFirst();
            left(oldest);
            return oldest;
        }

        // Takes account of `delivery` having left the deliveries, before it gives any room in
        // the broker's memory back.
        void left(Delivery delivery) {
            count--;
            bytes -= delivery.memoryBytes;
            if (delivery.hasRoom) {
                withRoom--;
            }
        }

        void clear() {
            deliveries.clear();
            count = 0;
            bytes = 0;
            withRoom = 0;
        }
    }

    // The number and bytes of the retained messages that cursors hold, and the limits on them.
    // The number is written under the inbox, and queued() reads it without.
    private static final class Room {

        final int maxCount;

        final long maxBytes;

        volatile int count;

        long bytes;

        Room(int maxCount, long maxBytes) {
            this.maxCount = maxCount;
            this.maxBytes = maxBytes;
        }

        // Whether more waits than the limits allow.
        boolean overflows() {
            return count > maxCount || bytes > maxBytes;
        }

        void add(long size) {
            count++;
            bytes += size;
        }

        void remove(long size) {
            remove(1, size);
        }

        void remove(int number, long size) {
            count -= number;
            bytes -= size;
        }

        void clear() {
            count = 0;
            bytes = 0;
        }
    }
}
