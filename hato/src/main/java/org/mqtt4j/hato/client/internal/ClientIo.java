package org.mqtt4j.hato.client.internal;

import java.lang.System.Logger.Level;
import java.net.URI;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiConsumer;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

import org.mqtt4j.hato.MqttMessage;
import org.mqtt4j.hato.Transport;
import org.mqtt4j.hato.internal.inproc.InprocBrokers;
import org.mqtt4j.hato.internal.inproc.InprocLink;
import org.mqtt4j.hato.internal.io.SendQueue;
import org.mqtt4j.hato.internal.io.WriteParts;
import org.mqtt4j.hato.internal.log.Log;
import org.mqtt4j.hato.internal.protocol.IncomingAliases;
import org.mqtt4j.hato.internal.protocol.Packet;
import org.mqtt4j.hato.internal.protocol.PacketCodec;
import org.mqtt4j.hato.internal.protocol.PacketDecodeException;
import org.mqtt4j.hato.internal.protocol.Properties;
import org.mqtt4j.hato.internal.protocol.Property;
import org.mqtt4j.hato.internal.protocol.PropertyId;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.mqtt4j.hato.ReasonCode.PACKET_TOO_LARGE;

/// Adapts byte callbacks to protocol events and serializes preparation and writes off the actor.
/// One sender survives connection changes; queued and active sends share a client-wide budget.
final class ClientIo {

    interface Events {

        void connected(long generation);

        /// When `here`, the calling thread, which reads the connection, calls [#runHeld()] once
        /// the read is over, so the client may leave its events to that thread rather than wake
        /// the actor thread.
        void received(long generation, Packet packet, int size, boolean here);

        /// A PINGRESP that answers a PINGREQ admitted on this connection, which may be handled
        /// ahead of earlier input. Any other PINGRESP arrives through [#received]. `here` as for
        /// [#received].
        void pingResponse(long generation, Packet packet, int size, boolean here);

        /// Posts a completed PUBACK, PUBREC, or PUBCOMP write as soon as the transport reports
        /// it, even if send is still returning. Only enqueues an event, without external code.
        void written(long generation, long ticket);

        /// Captures completion data outside the send monitor. The returned action only posts
        /// the event; it must not call external code or wait for the actor.
        Runnable prepareSent(long generation, long ticket);

        /// Posts a capacity wakeup for the current connection, possibly while holding the send
        /// monitor. This must only enqueue an event, without calling external code or waiting.
        void sendCapacityAvailable(long generation);

        /// Takes over running the client's events for the calling thread, the sender, when no
        /// thread runs them, so that the events that it posts next wait for it rather than wake
        /// the actor thread. The sender calls [#runHeld()] after the write.
        void hold();

        /// Runs the client's events that the calling thread took over, if it did; it holds no
        /// lock of I/O or of the transport.
        void runHeld();

        /// [#runHeld()] for the thread that reads the connection, once a read is over. The
        /// deliveries that the events admit for subscriptions whose handlers may run as part of
        /// receiving can then run on this thread too, after the events.
        void runAfterRead();

        /// Whether [#runAfterRead()] may run handlers: some subscription's handler may run as
        /// part of receiving.
        boolean runsHandlersAfterReads();

        void ended(long generation, Throwable cause);

        void failed(long generation, Throwable cause);

        void fatal(Throwable cause);

        /// Called once, without the send monitor, after [#shutdown()] once every started
        /// transport has reported its close and the sender has exited. I/O calls no Transport
        /// method afterwards.
        void closed();

        /// Called, without the send monitor, whenever the last open transport reports its close
        /// or fails to start, so that none can send until I/O starts another one.
        void transportsClosed();
    }

    private static final Log log = Log.of(ClientIo.class);

    // The send queue admits no packet beyond this on its own, so a larger PUBLISH is refused
    // before it is sent.
    static final int REGULAR_SEND_BYTE_LIMIT = 16 * 1024 * 1024;

    // PUBLISH must not consume the capacity needed to finish protocol exchanges. MQTT 3.1.1
    // PUBACK/PUBREC/PUBREL/PUBCOMP each use four bytes; the core defers them when this budget is
    // full and resumes on returned capacity, so a whole inflight window need not fit at once.
    static final int RESERVED_SEND_LIMIT = 16;

    private static final int RESERVED_SEND_BYTE_LIMIT = 1024 * 1024;

    // Acknowledgements leave three slots and byte headroom for lifecycle control (CONNECT,
    // PINGREQ, AUTH, DISCONNECT) in the same budget and FIFO: an established connection can
    // have a PINGREQ, an AUTH of a re-authentication, and a DISCONNECT waiting together. Old
    // connections still holding send buffers share this budget; protocol progress must leave
    // room for the current connection.
    private static final int ACKNOWLEDGEMENT_COUNT_HEADROOM = 3;

    private static final int ACKNOWLEDGEMENT_BYTE_HEADROOM = 64 * 1024;

    // Sends that wait together go out in one write, up to this many bytes, rather than one write
    // each: every write passes to the transport's writer and back, which costs more than a small
    // packet itself. A larger send goes alone.
    static final int BATCH_BYTE_LIMIT = 64 * 1024;

    // A PUBLISH payload this large leaves after its header, in a second write, instead of being
    // joined to it in a new array. Measured over loopback TCP, a 64 KiB payload published 5%
    // slower that way, because the extra write cost as much as the copy it saved, and payloads
    // from 128 KiB to 1 MiB published 13 to 22% faster. Such a send goes alone anyway.
    static final int APART_PAYLOAD_BYTES = 128 * 1024;

    // Receive capacity counts each property of a received packet with this many bytes beyond
    // the packet's size. Decoded, a User Property takes up to 118 bytes of memory beyond its
    // encoding, as measured with compressed references, the default for heaps under 32 GiB.
    // Without them it takes about 150, which this undercounts; such heaps dwarf the receive
    // limits anyway. Without this allowance, packets of many small properties would hold many
    // times the memory that the receive limits admit.
    static final int PROPERTY_COST = 128;

    // What a send that passes a packet as it is holds in place of bytes.
    private static final byte[] NO_BYTES = new byte[0];

    private final URI endpoint;

    // Whether the broker runs in the same JVM, so that packets pass as they are, unencoded.
    private final boolean inProcess;

    private final String clientId;

    private final int maxPacketSize;

    private final Transport.Factory factory;

    private final Events events;

    private final PacketCodec codec;

    // The payload array of a message itself, which the sender appends to its PUBLISH header
    // without copying it first and never modifies.
    private final Function<MqttMessage, byte[]> payloadOf;

    // Whether the client authenticates with an Authentication Method, so that the broker's
    // packets carry authentication data: the bytes that it receives never reach a log then.
    // Ceiling: this hides the bytes of every packet that such a client receives, not only those
    // of the authentication. To show the others, tell them apart once they are framed.
    private final boolean authenticates;

    private final SendQueue.Budget budget;

    private final int regularSendLimit;

    // The most bytes of waiting sends that one write carries together; see [#BATCH_BYTE_LIMIT].
    private final int batchByteLimit;

    // Guards current, shutdown, and each Connection's mutable state. Never call Transport while
    // holding this monitor: its callbacks may acquire it inline.
    private final Object sending = new Object();

    // The one thread that writes to transports. It parks while it has nothing to write, rather
    // than waiting on sending: the JDK resumes a virtual thread that a monitor wakes through a
    // platform thread of its own, which leaves it behind the work that the carrier queues for
    // itself. On a single carrier kept busy by the reader and the actor, a due PINGREQ then
    // went unwritten until its PINGRESP deadline expired. A virtual thread that unparks the
    // sender queues it on its own carrier.
    private final Thread sender;

    private @Nullable Connection current;

    private boolean shutdown;

    private long postedEnds;

    // Started transports that have not reported their close, including those of ended
    // connections that are still closing.
    private int openTransports;

    private boolean senderEnded;

    // Set by the sender when it finds nothing to write, before it parks; cleared by the thread
    // that unparks it.
    private boolean senderIdle;

    private boolean closeReported;

    // A thread that runs the client's events and writes the sends that they queue itself once
    // it has let go of them, so that queuing them leaves an idle sender asleep; see
    // deferWrites. And the thread that writes a batch in the sender's place meanwhile, owning it
    // as the sender would. Guarded by sending; each thread only compares itself with them.
    private @Nullable Thread deferringThread;

    private @Nullable Thread standInWriter;

    ClientIo(
            URI endpoint,
            String clientId,
            int maxPacketSize,
            int regularSendLimit,
            int batchByteLimit,
            Transport.Factory factory,
            CoreThreads cores,
            Events events,
            PacketCodec codec,
            Function<MqttMessage, byte[]> payloadOf
    ) {
        this(
                endpoint,
                clientId,
                maxPacketSize,
                regularSendLimit,
                batchByteLimit,
                factory,
                cores,
                events,
                codec,
                payloadOf,
                false
        );
    }

    /// An I/O part like that of the other constructor, for a client that authenticates with an
    /// Authentication Method when `authenticates`.
    ClientIo(
            URI endpoint,
            String clientId,
            int maxPacketSize,
            int regularSendLimit,
            int batchByteLimit,
            Transport.Factory factory,
            CoreThreads cores,
            Events events,
            PacketCodec codec,
            Function<MqttMessage, byte[]> payloadOf,
            boolean authenticates
    ) {
        this.endpoint = endpoint;
        inProcess = InprocBrokers.SCHEME.equals(endpoint.getScheme());
        this.clientId = clientId;
        this.maxPacketSize = maxPacketSize;
        this.factory = factory;
        this.events = events;
        this.codec = codec;
        this.payloadOf = payloadOf;
        this.authenticates = authenticates;
        this.regularSendLimit = regularSendLimit;
        this.batchByteLimit = batchByteLimit;
        budget = new SendQueue.Budget(
                regularSendLimit,
                REGULAR_SEND_BYTE_LIMIT,
                RESERVED_SEND_LIMIT,
                RESERVED_SEND_BYTE_LIMIT
        );
        sender = cores.builder().name("hato-" + clientId + "-sender").unstarted(this::run);
        sender.start();
    }

    void open(long generation, Duration timeout) {
        Transport transport;
        try {
            transport = factory.create(clientId);
        } catch (RuntimeException failure) {
            throw new SpiException(generation, failure);
        }
        var connection = new Connection(generation, transport, new SendQueue<>(budget));
        // The broker's Topic Aliases last for this connection, so its own callback resolves them.
        var aliases = new IncomingAliases(ConnectionEstablishment.TOPIC_ALIAS_MAXIMUM);
        BiConsumer<Packet, Integer> received = (packet, size) -> {
            // Naming the packet's class costs a lookup on every packet, even with debug logging
            // off, so the name waits for the level.
            if (log.isLoggable(Level.DEBUG)) {
                log.debug("Received {} ({} bytes)", packet.getClass().getSimpleName(), size);
            }
            boolean here = connection.readsHere;
            if (packet instanceof Packet.PingResp && answersPing(connection)) {
                events.pingResponse(generation, packet, size, here);
            } else if (packet instanceof Packet.Publish publish) {
                Packet.Publish held = aliases.set(publish);
                events.received(generation, held, size + propertyCost(held), here);
            } else if (packet instanceof Packet.AliasPublish publish) {
                Packet.Publish resolved = aliases.resolve(publish);
                // Receive capacity counts the topic as if the broker had sent it, so an alias
                // saves bandwidth without changing what a delivery costs.
                int topicBytes = resolved.topic().name().getBytes(UTF_8).length;
                events.received(
                        generation,
                        resolved,
                        size + topicBytes + propertyCost(resolved),
                        here
                );
            } else {
                events.received(generation, packet, size + propertyCost(packet), here);
            }
        };
        var frames = new IncomingFrames(maxPacketSize, codec, received);
        synchronized (sending) {
            current = connection;
            openTransports++;
        }
        var receiver = new PacketListener() {
            @Override
            public void onConnected() {
                if (!isClosed(connection)) {
                    events.connected(generation);
                }
            }

            @Override
            public void onBytes(byte[] bytes) {
                try {
                    if (!isClosed(connection)) {
                        if (!authenticates) {
                            log.trace("Received bytes: {}", bytes);
                        } else if (log.isLoggable(Level.TRACE)) {
                            log.trace("Received {} bytes (redacted)", bytes.length);
                        }
                        frames.accept(bytes);
                    }
                } catch (Throwable failure) {
                    events.failed(generation, failure);
                }
            }

            @Override
            public void onBorrowedBytes(byte[] buffer, int offset, int length) {
                try {
                    if (!isClosed(connection)) {
                        if (log.isLoggable(Level.TRACE)) {
                            if (authenticates) {
                                log.trace("Received {} bytes (redacted)", length);
                            } else {
                                log.trace("Received bytes: {}",
                                        Arrays.copyOfRange(buffer, offset, offset + length));
                            }
                        }
                        // A read that fills the buffer suggests that more waits behind it, so
                        // the actor thread routes what arrived while the reader reads on;
                        // otherwise the reader runs the events itself, which spares waking it.
                        connection.readsHere = offset + length < buffer.length;
                        frames.acceptLent(buffer, offset, length);
                    }
                } catch (Throwable failure) {
                    events.failed(generation, failure);
                }
            }

            @Override
            public void onPackets(List<InprocLink.Item> packets, boolean filled) {
                try {
                    if (!isClosed(connection)) {
                        // A read that took as many as one read may suggests that more waits
                        // behind it, as a read that fills a buffer does.
                        connection.readsHere = !filled;
                        for (InprocLink.Item item : packets) {
                            // The broker keeps to the size that the client announced; a packet
                            // beyond it ends the connection, as a TCP frame beyond it does.
                            if (item.size() > maxPacketSize) {
                                throw new PacketDecodeException(
                                        PACKET_TOO_LARGE,
                                        "Packet exceeds maximum size " + maxPacketSize
                                );
                            }
                            received.accept(item.packet(), item.size());
                        }
                    }
                } catch (Throwable failure) {
                    events.failed(generation, failure);
                }
            }

            @Override
            public void afterBorrowedBytes() {
                events.runAfterRead();
            }

            @Override
            public boolean runsHandlersAfterReads() {
                return events.runsHandlersAfterReads();
            }

            @Override
            public void onSent(long ticket) {
                // The sender, or a thread that writes in its place, reports a write that it made
                // itself here, before the write returns, and then runs what the write completes
                // rather than wake the actor thread.
                if (writesOnCaller(connection.transport)
                        && (Thread.currentThread() == sender
                                || Thread.currentThread() == standInWriter)) {
                    events.hold();
                }
                boolean notify;
                List<SendQueue.Send<Outbound>> written;
                synchronized (sending) {
                    if (connection.activeTicket != ticket || !connection.transportOwnsActive) {
                        if (!connection.closed) {
                            throw new IllegalStateException(
                                    "Unexpected send completion: " + ticket
                            );
                        }
                        return;
                    }
                    notify = !connection.closed;
                    written = connection.activeSends;
                }
                // One write carried every send of the batch, so each completes now, in order.
                var completions = new ArrayList<Runnable>(written.size());
                try {
                    if (notify) {
                        for (SendQueue.Send<Outbound> send : written) {
                            log.debug("Written ticket {}", send.ticket());
                            if (send.value().notifyWritten()) {
                                events.written(generation, send.ticket());
                            }
                            completions.add(events.prepareSent(generation, send.ticket()));
                        }
                    }
                } finally {
                    synchronized (sending) {
                        connection.sendCompletions = completions;
                        connection.transportOwnsActive = false;
                        releaseCompleted(connection);
                    }
                }
            }

            @Override
            public void onClosed(Throwable cause) {
                frames.clear();
                ended(connection, cause);
                released(connection);
            }
        };
        try {
            transport.start(endpoint, timeout, receiver);
        } catch (RuntimeException failure) {
            // A transport that failed to start reports no close to wait for.
            released(connection);
            throw new SpiException(generation, failure);
        } catch (Error failure) {
            released(connection);
            throw failure;
        }
    }

    /// Queues `message` like [#publish(long, long, MqttMessage, int, int, SendReceipt, TopicAlias)]
    /// after measuring its payload and properties, for tests that drive the I/O directly.
    SendQueue.OfferResult publish(
            long generation,
            long ticket,
            MqttMessage message,
            int packetId,
            @Nullable SendReceipt receipt,
            TopicAlias alias
    ) {
        return publish(
                generation,
                ticket,
                message,
                MessageProperties.bodySize(message),
                packetId,
                receipt,
                alias
        );
    }

    /// Queues `message`, whose payload and properties take `bodySize` bytes as
    /// [MessageProperties#bodySize] gives them. The caller passes the size that it measured once
    /// for the publication, because counting User Properties takes time in their length.
    SendQueue.OfferResult publish(
            long generation,
            long ticket,
            MqttMessage message,
            int bodySize,
            int packetId,
            @Nullable SendReceipt receipt,
            TopicAlias alias
    ) {
        synchronized (sending) {
            Connection connection = current;
            if (shutdown || connection == null || connection.generation != generation) {
                return SendQueue.OfferResult.CLOSED;
            }
            // Refuse an oversized payload or set of properties before even preparing the header.
            // Final admission below reserves the complete wire size, including that header,
            // atomically.
            SendQueue.OfferResult capacity = connection.queue.checkCapacity(
                    bodySize,
                    false
            );
            if (capacity != SendQueue.OfferResult.ACCEPTED) {
                return capacity;
            }
        }
        Outbound outbound;
        if (inProcess) {
            // The broker in the same JVM announces no Topic Aliases, so the packet carries its
            // topic.
            var publish = new Packet.Publish(
                    message.topic(),
                    payloadOf.apply(message),
                    message.qos(),
                    message.retain(),
                    false,
                    packetId,
                    MessageProperties.of(message)
            );
            outbound = new Outbound(
                    NO_BYTES,
                    message,
                    false,
                    false,
                    receipt,
                    publish,
                    codec.size(publish)
            );
        } else {
            byte[] header = publishHeader(message, packetId, alias);
            outbound = new Outbound(header, message, false, false, receipt, null, 0);
        }
        return enqueue(
                generation,
                ticket,
                outbound,
                false,
                false,
                Packet.Publish.class,
                false
        );
    }

    // Encoding sets DUP from the transport receipt, which may change until the send starts.
    private byte[] publishHeader(MqttMessage message, int packetId, TopicAlias alias) {
        Properties properties = MessageProperties.of(message);
        if (alias.value() != 0) {
            var entries = new ArrayList<>(properties.entries());
            entries.add(new Property.TwoByteValue(PropertyId.TOPIC_ALIAS, alias.value()));
            properties = new Properties(entries);
        }
        if (!alias.withTopic()) {
            return codec.encodeAliasPublishHeader(
                    message.qos(),
                    message.retain(),
                    false,
                    packetId,
                    properties,
                    message.payloadSize()
            );
        }
        return codec.encodePublishHeader(
                message.topic(),
                message.qos(),
                message.retain(),
                false,
                packetId,
                properties,
                message.payloadSize()
        );
    }

    SendQueue.OfferResult send(
            long generation,
            long ticket,
            Packet packet,
            @Nullable SendReceipt receipt
    ) {
        // Reserve capacity for connection progress, not for every MQTT control packet.
        boolean acknowledgement = packet instanceof Packet.PubAck
                || packet instanceof Packet.PubRec
                || packet instanceof Packet.PubRel
                || packet instanceof Packet.PubComp;
        boolean reserved = acknowledgement || packet instanceof Packet.Connect
                || packet instanceof Packet.Auth
                || packet instanceof Packet.PingReq
                || packet instanceof Packet.Disconnect;
        boolean notifyWritten = packet instanceof Packet.PubAck
                || packet instanceof Packet.PubRec
                || packet instanceof Packet.PubComp;
        // CONNECT carries credentials, and CONNECT and AUTH carry authentication data, so their
        // bytes never reach a log.
        boolean redacted = packet instanceof Packet.Connect || packet instanceof Packet.Auth;
        Outbound outbound = inProcess
                ? new Outbound(
                        NO_BYTES,
                        null,
                        notifyWritten,
                        redacted,
                        receipt,
                        packet,
                        codec.size(packet)
                )
                : new Outbound(
                        codec.encode(packet),
                        null,
                        notifyWritten,
                        redacted,
                        receipt,
                        null,
                        0
                );
        return enqueue(
                generation,
                ticket,
                outbound,
                reserved,
                acknowledgement,
                packet.getClass(),
                packet instanceof Packet.PingReq
        );
    }

    private SendQueue.OfferResult enqueue(
            long generation,
            long ticket,
            Outbound outbound,
            boolean reserved,
            boolean acknowledgement,
            Class<? extends Packet> packetType,
            boolean ping
    ) {
        synchronized (sending) {
            Connection connection = current;
            if (shutdown || connection == null || connection.generation != generation) {
                return SendQueue.OfferResult.CLOSED;
            }
            int size = outbound.size();
            SendQueue.OfferResult admitted = connection.queue.offer(
                    ticket,
                    outbound,
                    size,
                    reserved,
                    acknowledgement ? ACKNOWLEDGEMENT_COUNT_HEADROOM : 0,
                    acknowledgement ? ACKNOWLEDGEMENT_BYTE_HEADROOM : 0
            );
            if (admitted == SendQueue.OfferResult.ACCEPTED) {
                if (ping) {
                    // Counted before the sender can write it, so its answer is recognized.
                    connection.pings++;
                }
                // The type's name waits for the level, as for a received packet.
                if (log.isLoggable(Level.DEBUG)) {
                    log.debug("Queued {} ticket {} ({} bytes)",
                            packetType.getSimpleName(), ticket, size);
                }
                wakeSender(connection);
            }
            return admitted;
        }
    }

    private void run() {
        try {
            while (runNext()) {
                // Each call drops its MqttMessage and frame references before the next idle wait.
            }
        } catch (Throwable failure) {
            events.fatal(failure);
        } finally {
            boolean closed;
            synchronized (sending) {
                senderEnded = true;
                closed = closedLocked();
            }
            if (closed) {
                events.closed();
            }
        }
    }

    private boolean runNext() throws InterruptedException {
        Optional<Write> write = next();
        if (write.isEmpty()) {
            return false;
        }
        try {
            prepareAndSend(write.orElseThrow());
        } finally {
            // What the write completed, if the sender took the events over; see onSent.
            events.runHeld();
        }
        return true;
    }

    private Optional<Write> next() throws InterruptedException {
        while (true) {
            synchronized (sending) {
                if (shutdown) {
                    return Optional.empty();
                }
                Connection connection = current;
                if (connection != null) {
                    List<SendQueue.Send<Outbound>> batch =
                            connection.queue.pollBatch(batchByteLimit);
                    if (!batch.isEmpty()) {
                        // The transport reports the batch's write by the ticket of its last send.
                        connection.activeTicket = batch.getLast().ticket();
                        connection.activeSends = batch;
                        connection.senderOwnsActive = true;
                        return Optional.of(new Write(connection, batch));
                    }
                }
                senderIdle = true;
            }
            // Parks outside the monitor, so that the threads that give the sender work can take
            // it. An unpark in between leaves a permit, and a spurious return only makes the
            // sender look again.
            LockSupport.park(this);
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
        }
    }

    private void prepareAndSend(Write write) {
        Connection connection = write.connection();
        List<SendQueue.Send<Outbound>> sends = write.sends();
        try {
            Encoded encoded = encode(connection, sends);
            synchronized (sending) {
                if (connection.closed) {
                    return;
                }
                // Reserve ownership before the call: completion can arrive before send returns.
                connection.transportOwnsActive = true;
            }
            Transport.SendResult result;
            for (SendQueue.Send<Outbound> send : sends) {
                SendReceipt receipt = send.value().receipt();
                if (receipt != null) {
                    // The peer can reply before send returns or reports its write completion.
                    receipt.markStarted();
                }
            }
            try {
                result = encoded.writeTo(connection.transport, sends.getLast().ticket());
            } catch (RuntimeException failure) {
                ended(connection, failure);
                return;
            } catch (Error failure) {
                rejectActive(connection);
                throw failure;
            }
            if (result == Transport.SendResult.ACCEPTED) {
                for (SendQueue.Send<Outbound> send : sends) {
                    SendReceipt receipt = send.value().receipt();
                    if (receipt != null) {
                        receipt.markAccepted();
                    }
                }
            } else if (result == Transport.SendResult.CLOSED) {
                rejectActive(connection);
            }
        } finally {
            synchronized (sending) {
                connection.senderOwnsActive = false;
                releaseCompleted(connection);
            }
        }
    }

    /// What the one write of `sends` carries. Packets without payloads, such as acknowledgements,
    /// leave as one array on any transport. Otherwise, a transport that gathers takes the parts
    /// that [#parts] makes, a PUBLISH that goes alone with a payload of at least
    /// [#APART_PAYLOAD_BYTES] leaves as its header and then its payload on a transport that lets
    /// the sender write, and anything else leaves as one array.
    private Encoded encode(Connection connection, List<SendQueue.Send<Outbound>> sends) {
        if (connection.transport instanceof InprocTransport) {
            return new Encoded.Packets(packets(sends));
        }
        if (withoutPayloads(sends)) {
            return new Encoded.Whole(headers(sends));
        }
        if (connection.transport instanceof BlockingWriteTransport direct && direct.gathers()) {
            ByteBuffer[] parts = parts(sends);
            // Packets that join into one part, as small ones do, go as one array by the plain
            // write that they took before; only writes with a large header or payload gather.
            return parts.length == 1
                    ? new Encoded.Whole(parts[0].array())
                    : new Encoded.Gathered(parts);
        }
        if (sends.size() == 1 && connection.transport instanceof BlockingWriteTransport) {
            SendQueue.Send<Outbound> send = sends.getFirst();
            MqttMessage message = send.value().message();
            if (message != null && message.payloadSize() >= APART_PAYLOAD_BYTES) {
                byte[] header = send.value().currentHeader();
                log.trace("Write attempt for ticket {}: {} bytes of header and {} of payload",
                        send.ticket(), header.length, message.payloadSize());
                return new Encoded.Apart(header, payloadOf.apply(message));
            }
        }
        return new Encoded.Whole(encode(sends));
    }

    /// The parts of the one gathering write that carries `sends`, which [WriteParts] makes from
    /// each packet, or each PUBLISH header and payload.
    private ByteBuffer[] parts(List<SendQueue.Send<Outbound>> sends) {
        var parts = new WriteParts();
        for (SendQueue.Send<Outbound> send : sends) {
            Outbound outbound = send.value();
            MqttMessage message = outbound.message();
            if (message == null) {
                if (outbound.redacted()) {
                    log.trace("Write attempt for ticket {}: {} bytes (redacted)",
                            send.ticket(), outbound.header().length);
                } else {
                    log.trace("Write attempt for ticket {}: {}", send.ticket(), outbound.header());
                }
                parts.add(outbound.header());
                continue;
            }
            byte[] header = outbound.currentHeader();
            byte[] payload = payloadOf.apply(message);
            log.trace("Write attempt for ticket {}: {} bytes of header and {} of payload",
                    send.ticket(), header.length, payload.length);
            parts.add(header);
            parts.add(payload);
        }
        return parts.toArray();
    }

    /// The packets of `sends` as an in-process transport takes them, each as this attempt sends
    /// it, with the bytes that it takes on the wire.
    private static List<InprocLink.Item> packets(List<SendQueue.Send<Outbound>> sends) {
        var packets = new ArrayList<InprocLink.Item>(sends.size());
        for (SendQueue.Send<Outbound> send : sends) {
            Outbound outbound = send.value();
            Packet packet = outbound.currentPacket();
            if (log.isLoggable(Level.TRACE)) {
                log.trace("Write attempt for ticket {}: {} ({} bytes)",
                        send.ticket(), packet.getClass().getSimpleName(), outbound.packetSize());
            }
            packets.add(new InprocLink.Item(packet, outbound.packetSize()));
        }
        return packets;
    }

    private static boolean withoutPayloads(List<SendQueue.Send<Outbound>> sends) {
        for (SendQueue.Send<Outbound> send : sends) {
            if (send.value().message() != null) {
                return false;
            }
        }
        return true;
    }

    /// The bytes of `sends`, which carry no payloads, one after another as the one write that
    /// carries them, or the only send's own bytes.
    private byte[] headers(List<SendQueue.Send<Outbound>> sends) {
        if (sends.size() == 1) {
            return encode(sends.getFirst());
        }
        int length = 0;
        for (SendQueue.Send<Outbound> send : sends) {
            length += send.value().header().length;
        }
        var bytes = new byte[length];
        int at = 0;
        for (SendQueue.Send<Outbound> send : sends) {
            byte[] header = encode(send);
            System.arraycopy(header, 0, bytes, at, header.length);
            at += header.length;
        }
        return bytes;
    }

    /// The bytes of `sends`, one after another, as the one write that carries them.
    private byte[] encode(List<SendQueue.Send<Outbound>> sends) {
        if (sends.size() == 1) {
            return encode(sends.getFirst());
        }
        var parts = new ArrayList<byte[]>(sends.size());
        int length = 0;
        for (SendQueue.Send<Outbound> send : sends) {
            byte[] part = encode(send);
            parts.add(part);
            length += part.length;
        }
        var bytes = new byte[length];
        int offset = 0;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, bytes, offset, part.length);
            offset += part.length;
        }
        return bytes;
    }

    private byte[] encode(SendQueue.Send<Outbound> send) {
        byte[] bytes = send.value().encode(codec, payloadOf);
        if (send.value().redacted()) {
            log.trace("Write attempt for ticket {}: {} bytes (redacted)",
                    send.ticket(), bytes.length);
        } else {
            log.trace("Write attempt for ticket {}: {}", send.ticket(), bytes);
        }
        return bytes;
    }

    private void rejectActive(Connection connection) {
        synchronized (sending) {
            connection.queue.close();
            // A rejected or throwing send did not transfer ownership to the transport.
            connection.transportOwnsActive = false;
        }
    }

    private void ended(Connection connection, Throwable cause) {
        synchronized (sending) {
            if (!connection.closed) {
                connection.pendingEnd = cause;
            }
            connection.closed = true;
            connection.queue.close();
            connection.transportOwnsActive = false;
            releaseCompleted(connection);
        }
    }

    /// Caller holds sending. Inline callbacks cannot release a buffer still on the sender's stack.
    private void releaseCompleted(Connection connection) {
        if (!connection.senderOwnsActive && !connection.transportOwnsActive
                && connection.activeTicket != 0) {
            connection.queue.completed(connection.activeTicket);
            connection.activeTicket = 0;
            connection.activeSends = List.of();
            notifySendCapacity();
            List<Runnable> completions = connection.sendCompletions;
            connection.sendCompletions = List.of();
            // Return capacity before success is observable, and post before the next send.
            completions.forEach(Runnable::run);
            wakeSender(connection);
        }
        if (connection.sendCompletions.isEmpty() && connection.pendingEnd != null) {
            // A successful inline write precedes EOF even if send has not returned yet.
            // Without a success to preserve, termination never waits for the sender.
            Throwable cause = connection.pendingEnd;
            connection.pendingEnd = null;
            events.ended(connection.generation, cause);
            postedEnds++;
        }
    }

    /// Caller holds sending; only the current open connection can consume returned capacity.
    private void notifySendCapacity() {
        Connection connection = current;
        if (!shutdown && connection != null && !connection.closed
                && connection.queue.checkCapacity(0, true) != SendQueue.OfferResult.CLOSED) {
            events.sendCapacityAvailable(connection.generation);
        }
    }

    /// Caller holds sending, so a ready queue cannot race with the sender going idle.
    private void wakeSender(Connection connection) {
        if (current == connection && connection.queue.hasReady()
                && Thread.currentThread() != deferringThread) {
            unparkSender();
        }
    }

    /// The calling thread, which is about to run the client's events, writes the sends that they
    /// queue itself once it has let go of them, so that queuing them does not wake the sender;
    /// the thread then calls [#writeDeferred()].
    void deferWrites() {
        synchronized (sending) {
            deferringThread = Thread.currentThread();
        }
    }

    /// Ends [#deferWrites()]: writes the sends that wait on the calling thread, as the sender
    /// would, when the sender sleeps and the transport lets the client write, and otherwise leaves
    /// them to the sender. A sender that is busy takes them after its current write, and a write
    /// still outstanding wakes the sender for them once it completes. Called with no lock held,
    /// after the thread has let go of the client's events.
    void writeDeferred() {
        Write write = null;
        synchronized (sending) {
            deferringThread = null;
            Connection connection = current;
            if (connection != null && connection.queue.hasReady()) {
                if (senderIdle && !shutdown && writesOnCaller(connection.transport)) {
                    List<SendQueue.Send<Outbound>> batch =
                            connection.queue.pollBatch(batchByteLimit);
                    connection.activeTicket = batch.getLast().ticket();
                    connection.activeSends = batch;
                    connection.senderOwnsActive = true;
                    standInWriter = Thread.currentThread();
                    write = new Write(connection, batch);
                } else {
                    unparkSender();
                }
            }
        }
        if (write != null) {
            try {
                prepareAndSend(write);
            } finally {
                synchronized (sending) {
                    standInWriter = null;
                }
                events.runHeld();
            }
        }
    }

    /// Whether the sender has found nothing to write and sleeps; for tests.
    boolean senderSleeps() {
        synchronized (sending) {
            return senderIdle;
        }
    }

    /// Caller holds sending. Unparks the sender if it has gone idle.
    private void unparkSender() {
        if (senderIdle) {
            senderIdle = false;
            LockSupport.unpark(sender);
        }
    }

    /// Whether `transport` lets the client write on its own thread, rather than hand each write
    /// to a thread of the transport's.
    private static boolean writesOnCaller(Transport transport) {
        return transport instanceof BlockingWriteTransport || transport instanceof InprocTransport;
    }

    /// No PINGREQ precedes CONNACK, so an answering PINGRESP cannot overtake it.
    private boolean answersPing(Connection connection) {
        synchronized (sending) {
            if (connection.pings == 0) {
                return false;
            }
            connection.pings--;
            return true;
        }
    }

    /// The receive capacity that the properties of `packet` take beyond its size.
    private static int propertyCost(Packet packet) {
        return PROPERTY_COST * packet.properties().entries().size();
    }

    /// Stops reading the connection of `generation` until [#resumeReading(long)], where its
    /// transport can pause. Called on any thread, including inside the transport's callbacks.
    void pauseReading(long generation) {
        PausableTransport transport = pausable(generation);
        if (transport != null) {
            transport.pauseReading();
        }
    }

    void resumeReading(long generation) {
        PausableTransport transport = pausable(generation);
        if (transport != null) {
            transport.resumeReading();
        }
    }

    private @Nullable PausableTransport pausable(long generation) {
        Connection connection;
        synchronized (sending) {
            connection = current;
        }
        return connection != null && connection.generation == generation
                && connection.transport instanceof PausableTransport transport ? transport : null;
    }

    private boolean isClosed(Connection connection) {
        synchronized (sending) {
            return connection.closed;
        }
    }

    /// Closes the current connection like [#close()], but goes on handing over what it receives
    /// and reports its end through [Events#ended] once its transport has closed.
    void finish() {
        Connection connection;
        synchronized (sending) {
            connection = current;
            current = null;
            if (connection != null) {
                connection.queue.close();
            }
            unparkSender();
        }
        if (connection != null) {
            try {
                connection.transport.close();
            } catch (Throwable failure) {
                log.warn("Transport close failed for {} at {}", clientId, endpoint, failure);
            }
        }
    }

    void close() {
        Connection connection;
        synchronized (sending) {
            connection = current;
            current = null;
            if (connection != null) {
                connection.closed = true;
                connection.queue.close();
            }
            unparkSender();
        }
        if (connection != null) {
            try {
                connection.transport.close();
            } catch (Throwable failure) {
                log.warn("Transport close failed for {} at {}", clientId, endpoint, failure);
            }
        }
    }

    void shutdown() {
        synchronized (sending) {
            shutdown = true;
        }
        close();
        boolean closed;
        synchronized (sending) {
            closed = closedLocked();
        }
        if (closed) {
            events.closed();
        }
    }

    /// Whether a transport that I/O started has not yet reported its close, so that it may still
    /// send what it took.
    boolean transportsOpen() {
        synchronized (sending) {
            return openTransports > 0;
        }
    }

    /// A transport reported its close or failed to start; each counts once, even if a transport
    /// reports again.
    private void released(Connection connection) {
        boolean none;
        boolean closed;
        synchronized (sending) {
            if (connection.released) {
                return;
            }
            connection.released = true;
            openTransports--;
            none = openTransports == 0;
            closed = closedLocked();
        }
        if (none) {
            events.transportsClosed();
        }
        if (closed) {
            events.closed();
        }
    }

    /// Caller holds sending. True once, when shutdown has left nothing that calls a transport.
    private boolean closedLocked() {
        if (shutdown && openTransports == 0 && senderEnded && !closeReported) {
            closeReported = true;
            return true;
        }
        return false;
    }

    /// Sends holding the client-wide budget, including those an ended connection still owns.
    int sends() {
        return budget.count();
    }

    long sendBytes() {
        return budget.bytes();
    }

    /// The most writes of any packet that the send queue holds, in its regular and reserved
    /// quotas together.
    int sendLimit() {
        return regularSendLimit + RESERVED_SEND_LIMIT;
    }

    /// The most bytes that the send queue holds, in its regular and reserved quotas together.
    long sendByteLimit() {
        return (long) REGULAR_SEND_BYTE_LIMIT + RESERVED_SEND_BYTE_LIMIT;
    }

    /// Counts connection ends posted to the actor. The count changes under the send monitor
    /// after the post returns, so a caller that sees it can order later events after the end.
    long postedEnds() {
        synchronized (sending) {
            return postedEnds;
        }
    }

    /// activeTicket names the queue's active batch by its last send, or 0; their capacity returns
    /// only after neither the sender nor the transport still uses them.
    private static final class Connection {

        final long generation;
        final Transport transport;
        final SendQueue<Outbound> queue;
        boolean closed;
        long activeTicket;
        List<SendQueue.Send<Outbound>> activeSends = List.of();
        boolean senderOwnsActive;
        boolean transportOwnsActive;
        // The completions of a written batch, which run once its capacity has returned.
        List<Runnable> sendCompletions = List.of();
        @Nullable Throwable pendingEnd;
        // Admitted PINGREQs that no PINGRESP has answered yet.
        int pings;
        // Whether the reader runs the events of the read under way itself; only it uses this.
        boolean readsHere;
        // The transport has reported its close or failed to start.
        boolean released;

        Connection(long generation, Transport transport, SendQueue<Outbound> queue) {
            this.generation = generation;
            this.transport = transport;
            this.queue = queue;
        }
    }

    /// The complete packet, or a PUBLISH header to which the sender appends the message's payload;
    /// or, for a broker in the same JVM, the packet as it is, with the bytes that it takes on the
    /// wire, and no header.
    private record Outbound(
            byte[] header,
            @Nullable MqttMessage message,
            boolean notifyWritten,
            boolean redacted,
            @Nullable SendReceipt receipt,
            @Nullable Packet packet,
            int packetSize
    ) {

        int size() {
            if (packet != null) {
                return packetSize;
            }
            return header.length + (message == null ? 0 : message.payloadSize());
        }

        /// The packet as this attempt passes it, with DUP set once the transport has accepted an
        /// earlier attempt, as [#currentHeader()] sets it.
        Packet currentPacket() {
            Packet current = requireNonNull(packet, "packet");
            SendReceipt earlier = receipt;
            boolean resent = earlier != null && earlier.accepted();
            if (resent && current instanceof Packet.Publish publish) {
                return new Packet.Publish(
                        publish.topic(),
                        publish.payload(),
                        publish.qos(),
                        publish.retain(),
                        true,
                        publish.packetId(),
                        publish.properties()
                );
            }
            return current;
        }

        byte[] encode(PacketCodec codec, Function<MqttMessage, byte[]> payloadOf) {
            if (message == null) {
                return header;
            }
            return codec.encodePublish(currentHeader(), payloadOf.apply(message));
        }

        /// The PUBLISH header as this attempt sends it, with DUP set once the transport has
        /// accepted an earlier attempt. The sole sender has returned from every earlier attempt
        /// before encoding this one, even if its queue admission preceded the old transport's
        /// send return.
        byte[] currentHeader() {
            if (receipt == null || !receipt.accepted()) {
                return header;
            }
            byte[] marked = header.clone();
            marked[0] |= 0x08;
            return marked;
        }
    }

    private record Write(Connection connection, List<SendQueue.Send<Outbound>> sends) {
    }

    /// What one write carries: one array, a PUBLISH header and its payload, which the transport
    /// writes one after the other, or parts that it writes where they lie.
    private sealed interface Encoded {

        Transport.SendResult writeTo(Transport transport, long ticket);

        record Whole(byte[] bytes) implements Encoded {

            // Writing here saves handing the write to a thread of the transport's own.
            @Override
            public Transport.SendResult writeTo(Transport transport, long ticket) {
                return transport instanceof BlockingWriteTransport direct
                        ? direct.write(ticket, bytes)
                        : transport.send(ticket, bytes);
            }
        }

        record Apart(byte[] header, byte[] payload) implements Encoded {

            // Only a transport that lets the sender write takes the parts apart; see encode.
            @Override
            public Transport.SendResult writeTo(Transport transport, long ticket) {
                return ((BlockingWriteTransport) transport).write(ticket, header, payload);
            }
        }

        record Gathered(ByteBuffer[] parts) implements Encoded {

            // Only a transport that gathers takes parts; see encode.
            @Override
            public Transport.SendResult writeTo(Transport transport, long ticket) {
                return ((BlockingWriteTransport) transport).writeParts(ticket, parts);
            }
        }

        record Packets(List<InprocLink.Item> packets) implements Encoded {

            // Only an in-process transport takes packets; see encode.
            @Override
            public Transport.SendResult writeTo(Transport transport, long ticket) {
                return ((InprocTransport) transport).write(ticket, packets);
            }
        }
    }
}
