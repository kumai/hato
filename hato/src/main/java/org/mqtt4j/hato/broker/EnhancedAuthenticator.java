package org.mqtt4j.hato.broker;

import java.time.Instant;
import java.util.Optional;

import org.jspecify.annotations.Nullable;

import static java.util.Objects.requireNonNull;

/// Authenticates the clients that connect with one Authentication Method of MQTT 5.0, in an
/// exchange of authentication data with the client that takes as many steps as the method needs
/// (enhanced authentication, MQTT 5.0 section 4.12). The application registers one for each
/// method that its clients use, with
/// [MqttBrokerBuilder#enhancedAuthenticator(String, EnhancedAuthenticator)]; the [Authenticator],
/// if the broker has one, goes on deciding on the clients that connect without a method.
///
/// For each CONNECT that names its method, the broker calls [#begin(Authenticator.Request)]
/// once, and then [Exchange#next(Input)] of the exchange that it returned once for each
/// authentication data that the client sends: that of the CONNECT first, then that of each AUTH
/// packet. What a call returns is a step of the exchange: a step that challenges the client has
/// the broker send it an AUTH packet and wait for its next one, a step that accepts the client
/// has the broker accept the CONNECT, and a step that refuses it has the broker refuse the
/// CONNECT and close the connection; see [InitialStep].
///
/// The broker ties no client identifier to a user, here as with an [Authenticator]. A client
/// that a step accepts takes the place of an earlier connection of its identifier and takes over
/// the session of that identifier, with what waits there within the scope that the step gives,
/// whoever connected with the identifier before. So an exchange checks, before it accepts a
/// client, that the identity that it has authenticated may use the identifier of the request,
/// [Authenticator.Request#clientId()]: a method proves who the client is, not that the
/// identifier is its own.
///
/// The broker never runs two calls of one exchange at once: it makes each call after the one
/// before has returned, though not always on the same thread, so an exchange keeps its state
/// without synchronization. The exchanges of different connections run at the same time, so
/// several threads call the authenticator itself at once. A call may take its time, as for a
/// database lookup. At most a bounded number of calls run at once, and a call that comes while
/// as many run as the broker allows waits for one of them to return.
///
/// [MqttBrokerBuilder#authenticationTimeout(java.time.Duration)] limits the whole authentication
/// of a CONNECT, from the CONNECT to the step that accepts or refuses the client: the time that
/// the calls take, the time that they wait for their turn, and the time that the client takes
/// to answer count alike, and an AUTH packet from the client does not extend it. A client whose
/// authentication takes longer is refused with Server unavailable, without the call that still
/// waited then, and a step that comes after that is ignored. The broker does not count the steps
/// of an exchange.
///
/// A client is refused with Server unavailable as well when a call throws or returns null. The
/// broker takes an exception for a failure of the application, not for a refusal of the client:
/// where a mechanism reports wrong credentials with an exception, catch it and return
/// [InitialStep#refuseBadCredentials()]. Authentication data for the client has at most 65535
/// bytes, the most that a packet carries: the methods that give a step its data throw
/// [IllegalArgumentException] for more, which is such a failure when it leaves a call.
///
/// The broker keeps the authentication data out of its logs. [MqttBroker#close()] interrupts the
/// calls that are running, and [MqttBroker#terminated()] completes only once they have returned.
///
/// ## Re-authentication
///
/// A client that the authenticator accepted can authenticate again on its connection, with an
/// AUTH packet that asks for it, if the step that accepted it carries a [Reauthentication]; see
/// [InitialStep.Accepted#withReauthentication(Reauthentication)]. For each such AUTH packet, the
/// broker calls [Reauthentication#begin()] once, and then the exchange that it returned as above:
/// with the authentication data of that AUTH packet first, then with that of each AUTH packet
/// that answers a challenge. A step ends the exchange by renewing the authentication, which the
/// broker confirms to the client, or by refusing it, which closes the connection with DISCONNECT
/// Not authorized; see [RenewalStep]. Without a [Reauthentication], the broker refuses to
/// authenticate the client again and closes its connection in the same way.
///
/// Re-authentication never changes what the client may do: the connection goes on with the
/// [Authenticator.Scope] that accepted it, and the client's other packets flow as before while
/// an exchange runs. The broker does not look into the exchange, so it is the application that
/// keeps a renewal to the same identity and the same rights, and refuses any other; a client
/// that is refused connects again and authenticates from the start.
///
/// While a client authenticates again, the timeout limits only how long the client takes to
/// answer each challenge; a client that takes longer loses its connection with DISCONNECT
/// Unspecified error. The broker limits neither the time that the calls take nor the steps of an
/// exchange, so it is the method that limits how many steps a re-authentication takes, and the
/// application that limits how long its calls take: calls that do not return make the
/// re-authentications of other connections wait for their turn. When a call throws or returns
/// null, the connection ends with DISCONNECT Unspecified error.
///
/// ## Validity
///
/// A step that accepts a client, or that renews its authentication, can say until when the
/// authentication is valid; see [InitialStep.Accepted#withValidUntil(Instant)] and
/// [RenewalStep.Renewed#withValidUntil(Instant)]. At that time the broker closes the connection
/// with DISCONNECT Maximum connect time, unless a renewal has set another time by then. A
/// re-authentication that is still under way does not extend the time, so a client begins to
/// authenticate again well before it. An application that needs a margin adds it to the time,
/// and avoids giving many connections the same time, which would have all their clients
/// authenticate again together. The broker measures how far away the time is as it receives the
/// step, and does not follow changes of the system clock after that.
@FunctionalInterface
public interface EnhancedAuthenticator {

    /// Begins the exchange for the CONNECT that `request` describes, which names the method of
    /// this authenticator. The exchange holds what the method has to remember between its steps.
    ///
    /// @param request
    ///   what the broker knows of the client, as an [Authenticator] learns it
    /// @return
    ///   the exchange that authenticates the client
    /// @throws Exception
    ///   if the exchange cannot begin, which refuses the client
    Exchange<InitialStep> begin(Authenticator.Request request) throws Exception;

    /// One authentication of a connecting client, or one re-authentication of a connected one:
    /// the state of the method between its steps. The broker lets go of an exchange when it
    /// ends, whether a step ended it or the connection did, and tells the exchange of neither.
    ///
    /// @param <S>
    ///   the steps of the exchange: [InitialStep] for a connecting client, and [RenewalStep] for
    ///   a re-authentication
    @FunctionalInterface
    interface Exchange<S> {

        /// Takes the next authentication data of the client and says how the exchange goes on.
        ///
        /// @param input
        ///   what the client sent in one packet
        /// @return
        ///   the step that follows
        /// @throws Exception
        ///   if the step cannot be made, which ends the exchange as a failure of the
        ///   application, not as a refusal of the client
        S next(Input input) throws Exception;
    }

    /// What a client sent in one packet of an exchange: a CONNECT or an AUTH packet.
    interface Input {

        /// {@return a copy of the authentication data of the packet, or empty for a packet
        /// without Authentication Data} Authentication data of no bytes is present, as an array
        /// of length zero.
        Optional<byte[]> data();
    }

    /// Begins the re-authentications of one connection. The application gives one to the step
    /// that accepts a client, and so can hand what it learned of the client then, such as its
    /// identity, to the re-authentications of that client. It lasts as long as the connection: a
    /// client that connects again authenticates from the start.
    @FunctionalInterface
    interface Reauthentication {

        /// Begins the exchange for an AUTH packet with which the client asks to authenticate
        /// again. The broker runs one such exchange of a connection at a time.
        ///
        /// @return
        ///   the exchange that authenticates the client again
        /// @throws Exception
        ///   if the exchange cannot begin, which ends the connection
        Exchange<RenewalStep> begin() throws Exception;
    }

    /// A step in the authentication of a connecting client: to challenge the client for more
    /// authentication data, to accept it, or to refuse it.
    sealed interface InitialStep {

        /// {@return a step that sends the client an AUTH packet without authentication data and
        /// waits for the client's next one}
        static InitialStep challenge() {
            return Challenge.WITHOUT_DATA;
        }

        /// {@return a step that sends the client an AUTH packet with a copy of `data` and waits
        /// for the client's next one}
        ///
        /// @param data
        ///   the authentication data for the client, which may have no bytes
        /// @throws IllegalArgumentException
        ///   if `data` has more than 65535 bytes
        static InitialStep challenge(byte[] data) {
            return new Challenge(kept(data));
        }

        /// {@return a step that accepts the client, which may do what `scope` allows} The CONNACK
        /// names the method. The step can carry more: see [Accepted]. An exchange returns it
        /// only once it has checked that the client may use its identifier, which the broker
        /// does not check; see [EnhancedAuthenticator].
        ///
        /// @param scope
        ///   what the client may do
        static Accepted accept(Authenticator.Scope scope) {
            return new Accepted(requireNonNull(scope, "scope"), null, null, null);
        }

        /// {@return a step that refuses the client for its credentials, with Bad user name or
        /// password}
        static InitialStep refuseBadCredentials() {
            return Refused.BAD_CREDENTIALS;
        }

        /// {@return a step that refuses the client, which is not authorized to connect, with Not
        /// authorized}
        static InitialStep refuseNotAuthorized() {
            return Refused.NOT_AUTHORIZED;
        }

        /// A step that challenges the client: the broker sends it an AUTH packet and waits for
        /// its next one.
        final class Challenge implements InitialStep {

            private static final Challenge WITHOUT_DATA = new Challenge(null);

            private final byte @Nullable [] data;

            private Challenge(byte @Nullable [] data) {
                this.data = data;
            }

            /// {@return a copy of the authentication data for the client, or empty for an AUTH
            /// packet without Authentication Data}
            public Optional<byte[]> data() {
                return copyOf(data);
            }
        }

        /// A step that accepts the client. It can carry the last authentication data of the
        /// method, a [Reauthentication], and the time until which the authentication is valid;
        /// each `with` method returns a step that carries one more and leaves this one as it is.
        final class Accepted implements InitialStep {

            private final Authenticator.Scope scope;

            private final byte @Nullable [] data;

            private final @Nullable Reauthentication reauthentication;

            private final @Nullable Instant validUntil;

            private Accepted(
                    Authenticator.Scope scope,
                    byte @Nullable [] data,
                    @Nullable Reauthentication reauthentication,
                    @Nullable Instant validUntil
            ) {
                this.scope = scope;
                this.data = data;
                this.reauthentication = reauthentication;
                this.validUntil = validUntil;
            }

            /// {@return this step with a copy of `value` as the authentication data that the
            /// CONNACK carries, as for a method that ends with data from the server} Without it,
            /// the CONNACK has no Authentication Data.
            ///
            /// @param value
            ///   the last authentication data for the client, which may have no bytes
            /// @throws IllegalArgumentException
            ///   if `value` has more than 65535 bytes
            public Accepted withData(byte[] value) {
                return new Accepted(scope, kept(value), reauthentication, validUntil);
            }

            /// {@return this step with `value` to begin the re-authentications of the connection}
            /// Without it, the broker refuses to authenticate the client again and closes its
            /// connection if it asks.
            ///
            /// @param value
            ///   what begins each re-authentication of the connection
            public Accepted withReauthentication(Reauthentication value) {
                return new Accepted(
                        scope,
                        data,
                        requireNonNull(value, "reauthentication"),
                        validUntil
                );
            }

            /// {@return this step with `value` as the time until which the authentication is
            /// valid} The broker closes the connection then, unless a re-authentication has set
            /// another time. A client whose time has passed already is refused as not
            /// authorized. Without it, the authentication is valid as long as the connection
            /// lasts.
            ///
            /// @param value
            ///   the time until which the authentication is valid
            public Accepted withValidUntil(Instant value) {
                return new Accepted(
                        scope,
                        data,
                        reauthentication,
                        requireNonNull(value, "validUntil")
                );
            }

            /// {@return what the client may do}
            public Authenticator.Scope scope() {
                return scope;
            }

            /// {@return a copy of the authentication data that the CONNACK carries, if the step
            /// has any}
            public Optional<byte[]> data() {
                return copyOf(data);
            }

            /// {@return what begins the re-authentications of the connection, if the step has it}
            public Optional<Reauthentication> reauthentication() {
                return Optional.ofNullable(reauthentication);
            }

            /// {@return the time until which the authentication is valid, if the step has one}
            public Optional<Instant> validUntil() {
                return Optional.ofNullable(validUntil);
            }
        }

        /// A step that refuses the client, for its credentials or as not authorized.
        enum Refused implements InitialStep {

            /// Refuses the client for its credentials.
            BAD_CREDENTIALS,

            /// Refuses the client, which is not authorized to connect.
            NOT_AUTHORIZED
        }
    }

    /// A step in a re-authentication: to challenge the client for more authentication data, to
    /// renew its authentication, or to refuse it. No step changes what the client may do.
    sealed interface RenewalStep {

        /// {@return a step that sends the client an AUTH packet without authentication data and
        /// waits for the client's next one}
        static RenewalStep challenge() {
            return Challenge.WITHOUT_DATA;
        }

        /// {@return a step that sends the client an AUTH packet with a copy of `data` and waits
        /// for the client's next one}
        ///
        /// @param data
        ///   the authentication data for the client, which may have no bytes
        /// @throws IllegalArgumentException
        ///   if `data` has more than 65535 bytes
        static RenewalStep challenge(byte[] data) {
            return new Challenge(kept(data));
        }

        /// {@return a step that renews the authentication of the client, which the broker
        /// confirms with an AUTH packet} The connection goes on as it is. The step can carry
        /// more: see [Renewed].
        static Renewed renewed() {
            return Renewed.PLAIN;
        }

        /// {@return a step that refuses to authenticate the client again, which closes its
        /// connection with DISCONNECT Not authorized}
        static RenewalStep refuse() {
            return Refused.INSTANCE;
        }

        /// A step that challenges the client: the broker sends it an AUTH packet and waits for
        /// its next one.
        final class Challenge implements RenewalStep {

            private static final Challenge WITHOUT_DATA = new Challenge(null);

            private final byte @Nullable [] data;

            private Challenge(byte @Nullable [] data) {
                this.data = data;
            }

            /// {@return a copy of the authentication data for the client, or empty for an AUTH
            /// packet without Authentication Data}
            public Optional<byte[]> data() {
                return copyOf(data);
            }
        }

        /// A step that renews the authentication of the client. It can carry the last
        /// authentication data of the method and the time until which the authentication is
        /// valid; each `with` method returns a step that carries one more and leaves this one
        /// as it is.
        final class Renewed implements RenewalStep {

            private static final Renewed PLAIN = new Renewed(null, null);

            private final byte @Nullable [] data;

            private final @Nullable Instant validUntil;

            private Renewed(byte @Nullable [] data, @Nullable Instant validUntil) {
                this.data = data;
                this.validUntil = validUntil;
            }

            /// {@return this step with a copy of `value` as the authentication data that the
            /// AUTH packet which confirms the renewal carries} Without it, that packet has no
            /// Authentication Data.
            ///
            /// @param value
            ///   the last authentication data for the client, which may have no bytes
            /// @throws IllegalArgumentException
            ///   if `value` has more than 65535 bytes
            public Renewed withData(byte[] value) {
                return new Renewed(kept(value), validUntil);
            }

            /// {@return this step with `value` as the time until which the authentication is
            /// valid, in place of the time that the connection had} A time that has passed
            /// already closes the connection with DISCONNECT Maximum connect time. Without it,
            /// the connection keeps the time that it had, or stays without one.
            ///
            /// @param value
            ///   the time until which the authentication is valid
            public Renewed withValidUntil(Instant value) {
                return new Renewed(data, requireNonNull(value, "validUntil"));
            }

            /// {@return a copy of the authentication data that the AUTH packet which confirms
            /// the renewal carries, if the step has any}
            public Optional<byte[]> data() {
                return copyOf(data);
            }

            /// {@return the time until which the authentication is valid, if the step sets one}
            public Optional<Instant> validUntil() {
                return Optional.ofNullable(validUntil);
            }
        }

        /// A step that refuses to authenticate the client again.
        final class Refused implements RenewalStep {

            private static final Refused INSTANCE = new Refused();

            private Refused() {
            }
        }
    }

    // The copy that a step keeps of the authentication data `data` that the application gives it,
    // which is no longer than the Authentication Data of a packet can be.
    private static byte[] kept(byte[] data) {
        requireNonNull(data, "data");
        if (data.length > 65_535) {
            throw new IllegalArgumentException("Authentication data exceeds 65535 bytes");
        }
        return data.clone();
    }

    // The authentication data that a step holds, as the copy that the step gives out each time.
    private static Optional<byte[]> copyOf(byte @Nullable [] data) {
        return (data == null) ? Optional.empty() : Optional.of(data.clone());
    }
}
