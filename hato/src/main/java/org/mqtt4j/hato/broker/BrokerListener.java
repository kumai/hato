package org.mqtt4j.hato.broker;

import java.net.InetSocketAddress;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.Optional;

import org.mqtt4j.hato.MqttVersion;
import org.mqtt4j.hato.Topic;

/// Receives the notifications of a broker, apart from the broker's I/O and the handling of its
/// clients: a listener that takes its time delays only its own later notifications. The calls
/// come one at a time, except [#onFailed(Throwable)], which waits for no other call and can run
/// at the same time as one; a listener whose methods share state must allow for that. The
/// default methods do nothing, so a listener overrides the ones that it needs.
///
/// The notifications of the connections of one client identifier come in the order in which
/// the connections came and went: that one connected, that it disconnected, that the next one
/// connected, and so on, also when a connection takes the session over from another. So a
/// listener can follow which clients are connected. While the listener falls behind, the broker
/// holds these notifications up to an internal limit, beyond which it drops the oldest one that
/// the listener has yet to hear of. The listener hears nothing of the connections that the
/// broker's own end closes: those that [MqttBroker#close()] closes, those that a shutdown closes
/// as it ends (see [MqttBroker#shutdown(java.time.Duration)]), and those that an internal
/// failure ends.
///
/// Listener exceptions are logged and do not affect the broker. Interrupt status left by a call
/// is cleared before the next call.
public interface BrokerListener {

    /// Called when the broker has accepted a client, after its [Authenticator] or
    /// [EnhancedAuthenticator], if any, has accepted it. The call tells of the broker's
    /// acceptance, not that the client has received its CONNACK. A connection that the broker
    /// refuses is not reported.
    ///
    /// @param connection
    ///   the client's connection, which the notification of its end carries again
    default void onConnected(Connection connection) {
    }

    /// Called when a connection that [#onConnected(Connection)] reported has ended.
    ///
    /// @param connection
    ///   the object that [#onConnected(Connection)] received for the connection
    /// @param reason
    ///   why the connection ended
    default void onDisconnected(Connection connection, DisconnectReason reason) {
    }

    /// Called when the broker's limits have kept QoS 1 or QoS 2 deliveries from the client
    /// `clientId`, whose connection and session go on without them. While the listener takes its
    /// time, the broker counts on, so one call can report many deliveries. QoS 0 deliveries that
    /// the limits drop are not reported.
    ///
    /// @param clientId
    ///   the identifier of the client that lost deliveries
    /// @param count
    ///   how many deliveries the client has lost since the last call for it
    default void onDropped(String clientId, long count) {
    }

    /// Called for QoS 1 and QoS 2 deliveries that clients have lost while the listener fell
    /// behind. The broker keeps counts for a bounded number of clients until the listener takes
    /// them, and counts the losses of further clients together, without their identifiers.
    ///
    /// @param count
    ///   how many such deliveries clients have lost since the last call
    default void onDroppedUnattributed(long count) {
    }

    /// Called once if an internal failure stops the broker, rather than [MqttBroker#close()]; a
    /// broker that the application closes first never calls it. The broker logs the failure as
    /// well.
    ///
    /// This call waits for no other call of the listener: it can run while another one, such
    /// as a report of dropped deliveries, is still in progress or just beginning as the broker
    /// stops. No other notification begins once the broker has ended.
    ///
    /// The broker goes on ending without waiting for this call, so its listening ports may still
    /// be in use and its connections open while the call runs. [MqttBroker#close()], whether
    /// called here or later, returns once the ports are free and every connection is closed, and
    /// [MqttBroker#terminated()] completes only after this call and any other call in progress
    /// have returned.
    ///
    /// @param failure
    ///   what stopped the broker
    default void onFailed(Throwable failure) {
    }

    /// A connection of a client, as the broker reports it. The broker passes the same object to
    /// both notifications of a connection and shows it in [MqttBroker#clients()], and the object
    /// has no equality of its own. [MqttBroker#disconnect(BrokerListener.Connection)] closes the
    /// connection that the object stands for. A listener's tests can implement this interface.
    interface Connection {

        /// {@return the identifier of the client, which the broker assigns to an MQTT 5.0 client
        /// that connected without one}
        String clientId();

        /// {@return the user name of the client's CONNECT, if it had one}
        default Optional<String> username() {
            return Optional.empty();
        }

        /// {@return the address that the connection comes from, or empty for a client in the
        /// same JVM}
        Optional<InetSocketAddress> remoteAddress();

        /// {@return the MQTT version of the connection}
        MqttVersion version();

        /// {@return the topic of the Will in the client's CONNECT, if the CONNECT had a Will}
        /// The topic stays with the connection whether the Will goes out or not.
        default Optional<Topic> willTopic() {
            return Optional.empty();
        }

        /// {@return whether the client connected to the broker's TLS listener}
        default boolean overTls() {
            return false;
        }

        /// The certificate chain that the client presented in its TLS handshake, the client's own
        /// certificate first: the chain that the [Authenticator] or the [EnhancedAuthenticator]
        /// that decided on the client, if one did, received in
        /// [Authenticator.Request#clientCertificates()]. Nothing checks the chain again while
        /// the connection lasts, so an application that ends the connections whose certificates
        /// expire or are revoked meanwhile does so with
        /// [MqttBroker#disconnect(BrokerListener.Connection)], which leaves a later connection of
        /// the same client open.
        ///
        /// @return the client's certificate chain, or an empty list for a client that connected
        ///   without TLS or presented no certificate
        default List<X509Certificate> clientCertificates() {
            return List.of();
        }
    }

    /// Why a connection ended.
    enum DisconnectReason {

        /// The client sent DISCONNECT, whatever its MQTT 5.0 reason code.
        CLIENT_DISCONNECT,

        /// The broker received nothing from the client for one and a half times its keep-alive.
        KEEP_ALIVE_TIMEOUT,

        /// The network connection closed without a DISCONNECT, or reading from it or writing to
        /// it failed.
        CONNECTION_LOST,

        /// Another connection with the same client identifier took the session over.
        TAKEN_OVER,

        /// The application closed the connection with [MqttBroker#disconnect(String)] or
        /// [MqttBroker#disconnect(BrokerListener.Connection)].
        APPLICATION,

        /// The client broke the protocol, or a limit that the broker set for it, such as the
        /// largest packet that the broker takes or the time to answer as it authenticates again,
        /// or made a request whose answer its own Maximum Packet Size does not take.
        PROTOCOL_ERROR,

        /// The broker failed to handle the connection, and ended it alone. So it is when the
        /// application's [EnhancedAuthenticator] fails as the client authenticates again, by a
        /// call that throws or returns null.
        BROKER_ERROR,

        /// The client asked to authenticate again, and the application's
        /// [EnhancedAuthenticator] refused it, or had given the connection no way to.
        REAUTHENTICATION_REFUSED,

        /// The time until which the client's authentication was valid came, as an
        /// [EnhancedAuthenticator] can set it.
        AUTHENTICATION_EXPIRED
    }
}
