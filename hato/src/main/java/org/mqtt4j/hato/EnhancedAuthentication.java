package org.mqtt4j.hato;

import java.util.Optional;

/// Authenticates the client to the broker with one Authentication Method of MQTT 5.0, in an
/// exchange of authentication data with the broker that takes as many steps as the method needs
/// (enhanced authentication, MQTT 5.0 section 4.12). The application registers one, with the
/// name of its method, with
/// [MqttClientBuilder#enhancedAuthentication(String, EnhancedAuthentication)].
///
/// For each connection attempt, the client calls [#begin()] once, and then the exchange that it
/// returned: [Exchange#first()] once, whose authentication data the CONNECT carries with the
/// method; [Exchange#answer(Input)] once for each AUTH packet with which the broker continues
/// the authentication, whose result an AUTH packet takes back to the broker; and
/// [Exchange#accepted(Input)] once when the broker accepts the connection. An attempt to
/// reconnect begins with [#begin()] as well, and has an exchange of its own.
///
/// The client never runs two calls of one exchange at once: it makes each call after the one
/// before has returned, so an exchange keeps its state without synchronization. The calls run on
/// a thread of their own and may block, as for a request to another service. A call should
/// respond to interruption: the client interrupts the one that runs when its attempt ends or the
/// client closes. A call that ignores the interruption delays the calls of a later attempt, and
/// the evaluation of the credentials supplier for it, until it returns. Closing the client does
/// not wait for it, but [MqttClient#terminated()] completes only after it returns, so such a
/// call should bound its own wait.
///
/// The [connection timeout][MqttClientBuilder#connectionTimeout(java.time.Duration)] is the
/// deadline for establishing the connection of an attempt, with the calls and the broker's
/// packets, and an AUTH packet from the broker does not extend it.
///
/// The connection is established when [Exchange#accepted(Input)] returns, and not before:
/// [MqttClient#connect()] completes then, and the client sends nothing until then, so the call
/// should return quickly. When it throws, the client closes the connection, with a DISCONNECT
/// that has the broker publish no Will where it can still send one, and the attempt fails.
///
/// [MqttClient#disconnect()] does not stop an attempt, so the client may call the exchange
/// after it too.
///
/// A call that throws, a call that returns null, the timeout, and a broker that breaks the
/// protocol each fail only their attempt, with [MqttConnectException]. Whether the client then
/// reconnects follows its [ReconnectPolicy], as after a failure of its credentials supplier.
///
/// [MqttClient#reauthenticate()] authenticates an established connection again, with an
/// exchange of its own that begins with [#begin()] as well: an AUTH packet carries the data of
/// [Exchange#first()] to the broker, and [Exchange#accepted(Input)] gets the AUTH packet with
/// which the broker completes the re-authentication. The connection timeout does not bound
/// these calls; the client interrupts the one that runs when the connection ends or the client
/// begins to disconnect. What a failure does then is described there.
///
/// MQTT 3.1.1 has no enhanced authentication; see
/// [MqttClientBuilder#enhancedAuthentication(String, EnhancedAuthentication)].
@FunctionalInterface
public interface EnhancedAuthentication {

    /// Begins the exchange of one connection attempt or of one re-authentication. The exchange
    /// holds what the method has to remember between its steps.
    ///
    /// @return
    ///   the exchange that authenticates the client
    /// @throws Exception
    ///   if the exchange cannot begin, which fails the attempt or the re-authentication
    Exchange begin() throws Exception;

    /// One authentication of the client: the state of the method between its steps. The client
    /// lets go of an exchange when it ends, whether the broker accepted the authentication or
    /// it failed, and tells the exchange of neither.
    @FunctionalInterface
    interface Exchange {

        /// Gives the authentication data that the CONNECT carries, or the AUTH packet that
        /// begins a re-authentication.
        ///
        /// @return
        ///   the authentication data, of at most 65535 bytes, or empty for a packet without
        ///   Authentication Data; an array of length zero is data of no bytes
        /// @throws Exception
        ///   if the exchange cannot go on, which fails the attempt or the re-authentication
        Optional<byte[]> first() throws Exception;

        /// Answers an AUTH packet with which the broker continues the authentication. This
        /// implementation throws [UnsupportedOperationException], for a method that expects no
        /// such packet.
        ///
        /// @param input
        ///   what the broker sent in the AUTH packet
        /// @return
        ///   the authentication data of the AUTH packet that answers the broker, of at most
        ///   65535 bytes, or empty for one without Authentication Data
        /// @throws Exception
        ///   if the exchange cannot go on, which fails the attempt or the re-authentication
        default Optional<byte[]> answer(Input input) throws Exception {
            throw new UnsupportedOperationException("The authentication answers no AUTH packet");
        }

        /// Checks what the broker sent as it accepted the authentication, as a method does
        /// that has the broker prove itself. This implementation checks nothing.
        ///
        /// @param input
        ///   what the broker sent in the CONNACK, or in the AUTH packet that completes a
        ///   re-authentication
        /// @throws Exception
        ///   if the client must not use the connection, which closes it and fails the attempt
        ///   or the re-authentication
        default void accepted(Input input) throws Exception {
        }
    }

    /// What the broker sent in one packet of an exchange: an AUTH packet or a CONNACK.
    interface Input {

        /// {@return a copy of the authentication data of the packet, or empty for a packet
        /// without Authentication Data} Authentication data of no bytes is present, as an array
        /// of length zero.
        Optional<byte[]> data();
    }
}
