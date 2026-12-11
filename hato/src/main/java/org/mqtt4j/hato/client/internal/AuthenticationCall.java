package org.mqtt4j.hato.client.internal;

/// A call of the application's enhanced authentication that a connection attempt or a
/// re-authentication waits for. Each makes them in this order, one after the other has returned.
enum AuthenticationCall {
    /// `begin` of the authentication and `first` of the exchange that it returned: the exchange
    /// begins, and gives the authentication data that the CONNECT carries, or the AUTH that
    /// begins a re-authentication.
    FIRST,
    /// `answer` of the exchange, for an AUTH with which the broker continues the authentication.
    /// There are as many of these as the broker sends such packets.
    ANSWER,
    /// `accepted` of the exchange, for the CONNACK with which the broker accepts the connection,
    /// or the AUTH with which it completes a re-authentication. It ends the exchange.
    ACCEPTED
}
