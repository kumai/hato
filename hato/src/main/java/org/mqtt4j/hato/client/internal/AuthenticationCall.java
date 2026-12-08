package org.mqtt4j.hato.client.internal;

/// A call of the application's enhanced authentication that a connection attempt waits for. An
/// attempt makes them in this order, one after the other has returned.
enum AuthenticationCall {
    /// `begin` of the authentication and `first` of the exchange that it returned: the exchange
    /// of the attempt begins, and gives the authentication data that the CONNECT carries.
    FIRST,
    /// `answer` of the attempt's exchange, for an AUTH with which the broker continues the
    /// authentication. An attempt makes as many of these as the broker sends such packets.
    ANSWER,
    /// `accepted` of the attempt's exchange, for the CONNACK with which the broker accepts the
    /// connection. It ends the exchange.
    ACCEPTED
}
