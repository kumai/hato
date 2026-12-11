package org.mqtt4j.hato.client.internal;

import org.mqtt4j.hato.EnhancedAuthentication;

/// The enhanced authentication that the application registered with the builder: the
/// Authentication Method that the client names in CONNECT, and what authenticates the client
/// with it.
///
/// @param method the Authentication Method, which the builder has validated
/// @param authentication what begins the exchange of each connection attempt
public record RegisteredAuthentication(String method, EnhancedAuthentication authentication) {
}
