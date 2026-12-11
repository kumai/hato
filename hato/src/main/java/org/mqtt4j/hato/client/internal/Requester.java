package org.mqtt4j.hato.client.internal;

/// What asks for a call of the application's: a connection attempt, or a re-authentication of
/// an established connection. The result of a call counts only for the one that asked for it.
/// Both use object identity.
sealed interface Requester permits ConnectionAttempt, Reauthentication {
}
