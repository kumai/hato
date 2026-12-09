package org.mqtt4j.hato.client.internal;

import java.util.function.BooleanSupplier;

/// Identifies one re-authentication of an established connection (MQTT 5.0 section 4.12.1).
/// Re-authentications use object identity. `operation` is the reauthenticate() call that began
/// it, which its end completes, and `completed` tells whether the future of that call has
/// completed, which follows the end.
final class Reauthentication implements Requester {

    final long operation;

    final BooleanSupplier completed;

    Reauthentication(long operation, BooleanSupplier completed) {
        this.operation = operation;
        this.completed = completed;
    }
}
