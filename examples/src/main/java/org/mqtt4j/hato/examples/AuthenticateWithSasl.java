package org.mqtt4j.hato.examples;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.security.auth.callback.Callback;
import javax.security.auth.callback.CallbackHandler;
import javax.security.auth.callback.NameCallback;
import javax.security.auth.callback.PasswordCallback;
import javax.security.auth.callback.UnsupportedCallbackException;
import javax.security.sasl.AuthorizeCallback;
import javax.security.sasl.RealmCallback;
import javax.security.sasl.Sasl;
import javax.security.sasl.SaslClient;
import javax.security.sasl.SaslException;
import javax.security.sasl.SaslServer;

import org.mqtt4j.hato.EnhancedAuthentication;
import org.mqtt4j.hato.MqttClient;
import org.mqtt4j.hato.TopicFilter;
import org.mqtt4j.hato.broker.Authenticator;
import org.mqtt4j.hato.broker.EnhancedAuthenticator;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.InitialStep;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.RenewalStep;
import org.mqtt4j.hato.broker.MqttBroker;

/// Authenticates a client to an embedded broker with a SASL mechanism, through the enhanced
/// authentication of MQTT 5.0: the broker wraps a `SaslServer` in an [EnhancedAuthenticator],
/// and the client wraps a `SaslClient` in an [EnhancedAuthentication]. The client connects,
/// and then authenticates again on its connection.
///
/// Hato brings no mechanism of its own, and this example chooses none: it takes the name of the
/// mechanism as its argument, and gets both ends of it from the SASL providers of the JVM. An
/// application wraps the mechanism that its clients use, of its SASL library or its own, in
/// the same way.
public final class AuthenticateWithSasl {

    // What the two ends of a SASL mechanism agree on beside the credentials.
    private static final String PROTOCOL = "mqtt";
    private static final String SERVER_NAME = "localhost";

    private static final byte[] NO_DATA = new byte[0];

    /// Why the broker refuses a client that a mechanism turned down.
    private enum Refusal {
        BAD_CREDENTIALS,
        NOT_AUTHORIZED,
    }

    void main(String[] args) throws IOException {
        if (args.length != 1) {
            throw new IllegalArgumentException("Give the SASL mechanism as the only argument");
        }
        // The mechanism, whose name is also the Authentication Method that the CONNECT names.
        String mechanism = args[0];
        // The application's own store of its devices: here, one device and its password.
        CallbackHandler devices = devices(Map.of("sensor-17", "example-only"));
        try (
                MqttBroker broker = MqttBroker.builder()
                        .enhancedAuthenticator(mechanism, saslServer(mechanism, devices))
                        .start();
                MqttClient sensor = MqttClient.builder()
                        .server(URI.create("mqtt://localhost:" + broker.port()))
                        .clientId("sensor-17")
                        .enhancedAuthentication(
                                mechanism,
                                saslClient(mechanism, credentials("sensor-17", "example-only"))
                        )
                        .build()
        ) {
            sensor.connect().join();
            System.out.println("sensor-17 connected with " + mechanism);

            // The client authenticates again when the application asks, as before its
            // credentials run out. Its publications and subscriptions go on meanwhile.
            sensor.reauthenticate().join();
            System.out.println("sensor-17 authenticated again on the same connection");

            sensor.disconnect().join();
        }
    }

    /// The broker's end: authenticates each client that connects with `mechanism` against the
    /// passwords that `devices` gives, and lets it authenticate again on its connection.
    private static EnhancedAuthenticator saslServer(String mechanism, CallbackHandler devices) {
        return request -> {
            var answers = new Answers(devices);
            SaslServer server = saslServerOf(mechanism, answers);
            return input -> {
                byte[] reply;
                try {
                    reply = server.evaluateResponse(input.data().orElse(NO_DATA));
                } catch (SaslException failure) {
                    server.dispose();
                    return switch (refusalOf(mechanism, answers, failure)) {
                        case BAD_CREDENTIALS -> InitialStep.refuseBadCredentials();
                        case NOT_AUTHORIZED -> InitialStep.refuseNotAuthorized();
                    };
                }
                if (!server.isComplete()) {
                    return InitialStep.challenge(reply);
                }
                String device = server.getAuthorizationID();
                server.dispose();
                // The mechanism has proved who the client is, not that the client identifier is
                // its own: a client that the broker accepts takes over the session of its
                // identifier. Here each device connects with its own name as its identifier.
                if (!device.equals(request.clientId())) {
                    return InitialStep.refuseNotAuthorized();
                }
                InitialStep.Accepted accepted = InitialStep.accept(scopeOf(device))
                        .withReauthentication(() -> renewal(mechanism, devices, device));
                return (reply == null) ? accepted : accepted.withData(reply);
            };
        };
    }

    /// One re-authentication of the connection that the broker accepted for `device`: the
    /// mechanism runs again from its start.
    private static EnhancedAuthenticator.Exchange<RenewalStep> renewal(
            String mechanism,
            CallbackHandler devices,
            String device
    ) throws SaslException {
        var answers = new Answers(devices);
        SaslServer server = saslServerOf(mechanism, answers);
        return input -> {
            byte[] reply;
            try {
                reply = server.evaluateResponse(input.data().orElse(NO_DATA));
            } catch (SaslException failure) {
                server.dispose();
                return switch (refusalOf(mechanism, answers, failure)) {
                    // A re-authentication has one refusal, whatever its reason.
                    case BAD_CREDENTIALS, NOT_AUTHORIZED -> RenewalStep.refuse();
                };
            }
            if (!server.isComplete()) {
                return RenewalStep.challenge(reply);
            }
            String again = server.getAuthorizationID();
            server.dispose();
            // The broker does not look into the exchange, and the connection keeps the scope
            // that it was accepted with: it is this check that keeps a renewal to the device
            // that the connection belongs to.
            if (!again.equals(device)) {
                return RenewalStep.refuse();
            }
            RenewalStep.Renewed renewed = RenewalStep.renewed();
            return (reply == null) ? renewed : renewed.withData(reply);
        };
    }

    /// Tells why the broker refuses the client for `failure` of `mechanism`, and throws `failure`
    /// again where this program cannot tell: the broker takes an exception that leaves a step for
    /// a failure of the application, and refuses the client, but not for its credentials. A
    /// mechanism reports a client that it turns down and a failure alike, with a
    /// [SaslException], so the program goes by what it knows itself, from the answers of its
    /// callbacks, before it goes by the exception.
    private static Refusal refusalOf(String mechanism, Answers answers, SaslException failure)
            throws SaslException {
        if (answers.failed) {
            throw failure;
        }
        if (answers.unknownDevice) {
            return Refusal.BAD_CREDENTIALS;
        }
        if (answers.refused) {
            return Refusal.NOT_AUTHORIZED;
        }
        if (reportsWrongAnswer(mechanism, failure)) {
            return Refusal.BAD_CREDENTIALS;
        }
        throw failure;
    }

    /// Tells whether `failure` is how `mechanism` reports an answer of the client that does not
    /// prove its credentials, as with a wrong password. Only the mechanism sees that, and each
    /// provider reports it in its own way, so this program tells it for the two mechanisms of
    /// the JDK that it knows, and for no other: these give such a failure no cause, and give a
    /// failure of their own a cause, as when the JVM lacks an algorithm.
    private static boolean reportsWrongAnswer(String mechanism, SaslException failure) {
        return switch (mechanism) {
            case "DIGEST-MD5", "CRAM-MD5" -> failure.getCause() == null;
            default -> false;
        };
    }

    // The broker tells an exchange of neither its end nor the end of its connection, so a
    // mechanism that a client leaves half-way is not disposed of here.
    private static SaslServer saslServerOf(String mechanism, CallbackHandler callbacks)
            throws SaslException {
        SaslServer server =
                Sasl.createSaslServer(mechanism, PROTOCOL, SERVER_NAME, Map.of(), callbacks);
        if (server == null) {
            throw new SaslException("No SASL server for " + mechanism);
        }
        return server;
    }

    /// What a device may do once it is accepted: publish its own readings, and subscribe to
    /// the commands for it.
    private static Authenticator.Scope scopeOf(String device) {
        return Authenticator.Scope.of(
                List.of(new TopicFilter("devices/" + device + "/#")),
                List.of(new TopicFilter("commands/" + device + "/#"))
        );
    }

    /// The client's end: authenticates each connection attempt, and each re-authentication,
    /// with `mechanism` and what `credentials` gives.
    private static EnhancedAuthentication saslClient(
            String mechanism,
            CallbackHandler credentials
    ) {
        return () -> {
            SaslClient client = Sasl.createSaslClient(
                    new String[] {mechanism},
                    null,
                    PROTOCOL,
                    SERVER_NAME,
                    Map.of(),
                    credentials
            );
            if (client == null) {
                throw new SaslException("No SASL client for " + mechanism);
            }
            return new EnhancedAuthentication.Exchange() {

                // A mechanism in which the server speaks first has nothing for the CONNECT to
                // carry beside the name of the method.
                @Override
                public Optional<byte[]> first() throws SaslException {
                    return client.hasInitialResponse()
                            ? Optional.ofNullable(client.evaluateChallenge(NO_DATA))
                            : Optional.empty();
                }

                @Override
                public Optional<byte[]> answer(EnhancedAuthentication.Input input)
                        throws SaslException {
                    return Optional.ofNullable(
                            client.evaluateChallenge(input.data().orElse(NO_DATA))
                    );
                }

                // What the broker sends as it accepts is the mechanism's proof of the broker.
                // An exception here has the client give the connection up.
                @Override
                public void accepted(EnhancedAuthentication.Input input) throws SaslException {
                    if (input.data().isPresent()) {
                        client.evaluateChallenge(input.data().get());
                    }
                    if (!client.isComplete()) {
                        throw new SaslException("The broker accepted before the mechanism ended");
                    }
                    client.dispose();
                }
            };
        };
    }

    /// Answers the questions of the broker's mechanism from `passwords`, the password of each
    /// device by its name. A device without one gets no password, which fails the mechanism.
    private static CallbackHandler devices(Map<String, String> passwords) {
        return callbacks -> {
            String device = "";
            for (Callback callback : callbacks) {
                switch (callback) {
                    case RealmCallback realm -> realm.setText(realm.getDefaultText());
                    case NameCallback name -> device = name.getDefaultName();
                    case PasswordCallback secret -> {
                        String password = passwords.get(device);
                        if (password != null) {
                            secret.setPassword(password.toCharArray());
                        }
                    }
                    // A device authenticates as itself, and acts for no other.
                    case AuthorizeCallback authorize -> authorize.setAuthorized(
                            authorize.getAuthenticationID().equals(authorize.getAuthorizationID())
                    );
                    default -> throw new UnsupportedCallbackException(callback);
                }
            }
        };
    }

    /// Answers the questions of the client's mechanism with the name and password of a device.
    private static CallbackHandler credentials(String device, String password) {
        return callbacks -> {
            for (Callback callback : callbacks) {
                switch (callback) {
                    case RealmCallback realm -> realm.setText(realm.getDefaultText());
                    case NameCallback name -> name.setName(device);
                    case PasswordCallback secret -> secret.setPassword(password.toCharArray());
                    default -> throw new UnsupportedCallbackException(callback);
                }
            }
        };
    }

    /// The callbacks of one exchange, and what their answers tell this program of it: that
    /// they failed, as when the program cannot read the credentials, that the device is not
    /// known, or that the client may not act for the device that it named.
    private static final class Answers implements CallbackHandler {

        private final CallbackHandler devices;
        private boolean failed;
        private boolean unknownDevice;
        private boolean refused;

        Answers(CallbackHandler devices) {
            this.devices = devices;
        }

        @Override
        public void handle(Callback[] callbacks)
                throws IOException, UnsupportedCallbackException {
            try {
                devices.handle(callbacks);
            } catch (IOException | UnsupportedCallbackException | RuntimeException failure) {
                failed = true;
                throw failure;
            }
            for (Callback callback : callbacks) {
                switch (callback) {
                    case PasswordCallback secret when secret.getPassword() == null ->
                            unknownDevice = true;
                    case AuthorizeCallback authorize when !authorize.isAuthorized() ->
                            refused = true;
                    default -> {
                    }
                }
            }
        }
    }
}
