package org.mqtt4j.hato.broker.internal;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import org.mqtt4j.hato.MqttClient;
import org.mqtt4j.hato.MqttConnectException;
import org.mqtt4j.hato.MqttVersion;
import org.mqtt4j.hato.ReasonCode;
import org.mqtt4j.hato.ReconnectPolicy;
import org.mqtt4j.hato.broker.Authenticator;
import org.mqtt4j.hato.broker.EnhancedAuthenticator;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.InitialStep;
import org.mqtt4j.hato.broker.MqttBroker;
import org.mqtt4j.hato.broker.MqttBrokerBuilder;
import org.mqtt4j.hato.internal.protocol.Packet;
import org.mqtt4j.hato.internal.protocol.Properties;
import org.mqtt4j.hato.internal.protocol.Property;
import org.mqtt4j.hato.internal.protocol.PropertyId;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mqtt4j.hato.Qos.AT_MOST_ONCE;
import static org.mqtt4j.hato.broker.internal.RawSession.connected;
import static org.mqtt4j.hato.internal.protocol.Properties.EMPTY;

/// A broker with enhanced authenticators: which of the application's interfaces a CONNECT goes
/// to, by the Authentication Method that it names or by its naming none, and which clients such
/// a broker refuses without asking the application.
class BrokerEnhancedAuthenticationTest {

    // An enhanced authenticator for the brokers whose tests send no CONNECT with its method.
    private static final EnhancedAuthenticator neverAsked =
            _ -> _ -> InitialStep.refuseNotAuthorized();

    @ParameterizedTest
    @EnumSource(MqttVersion.class)
    void a_client_without_a_method_is_refused_where_nothing_decides_on_it(MqttVersion version)
            throws Exception {
        try (MqttBroker sut = MqttBroker.builder()
                .enhancedAuthenticator("TOKEN", neverAsked)
                .start();
                RawSession client = RawSession.open(sut.port(), version)) {
            // Act
            client.send(connect("client", version, EMPTY));
            // Assert: not authorized, which is return code 5 to an MQTT 3.1.1 client.
            assertThat(client.expect(Packet.ConnAck.class))
                    .isEqualTo(new Packet.ConnAck(false, ReasonCode.NOT_AUTHORIZED, EMPTY));
            client.expectClosed();
        }
    }

    @Test
    void a_client_without_a_method_connects_where_anonymous_clients_are_allowed()
            throws Exception {
        try (MqttBroker sut = MqttBroker.builder()
                .enhancedAuthenticator("TOKEN", neverAsked)
                .allowAnonymous()
                .start();
                RawSession client = connected(sut.port(), "client")) {
            // Act & Assert: accepted, with every topic open to it.
            client.subscribe("#", AT_MOST_ONCE);
        }
    }

    @ParameterizedTest(name = "anonymous clients allowed: {0}")
    @ValueSource(booleans = {false, true})
    void the_authenticator_decides_on_a_client_without_a_method(boolean anonymousAllowed)
            throws Exception {
        // Arrange: an authenticator whose refusal differs from the broker's own.
        MqttBrokerBuilder builder = MqttBroker.builder()
                .enhancedAuthenticator("TOKEN", neverAsked)
                .authenticator(_ -> Authenticator.Decision.refuseBadCredentials());
        if (anonymousAllowed) {
            builder.allowAnonymous();
        }
        try (MqttBroker sut = builder.start();
                RawSession client = RawSession.open(sut.port(), MqttVersion.V5)) {
            // Act
            client.send(connect("client", MqttVersion.V5, EMPTY));
            // Assert
            assertThat(client.expect(Packet.ConnAck.class).reasonCode())
                    .isEqualTo(ReasonCode.BAD_USER_NAME_OR_PASSWORD);
            client.expectClosed();
        }
    }

    @ParameterizedTest(name = "anonymous clients allowed: {0}")
    @ValueSource(booleans = {false, true})
    void a_method_without_an_enhanced_authenticator_is_refused_without_asking_the_application(
            boolean anonymousAllowed
    ) throws Exception {
        // Arrange: a broker that records every request that reaches the application.
        var asked = new CopyOnWriteArrayList<String>();
        MqttBrokerBuilder builder = MqttBroker.builder()
                .enhancedAuthenticator("TOKEN", request -> {
                    asked.add("enhanced authenticator: " + request.clientId());
                    return _ -> InitialStep.accept(Authenticator.Scope.all());
                })
                .authenticator(request -> {
                    asked.add("authenticator: " + request.clientId());
                    return Authenticator.Decision.accept(Authenticator.Scope.all());
                });
        if (anonymousAllowed) {
            builder.allowAnonymous();
        }
        var method = new Properties(List.of(
                new Property.StringValue(PropertyId.AUTHENTICATION_METHOD, "token")
        ));
        try (MqttBroker sut = builder.start();
                RawSession client = RawSession.open(sut.port(), MqttVersion.V5)) {
            // Act: a method that differs from the registered one in its case alone.
            client.send(connect("client", MqttVersion.V5, method));
            // Assert
            assertThat(client.expect(Packet.ConnAck.class)).isEqualTo(
                    new Packet.ConnAck(false, ReasonCode.BAD_AUTHENTICATION_METHOD, EMPTY)
            );
            client.expectClosed();
            assertThat(asked).isEmpty();
        }
    }

    @Test
    @SuppressWarnings("try") // The explicit close is what the test is about.
    void a_broker_whose_enhanced_authenticator_was_never_asked_ends_as_it_closes()
            throws Exception {
        try (MqttBroker sut = MqttBroker.builder()
                .enhancedAuthenticator("TOKEN", neverAsked)
                .start()) {
            // Act
            sut.close();
            // Assert: what the broker keeps for the enhanced authenticator holds up no end.
            assertThat(sut.terminated()).succeedsWithin(Duration.ofSeconds(5));
        }
    }

    @Test
    void a_client_in_the_same_jvm_is_refused_like_any_other_without_a_method() throws Exception {
        try (MqttBroker sut = MqttBroker.builder()
                .enhancedAuthenticator("TOKEN", neverAsked)
                .start();
                MqttClient client = MqttClient.builder()
                        .server(sut.uri())
                        .reconnectPolicy(ReconnectPolicy.disabled())
                        .build()) {
            // Act & Assert
            assertThatThrownBy(() -> client.connect().get(5, SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isInstanceOfSatisfying(
                            MqttConnectException.class,
                            refusal -> assertThat(refusal.reasonCode())
                                    .contains(ReasonCode.NOT_AUTHORIZED)
                    );
        }
    }

    @Test
    void an_authenticator_can_let_in_the_clients_in_the_same_jvm_alone() throws Exception {
        // Arrange: an authenticator that accepts the clients that connect through no network.
        try (MqttBroker sut = MqttBroker.builder()
                .enhancedAuthenticator("TOKEN", neverAsked)
                .authenticator(request -> request.remoteAddress().isEmpty()
                        ? Authenticator.Decision.accept(Authenticator.Scope.all())
                        : Authenticator.Decision.refuseNotAuthorized())
                .start();
                MqttClient local = MqttClient.builder()
                        .server(sut.uri())
                        .reconnectPolicy(ReconnectPolicy.disabled())
                        .build();
                RawSession remote = RawSession.open(sut.port(), MqttVersion.V5)) {
            // Act & Assert: the client in the same JVM connects, and one over the network does not.
            local.connect().get(5, SECONDS);
            remote.send(connect("remote", MqttVersion.V5, EMPTY));
            assertThat(remote.expect(Packet.ConnAck.class).reasonCode())
                    .isEqualTo(ReasonCode.NOT_AUTHORIZED);
        }
    }

    private static Packet.Connect connect(
            String clientId,
            MqttVersion version,
            Properties properties
    ) {
        return new Packet.Connect(clientId, version, true, 0, null, null, null, properties);
    }
}
