package org.mqtt4j.hato.broker;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import org.mqtt4j.hato.TopicFilter;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.InitialStep;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.Reauthentication;
import org.mqtt4j.hato.broker.EnhancedAuthenticator.RenewalStep;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// The steps that an enhanced authenticator returns, as an application's own tests read them.
class EnhancedAuthenticatorTest {

    private static final Authenticator.Scope SCOPE = Authenticator.Scope.of(
            List.of(new TopicFilter("robots/#")),
            List.of()
    );

    private static final Reauthentication REAUTHENTICATION = () -> _ -> RenewalStep.refuse();

    private static final Instant VALID_UNTIL = Instant.parse("2030-01-01T00:00:00Z");

    @Test
    void an_acceptance_carries_its_scope_alone_until_more_is_added() {
        // Act
        InitialStep.Accepted sut = InitialStep.accept(SCOPE);
        // Assert
        assertThat(sut.scope()).isSameAs(SCOPE);
        assertThat(sut.data()).isEmpty();
        assertThat(sut.reauthentication()).isEmpty();
        assertThat(sut.validUntil()).isEmpty();
    }

    static Stream<Arguments> acceptancesWithEverything() {
        return Stream.of(
                Arguments.of(
                        "the data first",
                        InitialStep.accept(SCOPE)
                                .withData(new byte[] {1, 2})
                                .withReauthentication(REAUTHENTICATION)
                                .withValidUntil(VALID_UNTIL)
                ),
                Arguments.of(
                        "the data last",
                        InitialStep.accept(SCOPE)
                                .withValidUntil(VALID_UNTIL)
                                .withReauthentication(REAUTHENTICATION)
                                .withData(new byte[] {1, 2})
                )
        );
    }

    @ParameterizedTest(name = "added with {0}")
    @MethodSource("acceptancesWithEverything")
    void an_acceptance_carries_all_that_is_added_to_it(
            String description,
            InitialStep.Accepted sut
    ) {
        assertThat(sut.scope()).isSameAs(SCOPE);
        assertThat(sut.data()).hasValueSatisfying(
                data -> assertThat(data).containsExactly(1, 2)
        );
        assertThat(sut.reauthentication()).containsSame(REAUTHENTICATION);
        assertThat(sut.validUntil()).contains(VALID_UNTIL);
    }

    @Test
    void a_renewal_carries_nothing_until_more_is_added() {
        // Act
        RenewalStep.Renewed sut = RenewalStep.renewed();
        // Assert
        assertThat(sut.data()).isEmpty();
        assertThat(sut.validUntil()).isEmpty();
    }

    static Stream<Arguments> renewalsWithEverything() {
        return Stream.of(
                Arguments.of(
                        "the data first",
                        RenewalStep.renewed()
                                .withData(new byte[] {1, 2})
                                .withValidUntil(VALID_UNTIL)
                ),
                Arguments.of(
                        "the data last",
                        RenewalStep.renewed()
                                .withValidUntil(VALID_UNTIL)
                                .withData(new byte[] {1, 2})
                )
        );
    }

    @ParameterizedTest(name = "added with {0}")
    @MethodSource("renewalsWithEverything")
    void a_renewal_carries_all_that_is_added_to_it(String description, RenewalStep.Renewed sut) {
        assertThat(sut.data()).hasValueSatisfying(
                data -> assertThat(data).containsExactly(1, 2)
        );
        assertThat(sut.validUntil()).contains(VALID_UNTIL);
    }

    static Stream<Arguments> challengesWithoutData() {
        var connecting = (InitialStep.Challenge) InitialStep.challenge();
        var renewing = (RenewalStep.Challenge) RenewalStep.challenge();
        return Stream.of(
                Arguments.of("of a connecting client", reading(connecting::data)),
                Arguments.of("in a re-authentication", reading(renewing::data))
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("challengesWithoutData")
    void a_challenge_without_authentication_data_has_none(
            String description,
            Supplier<Optional<byte[]>> sut
    ) {
        assertThat(sut.get()).isEmpty();
    }

    // Each way to give a step authentication data, as what reads the data back from the step.
    static Stream<Arguments> stepsWithData() {
        return Stream.of(
                Arguments.of(
                        "a challenge of a connecting client",
                        giving(data -> ((InitialStep.Challenge) InitialStep.challenge(data))::data)
                ),
                Arguments.of(
                        "an acceptance",
                        giving(data -> InitialStep.accept(SCOPE).withData(data)::data)
                ),
                Arguments.of(
                        "a challenge in a re-authentication",
                        giving(data -> ((RenewalStep.Challenge) RenewalStep.challenge(data))::data)
                ),
                Arguments.of(
                        "a renewal",
                        giving(data -> RenewalStep.renewed().withData(data)::data)
                )
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("stepsWithData")
    void a_step_keeps_a_copy_of_its_authentication_data_to_itself(
            String description,
            Function<byte[], Supplier<Optional<byte[]>>> step
    ) {
        // Arrange
        byte[] given = {1, 2, 3};
        // Act: the application changes the array that it gave, and one that the step gave out.
        Supplier<Optional<byte[]>> sut = step.apply(given);
        given[0] = 9;
        sut.get().orElseThrow()[1] = 9;
        // Assert
        assertThat(sut.get()).hasValueSatisfying(
                data -> assertThat(data).containsExactly(1, 2, 3)
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("stepsWithData")
    void authentication_data_of_no_bytes_is_data_all_the_same(
            String description,
            Function<byte[], Supplier<Optional<byte[]>>> step
    ) {
        // Act
        Supplier<Optional<byte[]>> sut = step.apply(new byte[0]);
        // Assert: present, unlike the data of a step that was given none.
        assertThat(sut.get()).hasValueSatisfying(data -> assertThat(data).isEmpty());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("stepsWithData")
    void a_step_takes_as_much_authentication_data_as_a_packet_carries(
            String description,
            Function<byte[], Supplier<Optional<byte[]>>> step
    ) {
        // Act
        Supplier<Optional<byte[]>> sut = step.apply(new byte[65_535]);
        // Assert
        assertThat(sut.get()).hasValueSatisfying(data -> assertThat(data).hasSize(65_535));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("stepsWithData")
    void a_step_rejects_more_authentication_data_than_a_packet_carries(
            String description,
            Function<byte[], Supplier<Optional<byte[]>>> step
    ) {
        // Arrange
        var tooLong = new byte[65_536];
        // Act & Assert
        assertThatThrownBy(() -> step.apply(tooLong))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static Supplier<Optional<byte[]>> reading(Supplier<Optional<byte[]>> data) {
        return data;
    }

    private static Function<byte[], Supplier<Optional<byte[]>>> giving(
            Function<byte[], Supplier<Optional<byte[]>>> step
    ) {
        return step;
    }
}
