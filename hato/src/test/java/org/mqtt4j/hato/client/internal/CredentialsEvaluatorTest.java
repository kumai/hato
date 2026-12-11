package org.mqtt4j.hato.client.internal;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import org.mqtt4j.hato.EnhancedAuthentication;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class CredentialsEvaluatorTest {

    @Test
    void a_call_that_had_not_begun_when_its_attempt_ended_is_never_made() throws Exception {
        // Arrange: the call of the first attempt ignores its interruption, so the call of the
        // second attempt waits behind it.
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var begun = new AtomicInteger();
        EnhancedAuthentication authentication = () -> {
            begun.incrementAndGet();
            return () -> {
                entered.countDown();
                awaitIgnoringInterrupts(release);
                return Optional.empty();
            };
        };
        var first = new ConnectionAttempt(1);
        var second = new ConnectionAttempt(2);
        try (var sut = new CredentialsEvaluator(
                "credentials-test",
                null,
                authentication,
                () -> { },
                () -> { }
        )) {
            sut.authenticate(first, AuthenticationCall.FIRST, null);
            assertThat(entered.await(5, SECONDS)).isTrue();
            sut.cancel(first);
            sut.authenticate(second, AuthenticationCall.FIRST, null);

            // Act: the second attempt ends too, and then the first call returns.
            sut.cancel(second);
            release.countDown();

            // Assert: the worker ends without a call for the second attempt, and keeps no
            // result of either.
            await().atMost(Duration.ofSeconds(5)).until(sut::idle);
            assertThat(begun).hasValue(1);
            assertThat(sut.take()).isNull();
        } finally {
            release.countDown();
        }
    }

    @Test
    void an_exchange_that_began_after_its_attempt_ended_gets_no_call() throws Exception {
        // Arrange: the beginning of the exchange ignores its interruption.
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var firsts = new AtomicInteger();
        EnhancedAuthentication authentication = () -> {
            entered.countDown();
            awaitIgnoringInterrupts(release);
            return () -> {
                firsts.incrementAndGet();
                return Optional.empty();
            };
        };
        var attempt = new ConnectionAttempt(1);
        try (var sut = new CredentialsEvaluator(
                "credentials-test",
                null,
                authentication,
                () -> { },
                () -> { }
        )) {
            sut.authenticate(attempt, AuthenticationCall.FIRST, null);
            assertThat(entered.await(5, SECONDS)).isTrue();

            // Act: the attempt ends, and then the exchange begins.
            sut.cancel(attempt);
            release.countDown();

            // Assert
            await().atMost(Duration.ofSeconds(5)).until(sut::idle);
            assertThat(firsts).hasValue(0);
            assertThat(sut.take()).isNull();
        } finally {
            release.countDown();
        }
    }

    @Test
    void a_result_that_the_actor_has_not_taken_when_its_requester_ends_is_dropped()
            throws Exception {
        // Arrange: the call has returned, and its result waits for the actor.
        var ready = new CountDownLatch(1);
        var renewing = new Reauthentication(1, () -> true);
        try (var sut = new CredentialsEvaluator(
                "credentials-test",
                null,
                () -> Optional::empty,
                ready::countDown,
                () -> { }
        )) {
            sut.authenticate(renewing, AuthenticationCall.FIRST, null);
            assertThat(ready.await(5, SECONDS)).isTrue();

            // Act
            sut.cancel(renewing);

            // Assert
            assertThat(sut.take()).isNull();
        }
    }

    @Test
    void a_result_stays_for_the_actor_when_another_requester_ends() throws Exception {
        // Arrange
        var ready = new CountDownLatch(1);
        var renewing = new Reauthentication(1, () -> true);
        try (var sut = new CredentialsEvaluator(
                "credentials-test",
                null,
                () -> Optional::empty,
                ready::countDown,
                () -> { }
        )) {
            sut.authenticate(renewing, AuthenticationCall.FIRST, null);
            assertThat(ready.await(5, SECONDS)).isTrue();

            // Act
            sut.cancel(new ConnectionAttempt(2));

            // Assert
            CredentialsEvaluator.Result result = sut.take();
            assertThat(result).isNotNull();
            assertThat(result.requester()).isSameAs(renewing);
        }
    }

    private static void awaitIgnoringInterrupts(CountDownLatch latch) {
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    if (!latch.await(30, SECONDS)) {
                        throw new AssertionError("Test failed to release the call");
                    }
                    return;
                } catch (InterruptedException _) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
