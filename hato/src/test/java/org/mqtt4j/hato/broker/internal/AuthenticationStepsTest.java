package org.mqtt4j.hato.broker.internal;

import java.time.Duration;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;

import org.junit.jupiter.api.Test;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

class AuthenticationStepsTest {

    private static final Duration WAIT = Duration.ofSeconds(5);

    @Test
    void a_step_taken_out_of_the_queue_does_not_run() throws Exception {
        // Arrange: one thread, which a step holds until the test lets it go, and two steps that
        // wait for it.
        var termination = new Termination(1, 0);
        termination.start();
        var sut = new AuthenticationSteps(1, "steps-test-", termination);
        var ran = new CopyOnWriteArrayList<String>();
        var running = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        sut.execute(step(() -> {
            running.countDown();
            try {
                release.await();
            } catch (InterruptedException _) {
                Thread.currentThread().interrupt();
            }
        }));
        assertThat(running.await(5, SECONDS)).isTrue();
        AuthenticationSteps.Step removed = step(() -> ran.add("removed"));
        sut.execute(removed);
        sut.execute(step(() -> ran.add("kept")));
        // Act
        sut.remove(removed);
        release.countDown();
        // Assert: the threads end once the steps that waited have run.
        sut.shutdown();
        assertThat(termination.observe()).succeedsWithin(WAIT);
        assertThat(ran).containsExactly("kept");
    }

    // A step that begins an exchange and does `work`.
    private static AuthenticationSteps.Step step(Runnable work) {
        return new AuthenticationSteps.Step(false) {

            @Override
            public void run() {
                work.run();
            }
        };
    }
}
