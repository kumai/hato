package org.mqtt4j.hato.testkit;

import java.time.Duration;
import java.util.ArrayList;

import org.junit.jupiter.api.Test;

import org.mqtt4j.hato.TimerScheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ManualTimerSchedulerTest {

    @Test
    void advancing_runs_in_deadline_then_registration_order_including_nested_tasks() {
        // Arrange
        var sut = new ManualTimerScheduler();
        var calls = new ArrayList<String>();
        sut.schedule(Duration.ofSeconds(2), () -> calls.add("last"));
        sut.schedule(Duration.ofSeconds(1), () -> {
            calls.add("first");
            sut.schedule(Duration.ZERO, () -> calls.add("nested"));
        });
        sut.schedule(Duration.ofSeconds(1), () -> calls.add("second"));

        // Act
        sut.advance(Duration.ofSeconds(3));

        // Assert
        assertThat(calls).containsExactly("first", "second", "nested", "last");
        assertThat(sut.nanoTime()).isEqualTo(Duration.ofSeconds(3).toNanos());
        assertThat(sut.pendingTaskCount()).isZero();
    }

    @Test
    void cancellation_releases_the_task_immediately_and_is_idempotent() {
        // Arrange
        var sut = new ManualTimerScheduler();
        TimerScheduler.Cancellable task = sut.schedule(Duration.ofDays(1), () -> {
            throw new AssertionError("cancelled task ran");
        });

        // Act
        task.cancel();
        task.cancel();

        // Assert
        assertThat(sut.pendingTaskCount()).isZero();
        sut.advance(Duration.ofDays(2));
        assertThatThrownBy(() -> sut.advance(Duration.ofNanos(-1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void a_deadline_set_part_way_through_an_advance_is_kept_in_that_advance() {
        // Arrange: a task half way through the advance sets another task at a deadline that it
        // worked out before the clock moved.
        var sut = new ManualTimerScheduler();
        var ran = new ArrayList<Long>();
        long deadline = Duration.ofHours(24).toNanos();
        Runnable late = () -> ran.add(sut.nanoTime());
        sut.schedule(Duration.ofHours(12), () -> sut.scheduleAt(deadline, late));

        // Act
        sut.advance(Duration.ofHours(24));

        // Assert
        assertThat(ran).containsExactly(deadline);
        assertThat(sut.pendingTaskCount()).isZero();
    }

    @Test
    void a_deadline_that_the_clock_has_passed_comes_at_the_time_now() {
        // Arrange
        var sut = new ManualTimerScheduler();
        var ran = new ArrayList<Long>();
        sut.advance(Duration.ofHours(2));

        // Act
        sut.scheduleAt(Duration.ofHours(1).toNanos(), () -> ran.add(sut.nanoTime()));
        sut.advance(Duration.ZERO);

        // Assert: the clock does not run back to the deadline.
        assertThat(ran).containsExactly(Duration.ofHours(2).toNanos());
        assertThat(sut.nanoTime()).isEqualTo(Duration.ofHours(2).toNanos());
    }

    @Test
    void a_deadline_beyond_what_the_clock_can_reach_is_refused() {
        // Arrange: a deadline worked out by an addition that wrapped around.
        var sut = new ManualTimerScheduler();
        sut.advance(Duration.ofNanos(1));
        long wrapped = sut.nanoTime() + Long.MAX_VALUE;

        // Act & Assert
        assertThatThrownBy(() -> sut.scheduleAt(wrapped, () -> { }))
                .isInstanceOf(ArithmeticException.class);
        assertThat(sut.pendingTaskCount()).isZero();
    }
}
