package org.mqtt4j.hato.broker.internal;

import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

// The threads that run the steps of the exchanges of enhanced authentication, which are the
// application's code and may wait, and the queue in which the steps wait while every thread runs
// one. A step that continues an exchange runs before every step that begins one, so that a broker
// with more exchanges than it has time for ends those that it has begun rather than beginning
// more, none of which would end in time; the steps of each of the two kinds run in the order in
// which they came. The queue has no limit of its own: an exchange has one step in it at most, so
// what bounds the exchanges bounds the queue. The threads start as steps come, and end once idle.
final class AuthenticationSteps {

    // How long a thread waits for another step before it ends.
    private static final long IDLE_SECONDS = 30;

    private final ThreadPoolExecutor pool;

    // Numbers the steps in the order in which they come.
    private final AtomicLong arrivals = new AtomicLong();

    // At most `threads` steps run at once, on threads whose names begin with `name`. The threads
    // end their part of `termination` once the broker has shut them down and their steps have
    // returned.
    AuthenticationSteps(int threads, String name, Termination termination) {
        var nextThread = new AtomicInteger();
        pool = new ThreadPoolExecutor(
                threads,
                threads,
                IDLE_SECONDS,
                TimeUnit.SECONDS,
                // The queue grows as steps wait; its first size is of no account.
                new PriorityBlockingQueue<>(threads, AuthenticationSteps::order),
                task -> Thread.ofPlatform().daemon()
                        .inheritInheritableThreadLocals(false)
                        .name(name + nextThread.getAndIncrement())
                        .unstarted(task)
        ) {

            @Override
            protected void terminated() {
                termination.partEnded();
            }
        };
        pool.allowCoreThreadTimeOut(true);
    }

    // Which of two steps in the queue runs first.
    private static int order(Runnable one, Runnable other) {
        var first = (Step) one;
        var second = (Step) other;
        if (first.continues != second.continues) {
            return first.continues ? -1 : 1;
        }
        return Long.compare(first.arrival, second.arrival);
    }

    // Has a thread run `step`, at once if one is free, and otherwise in its turn. Throws
    // RejectedExecutionException once the broker has shut the threads down, and OutOfMemoryError
    // if the step needs a new thread that cannot start; the step does not run then.
    void execute(Step step) {
        step.arrival = arrivals.getAndIncrement();
        pool.execute(step);
    }

    // Takes `step` out of the queue, if it waits there.
    void remove(Step step) {
        pool.remove(step);
    }

    // How many steps wait in the queue.
    int waiting() {
        return pool.getQueue().size();
    }

    // Lets the steps that wait and run end, and takes no more.
    void shutdown() {
        pool.shutdown();
    }

    // Drops the steps that wait, interrupts those that run, and takes no more.
    void shutdownNow() {
        pool.shutdownNow();
    }

    // One step of an exchange, as it waits for a thread and runs on it.
    abstract static class Step implements Runnable {

        private final boolean continues;

        // The number of the step among those that came, set as the step comes.
        private long arrival;

        // `continues` tells whether the step continues an exchange that an earlier step began.
        Step(boolean continues) {
            this.continues = continues;
        }
    }
}
