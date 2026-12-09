package io.micronaut.runtime.context.scope

import io.micronaut.context.ApplicationContext
import io.micronaut.context.watch.ConfigurationChange
import io.micronaut.runtime.context.scope.refresh.RefreshScope
import spock.lang.Specification

import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class RefreshScopeConcurrentCreationSpec extends Specification {

    static final int THREADS = 8
    static final int ROUNDS = 10

    void "the target of a refreshable bean is constructed once when the first calls race"() {
        given:
        ApplicationContext context = ApplicationContext.run()
        Pool pool = context.getBean(Pool)
        RefreshScope scope = context.getBean(RefreshScope)
        ExecutorService executor = Executors.newFixedThreadPool(THREADS)
        List<Integer> constructedPerRound = []

        when: "several threads make the first call after a refresh, over several rounds"
        pool.ping()
        ROUNDS.times {
            scope.disposeAffected(ConfigurationChange.ofAll())
            int before = Pool.CONSTRUCTED.get()
            CountDownLatch start = new CountDownLatch(1)
            CountDownLatch done = new CountDownLatch(THREADS)
            THREADS.times {
                executor.execute {
                    try {
                        start.await()
                        pool.ping()
                    } finally {
                        done.countDown()
                    }
                }
            }
            start.countDown()
            assert done.await(60, TimeUnit.SECONDS)
            constructedPerRound << Pool.CONSTRUCTED.get() - before
        }

        then: "each round built exactly one target, so @PostConstruct and @PreDestroy ran once"
        constructedPerRound.every { it == 1 }
        Pool.DESTROYED.get() == ROUNDS

        cleanup:
        executor.shutdownNow()
        context.close()
    }

    @Refreshable
    static class Pool {

        static final AtomicInteger CONSTRUCTED = new AtomicInteger()
        static final AtomicInteger DESTROYED = new AtomicInteger()

        Pool() {
            CONSTRUCTED.incrementAndGet()
            // stands for the work a pooled resource does on creation, and widens the window the
            // racing callers see, which is what the duplicate construction depends on
            Thread.sleep(1)
        }

        String ping() {
            "pong"
        }

        @jakarta.annotation.PreDestroy
        void close() {
            DESTROYED.incrementAndGet()
        }
    }
}
