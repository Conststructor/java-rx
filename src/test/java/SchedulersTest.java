import org.junit.Test;
import org.application.schedulers.*;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

public class SchedulersTest {

    @Test
    public void testIOScheduler() throws InterruptedException {
        IOThreadScheduler scheduler = new IOThreadScheduler();
        CountDownLatch latch = new CountDownLatch(3);
        AtomicInteger counter = new AtomicInteger(0);

        for (int i = 0; i < 3; i++) {
            scheduler.execute(() -> {
                counter.incrementAndGet();
                latch.countDown();
            });
        }

        latch.await(1, TimeUnit.SECONDS);
        assertEquals(3, counter.get());
        scheduler.shutdown();
    }

    @Test
    public void testComputationScheduler() throws InterruptedException {
        ComputationScheduler scheduler = new ComputationScheduler();
        CountDownLatch latch = new CountDownLatch(5);
        AtomicInteger counter = new AtomicInteger(0);

        for (int i = 0; i < 5; i++) {
            scheduler.execute(() -> {
                counter.incrementAndGet();
                latch.countDown();
            });
        }

        latch.await(1, TimeUnit.SECONDS);
        assertEquals(5, counter.get());
        scheduler.shutdown();
    }

    @Test
    public void testSingleThreadScheduler() throws InterruptedException {
        SingleThreadScheduler scheduler = new SingleThreadScheduler();
        CountDownLatch latch = new CountDownLatch(3);
        String[] threadNames = new String[3];

        for (int i = 0; i < 3; i++) {
            final int index = i;
            scheduler.execute(() -> {
                threadNames[index] = Thread.currentThread().getName();
                latch.countDown();
            });
        }

        latch.await(1, TimeUnit.SECONDS);
        assertEquals(3, threadNames.length);
        assertNotNull(threadNames[0]);
        assertEquals(threadNames[0], threadNames[1]);
        assertEquals(threadNames[0], threadNames[2]);
        scheduler.shutdown();
    }

    @Test
    public void testSchedulersFactory() {
        assertNotNull(Schedulers.io());
        assertNotNull(Schedulers.computation());
        assertNotNull(Schedulers.single());

        assertSame(Schedulers.io(), Schedulers.io());
        assertSame(Schedulers.computation(), Schedulers.computation());
        assertSame(Schedulers.single(), Schedulers.single());
    }
}