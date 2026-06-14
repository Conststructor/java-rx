import org.application.core.Observable;
import org.application.schedulers.Schedulers;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class PerformanceTest {

    @Test
    public void testLargeStreamPerformance() throws InterruptedException {
        int count = 10000;
        CountDownLatch latch = new CountDownLatch(1);
        AtomicLong sum = new AtomicLong(0);
        long start = System.currentTimeMillis();

        Observable.range(1, count)
                .subscribeOn(Schedulers.computation())
                .map(i -> i * 2)
                .filter(i -> i % 3 == 0)
                .map(i -> i / 2)
                .subscribe(i -> sum.addAndGet(i),
                        e -> {},
                        () -> {
                            long duration = System.currentTimeMillis() - start;
                            System.out.println("Processed " + count + " items in " + duration + "ms, sum: " + sum.get());
                            latch.countDown();
                        });

        latch.await(5, TimeUnit.SECONDS);
    }
}