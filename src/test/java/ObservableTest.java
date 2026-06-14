import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.application.core.Disposable;
import org.application.core.Observable;
import org.application.functions.Consumer;
import org.application.schedulers.Schedulers;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

public class ObservableTest {

    @Test
    @DisplayName("Test just, map, filter, and subscribe")
    void testJustMapFilter() {
        List<String> results = new ArrayList<>();
        List<Throwable> errors = new ArrayList<>();
        AtomicInteger completeCalls = new AtomicInteger(0);

        Observable.just(1, 2, 3, 4, 5, 6)
                .filter(i -> i % 2 == 0)
                .map(i -> "Number: " + i)
                .subscribe(
                        results::add,
                        errors::add,
                        completeCalls::incrementAndGet
                );

        assertEquals(3, results.size());
        assertEquals("Number: 2", results.get(0));
        assertEquals("Number: 4", results.get(1));
        assertEquals("Number: 6", results.get(2));
        assertTrue(errors.isEmpty());
        assertEquals(1, completeCalls.get());
    }

    @Test
    @DisplayName("Test range operator")
    void testRange() {
        List<Integer> results = new ArrayList<>();

        Observable.range(5, 3)
                .subscribe(results::add);

        assertEquals(3, results.size());
        assertEquals(5, results.get(0));
        assertEquals(6, results.get(1));
        assertEquals(7, results.get(2));
    }

    @Test
    @DisplayName("Test error handling in map")
    void testErrorInMap() {
        List<Object> results = new ArrayList<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        AtomicInteger completeCalls = new AtomicInteger(0);

        Observable.just(1, 2, 3)
                .map(i -> {
                    if (i == 2) throw new RuntimeException("Test error");
                    return i;
                })
                .subscribe(
                        results::add,
                        err -> error.set(err),
                        completeCalls::incrementAndGet
                );

        assertEquals(1, results.size());
        assertEquals(1, results.get(0));
        assertNotNull(error.get());
        assertEquals("Test error", error.get().getMessage());
        assertEquals(0, completeCalls.get());
    }

    @Test
    @DisplayName("Test flatMap")
    void testFlatMap() {
        List<Integer> results = new ArrayList<>();

        Observable.just(1, 2, 3)
                .flatMap(i -> Observable.range(i, 2))
                .subscribe(results::add);

        assertEquals(6, results.size());

        int count1 = 0, count2 = 0, count3 = 0, count4 = 0;
        for (int num : results) {
            if (num == 1) count1++;
            else if (num == 2) count2++;
            else if (num == 3) count3++;
            else if (num == 4) count4++;
        }

        assertEquals(1, count1);
        assertEquals(2, count2);
        assertEquals(2, count3);
        assertEquals(1, count4);
    }

    @Test
    @DisplayName("Test subscribeOn and observeOn")
    void testSchedulers() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> mapThread = new AtomicReference<>();
        AtomicReference<String> observeThread = new AtomicReference<>();

        Observable.just(1)
                .subscribeOn(Schedulers.computation())
                .map(i -> {
                    mapThread.set(Thread.currentThread().getName());
                    return i;
                })
                .observeOn(Schedulers.single())
                .subscribe(
                        i -> observeThread.set(Thread.currentThread().getName()),
                        Throwable::printStackTrace,
                        latch::countDown
                );

        boolean completed = latch.await(2, TimeUnit.SECONDS);
        assertTrue(completed, "Timed out waiting for completion");

        assertNotNull(mapThread.get());
        assertNotNull(observeThread.get());
        assertNotEquals(mapThread.get(), observeThread.get(), "Threads should be different");
    }

    @Test
    @DisplayName("Test Disposable basic functionality")
    void testDisposable() {
        List<Integer> results = new ArrayList<>();
        AtomicBoolean completed = new AtomicBoolean(false);

        Disposable disposable = Observable.range(1, 5)
                .subscribe(
                        results::add,
                        Throwable::printStackTrace,
                        () -> completed.set(true)
                );

        assertNotNull(disposable);

        assertEquals(5, results.size());
        assertTrue(completed.get());

        disposable.dispose();
    }

    @Test
    @DisplayName("Test dispose prevents further events")
    void testDisposePreventsEvents() throws InterruptedException {
        List<Integer> results = new ArrayList<>();
        AtomicBoolean completed = new AtomicBoolean(false);
        CountDownLatch itemReceivedLatch = new CountDownLatch(3);

        Observable<Integer> observable = Observable.create(emitter -> {
            for (int i = 1; i <= 10; i++) {
                emitter.onNext(i);
                try {
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            emitter.onComplete();
        });

        Disposable disposable = observable
                .subscribeOn(Schedulers.io())
                .subscribe(
                        i -> {
                            results.add(i);
                            itemReceivedLatch.countDown();
                        },
                        Throwable::printStackTrace,
                        () -> completed.set(true)
                );

        boolean itemsReceived = itemReceivedLatch.await(2, TimeUnit.SECONDS);
        assertTrue(itemsReceived, "Timed out waiting for items");

        int sizeBeforeDispose = results.size();
        assertTrue(sizeBeforeDispose >= 3, "Should have received at least 3 items");

        disposable.dispose();

        Thread.sleep(300);

        int sizeAfterDispose = results.size();
        assertEquals(sizeBeforeDispose, sizeAfterDispose, "No more items should be received after dispose");
    }

    @Test
    @DisplayName("Test multiple subscribers")
    void testMultipleSubscribers() {
        List<Integer> results1 = new ArrayList<>();
        List<Integer> results2 = new ArrayList<>();

        Observable<Integer> observable = Observable.range(1, 3);

        Disposable d1 = observable.subscribe(results1::add);
        Disposable d2 = observable.subscribe(results2::add);

        assertEquals(3, results1.size());
        assertEquals(3, results2.size());
        assertEquals(1, results1.get(0));
        assertEquals(2, results1.get(1));
        assertEquals(3, results1.get(2));
        assertEquals(results1, results2);
    }

    @Test
    @DisplayName("Test error propagation through operators")
    void testErrorPropagation() {
        List<Integer> results = new ArrayList<>();
        AtomicReference<Throwable> error = new AtomicReference<>();
        AtomicInteger completeCalls = new AtomicInteger(0);

        Observable.just(1, 2, 3, 4, 5)
                .filter(i -> i % 2 == 0)
                .map(i -> {
                    if (i == 4) throw new RuntimeException("Error on 4");
                    return i * 10;
                })
                .subscribe(
                        results::add,
                        err -> error.set(err),
                        completeCalls::incrementAndGet
                );

        assertEquals(1, results.size());
        assertEquals(20, results.get(0).intValue());
        assertNotNull(error.get());
        assertEquals("Error on 4", error.get().getMessage());
        assertEquals(0, completeCalls.get());
    }

    @Test
    @DisplayName("Test empty observable")
    void testEmptyObservable() {
        List<Object> results = new ArrayList<>();
        AtomicBoolean completed = new AtomicBoolean(false);
        AtomicReference<Throwable> error = new AtomicReference<>();

        Observable.<Integer>create(emitter -> {
            emitter.onComplete();
        }).subscribe(
                results::add,
                error::set,
                () -> completed.set(true)
        );

        assertTrue(results.isEmpty());
        assertNull(error.get());
        assertTrue(completed.get());
    }

    @Test
    @DisplayName("Test observable with error only")
    void testErrorOnlyObservable() {
        List<Object> results = new ArrayList<>();
        AtomicBoolean completed = new AtomicBoolean(false);
        AtomicReference<Throwable> error = new AtomicReference<>();

        Observable.<Integer>create(emitter -> {
            emitter.onError(new RuntimeException("Direct error"));
        }).subscribe(
                results::add,
                error::set,
                () -> completed.set(true)
        );

        assertTrue(results.isEmpty());
        assertNotNull(error.get());
        assertEquals("Direct error", error.get().getMessage());
        assertFalse(completed.get());
    }

    @Test
    @DisplayName("Test chain with multiple observeOn calls")
    void testMultipleObserveOn() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(3);
        List<String> threadNames = new ArrayList<>();

        Observable.just(1, 2, 3)
                .subscribeOn(Schedulers.computation())
                .map(i -> {
                    synchronized (threadNames) {
                        threadNames.add("First map: " + Thread.currentThread().getName());
                    }
                    return i;
                })
                .observeOn(Schedulers.io())
                .map(i -> {
                    synchronized (threadNames) {
                        threadNames.add("Second map: " + Thread.currentThread().getName());
                    }
                    return i;
                })
                .observeOn(Schedulers.single())
                .subscribe(
                        i -> {
                            synchronized (threadNames) {
                                threadNames.add("Subscribe: " + Thread.currentThread().getName());
                            }
                            latch.countDown();
                        },
                        Throwable::printStackTrace,
                        () -> {}
                );

        boolean completed = latch.await(3, TimeUnit.SECONDS);
        assertTrue(completed, "Timed out waiting for all items");

        assertEquals(9, threadNames.size(), "Should have 9 entries");

        System.out.println("First map thread: " + threadNames.get(0));
        System.out.println("Second map thread: " + threadNames.get(3));
        System.out.println("Subscribe thread: " + threadNames.get(6));
    }

    @Test
    @DisplayName("Test take operator simulation")
    void testTakeSimulation() throws InterruptedException {
        List<Integer> results = new ArrayList<>();
        AtomicBoolean completed = new AtomicBoolean(false);
        CountDownLatch latch = new CountDownLatch(1);

        Observable<Integer> observable = Observable.create(emitter -> {
            for (int i = 1; i <= 10; i++) {
                emitter.onNext(i);
                if (i == 3) {
                    emitter.onComplete();
                    break;
                }
            }
        });

        observable.subscribeOn(Schedulers.io())
                .subscribe(
                        results::add,
                        Throwable::printStackTrace,
                        () -> {
                            completed.set(true);
                            latch.countDown();
                        }
                );

        boolean completedSuccessfully = latch.await(2, TimeUnit.SECONDS);
        assertTrue(completedSuccessfully, "Timed out waiting for completion");

        assertEquals(3, results.size());
        assertEquals(1, results.get(0));
        assertEquals(2, results.get(1));
        assertEquals(3, results.get(2));
        assertTrue(completed.get());
    }

    @Test
    @DisplayName("Test unsubscribe in consumer with controlled observable")
    void testUnsubscribeInConsumer() throws InterruptedException {
        List<Integer> results = new ArrayList<>();
        AtomicReference<Disposable> disposableRef = new AtomicReference<>();
        CountDownLatch disposedLatch = new CountDownLatch(1);
        AtomicBoolean stopEmitting = new AtomicBoolean(false);

        Observable<Integer> controlledObservable = Observable.create(emitter -> {
            for (int i = 1; i <= 10 && !stopEmitting.get(); i++) {
                emitter.onNext(i);
                try {
                    Thread.sleep(100); // Slow down to make test reliable
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            if (!stopEmitting.get()) {
                emitter.onComplete();
            }
        });

        Disposable disposable = controlledObservable
                .subscribeOn(Schedulers.io())
                .subscribe(new Consumer<Integer>() {
                    @Override
                    public void accept(Integer i) throws Exception {
                        results.add(i);
                        System.out.println("Received: " + i);
                        if (i == 3) {
                            System.out.println("Stopping at item 3");
                            stopEmitting.set(true);
                            if (disposableRef.get() != null) {
                                disposableRef.get().dispose();
                                disposedLatch.countDown();
                            }
                            throw new RuntimeException("Unsubscribing");
                        }
                    }
                });

        disposableRef.set(disposable);

        boolean disposed = disposedLatch.await(2, TimeUnit.SECONDS);
        assertTrue(disposed, "Dispose should have been called");

        Thread.sleep(500);

        System.out.println("Final results size: " + results.size());
        System.out.println("Results: " + results);

        // Should have received exactly 3 items
        assertEquals(3, results.size(), "Should have received exactly 3 items");
        assertEquals(1, results.get(0).intValue());
        assertEquals(2, results.get(1).intValue());
        assertEquals(3, results.get(2).intValue());
        assertTrue(disposable.isDisposed(), "Disposable should be disposed");
    }

    @Test
    @DisplayName("Test subscribe with only onNext")
    void testSubscribeWithOnlyOnNext() {
        List<Integer> results = new ArrayList<>();

        Disposable disposable = Observable.range(1, 3)
                .subscribe(results::add);

        assertEquals(3, results.size());
        assertEquals(1, results.get(0));
        assertEquals(2, results.get(1));
        assertEquals(3, results.get(2));
    }

    @Test
    @DisplayName("Test error in subscribe with only onNext")
    void testErrorInSubscribeWithOnlyOnNext() {
        List<Integer> results = new ArrayList<>();

        Disposable disposable = Observable.just(1, 2, 3)
                .map(i -> {
                    if (i == 2) throw new RuntimeException("Test error");
                    return i;
                })
                .subscribe(results::add);

        assertEquals(1, results.size());
        assertEquals(1, results.get(0));
    }

    @AfterAll
    static void tearDown() {
        Schedulers.shutdown();
    }
}