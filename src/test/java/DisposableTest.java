import org.application.core.Disposable;
import org.application.core.Observable;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.*;

public class DisposableTest {

    @Test
    public void testDispose() {
        AtomicBoolean onNextCalled = new AtomicBoolean(false);

        Disposable disposable = Observable.create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            // Не вызываем onComplete сразу
        }).subscribe(i -> {
            onNextCalled.set(true);
            System.out.println("Получено: " + i);
        });

        assertFalse(disposable.isDisposed());
        assertTrue(onNextCalled.get());

        disposable.dispose();
        assertTrue(disposable.isDisposed());
    }

    @Test
    public void testDisposeInCallback() {
        Disposable disposable = Observable.range(1, 10)
                .subscribe(i -> {
                    System.out.println("Получено: " + i);
                    if (i == 3) {
                        throw new RuntimeException("Отмена");
                    }
                });

        // При ошибке подписка должна отмениться
        assertTrue(disposable.isDisposed());
    }

    @Test
    public void testManualDispose() {
        AtomicBoolean onNextCalled = new AtomicBoolean(false);

        Disposable disposable = Observable.create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            // Не вызываем onComplete
        }).subscribe(i -> {
            onNextCalled.set(true);
            System.out.println("Получено: " + i);
        });

        assertFalse(disposable.isDisposed());
        assertTrue(onNextCalled.get());

        disposable.dispose();
        assertTrue(disposable.isDisposed());
    }

    @Test
    public void testDisposeAfterComplete() {
        List<Integer> received = new ArrayList<>();

        Disposable disposable = Observable.range(1, 3)
                .subscribe(i -> {
                    received.add(i);
                });

        // Observable завершился, все элементы получены
        assertEquals(3, received.size());

        // Подписка должна быть автоматически отменена после onComplete
        assertTrue(disposable.isDisposed());
    }
}