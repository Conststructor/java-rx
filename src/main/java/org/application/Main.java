package org.application;

import org.application.core.Observable;
import org.application.core.Disposable;
import org.application.functions.Consumer;
import org.application.schedulers.Schedulers;

public class Main {
    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Тест 1: Базовые операторы ===");
        Observable.just(1, 2, 3, 4, 5)
                .filter(i -> i % 2 == 0)
                .map(i -> "Number: " + i)
                .subscribe(System.out::println,Throwable::printStackTrace,
                        () -> System.out.println("Complete!")
                );

        System.out.println("\n=== Тест 2: Многопоточность ===");
        Observable.range(1, 5)
                .subscribeOn(Schedulers.io())
                .map(i -> {
                    System.out.println("Map в потоке: " + Thread.currentThread().getName());
                    try {
                        Thread.sleep(100);
                    } catch (InterruptedException e) {
                        e.printStackTrace();
                    }
                    return i * 2;
                })
                .observeOn(Schedulers.single())
                .subscribe(i -> {
                    System.out.println("Получено " + i + " в потоке: " + Thread.currentThread().getName());
                });

        Thread.sleep(2000);

        System.out.println("\n=== Тест 3: FlatMap ===");
        Observable.just(1, 2, 3)
                .flatMap(i -> Observable.range(i, 2))
                .subscribe(
                        System.out::println,
                        Throwable::printStackTrace,
                        () -> System.out.println("FlatMap Complete!")
                );

        System.out.println("\n=== Тест 4: Обработка ошибок ===");
        Observable.just(1, 2, 3, 4, 5)
                .map(i -> {
                    if (i == 3) throw new RuntimeException("Ошибка на элементе " + i);
                    return i;
                })
                .subscribe(
                        System.out::println,
                        err -> System.err.println("Поймана ошибка: " + err.getMessage()),
                        () -> System.out.println("Это не выполнится")
                );

        System.out.println("\n=== Тест 5: Отмена подписки ===");
        Disposable disposable = Observable.range(1, 10)
                .subscribe(new Consumer<Integer>() {
                    private boolean disposed = false;

                    @Override
                    public void accept(Integer i) throws Exception {
                        if (!disposed) {
                            System.out.println("Получено: " + i);
                            if (i == 5) {
                                System.out.println("Отменяем подписку!");
                                disposed = true;
                                throw new RuntimeException("Отмена");
                            }
                        }
                    }
                });

        Thread.sleep(100);
        System.out.println("Подписка активна: " + !disposable.isDisposed());

        Schedulers.shutdown();
    }
}