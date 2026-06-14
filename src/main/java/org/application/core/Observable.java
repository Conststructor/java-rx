package org.application.core;

import org.application.functions.Consumer;
import org.application.functions.Function;
import org.application.functions.Predicate;
import org.application.schedulers.Scheduler;


import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

public class Observable<T> {
    private final ObservableOnSubscribe<T> source;

    private Observable(ObservableOnSubscribe<T> source) {
        this.source = source;
    }

    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        return new Observable<>(source);
    }

    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        return create(emitter -> {
            for (T item : items) {
                if (emitter instanceof EmitterImpl) {
                    if (((EmitterImpl<T>) emitter).isDisposed()) {
                        break;
                    }
                }
                emitter.onNext(item);
            }
            if (!(emitter instanceof EmitterImpl) || !((EmitterImpl<T>) emitter).isDisposed()) {
                emitter.onComplete();
            }
        });
    }

    public static Observable<Integer> range(int start, int count) {
        return create(emitter -> {
            for (int i = 0; i < count; i++) {
                if (emitter instanceof EmitterImpl) {
                    if (((EmitterImpl<Integer>) emitter).isDisposed()) {
                        break;
                    }
                }
                emitter.onNext(start + i);
            }
            if (!(emitter instanceof EmitterImpl) || !((EmitterImpl<Integer>) emitter).isDisposed()) {
                emitter.onComplete();
            }
        });
    }

    public Disposable subscribe(Observer<T> observer) {
        EmitterImpl<T> emitter = new EmitterImpl<>(observer);

        try {
            source.subscribe(emitter);
        } catch (Exception e) {
            emitter.onError(e);
        }

        return emitter;
    }

    public Disposable subscribe(Consumer<T> onNext, Consumer<Throwable> onError, Runnable onComplete) {
        return subscribe(new Observer<T>() {
            private final AtomicBoolean disposed = new AtomicBoolean(false);

            @Override
            public void onNext(T item) {
                if (!disposed.get()) {
                    try {
                        onNext.accept(item);
                    } catch (Exception e) {
                        disposed.set(true);
                        onError(e);
                    }
                }
            }

            @Override
            public void onError(Throwable t) {
                if (!disposed.getAndSet(true)) {
                    try {
                        onError.accept(t);
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                }
            }

            @Override
            public void onComplete() {
                if (!disposed.getAndSet(true)) {
                    onComplete.run();
                }
            }
        });
    }

    public Disposable subscribe(Consumer<T> onNext) {
        return subscribe(onNext, error -> {
            System.err.println("Ошибка: " + error.getMessage());
        }, () -> {
        });
    }

    public <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        return create(emitter -> {
            Disposable disposable = subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    try {
                        if (!isEmitterDisposed(emitter)) {
                            R result = mapper.apply(item);
                            emitter.onNext(result);
                        }
                    } catch (Exception e) {
                        if (!isEmitterDisposed(emitter)) {
                            emitter.onError(e);
                        }
                    }
                }

                @Override
                public void onError(Throwable t) {
                    if (!isEmitterDisposed(emitter)) {
                        emitter.onError(t);
                    }
                }

                @Override
                public void onComplete() {
                    if (!isEmitterDisposed(emitter)) {
                        emitter.onComplete();
                    }
                }
            });

            setChildDisposable(emitter, disposable);
        });
    }

    public Observable<T> filter(Predicate<? super T> predicate) {
        return create(emitter -> {
            Disposable disposable = subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    try {
                        if (!isEmitterDisposed(emitter) && predicate.test(item)) {
                            emitter.onNext(item);
                        }
                    } catch (Exception e) {
                        if (!isEmitterDisposed(emitter)) {
                            emitter.onError(e);
                        }
                    }
                }

                @Override
                public void onError(Throwable t) {
                    if (!isEmitterDisposed(emitter)) {
                        emitter.onError(t);
                    }
                }

                @Override
                public void onComplete() {
                    if (!isEmitterDisposed(emitter)) {
                        emitter.onComplete();
                    }
                }
            });

            setChildDisposable(emitter, disposable);
        });
    }

    public <R> Observable<R> flatMap(Function<? super T, Observable<R>> mapper) {
        return create(emitter -> {
            List<Disposable> disposables = new ArrayList<>();
            AtomicBoolean completed = new AtomicBoolean(false);
            AtomicBoolean hasError = new AtomicBoolean(false);

            Disposable mainDisposable = subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    if (hasError.get() || isEmitterDisposed(emitter)) {
                        return;
                    }

                    try {
                        Observable<R> innerObservable = mapper.apply(item);

                        Disposable innerDisposable = innerObservable.subscribe(new Observer<R>() {
                            @Override
                            public void onNext(R r) {
                                if (!hasError.get() && !isEmitterDisposed(emitter)) {
                                    emitter.onNext(r);
                                }
                            }

                            @Override
                            public void onError(Throwable t) {
                                if (!hasError.getAndSet(true) && !isEmitterDisposed(emitter)) {
                                    emitter.onError(t);
                                }
                            }

                            @Override
                            public void onComplete() {
                                synchronized (disposables) {
                                    disposables.remove(this);
                                    if (completed.get() && disposables.isEmpty() && !isEmitterDisposed(emitter)) {
                                        emitter.onComplete();
                                    }
                                }
                            }
                        });

                        synchronized (disposables) {
                            disposables.add(innerDisposable);
                        }
                    } catch (Exception e) {
                        if (!hasError.getAndSet(true) && !isEmitterDisposed(emitter)) {
                            emitter.onError(e);
                        }
                    }
                }

                @Override
                public void onError(Throwable t) {
                    if (!hasError.getAndSet(true) && !isEmitterDisposed(emitter)) {
                        emitter.onError(t);
                    }
                }

                @Override
                public void onComplete() {
                    completed.set(true);
                    synchronized (disposables) {
                        if (disposables.isEmpty() && !isEmitterDisposed(emitter)) {
                            emitter.onComplete();
                        }
                    }
                }
            });

            setChildDisposable(emitter, () -> {
                mainDisposable.dispose();
                synchronized (disposables) {
                    for (Disposable d : disposables) {
                        if (d != null && !d.isDisposed()) {
                            d.dispose();
                        }
                    }
                }
            });
        });
    }

    public <R> Observable<R> flatMapWithWildcard(Function<? super T, ? extends Observable<? extends R>> mapper) {
        return flatMap(t -> {
            Observable<? extends R> observable = mapper.apply(t);
            return observable.map(r -> r);
        });
    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        return create(emitter -> {
            scheduler.execute(() -> {
                Disposable disposable = subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        emitter.onNext(item);
                    }

                    @Override
                    public void onError(Throwable t) {
                        emitter.onError(t);
                    }

                    @Override
                    public void onComplete() {
                        emitter.onComplete();
                    }
                });

                setChildDisposable(emitter, disposable);
            });
        });
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        return create(emitter -> {
            Disposable disposable = subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    scheduler.execute(() -> {
                        if (!isEmitterDisposed(emitter)) {
                            emitter.onNext(item);
                        }
                    });
                }

                @Override
                public void onError(Throwable t) {
                    scheduler.execute(() -> {
                        if (!isEmitterDisposed(emitter)) {
                            emitter.onError(t);
                        }
                    });
                }

                @Override
                public void onComplete() {
                    scheduler.execute(() -> {
                        if (!isEmitterDisposed(emitter)) {
                            emitter.onComplete();
                        }
                    });
                }
            });

            setChildDisposable(emitter, disposable);
        });
    }

    private boolean isEmitterDisposed(Emitter<?> emitter) {
        return emitter instanceof EmitterImpl && ((EmitterImpl<?>) emitter).isDisposed();
    }

    private <R> void setChildDisposable(Emitter<R> emitter, Disposable disposable) {
        if (emitter instanceof EmitterImpl) {
            ((EmitterImpl<R>) emitter).setChildDisposable(disposable);
        }
    }

    private <R> void setChildDisposable(Emitter<R> emitter, Runnable disposeAction) {
        if (emitter instanceof EmitterImpl) {
            ((EmitterImpl<R>) emitter).setChildDisposable(disposeAction);
        }
    }

    @FunctionalInterface
    public interface ObservableOnSubscribe<T> {
        void subscribe(Emitter<T> emitter) throws Exception;
    }

    private static class EmitterImpl<T> implements Emitter<T>, Disposable {
        private final Observer<T> observer;
        private final AtomicBoolean disposed = new AtomicBoolean(false);
        private Disposable childDisposable;

        public EmitterImpl(Observer<T> observer) {
            this.observer = observer;
        }

        @Override
        public void onNext(T item) {
            if (!disposed.get()) {
                try {
                    observer.onNext(item);
                } catch (Exception e) {
                    onError(e);
                }
            }
        }

        @Override
        public void onError(Throwable t) {
            if (!disposed.getAndSet(true)) {
                try {
                    observer.onError(t);
                } finally {
                    dispose();
                }
            }
        }

        @Override
        public void onComplete() {
            if (!disposed.getAndSet(true)) {
                try {
                    observer.onComplete();
                } finally {
                    dispose();
                }
            }
        }

        @Override
        public void dispose() {
            disposed.set(true);
            if (childDisposable != null && !childDisposable.isDisposed()) {
                childDisposable.dispose();
            }
        }

        @Override
        public boolean isDisposed() {
            return disposed.get();
        }

        public void setChildDisposable(Disposable disposable) {
            this.childDisposable = disposable;
        }

        public void setChildDisposable(Runnable disposeAction) {
            this.childDisposable = new Disposable() {
                private final AtomicBoolean childDisposed = new AtomicBoolean(false);

                @Override
                public void dispose() {
                    if (!childDisposed.getAndSet(true)) {
                        disposeAction.run();
                    }
                }

                @Override
                public boolean isDisposed() {
                    return childDisposed.get();
                }
            };
        }
    }
}