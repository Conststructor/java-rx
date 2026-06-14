package org.application.schedulers;

public class Schedulers {
    private static volatile IOThreadScheduler io;
    private static volatile ComputationScheduler computation;
    private static volatile SingleThreadScheduler single;

    public static IOThreadScheduler io() {
        if (io == null) {
            synchronized (Schedulers.class) {
                if (io == null) {
                    io = new IOThreadScheduler();
                }
            }
        }
        return io;
    }

    public static ComputationScheduler computation() {
        if (computation == null) {
            synchronized (Schedulers.class) {
                if (computation == null) {
                    computation = new ComputationScheduler();
                }
            }
        }
        return computation;
    }

    public static SingleThreadScheduler single() {
        if (single == null) {
            synchronized (Schedulers.class) {
                if (single == null) {
                    single = new SingleThreadScheduler();
                }
            }
        }
        return single;
    }

    public static void shutdown() {
        if (io != null) io.shutdown();
        if (computation != null) computation.shutdown();
        if (single != null) single.shutdown();
    }
}