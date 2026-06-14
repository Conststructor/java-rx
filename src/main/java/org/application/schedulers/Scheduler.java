package org.application.schedulers;

public interface Scheduler {
    void execute(Runnable task);
}