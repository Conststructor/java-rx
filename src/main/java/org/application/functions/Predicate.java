package org.application.functions;

@FunctionalInterface
public interface Predicate<T> {
    boolean test(T t) throws Exception;
}