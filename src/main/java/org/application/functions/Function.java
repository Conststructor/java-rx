package org.application.functions;

@FunctionalInterface
public interface Function<T, R> {
    R apply(T t) throws Exception;
}