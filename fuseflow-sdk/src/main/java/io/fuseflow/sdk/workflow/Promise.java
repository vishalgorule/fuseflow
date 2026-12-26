package io.fuseflow.sdk.workflow;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Handle to an asynchronous workflow operation such as an activity or child workflow.
 */
public final class Promise<T> {

    /**
     * Backing implementation supplied by the workflow engine.
     */
    public interface Getter<T> {
        T get();

        default boolean isDone() {
            return false;
        }

        default boolean isFailed() {
            return false;
        }

        default void cancel() {
        }
    }

    private final Getter<T> getter;

    public Promise(Getter<T> getter) {
        this.getter = Objects.requireNonNull(getter, "getter");
    }

    public static <T> Promise<T> of(Getter<T> getter) {
        return new Promise<>(getter);
    }

    public T get() {
        return getter.get();
    }

    public boolean isDone() {
        return getter.isDone();
    }

    public boolean isFailed() {
        return getter.isFailed();
    }

    public void cancel() {
        getter.cancel();
    }

    public static <T> Promise<List<T>> allOf(List<Promise<T>> promises) {
        List<Promise<T>> copy = List.copyOf(promises);
        return new Promise<>(
                new Getter<>() {
                    @Override
                    public List<T> get() {
                        List<T> values = new ArrayList<>(copy.size());
                        for (Promise<T> promise : copy) {
                            values.add(promise.get());
                        }
                        return values;
                    }

                    @Override
                    public boolean isDone() {
                        for (Promise<T> promise : copy) {
                            if (!promise.isDone()) {
                                return false;
                            }
                        }
                        return true;
                    }

                    @Override
                    public boolean isFailed() {
                        for (Promise<T> promise : copy) {
                            if (promise.isFailed()) {
                                return true;
                            }
                        }
                        return false;
                    }

                    @Override
                    public void cancel() {
                        for (Promise<T> promise : copy) {
                            promise.cancel();
                        }
                    }
                });
    }

    public static <T> Promise<T> anyOf(List<Promise<T>> promises) {
        List<Promise<T>> copy = List.copyOf(promises);
        return new Promise<>(
                new Getter<>() {
                    @Override
                    @SuppressWarnings("unchecked")
                    public T get() {
                        for (Promise<T> promise : copy) {
                            if (promise.isDone()) {
                                return promise.get();
                            }
                        }
                        for (Promise<T> promise : copy) {
                            if (promise.isFailed()) {
                                return promise.get();
                            }
                        }
                        return (T) WorkflowContext.current().awaitAny(copy);
                    }

                    @Override
                    public boolean isDone() {
                        for (Promise<T> promise : copy) {
                            if (promise.isDone() || promise.isFailed()) {
                                return true;
                            }
                        }
                        return false;
                    }

                    @Override
                    public boolean isFailed() {
                        for (Promise<T> promise : copy) {
                            if (promise.isFailed()) {
                                return true;
                            }
                        }
                        return false;
                    }

                    @Override
                    public void cancel() {
                        for (Promise<T> promise : copy) {
                            promise.cancel();
                        }
                    }
                });
    }
}
