package io.fuseflow.sdk.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a workflow update validator. A validator rejects an update by throwing an exception.
 * The validator binds to the update name in {@link #value()} or to a method named
 * {@code <updateName>Validator}.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface UpdateValidator {
    String value() default "";
}
