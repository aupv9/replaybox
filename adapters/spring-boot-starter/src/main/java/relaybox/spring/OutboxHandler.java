package relaybox.spring;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Handles events of one type, each once. The method runs in the transaction that also holds the
 * inbox row, so it must not start its own.
 *
 * <p>It returns nothing and takes, in any order, the payload as any class that Jackson can read, a
 * {@link relaybox.handler.Event} and a {@link java.sql.Connection}, all of them optional. A {@link
 * relaybox.handler.PermanentException} says that trying again cannot help.
 */
@Documented
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface OutboxHandler {
    /** The event type. By default that of the class of the payload parameter. */
    String value() default "";
}
