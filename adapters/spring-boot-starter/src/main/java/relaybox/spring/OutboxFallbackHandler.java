package relaybox.spring;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Like {@link OutboxHandler}, but called before the worker gives up on an event. {@link
 * relaybox.handler.Event#failure()} says why. Needs {@code fallback = true} in relaybox.policy, and
 * is not called if the event was applied after all.
 */
@Documented
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface OutboxFallbackHandler {
    /** The event type. By default that of the class of the payload parameter. */
    String value() default "";
}
