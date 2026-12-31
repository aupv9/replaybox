package relaybox.spring;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Names the type of an event class. With a key, publishing an instance with {@code
 * ApplicationEventPublisher} also writes it to the outbox, in the transaction of the publisher.
 */
@Documented
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
public @interface OutboxEvent {
    /** The type that consumers see, for example {@code order.created.v1}. */
    String value();

    /** SpEL on the event, for example {@code 'order:' + orderId}. */
    String key() default "";

    Header[] headers() default {};

    @interface Header {
        String name();

        /** SpEL on the event. No header is written if the result is null. */
        String value();
    }
}
