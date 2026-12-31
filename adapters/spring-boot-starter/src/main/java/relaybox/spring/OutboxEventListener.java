package relaybox.spring;

import org.springframework.context.ApplicationEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.context.PayloadApplicationEvent;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.expression.EvaluationContext;
import org.springframework.expression.Expression;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.expression.spel.support.SimpleEvaluationContext;
import org.springframework.util.ConcurrentReferenceHashMap;

/** Writes published events with an {@link OutboxEvent} annotation to the outbox. */
class OutboxEventListener implements ApplicationListener<ApplicationEvent> {
    private final Outbox outbox;
    private final SpelExpressionParser parser = new SpelExpressionParser();
    private final ConcurrentReferenceHashMap<String, Expression> expressions =
            new ConcurrentReferenceHashMap<>();

    OutboxEventListener(Outbox outbox) {
        this.outbox = outbox;
    }

    @Override
    public void onApplicationEvent(ApplicationEvent published) {
        Object event =
                published instanceof PayloadApplicationEvent<?> wrapper
                        ? wrapper.getPayload()
                        : published;
        OutboxEvent annotation =
                AnnotatedElementUtils.findMergedAnnotation(event.getClass(), OutboxEvent.class);
        if (annotation == null) {
            return;
        }
        if (annotation.key().isBlank()) {
            throw new IllegalStateException(
                    "@OutboxEvent of " + event.getClass().getName() + " needs a key to be published");
        }
        OutboxOptions options = OutboxOptions.DEFAULT;
        for (OutboxEvent.Header header : annotation.headers()) {
            String value = evaluate(header.value(), event);
            if (value != null) {
                options = options.withHeader(header.name(), value);
            }
        }
        outbox.schedule(event, evaluate(annotation.key(), event), options);
    }

    /** Another thread would not be in the transaction of the publisher. */
    @Override
    public boolean supportsAsyncExecution() {
        return false;
    }

    private String evaluate(String expression, Object event) {
        EvaluationContext context =
                SimpleEvaluationContext.forReadOnlyDataBinding()
                        .withInstanceMethods()
                        .withRootObject(event)
                        .build();
        return expressions
                .computeIfAbsent(expression, parser::parseExpression)
                .getValue(context, String.class);
    }
}
