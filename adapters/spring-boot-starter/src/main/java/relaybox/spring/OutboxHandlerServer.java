package relaybox.spring;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.annotation.Annotation;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Type;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.aop.framework.autoproxy.AutoProxyUtils;
import org.springframework.aop.scope.ScopedProxyUtils;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.core.MethodIntrospector;
import org.springframework.core.MethodIntrospector.MetadataLookup;
import org.springframework.core.annotation.AnnotatedElementUtils;
import org.springframework.util.Assert;
import org.springframework.util.ReflectionUtils;
import relaybox.handler.Event;
import relaybox.handler.HandlerServer;
import relaybox.handler.Handlers;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.json.JsonMapper;

/**
 * Finds the annotated methods and serves them on a port of their own. The endpoint has no
 * authentication, and on the port of the application a filter that trusts X-Forwarded-For could
 * make a remote request look local.
 */
class OutboxHandlerServer implements SmartLifecycle {
    private static final Log LOG = LogFactory.getLog(OutboxHandlerServer.class);

    private final ConfigurableListableBeanFactory beans;
    private final RelayboxProperties properties;
    private final JsonMapper json;
    private final EventTypes types;
    private final Handlers.Transactions transactions;
    private volatile HandlerServer server;

    OutboxHandlerServer(
            ConfigurableListableBeanFactory beans,
            RelayboxProperties properties,
            JsonMapper json,
            EventTypes types,
            Handlers.Transactions transactions) {
        this.beans = beans;
        this.properties = properties;
        this.json = json;
        this.types = types;
        this.transactions = transactions;
    }

    @Override
    public void start() {
        Handlers handlers = new Handlers(properties.getConsumer(), transactions);
        int found = 0;
        for (String name : beans.getBeanNamesForType(Object.class, false, false)) {
            Class<?> type =
                    ScopedProxyUtils.isScopedTarget(name)
                            ? null
                            : AutoProxyUtils.determineTargetClass(beans, name);
            if (type == null) {
                continue;
            }
            found += register(name, type, OutboxHandler.class, OutboxHandler::value, handlers::on);
            found +=
                    register(
                            name,
                            type,
                            OutboxFallbackHandler.class,
                            OutboxFallbackHandler::value,
                            handlers::fallback);
        }
        if (found == 0) {
            return;
        }
        Assert.state(
                properties.getConsumer() != null && !properties.getConsumer().isBlank(),
                "set relaybox.consumer or spring.application.name, it is part of the inbox key");
        try {
            server = HandlerServer.start(handlers, properties.getHandlerPort());
        } catch (IOException error) {
            throw new UncheckedIOException(
                    "relaybox.handler-port " + properties.getHandlerPort() + " is not usable", error);
        }
        LOG.info("Serving " + found + " outbox handlers on 127.0.0.1:" + server.port());
    }

    @Override
    public void stop() {
        if (server != null) {
            server.close();
            server = null;
        }
    }

    @Override
    public boolean isRunning() {
        return server != null;
    }


    private interface Registration {
        void add(String type, Handlers.Function function);
    }

    private <A extends Annotation> int register(
            String bean,
            Class<?> beanType,
            Class<A> annotation,
            Function<A, String> typeOf,
            Registration registration) {
        Map<Method, A> methods =
                MethodIntrospector.selectMethods(
                        beanType,
                        (MetadataLookup<A>)
                                method ->
                                        AnnotatedElementUtils.findMergedAnnotation(
                                                method, annotation));
        methods.forEach(
                (method, found) -> {
                    // A returned future would be ignored, together with its failure.
                    Assert.state(
                            method.getReturnType() == void.class, () -> method + " must return void");
                    List<Type> payloads = payloadParameters(method);
                    Assert.state(
                            payloads.size() <= 1, () -> method + " has more than one payload parameter");
                    String type = typeOf.apply(found);
                    if (type.isBlank()) {
                        Assert.state(
                                payloads.size() == 1 && payloads.get(0) instanceof Class,
                                () -> method + " needs an event type");
                        type = types.of((Class<?>) payloads.get(0));
                    }
                    registration.add(type, function(bean, method, payloads));
                });
        return methods.size();
    }

    private static List<Type> payloadParameters(Method method) {
        List<Type> payloads = new ArrayList<>(List.of(method.getGenericParameterTypes()));
        payloads.removeAll(List.of(Event.class, Connection.class));
        return payloads;
    }

    private Handlers.Function function(String bean, Method method, List<Type> payloads) {
        Method invocable = AopUtils.selectInvocableMethod(method, beans.getType(bean));
        ReflectionUtils.makeAccessible(invocable);
        Class<?>[] parameters = method.getParameterTypes();
        if (payloads.isEmpty()) {
            return (event, connection) ->
                    invoke(bean, invocable, arguments(parameters, null, event, connection));
        }
        JavaType payloadType = json.constructType(payloads.get(0));
        return Handlers.typed(
                text -> json.readValue(text, payloadType),
                (payload, event, connection) ->
                        invoke(bean, invocable, arguments(parameters, payload, event, connection)));
    }

    private static Object[] arguments(
            Class<?>[] parameters, Object payload, Event event, Connection connection) {
        Object[] arguments = new Object[parameters.length];
        for (int i = 0; i < parameters.length; i++) {
            arguments[i] =
                    parameters[i] == Event.class
                            ? event
                            : parameters[i] == Connection.class ? connection : payload;
        }
        return arguments;
    }

    private void invoke(String bean, Method method, Object[] arguments) throws Exception {
        try {
            method.invoke(beans.getBean(bean), arguments);
        } catch (InvocationTargetException error) {
            ReflectionUtils.rethrowException(error.getTargetException());
        }
    }
}
