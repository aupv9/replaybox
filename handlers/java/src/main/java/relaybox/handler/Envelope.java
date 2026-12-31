package relaybox.handler;

import java.math.BigInteger;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Reads the body of a request without a JSON library. Values other than the strings it needs
 * are checked and passed on as JSON text.
 */
final class Envelope {
    private static final Pattern UUID_TEXT =
            Pattern.compile("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}");
    private static final Pattern SCALAR =
            Pattern.compile("-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][+-]?[0-9]+)?|true|false|null");

    private final String text;
    private int position;

    private Envelope(String text) {
        this.text = text;
    }

    static Event parse(String body, String idempotencyKey, String failure) {
        Event event;
        try {
            event = new Envelope(body).event(failure);
        } catch (IllegalArgumentException | IndexOutOfBoundsException | StackOverflowError error) {
            throw new Rejected(400, "malformed envelope", error);
        }
        if (!event.id().toString().equals(idempotencyKey)) {
            throw new Rejected(400, "Idempotency-Key does not match the event id", null);
        }
        return event;
    }

    private Event event(String failure) {
        Map<String, String> members = object();
        if (position != text.length()) {
            throw new IllegalArgumentException();
        }
        String id = string(members.get("id"));
        String sequence = string(members.get("sequence"));
        String payload = members.get("payload");
        if (!UUID_TEXT.matcher(id).matches() || !sequence.matches("[0-9]+") || payload == null) {
            throw new IllegalArgumentException();
        }
        Map<String, String> headers = new Envelope(members.getOrDefault("headers", "{}")).object();
        headers.replaceAll((name, value) -> string(value));
        return new Event(
                UUID.fromString(id),
                string(members.get("key")),
                string(members.get("type")),
                new BigInteger(sequence).longValueExact(),
                Map.copyOf(headers),
                payload,
                failure);
    }

    private static String string(String json) {
        if (json == null || !json.startsWith("\"")) {
            throw new IllegalArgumentException();
        }
        return new Envelope(json).string();
    }

    /** The members of the object at the current position, their values as JSON text. */
    private Map<String, String> object() {
        Map<String, String> members = new HashMap<>();
        space();
        expect('{');
        if (more('}')) {
            do {
                space();
                String name = string();
                space();
                expect(':');
                space();
                int start = position;
                skipValue();
                members.put(name, text.substring(start, position));
            } while (next('}'));
        }
        space();
        return members;
    }

    private void skipValue() {
        switch (text.charAt(position)) {
            case '{' -> object();
            case '[' -> {
                position++;
                if (more(']')) {
                    do {
                        space();
                        skipValue();
                    } while (next(']'));
                }
            }
            case '"' -> string();
            default -> {
                Matcher scalar = SCALAR.matcher(text).region(position, text.length());
                if (!scalar.lookingAt()) {
                    throw new IllegalArgumentException();
                }
                position = scalar.end();
            }
        }
    }

    private String string() {
        expect('"');
        StringBuilder result = new StringBuilder();
        for (char c; (c = text.charAt(position++)) != '"'; ) {
            if (c < ' ') {
                throw new IllegalArgumentException();
            }
            if (c != '\\') {
                result.append(c);
                continue;
            }
            char escape = text.charAt(position++);
            int simple = "\"\\/bfnrt".indexOf(escape);
            if (simple >= 0) {
                result.append("\"\\/\b\f\n\r\t".charAt(simple));
            } else if (escape == 'u') {
                result.append((char) Integer.parseUnsignedInt(text, position, position + 4, 16));
                position += 4;
            } else {
                throw new IllegalArgumentException();
            }
        }
        return result.toString();
    }

    private void space() {
        while (position < text.length() && " \t\r\n".indexOf(text.charAt(position)) >= 0) {
            position++;
        }
    }

    private void expect(char c) {
        if (text.charAt(position++) != c) {
            throw new IllegalArgumentException();
        }
    }

    /** Whether an object or array has any elements. Otherwise moves past its end. */
    private boolean more(char end) {
        space();
        if (text.charAt(position) != end) {
            return true;
        }
        position++;
        return false;
    }

    /** Whether a comma and with it another element follows. Otherwise moves past the end. */
    private boolean next(char end) {
        space();
        char c = text.charAt(position++);
        if (c != ',' && c != end) {
            throw new IllegalArgumentException();
        }
        return c == ',';
    }
}
