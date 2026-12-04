package redisclone;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

final class PubSubManager {
    private final Map<String, Set<Connection>> subscribers = new HashMap<>();

    void subscribe(Connection c, List<String> command) {
        for (int i = 1; i < command.size(); i++) {
            String channel = command.get(i);
            subscribers.computeIfAbsent(channel, k -> new LinkedHashSet<>()).add(c);
            c.subscriptions.add(channel);
            c.enqueue(confirmation("subscribe", channel, c.subscriptions.size()));
        }
    }

    void unsubscribe(Connection c, List<String> command) {
        List<String> targets = command.size() > 1
                ? new ArrayList<>(command.subList(1, command.size()))
                : new ArrayList<>(c.subscriptions);

        if (targets.isEmpty()) {
            c.enqueue("*3\r\n" + Resp.bulk("unsubscribe") + "$-1\r\n:0\r\n");
            return;
        }
        for (String channel : targets) {
            remove(c, channel);
            c.enqueue(confirmation("unsubscribe", channel, c.subscriptions.size()));
        }
    }

    int publish(String channel, String message) {
        Set<Connection> targets = subscribers.get(channel);
        if (targets == null) {
            return 0;
        }
        byte[] payload = ("*3\r\n" + Resp.bulk("message") + Resp.bulk(channel) + Resp.bulk(message))
                .getBytes(StandardCharsets.UTF_8);
        for (Connection subscriber : targets) {
            subscriber.enqueue(payload);
        }
        return targets.size();
    }

    void removeAll(Connection c) {
        for (String channel : new ArrayList<>(c.subscriptions)) {
            remove(c, channel);
        }
    }

    static String subscribedPing(List<String> command) {
        String argument = command.size() > 1 ? command.get(1) : "";
        return "*2\r\n" + Resp.bulk("pong") + Resp.bulk(argument);
    }

    private void remove(Connection c, String channel) {
        Set<Connection> set = subscribers.get(channel);
        if (set != null) {
            set.remove(c);
            if (set.isEmpty()) {
                subscribers.remove(channel);
            }
        }
        c.subscriptions.remove(channel);
    }

    private static String confirmation(String kind, String channel, int count) {
        return "*3\r\n" + Resp.bulk(kind) + Resp.bulk(channel) + ":" + count + "\r\n";
    }
}
