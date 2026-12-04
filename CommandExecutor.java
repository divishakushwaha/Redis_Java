package redisclone;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

final class CommandExecutor {
    private final store_value store;
    private final AofWriter aof;

    CommandExecutor(store_value store, AofWriter aof) {
        this.store = store;
        this.aof = aof;
    }

    String execute(List<String> command) {
        String action = command.get(0).toUpperCase();
        switch (action) {
            case "SET":    return handleSet(command);
            case "DEL":    return handleDel(command);
            case "GET":    return handleGet(command);
            case "PING":   return handlePing(command);
            case "ECHO":   return handleEcho(command);
            case "EXISTS": return handleExists(command);
            case "TTL":    return handleTtl(command);
            default:       return Resp.error("unknown command '" + action + "'");
        }
    }

    private String handleSet(List<String> command) {
        if (command.size() != 3 && command.size() != 5) {
            return Resp.error("wrong number of arguments for 'set' command");
        }
        String key = command.get(1);
        String value = command.get(2);
        long expiresAt = -1;
        List<String> toLog = command;

        try {
            if (command.size() == 5) {
                String option = command.get(3).toUpperCase();
                long amount = Long.parseLong(command.get(4));
                if (amount <= 0) {
                    return Resp.error("invalid expire time in 'set' command");
                }
                long now = System.currentTimeMillis();
                switch (option) {
                    case "EX":   expiresAt = Math.addExact(now, Math.multiplyExact(amount, 1000L)); break;
                    case "PX":   expiresAt = Math.addExact(now, amount); break;
                    case "PXAT": expiresAt = amount; break;
                    default:     return Resp.error("syntax error");
                }
                toLog = List.of("SET", key, value, "PXAT", String.valueOf(expiresAt));
            }
        } catch (NumberFormatException | ArithmeticException e) {
            return Resp.error("value is not an integer or out of range");
        }

        if (!persist(toLog)) {
            return Resp.error("could not persist write");
        }
        store.set(key, value, expiresAt);
        return "+OK\r\n";
    }

    private String handleDel(List<String> command) {
        if (command.size() < 2) {
            return Resp.error("wrong number of arguments for 'del' command");
        }
        Set<String> existing = new LinkedHashSet<>();
        for (int i = 1; i < command.size(); i++) {
            if (store.get(command.get(i)) != null) {
                existing.add(command.get(i));
            }
        }
        if (existing.isEmpty()) {
            return ":0\r\n";
        }

        List<String> toLog = new ArrayList<>();
        toLog.add("DEL");
        toLog.addAll(existing);
        if (!persist(toLog)) {
            return Resp.error("could not persist write");
        }

        int deleted = 0;
        for (String key : existing) {
            if (store.delete(key)) {
                deleted++;
            }
        }
        return Resp.integer(deleted);
    }

    private String handleGet(List<String> command) {
        if (command.size() != 2) {
            return Resp.error("wrong number of arguments for 'get' command");
        }
        String value = store.get(command.get(1));
        return value == null ? "$-1\r\n" : Resp.bulk(value);
    }

    private String handlePing(List<String> command) {
        if (command.size() == 1) {
            return "+PONG\r\n";
        }
        if (command.size() == 2) {
            return Resp.bulk(command.get(1));
        }
        return Resp.error("wrong number of arguments for 'ping' command");
    }

    private String handleEcho(List<String> command) {
        if (command.size() != 2) {
            return Resp.error("wrong number of arguments for 'echo' command");
        }
        return Resp.bulk(command.get(1));
    }

    private String handleExists(List<String> command) {
        if (command.size() < 2) {
            return Resp.error("wrong number of arguments for 'exists' command");
        }
        int count = 0;
        for (int i = 1; i < command.size(); i++) {
            if (store.get(command.get(i)) != null) {
                count++;
            }
        }
        return Resp.integer(count);
    }

    private String handleTtl(List<String> command) {
        if (command.size() != 2) {
            return Resp.error("wrong number of arguments for 'ttl' command");
        }
        return Resp.integer(store.getTTL(command.get(1)));
    }

    private boolean persist(List<String> toLog) {
        try {
            aof.append(toLog);
            return true;
        } catch (RuntimeException e) {
            System.err.println("AOF append failed: " + e);
            return false;
        }
    }
}
