package redisclone;

import java.nio.charset.StandardCharsets;

final class Resp {
    private Resp() {
    }

    static String bulk(String text) {
        return "$" + text.getBytes(StandardCharsets.UTF_8).length + "\r\n" + text + "\r\n";
    }

    static String integer(long value) {
        return ":" + value + "\r\n";
    }

    static String error(String message) {
        return "-ERR " + message.replace('\r', ' ').replace('\n', ' ') + "\r\n";
    }
}
