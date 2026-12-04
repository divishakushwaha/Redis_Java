package redisclone;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

final class RespFrameParser {

    record Frame(List<String> command, int consumed) {
    }

    static final int MAX_BULK_BYTES = 64 * 1024 * 1024;
    private static final int MAX_LINE_BYTES = 64 * 1024;
    private static final int MAX_ARRAY_ELEMENTS = 1024 * 1024;

    private RespFrameParser() {
    }

    static Frame parse(byte[] data, int from, int to) throws RespParser.ProtocolException {
        if (from >= to) {
            return null;
        }
        if (data[from] == '*') {
            return parseArray(data, from, to);
        }
        return parseInline(data, from, to);
    }

    private static Frame parseArray(byte[] data, int from, int to) throws RespParser.ProtocolException {
        int pos = from + 1;
        int eol = indexOfNewline(data, pos, to);
        if (eol < 0) {
            checkLineLength(pos, to);
            return null;
        }
        int count = parseNumber(data, pos, contentEnd(data, pos, eol), "array length");
        pos = eol + 1;
        if (count > MAX_ARRAY_ELEMENTS) {
            throw new RespParser.ProtocolException("invalid array length");
        }
        if (count <= 0) {
            return new Frame(List.of(), pos - from);
        }

        List<String> args = new ArrayList<>(Math.min(count, 16));
        for (int i = 0; i < count; i++) {
            if (pos >= to) {
                return null;
            }
            if (data[pos] != '$') {
                throw new RespParser.ProtocolException("expected '$' but got byte " + (data[pos] & 0xff));
            }
            pos++;

            eol = indexOfNewline(data, pos, to);
            if (eol < 0) {
                checkLineLength(pos, to);
                return null;
            }
            int length = parseNumber(data, pos, contentEnd(data, pos, eol), "bulk length");
            if (length < 0 || length > MAX_BULK_BYTES) {
                throw new RespParser.ProtocolException("invalid bulk length");
            }
            pos = eol + 1;

            if (to - pos < length + 2) {
                return null;
            }
            if (data[pos + length] != '\r' || data[pos + length + 1] != '\n') {
                throw new RespParser.ProtocolException("value was not followed by \\r\\n");
            }
            args.add(new String(data, pos, length, StandardCharsets.UTF_8));
            pos += length + 2;
        }
        return new Frame(args, pos - from);
    }

    private static Frame parseInline(byte[] data, int from, int to) throws RespParser.ProtocolException {
        int eol = indexOfNewline(data, from, to);
        if (eol < 0) {
            checkLineLength(from, to);
            return null;
        }
        String line = new String(data, from, contentEnd(data, from, eol) - from, StandardCharsets.UTF_8).trim();
        int consumed = eol + 1 - from;
        if (line.isEmpty()) {
            return new Frame(List.of(), consumed);
        }
        return new Frame(new ArrayList<>(Arrays.asList(line.split("\\s+"))), consumed);
    }

    private static int indexOfNewline(byte[] data, int from, int to) {
        for (int i = from; i < to; i++) {
            if (data[i] == '\n') {
                return i;
            }
        }
        return -1;
    }

    private static int contentEnd(byte[] data, int start, int newlineIndex) {
        return newlineIndex > start && data[newlineIndex - 1] == '\r' ? newlineIndex - 1 : newlineIndex;
    }

    private static void checkLineLength(int start, int to) throws RespParser.ProtocolException {
        if (to - start > MAX_LINE_BYTES) {
            throw new RespParser.ProtocolException("line too long");
        }
    }

    private static int parseNumber(byte[] data, int start, int end, String what) throws RespParser.ProtocolException {
        int i = start;
        boolean negative = false;
        if (i < end && data[i] == '-') {
            negative = true;
            i++;
        }
        if (i >= end) {
            throw new RespParser.ProtocolException("invalid " + what);
        }
        long value = 0;
        for (; i < end; i++) {
            int digit = data[i] - '0';
            if (digit < 0 || digit > 9) {
                throw new RespParser.ProtocolException("invalid " + what);
            }
            value = value * 10 + digit;
            if (value > Integer.MAX_VALUE) {
                throw new RespParser.ProtocolException("invalid " + what);
            }
        }
        return (int) (negative ? -value : value);
    }
}
