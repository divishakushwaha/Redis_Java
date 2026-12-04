package redisclone;

import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.Set;

final class Connection {
    static final int MAX_INPUT_BYTES = RespFrameParser.MAX_BULK_BYTES + 1024 * 1024;
    static final long MAX_OUTPUT_BYTES = 64L * 1024 * 1024;

    private static final int INITIAL_INPUT_BYTES = 4096;
    private static final int MIN_READ_BYTES = 4096;
    private static final int SHRINK_ABOVE_BYTES = 64 * 1024;

    final SocketChannel channel;
    SelectionKey key;

    byte[] in = new byte[INITIAL_INPUT_BYTES];
    int readPos = 0;
    int writePos = 0;

    final ArrayDeque<ByteBuffer> out = new ArrayDeque<>();
    long pendingOutBytes = 0;

    final Set<String> subscriptions = new LinkedHashSet<>();

    boolean closeAfterFlush = false;
    boolean outputOverflow = false;
    boolean closed = false;

    private final Set<Connection> flushSet;

    Connection(SocketChannel channel, Set<Connection> flushSet) {
        this.channel = channel;
        this.flushSet = flushSet;
    }

    void enqueue(String reply) {
        enqueue(reply.getBytes(StandardCharsets.UTF_8));
    }

    void enqueue(byte[] bytes) {
        if (closed) {
            return;
        }
        out.add(ByteBuffer.wrap(bytes));
        pendingOutBytes += bytes.length;
        if (pendingOutBytes > MAX_OUTPUT_BYTES) {
            outputOverflow = true;
        }
        flushSet.add(this);
    }

    boolean ensureInputSpace() {
        resetInputIfEmpty();
        if (in.length - writePos >= MIN_READ_BYTES) {
            return true;
        }
        if (readPos > 0) {
            System.arraycopy(in, readPos, in, 0, writePos - readPos);
            writePos -= readPos;
            readPos = 0;
            if (in.length - writePos >= MIN_READ_BYTES) {
                return true;
            }
        }
        if (in.length >= MAX_INPUT_BYTES) {
            return false;
        }
        int newLength = (int) Math.min((long) in.length * 2, MAX_INPUT_BYTES);
        in = Arrays.copyOf(in, newLength);
        return in.length - writePos >= MIN_READ_BYTES;
    }

    void resetInputIfEmpty() {
        if (readPos == writePos) {
            readPos = 0;
            writePos = 0;
            if (in.length > SHRINK_ABOVE_BYTES) {
                in = new byte[INITIAL_INPUT_BYTES];
            }
        }
    }
}
