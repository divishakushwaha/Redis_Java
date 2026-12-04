package redisclone;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.CancelledKeyException;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

public class NioServer {
    private static final int PORT = 6380;
    private static final String AOF_PATH = "appendonly.aof";

    private final CommandExecutor executor;
    private final PubSubManager pubsub = new PubSubManager();
    private final Set<Connection> flushSet = new LinkedHashSet<>();
    private final List<Connection> batch = new ArrayList<>();
    private Selector selector;
    private int activeConnections = 0;

    NioServer(CommandExecutor executor) {
        this.executor = executor;
    }

    public static void main(String[] args) {
        AofWriter.FsyncPolicy policy = AofWriter.FsyncPolicy.EVERYSEC;
        if (args.length > 0) {
            policy = AofWriter.FsyncPolicy.parse(args[0]);
        }
        System.out.println("Starting NioServer on port " + PORT + " (fsync policy: " + policy + ")");

        store_value store = new store_value();
        AofLoader.load(AOF_PATH, store);

        AofWriter aof = null;
        try {
            aof = new AofWriter(AOF_PATH, policy);
        } catch (IOException e) {
            System.err.println("Cannot open " + AOF_PATH + " for writing: " + e.getMessage());
            System.exit(1);
        }
        final AofWriter aofToClose = aof;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                aofToClose.close();
            } catch (IOException e) {
                System.err.println("Error closing AOF: " + e.getMessage());
            }
        }));

        try {
            new NioServer(new CommandExecutor(store, aof)).run();
        } catch (IOException e) {
            System.err.println("Server error: " + e.getMessage());
            System.exit(1);
        }
    }

    void run() throws IOException {
        try (Selector sel = Selector.open(); ServerSocketChannel server = ServerSocketChannel.open()) {
            this.selector = sel;
            server.setOption(StandardSocketOptions.SO_REUSEADDR, true);
            server.bind(new InetSocketAddress(PORT), 1024);
            server.configureBlocking(false);
            server.register(sel, SelectionKey.OP_ACCEPT);
            System.out.println("Listening on port " + PORT);

            while (true) {
                sel.select();
                Iterator<SelectionKey> it = sel.selectedKeys().iterator();
                while (it.hasNext()) {
                    SelectionKey key = it.next();
                    it.remove();
                    handle(key, server);
                }
                flushPending();
            }
        }
    }

    private void handle(SelectionKey key, ServerSocketChannel server) {
        Connection c = null;
        try {
            if (!key.isValid()) {
                return;
            }
            if (key.isAcceptable()) {
                accept(server);
                return;
            }
            c = (Connection) key.attachment();
            if (key.isReadable()) {
                onReadable(c);
            }
            if (key.isValid() && key.isWritable()) {
                flush(c);
            }
        } catch (CancelledKeyException e) {
        } catch (Throwable t) {
            System.err.println("Closing client after unexpected error: " + t);
            t.printStackTrace();
            if (c != null) {
                close(c);
            }
        }
    }

    private void accept(ServerSocketChannel server) throws IOException {
        SocketChannel channel;
        while ((channel = server.accept()) != null) {
            channel.configureBlocking(false);
            channel.setOption(StandardSocketOptions.TCP_NODELAY, true);
            Connection c = new Connection(channel, flushSet);
            c.key = channel.register(selector, SelectionKey.OP_READ, c);
            activeConnections++;
            System.out.println("Client connected (" + activeConnections + " active)");
        }
    }

    private void onReadable(Connection c) {
        if (!c.ensureInputSpace()) {
            c.enqueue(Resp.error("Protocol error: request too large"));
            c.closeAfterFlush = true;
            return;
        }
        int n;
        try {
            n = c.channel.read(ByteBuffer.wrap(c.in, c.writePos, c.in.length - c.writePos));
        } catch (IOException e) {
            close(c);
            return;
        }
        if (n < 0) {
            close(c);
            return;
        }
        c.writePos += n;
        processInput(c);
    }

    private void processInput(Connection c) {
        try {
            while (!c.closed && !c.closeAfterFlush) {
                RespFrameParser.Frame frame = RespFrameParser.parse(c.in, c.readPos, c.writePos);
                if (frame == null) {
                    break;
                }
                c.readPos += frame.consumed();
                if (!frame.command().isEmpty()) {
                    execute(c, frame.command());
                }
            }
        } catch (RespParser.ProtocolException e) {
            c.enqueue(Resp.error("Protocol error: " + e.getMessage()));
            c.closeAfterFlush = true;
        }
        c.resetInputIfEmpty();
    }

    private void execute(Connection c, List<String> command) {
        String name = command.get(0).toUpperCase();

        switch (name) {
            case "SUBSCRIBE":
                if (command.size() < 2) {
                    c.enqueue(Resp.error("wrong number of arguments for 'subscribe' command"));
                } else {
                    pubsub.subscribe(c, command);
                }
                return;
            case "UNSUBSCRIBE":
                pubsub.unsubscribe(c, command);
                return;
            case "QUIT":
                c.enqueue("+OK\r\n");
                c.closeAfterFlush = true;
                return;
            default:
                break;
        }

        if (!c.subscriptions.isEmpty()) {
            if (name.equals("PING")) {
                c.enqueue(PubSubManager.subscribedPing(command));
            } else {
                c.enqueue(Resp.error("Can't execute '" + name.toLowerCase()
                        + "': only SUBSCRIBE / UNSUBSCRIBE / PING / QUIT are allowed in this context"));
            }
            return;
        }

        if (name.equals("PUBLISH")) {
            if (command.size() != 3) {
                c.enqueue(Resp.error("wrong number of arguments for 'publish' command"));
            } else {
                c.enqueue(Resp.integer(pubsub.publish(command.get(1), command.get(2))));
            }
            return;
        }

        c.enqueue(executor.execute(command));
    }

    private void flush(Connection c) {
        if (c.closed) {
            return;
        }
        try {
            while (!c.out.isEmpty()) {
                ByteBuffer[] buffers = c.out.toArray(new ByteBuffer[0]);
                long written = c.channel.write(buffers);
                if (written <= 0) {
                    break;
                }
                c.pendingOutBytes -= written;
                while (!c.out.isEmpty() && !c.out.peekFirst().hasRemaining()) {
                    c.out.pollFirst();
                }
            }
        } catch (IOException e) {
            close(c);
            return;
        }

        if (c.out.isEmpty() && c.closeAfterFlush) {
            close(c);
            return;
        }
        int wanted;
        if (c.closeAfterFlush) {
            wanted = SelectionKey.OP_WRITE;
        } else if (c.out.isEmpty()) {
            wanted = SelectionKey.OP_READ;
        } else {
            wanted = SelectionKey.OP_READ | SelectionKey.OP_WRITE;
        }
        if (c.key.interestOps() != wanted) {
            c.key.interestOps(wanted);
        }
    }

    private void flushPending() {
        if (flushSet.isEmpty()) {
            return;
        }
        batch.addAll(flushSet);
        flushSet.clear();
        for (Connection c : batch) {
            if (c.closed) {
                continue;
            }
            if (c.outputOverflow) {
                System.err.println("Closing client: output buffer limit exceeded (slow or stuck reader)");
                close(c);
                continue;
            }
            flush(c);
        }
        batch.clear();
    }

    private void close(Connection c) {
        if (c.closed) {
            return;
        }
        c.closed = true;
        pubsub.removeAll(c);
        flushSet.remove(c);
        c.out.clear();
        try {
            c.channel.close();
        } catch (IOException ignored) {
        }
        activeConnections--;
        System.out.println("Client disconnected (" + activeConnections + " active)");
    }
}
