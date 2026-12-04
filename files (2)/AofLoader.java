package redisclone;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;

final class AofLoader {
    private AofLoader() {
    }

    static void load(String path, store_value store) {
        File file = new File(path);
        if (!file.exists()) {
            System.out.println("No existing AOF file found. Starting fresh.");
            return;
        }

        System.out.println("Replaying AOF file from disk...");
        long validLength = 0;
        int replayed = 0;

        try (InputStream in = new FileInputStream(file)) {
            RespParser parser = new RespParser(in);
            while (true) {
                List<String> command;
                try {
                    command = parser.readCommand();
                } catch (RespParser.TruncatedException e) {
                    System.out.println("AOF ends with an incomplete command (" + e.getMessage() + "). Ignoring it.");
                    break;
                }
                if (command == null) {
                    break;
                }
                if (!command.isEmpty()) {
                    apply(store, command);
                    replayed++;
                }
                validLength = parser.position();
            }
        } catch (RespParser.ProtocolException e) {
            System.err.println("AOF is corrupt after byte " + validLength + " (" + e.getMessage()
                    + "). Refusing to start. Fix or remove " + path + ".");
            System.exit(1);
        } catch (IOException e) {
            System.err.println("Could not read " + path + ": " + e.getMessage());
            System.exit(1);
        }

        long sizeOnDisk = file.length();
        if (sizeOnDisk > validLength) {
            try {
                AofWriter.truncate(path, validLength);
                System.out.println("Cut AOF from " + sizeOnDisk + " to " + validLength
                        + " bytes (removed the incomplete tail).");
            } catch (IOException e) {
                System.err.println("Could not truncate AOF: " + e.getMessage());
                System.exit(1);
            }
        }
        System.out.println("AOF replay completed: " + replayed + " commands.");
    }

    private static void apply(store_value store, List<String> command) {
        try {
            String action = command.get(0).toUpperCase();
            if (action.equals("SET")) {
                String key = command.get(1);
                String value = command.get(2);
                long expiresAt = -1;
                if (command.size() >= 5 && command.get(3).equalsIgnoreCase("PXAT")) {
                    expiresAt = Long.parseLong(command.get(4));
                }
                store.set(key, value, expiresAt);
            } else if (action.equals("DEL")) {
                for (int i = 1; i < command.size(); i++) {
                    store.delete(command.get(i));
                }
            }
        } catch (RuntimeException e) {
            System.err.println("AOF contains an invalid command " + command + ": " + e + ". Refusing to start.");
            System.exit(1);
        }
    }
}
