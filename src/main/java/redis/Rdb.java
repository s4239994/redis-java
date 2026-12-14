package redis;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Minimal RDB (Redis snapshot file) reader and writer.
 * Supports string, plain-list and plain-hash values with second/millisecond expiries.
 * Checksum is written as 0, which real Redis treats as "checksum disabled".
 */
public final class Rdb {
    private static final int OP_AUX = 0xFA, OP_RESIZEDB = 0xFB, OP_EXPIRETIME_MS = 0xFC,
            OP_EXPIRETIME = 0xFD, OP_SELECTDB = 0xFE, OP_EOF = 0xFF;
    private static final int TYPE_STRING = 0, TYPE_LIST = 1, TYPE_HASH = 4;

    private Rdb() {}

    // ---------- loading ----------

    public static int load(Store store, File file) throws IOException {
        if (!file.isFile()) return 0;
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(new FileInputStream(file)))) {
            byte[] magic = in.readNBytes(9);
            if (magic.length != 9 || !new String(magic, Resp.CHARSET).startsWith("REDIS")) {
                throw new IOException("Not an RDB file: " + file);
            }
            int loaded = 0;
            long now = Store.now();
            while (true) {
                int op = readByte(in);
                long expiresAt = -1;
                switch (op) {
                    case OP_EOF -> { return loaded; }
                    case OP_AUX -> { readString(in); readString(in); continue; }
                    case OP_SELECTDB -> { readLength(in); continue; }
                    case OP_RESIZEDB -> { readLength(in); readLength(in); continue; }
                    case OP_EXPIRETIME_MS -> { expiresAt = Long.reverseBytes(in.readLong()); op = readByte(in); }
                    case OP_EXPIRETIME -> { expiresAt = (Integer.reverseBytes(in.readInt()) & 0xFFFFFFFFL) * 1000; op = readByte(in); }
                    default -> { /* op is a value type */ }
                }
                String key = readString(in);
                Object value = switch (op) {
                    case TYPE_STRING -> readString(in);
                    case TYPE_LIST -> {
                        long n = readLength(in);
                        ArrayDeque<String> list = new ArrayDeque<>();
                        for (long i = 0; i < n; i++) list.addLast(readString(in));
                        yield list;
                    }
                    case TYPE_HASH -> {
                        long n = readLength(in);
                        Map<String, String> hash = new LinkedHashMap<>();
                        for (long i = 0; i < n; i++) hash.put(readString(in), readString(in));
                        yield hash;
                    }
                    default -> throw new IOException("Unsupported RDB value type " + op + " for key '" + key + "'");
                };
                if (expiresAt >= 0 && expiresAt <= now) continue; // already expired, skip it
                store.put(key, value, expiresAt);
                loaded++;
            }
        }
    }

    private static int readByte(InputStream in) throws IOException {
        int b = in.read();
        if (b == -1) throw new EOFException("Truncated RDB file");
        return b;
    }

    /** Length encoding. Returns -1 - specialFormat when the top two bits are 11. */
    private static long readLength(DataInputStream in) throws IOException {
        int first = readByte(in);
        return switch (first >> 6) {
            case 0 -> first & 0x3F;
            case 1 -> ((first & 0x3F) << 8) | readByte(in);
            case 2 -> first == 0x80 ? (in.readInt() & 0xFFFFFFFFL) : in.readLong();
            default -> -1 - (first & 0x3F);
        };
    }

    private static String readString(DataInputStream in) throws IOException {
        long len = readLength(in);
        if (len >= 0) return new String(in.readNBytes((int) len), Resp.CHARSET);
        int special = (int) (-1 - len);
        return switch (special) {
            case 0 -> Integer.toString((byte) readByte(in));
            case 1 -> Integer.toString(Short.reverseBytes(in.readShort()));
            case 2 -> Integer.toString(Integer.reverseBytes(in.readInt()));
            default -> throw new IOException("LZF-compressed strings are not supported");
        };
    }

    // ---------- saving ----------

    public static void save(Store store, File file) throws IOException {
        File dir = file.getAbsoluteFile().getParentFile();
        if (dir != null) Files.createDirectories(dir.toPath());
        File tmp = new File(dir, file.getName() + ".tmp");
        try (OutputStream out = new BufferedOutputStream(new FileOutputStream(tmp))) {
            out.write("REDIS0011".getBytes(Resp.CHARSET));
            out.write(OP_AUX);
            writeString(out, "redis-ver");
            writeString(out, "7.2.0");
            out.write(OP_SELECTDB);
            writeLength(out, 0);

            store.sweepAll();
            long withExpiry = store.map.values().stream().filter(e -> e.expiresAt >= 0).count();
            out.write(OP_RESIZEDB);
            writeLength(out, store.map.size());
            writeLength(out, withExpiry);

            for (Map.Entry<String, Store.Entry> kv : store.map.entrySet()) {
                Store.Entry e = kv.getValue();
                if (e.expiresAt >= 0) {
                    out.write(OP_EXPIRETIME_MS);
                    writeLongLE(out, e.expiresAt);
                }
                if (e.value instanceof String s) {
                    out.write(TYPE_STRING);
                    writeString(out, kv.getKey());
                    writeString(out, s);
                } else if (e.value instanceof Map) {
                    Map<String, String> hash = Store.asHash(e);
                    out.write(TYPE_HASH);
                    writeString(out, kv.getKey());
                    writeLength(out, hash.size());
                    for (Map.Entry<String, String> field : hash.entrySet()) {
                        writeString(out, field.getKey());
                        writeString(out, field.getValue());
                    }
                } else {
                    ArrayDeque<String> list = Store.asList(e);
                    out.write(TYPE_LIST);
                    writeString(out, kv.getKey());
                    writeLength(out, list.size());
                    for (String item : list) writeString(out, item);
                }
            }
            out.write(OP_EOF);
            writeLongLE(out, 0); // checksum disabled
        }
        Files.move(tmp.toPath(), file.toPath(), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    }

    private static void writeLength(OutputStream out, long len) throws IOException {
        if (len < 64) {
            out.write((int) len);
        } else if (len < 16384) {
            out.write(0x40 | (int) (len >> 8));
            out.write((int) (len & 0xFF));
        } else {
            out.write(0x80);
            for (int shift = 24; shift >= 0; shift -= 8) out.write((int) (len >> shift) & 0xFF);
        }
    }

    private static void writeString(OutputStream out, String s) throws IOException {
        byte[] b = s.getBytes(Resp.CHARSET);
        writeLength(out, b.length);
        out.write(b);
    }

    private static void writeLongLE(OutputStream out, long v) throws IOException {
        for (int i = 0; i < 8; i++) out.write((int) (v >> (8 * i)) & 0xFF);
    }
}
