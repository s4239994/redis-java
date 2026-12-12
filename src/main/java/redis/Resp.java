package redis;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * RESP (REdis Serialization Protocol) encoding and decoding.
 *
 * Strings are kept as ISO-8859-1 so every byte maps 1:1 to a char,
 * which makes keys and values binary-safe without juggling byte[] everywhere.
 */
public final class Resp {
    public static final java.nio.charset.Charset CHARSET = StandardCharsets.ISO_8859_1;
    private static final byte[] CRLF = {'\r', '\n'};

    private Resp() {}

    // ---------- encoding ----------

    public static byte[] simple(String s) { return ("+" + s + "\r\n").getBytes(CHARSET); }

    public static byte[] error(String s) { return ("-" + s + "\r\n").getBytes(CHARSET); }

    public static byte[] integer(long n) { return (":" + n + "\r\n").getBytes(CHARSET); }

    public static byte[] nullBulk() { return "$-1\r\n".getBytes(CHARSET); }

    public static byte[] nullArray() { return "*-1\r\n".getBytes(CHARSET); }

    public static byte[] bulk(String s) {
        if (s == null) return nullBulk();
        byte[] data = s.getBytes(CHARSET);
        ByteArrayOutputStream out = new ByteArrayOutputStream(data.length + 16);
        out.writeBytes(("$" + data.length + "\r\n").getBytes(CHARSET));
        out.writeBytes(data);
        out.writeBytes(CRLF);
        return out.toByteArray();
    }

    /** Array whose elements are already RESP-encoded. */
    public static byte[] array(List<byte[]> encoded) {
        if (encoded == null) return nullArray();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(("*" + encoded.size() + "\r\n").getBytes(CHARSET));
        for (byte[] e : encoded) out.writeBytes(e);
        return out.toByteArray();
    }

    /** Array of bulk strings (null elements become null bulk strings). */
    public static byte[] bulkArray(List<String> items) {
        List<byte[]> enc = new ArrayList<>(items.size());
        for (String s : items) enc.add(bulk(s));
        return array(enc);
    }

    // ---------- decoding ----------

    /**
     * Reads one command from the stream: either a RESP array of bulk strings
     * (what real clients send) or an inline command (what you type in telnet/nc).
     *
     * @return the command and its arguments, or null on clean end of stream
     */
    public static List<String> readCommand(InputStream in) throws IOException {
        int first = in.read();
        if (first == -1) return null;

        if (first != '*') {
            // Inline command: rest of the line, split on whitespace.
            String line = ((char) first) + readLine(in);
            line = line.strip();
            if (line.isEmpty()) return List.of();
            return List.of(line.split("\\s+"));
        }

        int count = Integer.parseInt(readLine(in));
        if (count <= 0) return List.of();
        List<String> args = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            int type = in.read();
            if (type == -1) throw new EOFException();
            if (type != '$') throw new IOException("Protocol error: expected '$', got '" + (char) type + "'");
            int len = Integer.parseInt(readLine(in));
            byte[] data = in.readNBytes(len);
            if (data.length != len) throw new EOFException();
            if (in.read() != '\r' || in.read() != '\n') throw new IOException("Protocol error: missing CRLF");
            args.add(new String(data, CHARSET));
        }
        return args;
    }

    /** Reads up to CRLF (or a bare LF) and returns the line without the terminator. */
    static String readLine(InputStream in) throws IOException {
        StringBuilder sb = new StringBuilder();
        while (true) {
            int b = in.read();
            if (b == -1) throw new EOFException();
            if (b == '\n') break;
            if (b != '\r') sb.append((char) b);
        }
        return sb.toString();
    }
}
