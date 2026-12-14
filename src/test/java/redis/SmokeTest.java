package redis;

import java.io.BufferedInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * End-to-end test: starts the server on a random port and talks RESP to it over TCP.
 * No test framework needed — run with `java -cp out redis.SmokeTest`.
 */
public final class SmokeTest {
    private static int passed = 0;

    public static void main(String[] args) throws Exception {
        File dir = Files.createTempDirectory("redis-java-test").toFile();
        Config cfg = new Config();
        cfg.port = 0;
        cfg.dir = dir.getPath();

        try (Server server = new Server(cfg)) {
            int port = server.start();
            try (Client c = new Client(port)) {
                basics(c);
                expiry(c);
                lists(c);
                transactions(c);
                hashes(c);
                c.call("HSET", "persist:hash", "name", "ada", "lang", "java");
                c.call("SET", "persist:me", "yes");
                c.call("RPUSH", "persist:list", "a", "b");
                c.call("SET", "persist:ttl", "v", "PX", "60000");
                expect(c.call("SAVE"), "OK");
            }
            blockingPop(port);
            concurrency(port);
            inlineAndPipeline(port);
        }

        // Restart from the RDB file and check data survived.
        Config cfg2 = new Config();
        cfg2.port = 0;
        cfg2.dir = dir.getPath();
        try (Server server = new Server(cfg2); Client c = new Client(server.start())) {
            expect(c.call("GET", "persist:me"), "yes");
            expect(c.call("LRANGE", "persist:list", "0", "-1"), List.of("a", "b"));
            expect(c.call("HGETALL", "persist:hash"), List.of("name", "ada", "lang", "java"));
            long ttl = (Long) c.call("PTTL", "persist:ttl");
            check(ttl > 0 && ttl <= 60000, "TTL survives restart (" + ttl + ")");
        }

        System.out.println("All " + passed + " checks passed.");
    }

    static void basics(Client c) throws IOException {
        expect(c.call("PING"), "PONG");
        expect(c.call("ECHO", "hello world"), "hello world");
        expect(c.call("SET", "foo", "bar"), "OK");
        expect(c.call("GET", "foo"), "bar");
        expect(c.call("GET", "missing"), null);
        expect(c.call("SET", "foo", "baz", "NX"), null);
        expect(c.call("SET", "foo", "baz", "XX", "GET"), "bar");
        expect(c.call("INCR", "counter"), 1L);
        expect(c.call("INCRBY", "counter", "41"), 42L);
        expect(c.call("DECR", "counter"), 41L);
        expect(c.call("INCR", "foo"), new Err("ERR value is not an integer or out of range"));
        expect(c.call("APPEND", "foo", "!"), 4L);
        expect(c.call("MSET", "a", "1", "b", "2"), "OK");
        expect(c.call("MGET", "a", "b", "nope"), listOf("1", "2", null));
        expect(c.call("EXISTS", "a", "b", "nope"), 2L);
        expect(c.call("DEL", "a", "nope"), 1L);
        expect(c.call("KEYS", "*o*"), List.of("counter", "foo"));
        expect(c.call("TYPE", "foo"), "string");
        expect(c.call("CONFIG", "GET", "dbfilename"), List.of("dbfilename", "dump.rdb"));
        expect(c.call("NOPE"), new Err("ERR unknown command 'NOPE'"));
        expect(c.call("STRLEN", "foo"), 4L);
        expect(c.call("STRLEN", "missing"), 0L);
        expect(c.call("DECRBY", "counter", "40"), 1L);
        expect(c.call("SET", "once", "v"), "OK");
        expect(c.call("GETDEL", "once"), "v");
        expect(c.call("GETDEL", "once"), null);
        expect(c.call("ECHO"), new Err("ERR wrong number of arguments for 'echo' command"));
        expect(c.call("SET", "k", "v", "PX", "0"), new Err("ERR invalid expire time in 'set' command"));
        expect(c.call("SET", "bin","a\r\nb\0c"), "OK");
        expect(c.call("GET", "bin"), "a\r\nb\0c");
    }

    static void expiry(Client c) throws Exception {
        expect(c.call("SET", "temp", "x", "PX", "100"), "OK");
        expect(c.call("GET", "temp"), "x");
        expect(c.call("TTL", "foo"), -1L);
        expect(c.call("TTL", "missing"), -2L);
        Thread.sleep(150);
        expect(c.call("GET", "temp"), null);
        expect(c.call("EXPIRE", "foo", "100"), 1L);
        long ttl = (Long) c.call("TTL", "foo");
        check(ttl >= 99 && ttl <= 100, "TTL ~100 (" + ttl + ")");
        expect(c.call("PEXPIRE", "foo", "5000"), 1L);
        long pttl = (Long) c.call("PTTL", "foo");
        check(pttl > 4000 && pttl <= 5000, "PTTL ~5000 (" + pttl + ")");
        expect(c.call("PERSIST", "foo"), 1L);
        expect(c.call("TTL", "foo"), -1L);
    }

    static void lists(Client c) throws IOException {
        expect(c.call("RPUSH", "list", "a", "b", "c"), 3L);
        expect(c.call("LPUSH", "list", "z"), 4L);
        expect(c.call("LRANGE", "list", "0", "-1"), List.of("z", "a", "b", "c"));
        expect(c.call("LRANGE", "list", "-2", "100"), List.of("b", "c"));
        expect(c.call("LLEN", "list"), 4L);
        expect(c.call("LPOP", "list"), "z");
        expect(c.call("RPOP", "list", "2"), List.of("c", "b"));
        expect(c.call("TYPE", "list"), "list");
        expect(c.call("GET", "list"), new Err(Commands.WRONGTYPE));
        expect(c.call("LPOP", "list"), "a");
        expect(c.call("EXISTS", "list"), 0L);
    }

    static void hashes(Client c) throws IOException {
        expect(c.call("HSET", "user", "name", "ada", "age", "36"), 2L);
        expect(c.call("HSET", "user", "age", "37", "city", "london"), 1L);
        expect(c.call("HGET", "user", "age"), "37");
        expect(c.call("HGET", "user", "nope"), null);
        expect(c.call("HLEN", "user"), 3L);
        expect(c.call("HEXISTS", "user", "city"), 1L);
        expect(c.call("HKEYS", "user"), List.of("name", "age", "city"));
        expect(c.call("HVALS", "user"), List.of("ada", "37", "london"));
        expect(c.call("HINCRBY", "user", "age", "3"), 40L);
        expect(c.call("HINCRBY", "user", "name", "1"), new Err("ERR hash value is not an integer"));
        expect(c.call("TYPE", "user"), "hash");
        expect(c.call("GET", "user"), new Err(Commands.WRONGTYPE));
        expect(c.call("HSET", "foo", "f", "v"), new Err(Commands.WRONGTYPE));
        expect(c.call("HDEL", "user", "name", "age", "city", "nope"), 3L);
        expect(c.call("EXISTS", "user"), 0L);
    }

    static void transactions(Client c) throws IOException {
        expect(c.call("MULTI"), "OK");
        expect(c.call("SET", "tx", "1"), "QUEUED");
        expect(c.call("INCR", "tx"), "QUEUED");
        expect(c.call("EXEC"), List.of("OK", 2L));
        expect(c.call("EXEC"), new Err("ERR EXEC without MULTI"));
        expect(c.call("MULTI"), "OK");
        expect(c.call("SET", "tx", "999"), "QUEUED");
        expect(c.call("DISCARD"), "OK");
        expect(c.call("GET", "tx"), "2");
    }

    static void blockingPop(int port) throws Exception {
        try (Client waiter = new Client(port); Client pusher = new Client(port)) {
            CompletableFuture<Object> result = CompletableFuture.supplyAsync(() -> {
                try { return waiter.call("BLPOP", "queue", "5"); } catch (IOException e) { throw new RuntimeException(e); }
            });
            Thread.sleep(100);
            check(!result.isDone(), "BLPOP blocks while list is empty");
            pusher.call("RPUSH", "queue", "job1");
            expect(result.get(2, TimeUnit.SECONDS), List.of("queue", "job1"));
            expect(waiter.call("BLPOP", "queue", "0.1"), null);
        }
    }

    static void concurrency(int port) throws Exception {
        int clients = 50, perClient = 200;
        List<CompletableFuture<Void>> jobs = new ArrayList<>();
        for (int i = 0; i < clients; i++) {
            jobs.add(CompletableFuture.runAsync(() -> {
                try (Client c = new Client(port)) {
                    for (int j = 0; j < perClient; j++) c.call("INCR", "shared");
                } catch (IOException e) {
                    throw new RuntimeException(e);
                }
            }));
        }
        for (CompletableFuture<Void> j : jobs) j.get(30, TimeUnit.SECONDS);
        try (Client c = new Client(port)) {
            expect(c.call("GET", "shared"), Integer.toString(clients * perClient));
        }
    }

    static void inlineAndPipeline(int port) throws IOException {
        try (Socket s = new Socket("localhost", port)) {
            OutputStream out = s.getOutputStream();
            InputStream in = new BufferedInputStream(s.getInputStream());
            out.write("PING\r\nSET k v\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n".getBytes(Resp.CHARSET));
            out.flush();
            expect(Client.readReply(in), "PONG");
            expect(Client.readReply(in), "OK");
            expect(Client.readReply(in), "v");
        }
    }

    // ---------- tiny assertion helpers ----------

    record Err(String message) {}

    static List<Object> listOf(Object... items) { return new ArrayList<>(java.util.Arrays.asList(items)); }

    static void expect(Object actual, Object expected) {
        check(java.util.Objects.equals(actual, expected), "expected " + expected + " but got " + actual);
    }

    static void check(boolean ok, String what) {
        if (!ok) throw new AssertionError("FAILED: " + what);
        passed++;
    }

    // ---------- minimal RESP client ----------

    static final class Client implements AutoCloseable {
        final Socket socket;
        final InputStream in;
        final OutputStream out;

        Client(int port) throws IOException {
            socket = new Socket("localhost", port);
            in = new BufferedInputStream(socket.getInputStream());
            out = socket.getOutputStream();
        }

        Object call(String... args) throws IOException {
            List<byte[]> parts = new ArrayList<>();
            for (String a : args) parts.add(Resp.bulk(a));
            out.write(Resp.array(parts));
            out.flush();
            return readReply(in);
        }

        static Object readReply(InputStream in) throws IOException {
            int type = in.read();
            String line = Resp.readLine(in);
            return switch (type) {
                case '+' -> line;
                case '-' -> new Err(line);
                case ':' -> Long.parseLong(line);
                case '$' -> {
                    int len = Integer.parseInt(line);
                    if (len < 0) yield null;
                    String s = new String(in.readNBytes(len), Resp.CHARSET);
                    in.readNBytes(2);
                    yield s;
                }
                case '*' -> {
                    int n = Integer.parseInt(line);
                    if (n < 0) yield null;
                    List<Object> items = new ArrayList<>();
                    for (int i = 0; i < n; i++) items.add(readReply(in));
                    yield items;
                }
                default -> throw new IOException("Bad reply type " + (char) type);
            };
        }

        @Override
        public void close() throws IOException { socket.close(); }
    }
}
