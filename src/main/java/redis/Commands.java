package redis;

import java.io.File;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;

/** Executes commands against the store. Every call is made with {@code store.lock} held. */
public final class Commands {

    static final String WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value";
    static final String NOT_INT = "ERR value is not an integer or out of range";
    static final String SYNTAX = "ERR syntax error";

    private final Store store;
    private final Config config;

    public Commands(Store store, Config config) {
        this.store = store;
        this.config = config;
    }

    /**
     * @param canBlock false inside MULTI/EXEC, where blocking commands behave as non-blocking
     */
    public byte[] execute(List<String> args, boolean canBlock) {
        String name = args.get(0).toUpperCase(Locale.ROOT);
        try {
            return switch (name) {
                case "PING" -> args.size() > 1 ? Resp.bulk(args.get(1)) : Resp.simple("PONG");
                case "ECHO" -> { arity(args, 2); yield Resp.bulk(args.get(1)); }
                case "SET" -> set(args);
                case "GET" -> { arity(args, 2); yield Resp.bulk(getString(args.get(1))); }
                case "GETDEL" -> getdel(args);
                case "MSET" -> mset(args);
                case "MGET" -> mget(args);
                case "DEL" -> del(args);
                case "EXISTS" -> exists(args);
                case "INCR" -> { arity(args, 2); yield incrBy(args.get(1), 1); }
                case "DECR" -> { arity(args, 2); yield incrBy(args.get(1), -1); }
                case "INCRBY" -> { arity(args, 3); yield incrBy(args.get(1), parseLong(args.get(2))); }
                case "DECRBY" -> { arity(args, 3); yield incrBy(args.get(1), -parseLong(args.get(2))); }
                case "APPEND" -> append(args);
                case "STRLEN" -> { arity(args, 2); String v = getString(args.get(1)); yield Resp.integer(v == null ? 0 : v.length()); }
                case "EXPIRE" -> expire(args, 1000);
                case "PEXPIRE" -> expire(args, 1);
                case "TTL" -> ttl(args, 1000);
                case "PTTL" -> ttl(args, 1);
                case "PERSIST" -> persist(args);
                case "TYPE" -> type(args);
                case "KEYS" -> keys(args);
                case "DBSIZE" -> Resp.integer(store.size());
                case "FLUSHALL", "FLUSHDB" -> { store.map.clear(); yield Resp.simple("OK"); }
                case "LPUSH" -> push(args, true);
                case "RPUSH" -> push(args, false);
                case "LPOP" -> pop(args, true);
                case "RPOP" -> pop(args, false);
                case "LLEN" -> llen(args);
                case "LRANGE" -> lrange(args);
                case "BLPOP" -> blpop(args, canBlock);
                case "HSET" -> hset(args);
                case "HGET" -> { arity(args, 3); Map<String, String> h = getHash(args.get(1)); yield Resp.bulk(h == null ? null : h.get(args.get(2))); }
                case "HDEL" -> hdel(args);
                case "HEXISTS" -> { arity(args, 3); Map<String, String> h = getHash(args.get(1)); yield Resp.integer(h != null && h.containsKey(args.get(2)) ? 1 : 0); }
                case "HLEN" -> { arity(args, 2); Map<String, String> h = getHash(args.get(1)); yield Resp.integer(h == null ? 0 : h.size()); }
                case "HGETALL" -> hgetall(args, true, true);
                case "HKEYS" -> hgetall(args, true, false);
                case "HVALS" -> hgetall(args, false, true);
                case "HINCRBY" -> hincrby(args);
                case "CONFIG" -> config(args);
                case "INFO" -> info();
                case "SAVE" -> save();
                case "COMMAND" -> Resp.array(List.of()); // lets redis-cli connect quietly
                default -> Resp.error("ERR unknown command '" + args.get(0) + "'");
            };
        } catch (RedisError e) {
            return Resp.error(e.getMessage());
        }
    }

    // ---------- strings ----------

    private byte[] set(List<String> a) {
        if (a.size() < 3) throw wrongArgs(a);
        String key = a.get(1), value = a.get(2);
        long expiresAt = -1;
        boolean nx = false, xx = false, get = false, keepTtl = false;
        for (int i = 3; i < a.size(); i++) {
            String opt = a.get(i).toUpperCase(Locale.ROOT);
            switch (opt) {
                case "NX" -> nx = true;
                case "XX" -> xx = true;
                case "GET" -> get = true;
                case "KEEPTTL" -> keepTtl = true;
                case "EX", "PX", "EXAT", "PXAT" -> {
                    if (++i >= a.size()) throw new RedisError(SYNTAX);
                    long n = parseLong(a.get(i));
                    if (n <= 0) throw new RedisError("ERR invalid expire time in 'set' command");
                    expiresAt = switch (opt) {
                        case "EX" -> Store.now() + n * 1000;
                        case "PX" -> Store.now() + n;
                        case "EXAT" -> n * 1000;
                        default -> n;
                    };
                }
                default -> throw new RedisError(SYNTAX);
            }
        }
        if (nx && xx) throw new RedisError(SYNTAX);

        Store.Entry existing = store.get(key);
        String old = null;
        if (get && existing != null) {
            if (!(existing.value instanceof String s)) throw new RedisError(WRONGTYPE);
            old = s;
        }
        if ((nx && existing != null) || (xx && existing == null)) {
            return get ? Resp.bulk(old) : Resp.nullBulk();
        }
        if (keepTtl && existing != null && expiresAt < 0) expiresAt = existing.expiresAt;
        store.put(key, value, expiresAt);
        return get ? Resp.bulk(old) : Resp.simple("OK");
    }

    private byte[] getdel(List<String> a) {
        arity(a, 2);
        String v = getString(a.get(1));
        if (v != null) store.map.remove(a.get(1));
        return Resp.bulk(v);
    }

    private byte[] mset(List<String> a) {
        if (a.size() < 3 || a.size() % 2 == 0) throw wrongArgs(a);
        for (int i = 1; i < a.size(); i += 2) store.put(a.get(i), a.get(i + 1), -1);
        return Resp.simple("OK");
    }

    private byte[] mget(List<String> a) {
        if (a.size() < 2) throw wrongArgs(a);
        List<String> out = new ArrayList<>();
        for (int i = 1; i < a.size(); i++) {
            Store.Entry e = store.get(a.get(i));
            out.add(e != null && e.value instanceof String s ? s : null);
        }
        return Resp.bulkArray(out);
    }

    private byte[] incrBy(String key, long delta) {
        Store.Entry e = store.get(key);
        long current = 0;
        if (e != null) {
            if (!(e.value instanceof String s)) throw new RedisError(WRONGTYPE);
            current = parseLong(s);
        }
        long next;
        try {
            next = Math.addExact(current, delta);
        } catch (ArithmeticException ex) {
            throw new RedisError("ERR increment or decrement would overflow");
        }
        if (e != null) e.value = Long.toString(next); // keeps the existing TTL, like Redis
        else store.put(key, Long.toString(next), -1);
        return Resp.integer(next);
    }

    private byte[] append(List<String> a) {
        arity(a, 3);
        String cur = getString(a.get(1));
        Store.Entry e = store.get(a.get(1));
        String next = (cur == null ? "" : cur) + a.get(2);
        if (e != null) e.value = next;
        else store.put(a.get(1), next, -1);
        return Resp.integer(next.length());
    }

    // ---------- keys ----------

    private byte[] del(List<String> a) {
        if (a.size() < 2) throw wrongArgs(a);
        int n = 0;
        for (int i = 1; i < a.size(); i++) if (store.remove(a.get(i))) n++;
        return Resp.integer(n);
    }

    private byte[] exists(List<String> a) {
        if (a.size() < 2) throw wrongArgs(a);
        int n = 0;
        for (int i = 1; i < a.size(); i++) if (store.get(a.get(i)) != null) n++;
        return Resp.integer(n);
    }

    private byte[] expire(List<String> a, long unitMillis) {
        arity(a, 3);
        Store.Entry e = store.get(a.get(1));
        if (e == null) return Resp.integer(0);
        long n = parseLong(a.get(2));
        if (n <= 0) store.map.remove(a.get(1));
        else e.expiresAt = Store.now() + n * unitMillis;
        return Resp.integer(1);
    }

    private byte[] ttl(List<String> a, long unitMillis) {
        arity(a, 2);
        Store.Entry e = store.get(a.get(1));
        if (e == null) return Resp.integer(-2);
        if (e.expiresAt < 0) return Resp.integer(-1);
        long left = e.expiresAt - Store.now();
        return Resp.integer(unitMillis == 1 ? left : (left + 500) / 1000);
    }

    private byte[] persist(List<String> a) {
        arity(a, 2);
        Store.Entry e = store.get(a.get(1));
        if (e == null || e.expiresAt < 0) return Resp.integer(0);
        e.expiresAt = -1;
        return Resp.integer(1);
    }

    private byte[] type(List<String> a) {
        arity(a, 2);
        Store.Entry e = store.get(a.get(1));
        if (e == null) return Resp.simple("none");
        return Resp.simple(switch (e.value) {
            case String s -> "string";
            case Map<?, ?> m -> "hash";
            default -> "list";
        });
    }

    private byte[] keys(List<String> a) {
        arity(a, 2);
        store.sweepAll();
        Pattern p = globToRegex(a.get(1));
        List<String> out = new ArrayList<>();
        for (String k : store.map.keySet()) if (p.matcher(k).matches()) out.add(k);
        out.sort(null);
        return Resp.bulkArray(out);
    }

    static Pattern globToRegex(String glob) {
        StringBuilder re = new StringBuilder();
        for (int i = 0; i < glob.length(); i++) {
            char c = glob.charAt(i);
            switch (c) {
                case '*' -> re.append(".*");
                case '?' -> re.append('.');
                case '[' -> {
                    int end = glob.indexOf(']', i + 1);
                    if (end < 0) { re.append("\\["); break; }
                    String cls = glob.substring(i + 1, end);
                    if (cls.startsWith("^")) cls = "^" + cls.substring(1).replace("\\", "\\\\");
                    else cls = cls.replace("\\", "\\\\");
                    re.append('[').append(cls).append(']');
                    i = end;
                }
                case '\\' -> { if (i + 1 < glob.length()) re.append(Pattern.quote(String.valueOf(glob.charAt(++i)))); }
                default -> re.append(Pattern.quote(String.valueOf(c)));
            }
        }
        return Pattern.compile(re.toString(), Pattern.DOTALL);
    }

    // ---------- lists ----------

    private byte[] push(List<String> a, boolean left) {
        if (a.size() < 3) throw wrongArgs(a);
        Store.Entry e = store.get(a.get(1));
        ArrayDeque<String> list;
        if (e == null) {
            list = new ArrayDeque<>();
            store.put(a.get(1), list, -1);
        } else if (e.value instanceof ArrayDeque) {
            list = Store.asList(e);
        } else {
            throw new RedisError(WRONGTYPE);
        }
        for (int i = 2; i < a.size(); i++) {
            if (left) list.addFirst(a.get(i)); else list.addLast(a.get(i));
        }
        store.listPushed.signalAll();
        return Resp.integer(list.size());
    }

    private byte[] pop(List<String> a, boolean left) {
        if (a.size() < 2 || a.size() > 3) throw wrongArgs(a);
        ArrayDeque<String> list = getList(a.get(1));
        if (a.size() == 2) {
            if (list == null) return Resp.nullBulk();
            String v = left ? list.pollFirst() : list.pollLast();
            if (list.isEmpty()) store.map.remove(a.get(1));
            return Resp.bulk(v);
        }
        long count = parseLong(a.get(2));
        if (count < 0) throw new RedisError("ERR value is out of range, must be positive");
        if (list == null) return Resp.nullArray();
        List<String> out = new ArrayList<>();
        while (out.size() < count && !list.isEmpty()) out.add(left ? list.pollFirst() : list.pollLast());
        if (list.isEmpty()) store.map.remove(a.get(1));
        return Resp.bulkArray(out);
    }

    private byte[] llen(List<String> a) {
        arity(a, 2);
        ArrayDeque<String> list = getList(a.get(1));
        return Resp.integer(list == null ? 0 : list.size());
    }

    private byte[] lrange(List<String> a) {
        arity(a, 4);
        ArrayDeque<String> list = getList(a.get(1));
        if (list == null) return Resp.array(List.of());
        int size = list.size();
        long start = parseLong(a.get(2)), stop = parseLong(a.get(3));
        if (start < 0) start = Math.max(0, size + start);
        if (stop < 0) stop = size + stop;
        stop = Math.min(stop, size - 1);
        List<String> out = new ArrayList<>();
        if (start <= stop) {
            int i = 0;
            for (String s : list) {
                if (i > stop) break;
                if (i >= start) out.add(s);
                i++;
            }
        }
        return Resp.bulkArray(out);
    }

    /** BLPOP key [key ...] timeout — waits (releasing the lock) until one of the lists has an element. */
    private byte[] blpop(List<String> a, boolean canBlock) {
        if (a.size() < 3) throw wrongArgs(a);
        double timeoutSec;
        try {
            timeoutSec = Double.parseDouble(a.get(a.size() - 1));
        } catch (NumberFormatException ex) {
            throw new RedisError("ERR timeout is not a float or out of range");
        }
        if (timeoutSec < 0) throw new RedisError("ERR timeout is negative");
        List<String> keys = a.subList(1, a.size() - 1);
        long deadline = timeoutSec == 0 ? Long.MAX_VALUE : System.nanoTime() + (long) (timeoutSec * 1e9);

        while (true) {
            for (String k : keys) {
                ArrayDeque<String> list = getList(k);
                if (list != null && !list.isEmpty()) {
                    String v = list.pollFirst();
                    if (list.isEmpty()) store.map.remove(k);
                    return Resp.bulkArray(List.of(k, v));
                }
            }
            if (!canBlock) return Resp.nullArray();
            try {
                if (deadline == Long.MAX_VALUE) {
                    store.listPushed.await();
                } else {
                    long left = deadline - System.nanoTime();
                    if (left <= 0) return Resp.nullArray();
                    store.listPushed.awaitNanos(left);
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return Resp.nullArray();
            }
        }
    }

    // ---------- hashes ----------

    private byte[] hset(List<String> a) {
        if (a.size() < 4 || a.size() % 2 != 0) throw wrongArgs(a);
        Map<String, String> h = getHash(a.get(1));
        if (h == null) {
            h = new LinkedHashMap<>();
            store.put(a.get(1), h, -1);
        }
        int added = 0;
        for (int i = 2; i < a.size(); i += 2) if (h.put(a.get(i), a.get(i + 1)) == null) added++;
        return Resp.integer(added);
    }

    private byte[] hdel(List<String> a) {
        if (a.size() < 3) throw wrongArgs(a);
        Map<String, String> h = getHash(a.get(1));
        if (h == null) return Resp.integer(0);
        int removed = 0;
        for (int i = 2; i < a.size(); i++) if (h.remove(a.get(i)) != null) removed++;
        if (h.isEmpty()) store.map.remove(a.get(1));
        return Resp.integer(removed);
    }

    private byte[] hgetall(List<String> a, boolean fields, boolean values) {
        arity(a, 2);
        Map<String, String> h = getHash(a.get(1));
        List<String> out = new ArrayList<>();
        if (h != null) {
            for (Map.Entry<String, String> e : h.entrySet()) {
                if (fields) out.add(e.getKey());
                if (values) out.add(e.getValue());
            }
        }
        return Resp.bulkArray(out);
    }

    private byte[] hincrby(List<String> a) {
        arity(a, 4);
        long delta = parseLong(a.get(3));
        Map<String, String> h = getHash(a.get(1));
        if (h == null) {
            h = new LinkedHashMap<>();
            store.put(a.get(1), h, -1);
        }
        String cur = h.get(a.get(2));
        long current;
        try {
            current = cur == null ? 0 : Long.parseLong(cur);
        } catch (NumberFormatException e) {
            throw new RedisError("ERR hash value is not an integer");
        }
        long next;
        try {
            next = Math.addExact(current, delta);
        } catch (ArithmeticException ex) {
            throw new RedisError("ERR increment or decrement would overflow");
        }
        h.put(a.get(2), Long.toString(next));
        return Resp.integer(next);
    }

    // ---------- server ----------

    private byte[] config(List<String> a) {
        if (a.size() < 3 || !a.get(1).equalsIgnoreCase("GET")) throw new RedisError("ERR only CONFIG GET is supported");
        List<String> out = new ArrayList<>();
        for (int i = 2; i < a.size(); i++) {
            String param = a.get(i).toLowerCase(Locale.ROOT);
            String v = switch (param) {
                case "dir" -> config.dir;
                case "dbfilename" -> config.dbfilename;
                case "port" -> Integer.toString(config.port);
                default -> null;
            };
            if (v != null) { out.add(param); out.add(v); }
        }
        return Resp.bulkArray(out);
    }

    private byte[] info() {
        String body = "# Server\r\nredis_version:7.2.0-java\r\ntcp_port:" + config.port
                + "\r\n# Replication\r\nrole:master\r\n# Keyspace\r\ndb0:keys=" + store.size() + "\r\n";
        return Resp.bulk(body);
    }

    private byte[] save() {
        try {
            Rdb.save(store, new File(config.dir, config.dbfilename));
            return Resp.simple("OK");
        } catch (IOException e) {
            return Resp.error("ERR " + e.getMessage());
        }
    }

    // ---------- helpers ----------

    private String getString(String key) {
        Store.Entry e = store.get(key);
        if (e == null) return null;
        if (!(e.value instanceof String s)) throw new RedisError(WRONGTYPE);
        return s;
    }

    private ArrayDeque<String> getList(String key) {
        Store.Entry e = store.get(key);
        if (e == null) return null;
        if (!(e.value instanceof ArrayDeque)) throw new RedisError(WRONGTYPE);
        return Store.asList(e);
    }

    private Map<String, String> getHash(String key) {
        Store.Entry e = store.get(key);
        if (e == null) return null;
        if (!(e.value instanceof Map)) throw new RedisError(WRONGTYPE);
        return Store.asHash(e);
    }

    private static long parseLong(String s) {
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException e) {
            throw new RedisError(NOT_INT);
        }
    }

    private static void arity(List<String> a, int n) { if (a.size() != n) throw wrongArgs(a); }

    private static RedisError wrongArgs(List<String> a) {
        return new RedisError("ERR wrong number of arguments for '" + a.get(0).toLowerCase(Locale.ROOT) + "' command");
    }

    static final class RedisError extends RuntimeException {
        private static final long serialVersionUID = 1L;

        RedisError(String msg) { super(msg, null, false, false); }
    }
}
