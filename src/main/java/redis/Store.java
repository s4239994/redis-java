package redis;

import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The keyspace. Real Redis runs commands on a single thread; we get the same
 * "one command at a time" guarantee by holding {@link #lock} while a command runs.
 */
public final class Store {

    /** A value is a String, an ArrayDeque&lt;String&gt; (a list) or a Map&lt;String, String&gt; (a hash). */
    public static final class Entry {
        Object value;
        long expiresAt; // epoch millis, or -1 for "never"

        Entry(Object value, long expiresAt) {
            this.value = value;
            this.expiresAt = expiresAt;
        }

        boolean isExpired(long now) { return expiresAt >= 0 && now >= expiresAt; }
    }

    final Map<String, Entry> map = new HashMap<>();
    final ReentrantLock lock = new ReentrantLock();
    /** Signalled whenever something is pushed onto a list, to wake BLPOP waiters. */
    final Condition listPushed = lock.newCondition();

    static long now() { return System.currentTimeMillis(); }

    /** Returns the live entry for a key, lazily deleting it if expired. Caller holds the lock. */
    Entry get(String key) {
        Entry e = map.get(key);
        if (e != null && e.isExpired(now())) {
            map.remove(key);
            return null;
        }
        return e;
    }

    void put(String key, Object value, long expiresAt) { map.put(key, new Entry(value, expiresAt)); }

    boolean remove(String key) { return get(key) != null && map.remove(key) != null; }

    int size() {
        sweepAll();
        return map.size();
    }

    /** Active expiry: drop every expired key. Caller holds the lock. */
    void sweepAll() {
        long now = now();
        Iterator<Entry> it = map.values().iterator();
        while (it.hasNext()) if (it.next().isExpired(now)) it.remove();
    }

    /** Background sweep, taking the lock itself. */
    void sweep() {
        lock.lock();
        try { sweepAll(); } finally { lock.unlock(); }
    }

    @SuppressWarnings("unchecked")
    static ArrayDeque<String> asList(Entry e) { return (ArrayDeque<String>) e.value; }

    @SuppressWarnings("unchecked")
    static Map<String, String> asHash(Entry e) { return (Map<String, String>) e.value; }
}
