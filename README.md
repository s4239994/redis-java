# redis-java

A Redis server written from scratch in plain Java: no dependencies and no build tool, just `javac`.
It speaks the real Redis wire protocol (RESP), so `redis-cli` and ordinary Redis client libraries can connect to it.

I built it by following the [Codecrafters "Build your own Redis"](https://codecrafters.io/challenges/redis) challenge, mostly to find out what actually happens between `SET foo bar` and `+OK`.

## What it does

| Area | Commands / features |
|---|---|
| Connection | `PING`, `ECHO`, `QUIT`, many clients at once (one virtual thread each), pipelining, inline commands (so `nc` / telnet work) |
| Strings | `SET` (with `EX` `PX` `EXAT` `PXAT` `NX` `XX` `GET` `KEEPTTL`), `GET`, `GETDEL`, `MSET`, `MGET`, `INCR`, `INCRBY`, `DECR`, `DECRBY`, `APPEND`, `STRLEN` |
| Keys & expiry | `DEL`, `EXISTS`, `KEYS` (glob patterns), `TYPE`, `EXPIRE`, `PEXPIRE`, `TTL`, `PTTL`, `PERSIST`, `DBSIZE`, `FLUSHALL`. Expired keys are removed when read and also by a background sweep. |
| Lists | `LPUSH`, `RPUSH`, `LPOP`, `RPOP` (with count), `LLEN`, `LRANGE`, `BLPOP` (blocking, with timeout) |
| Hashes | `HSET`, `HGET`, `HDEL`, `HEXISTS`, `HLEN`, `HGETALL`, `HKEYS`, `HVALS`, `HINCRBY` |
| Transactions | `MULTI`, `EXEC`, `DISCARD` |
| Persistence | Loads `dump.rdb` at startup. `SAVE` writes a snapshot in Redis's RDB format. |
| Server | `CONFIG GET dir/dbfilename/port`, `INFO` |

## How it works

```
src/main/java/redis/
├── Main.java      entry point, parses --port / --dir / --dbfilename
├── Server.java    accept loop, one virtual thread per client, MULTI/EXEC queueing
├── Resp.java      RESP encoder and decoder (arrays, bulk strings, inline commands)
├── Commands.java  the commands themselves
├── Store.java     the keyspace: HashMap + expiry timestamps + one global lock
├── Rdb.java       reads and writes RDB snapshot files
└── Config.java    startup options
```

- **One command at a time.** Real Redis runs commands on a single thread. This version gets the same guarantee by holding one lock while a command runs. Clients still read and parse their input in parallel. Only command execution is serialized.
- **Binary-safe strings.** Bytes are decoded as ISO-8859-1, which maps every byte to exactly one `char`. Values can contain `\r\n` or `\0` and come back unchanged.
- **Blocking without busy-waiting.** `BLPOP` waits on a `Condition` tied to the store lock, so a waiting client releases the lock and wakes when someone pushes to a list.
- **Atomic saves.** `SAVE` writes to a temporary file and then renames it over the old snapshot, so a crash mid-save can't corrupt `dump.rdb`.

## Run it

Requires Java 21 or newer (for virtual threads).

```bash
javac -d out $(find src/main -name '*.java')
java -cp out redis.Main --port 6379
```

On Windows PowerShell:

```powershell
javac -d out (Get-ChildItem -Recurse src\main -Filter *.java).FullName
java -cp out redis.Main --port 6379
```

Then, in another terminal:

```bash
redis-cli SET greeting "hello"
redis-cli GET greeting
redis-cli RPUSH jobs a b c
redis-cli LRANGE jobs 0 -1
redis-cli HSET user:1 name ada lang java
redis-cli HGETALL user:1
```

If you don't have `redis-cli`, use `nc localhost 6379` (or telnet) and type `PING`.

Options: `--port` (default 6379), `--dir` (default `.`), `--dbfilename` (default `dump.rdb`).

## Test

```bash
javac -d out $(find src -name '*.java')
java -cp out redis.SmokeTest
```

The smoke test starts a real server on a random port and talks to it over TCP. It covers every command above, plus 50 clients incrementing one counter at the same time, pipelining, `BLPOP` wake-ups, and data surviving a restart through the RDB file. It runs in CI on Linux, macOS and Windows.

## Not implemented (yet)

Replication, streams, pub/sub, sets, sorted sets, and LZF-compressed RDB strings.

## License

MIT
