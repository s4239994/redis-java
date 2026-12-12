package redis;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Accepts TCP connections and serves each client on its own virtual thread. */
public final class Server implements AutoCloseable {
    private final Config config;
    private final Store store = new Store();
    private final Commands commands;
    private ServerSocket serverSocket;
    private ScheduledExecutorService sweeper;

    public Server(Config config) {
        this.config = config;
        this.commands = new Commands(store, config);
    }

    /** Loads the RDB file, binds the port and starts accepting. Returns the bound port. */
    public int start() throws IOException {
        int loaded = Rdb.load(store, new File(config.dir, config.dbfilename));
        if (loaded > 0) log("Loaded " + loaded + " keys from " + config.dbfilename);

        serverSocket = new ServerSocket(config.port);
        serverSocket.setReuseAddress(true);
        config.port = serverSocket.getLocalPort();

        sweeper = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "expiry-sweeper");
            t.setDaemon(true);
            return t;
        });
        sweeper.scheduleAtFixedRate(store::sweep, 100, 100, TimeUnit.MILLISECONDS);

        Thread.ofPlatform().name("acceptor").daemon(true).start(this::acceptLoop);
        log("Ready to accept connections on port " + config.port);
        return config.port;
    }

    private void acceptLoop() {
        while (!serverSocket.isClosed()) {
            try {
                Socket client = serverSocket.accept();
                Thread.ofVirtual().name("client-" + client.getPort()).start(() -> serve(client));
            } catch (IOException e) {
                if (!serverSocket.isClosed()) log("accept failed: " + e.getMessage());
            }
        }
    }

    private void serve(Socket socket) {
        try (socket) {
            socket.setTcpNoDelay(true);
            InputStream in = new BufferedInputStream(socket.getInputStream());
            OutputStream out = new BufferedOutputStream(socket.getOutputStream());
            List<List<String>> queued = null; // non-null while inside MULTI

            while (true) {
                List<String> args = Resp.readCommand(in);
                if (args == null) return;
                if (args.isEmpty()) continue;
                String name = args.get(0).toUpperCase(Locale.ROOT);

                byte[] reply;
                if (name.equals("QUIT")) {
                    out.write(Resp.simple("OK"));
                    out.flush();
                    return;
                } else if (name.equals("MULTI")) {
                    if (queued != null) reply = Resp.error("ERR MULTI calls can not be nested");
                    else { queued = new ArrayList<>(); reply = Resp.simple("OK"); }
                } else if (name.equals("EXEC")) {
                    if (queued == null) reply = Resp.error("ERR EXEC without MULTI");
                    else { reply = exec(queued); queued = null; }
                } else if (name.equals("DISCARD")) {
                    if (queued == null) reply = Resp.error("ERR DISCARD without MULTI");
                    else { queued = null; reply = Resp.simple("OK"); }
                } else if (queued != null) {
                    queued.add(args);
                    reply = Resp.simple("QUEUED");
                } else {
                    store.lock.lock();
                    try { reply = commands.execute(args, true); } finally { store.lock.unlock(); }
                }

                out.write(reply);
                // Flush only when no more pipelined input is waiting, so pipelines are batched.
                if (in.available() == 0) out.flush();
            }
        } catch (SocketException e) {
            // client went away
        } catch (IOException | RuntimeException e) {
            log("client error: " + e.getMessage());
        }
    }

    /** Runs every queued command atomically: no other client can interleave. */
    private byte[] exec(List<List<String>> queued) {
        List<byte[]> replies = new ArrayList<>(queued.size());
        store.lock.lock();
        try {
            for (List<String> cmd : queued) replies.add(commands.execute(cmd, false));
        } finally {
            store.lock.unlock();
        }
        return Resp.array(replies);
    }

    @Override
    public void close() throws IOException {
        if (sweeper != null) sweeper.shutdownNow();
        if (serverSocket != null) serverSocket.close();
    }

    static void log(String msg) { System.out.println("[redis-java] " + msg); }
}
