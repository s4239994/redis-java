package redis;

public final class Main {
    public static void main(String[] args) throws Exception {
        Config config;
        try {
            config = Config.parse(args);
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.err.println("Usage: java -cp out redis.Main [--port 6379] [--dir .] [--dbfilename dump.rdb]");
            System.exit(2);
            return;
        }
        Server server = new Server(config);
        server.start();
        Thread.currentThread().join(); // run until killed
    }
}
