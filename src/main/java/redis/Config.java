package redis;

/** Startup options: --port, --dir, --dbfilename (same names as real Redis). */
public final class Config {
    public int port = 6379;
    public String dir = ".";
    public String dbfilename = "dump.rdb";

    public static Config parse(String[] args) {
        Config c = new Config();
        for (int i = 0; i < args.length; i++) {
            String flag = args[i];
            if (i + 1 >= args.length) throw new IllegalArgumentException("Missing value for " + flag);
            String value = args[++i];
            switch (flag) {
                case "--port" -> c.port = Integer.parseInt(value);
                case "--dir" -> c.dir = value;
                case "--dbfilename" -> c.dbfilename = value;
                default -> throw new IllegalArgumentException("Unknown option " + flag);
            }
        }
        return c;
    }
}
