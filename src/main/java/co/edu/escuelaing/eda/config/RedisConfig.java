package co.edu.escuelaing.eda.config;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

public class RedisConfig {

    private static final String HOST = "localhost";
    private static final int PORT = 6379;
    private static final JedisPool pool;

    static {
        JedisPoolConfig config = new JedisPoolConfig();
        config.setMaxTotal(10);
        config.setMaxIdle(5);
        config.setMinIdle(1);
        pool = new JedisPool(config, HOST, PORT);
    }

    public static Jedis getConnection() {
        return pool.getResource();
    }

    public static void closePool() {
        pool.close();
    }
}
