package co.edu.escuelaing.eda;

import co.edu.escuelaing.eda.config.RedisConfig;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.StreamEntryID;

public class SetupUtil {

    private static final String STREAM = "banco.transferencias";
    private static final String GROUP = "consumidores";

    public void setup() {
        try (Jedis jedis = RedisConfig.getConnection()) {
            jedis.xgroupCreate(STREAM, GROUP, StreamEntryID.LAST_ENTRY, true);
            System.out.println("[Setup] Stream creado: " + STREAM);
            System.out.println("[Setup] Grupo creado: " + GROUP);
        } catch (Exception e) {
            System.out.println("[Setup] Grupo ya existe: " + GROUP);
        }
    }

    public void info() {
        try (Jedis jedis = RedisConfig.getConnection()) {
            var groups = jedis.xinfoGroups(STREAM);
            System.out.println("\n=== Estado del stream: " + STREAM + " ===");
            System.out.println("Eventos totales: " + jedis.xlen(STREAM));
            for (var g : groups) {
                System.out.printf("  Grupo: %s | Consumidores: %d | Pendientes: %d%n",
                        g.getName(), g.getConsumers(), g.getPending());
            }
            System.out.println();
        }
    }

    public void reset() {
        try (Jedis jedis = RedisConfig.getConnection()) {
            jedis.del(STREAM);
            System.out.println("[Reset] Stream eliminado: " + STREAM);
            System.out.println("[Reset] Todos los grupos y eventos han sido borrados.");
        }
    }

    public static void main(String[] args) {
        SetupUtil util = new SetupUtil();
        if (args.length > 0 && args[0].equals("reset")) {
            util.reset();
        } else if (args.length > 0 && args[0].equals("info")) {
            util.info();
        } else {
            util.setup();
            util.info();
        }
        RedisConfig.closePool();
    }
}
