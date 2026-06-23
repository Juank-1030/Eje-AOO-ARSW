package co.edu.escuelaing.eda.consumer;

import co.edu.escuelaing.eda.config.RedisConfig;
import co.edu.escuelaing.eda.model.TransferenciaEvent;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.params.XReadGroupParams;
import redis.clients.jedis.resps.StreamEntry;

import java.util.List;
import java.util.Map;

public class TransferenciaConsumer implements Runnable {

    private static final String STREAM = "banco.transferencias";
    private static final String GROUP = "consumidores";

    private final String consumerName;
    private final boolean autoAck;
    private volatile boolean running = true;

    public TransferenciaConsumer(String consumerName, boolean autoAck) {
        this.consumerName = consumerName;
        this.autoAck = autoAck;
    }

    public void stop() {
        this.running = false;
    }

    @Override
    public void run() {
        try (Jedis jedis = RedisConfig.getConnection()) {
            System.out.println("[" + consumerName + "] Escuchando eventos... (autoAck=" + autoAck + ")");

            XReadGroupParams params = XReadGroupParams.xReadGroupParams().count(1).block(5000);

            while (running) {
                List<Map.Entry<String, List<StreamEntry>>> result = jedis.xreadGroup(
                        GROUP, consumerName, params,
                        Map.of(STREAM, StreamEntryID.UNRECEIVED_ENTRY));

                if (result == null || result.isEmpty()) continue;

                for (Map.Entry<String, List<StreamEntry>> entry : result) {
                    for (StreamEntry msg : entry.getValue()) {
                        TransferenciaEvent event = TransferenciaEvent.fromMap(msg.getFields());
                        System.out.println("  [" + consumerName + "] Recibido: " + event);

                        if (autoAck) {
                            jedis.xack(STREAM, GROUP, msg.getID());
                            System.out.println("  [" + consumerName + "] ACK " + msg.getID());
                        } else {
                            System.out.println("  [" + consumerName + "] SIN ACK (simulando caída)");
                        }
                    }
                }
            }
        }
    }

    public static void main(String[] args) {
        new TransferenciaConsumer("consumidor-1", true).run();
    }
}
