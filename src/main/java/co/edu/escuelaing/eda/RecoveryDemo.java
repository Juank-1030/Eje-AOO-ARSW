package co.edu.escuelaing.eda;

import co.edu.escuelaing.eda.config.RedisConfig;
import co.edu.escuelaing.eda.model.TransferenciaEvent;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.StreamEntryID;
import redis.clients.jedis.params.XClaimParams;
import redis.clients.jedis.params.XPendingParams;
import redis.clients.jedis.params.XReadGroupParams;
import redis.clients.jedis.resps.StreamEntry;

import java.util.List;
import java.util.Map;

public class RecoveryDemo {

    private static final String STREAM = "banco.transferencias";
    private static final String GROUP = "consumidores";

    public static void main(String[] args) {
        try (Jedis jedis = RedisConfig.getConnection()) {

            System.out.println("=== PASO 5: Consumo normal con ACK ===\n");

            XReadGroupParams params = XReadGroupParams.xReadGroupParams().count(1).block(5000);

            for (int i = 0; i < 3; i++) {
                List<Map.Entry<String, List<StreamEntry>>> result = jedis.xreadGroup(
                        GROUP, "consumidor-audit-1", params,
                        Map.of(STREAM, StreamEntryID.UNRECEIVED_ENTRY));

                if (result == null || result.isEmpty()) break;

                StreamEntry msg = result.getFirst().getValue().getFirst();
                TransferenciaEvent event = TransferenciaEvent.fromMap(msg.getFields());
                System.out.println("  Leído: " + event.getEventId() + " (" + msg.getID() + ")");

                jedis.xack(STREAM, GROUP, msg.getID());
                System.out.println("  ACK: " + msg.getID() + " ✓\n");
            }

            System.out.println("Pendientes después de consumo normal: " +
                    jedis.xpending(STREAM, GROUP).getTotal());

            System.out.println("\n=== PASO 6: Simular caída (leer sin ACK) ===\n");

            List<Map.Entry<String, List<StreamEntry>>> result = jedis.xreadGroup(
                    GROUP, "consumidor-audit-2", params,
                    Map.of(STREAM, StreamEntryID.UNRECEIVED_ENTRY));

            if (result != null && !result.isEmpty()) {
                StreamEntry msg = result.getFirst().getValue().getFirst();
                TransferenciaEvent event = TransferenciaEvent.fromMap(msg.getFields());
                System.out.println("  Leído (sin ACK): " + event.getEventId() + " (" + msg.getID() + ")");
                System.out.println("  ⚠ No se ejecutó XACK (simulando caída)\n");
            }

            TransferenciaEvent extra = new TransferenciaEvent(
                    "evt-9999", "tr-999", "cta-000", "cta-111", "999999", "COP");
            jedis.xadd(STREAM, (StreamEntryID) null, extra.toMap());
            System.out.println("  Evento extra publicado para pruebas\n");

            System.out.println("=== PASO 7: Verificar pendientes ===\n");

            var pendingInfo = jedis.xpending(STREAM, GROUP);
            System.out.println("  Total pendientes: " + pendingInfo.getTotal());

            var pendingDetails = jedis.xpending(STREAM, GROUP,
                    XPendingParams.xPendingParams()
                            .start(StreamEntryID.MINIMUM_ID)
                            .end(StreamEntryID.MAXIMUM_ID)
                            .count(10));
            for (var p : pendingDetails) {
                System.out.printf("  ID=%s | Consumidor=%s | Tiempo=%d ms | Intentos=%d%n",
                        p.getID(), p.getConsumerName(), p.getIdleTime(), p.getDeliveredTimes());
            }

            System.out.println("\n=== PASO 9: Reclamar evento huérfano ===\n");

            if (!pendingDetails.isEmpty()) {
                var pending = pendingDetails.getFirst();
                var claimed = jedis.xclaim(STREAM, GROUP, "consumidor-audit-3", 0, XClaimParams.xClaimParams(), pending.getID());
                if (!claimed.isEmpty()) {
                    System.out.println("  Evento reclamado por consumidor-audit-3: " + pending.getID());
                    jedis.xack(STREAM, GROUP, pending.getID());
                    System.out.println("  ACK después de reclamar ✓\n");
                }
            }

            System.out.println("=== PASO 11: Estado final ===\n");
            System.out.println("  Eventos en stream: " + jedis.xlen(STREAM));
            System.out.println("  Pendientes finales: " + jedis.xpending(STREAM, GROUP).getTotal());
        }

        RedisConfig.closePool();
    }
}
