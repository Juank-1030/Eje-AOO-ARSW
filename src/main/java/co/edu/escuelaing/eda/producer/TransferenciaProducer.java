package co.edu.escuelaing.eda.producer;

import co.edu.escuelaing.eda.config.RedisConfig;
import co.edu.escuelaing.eda.model.TransferenciaEvent;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.StreamEntryID;

public class TransferenciaProducer {

    private static final String STREAM = "banco.transferencias";

    public StreamEntryID publish(TransferenciaEvent event) {
        try (Jedis jedis = RedisConfig.getConnection()) {
            StreamEntryID eventId = jedis.xadd(STREAM, (StreamEntryID) null, event.toMap());
            System.out.println("[Producer] Publicado: " + event + " -> id=" + eventId);
            return eventId;
        }
    }

    public static void main(String[] args) {
        TransferenciaProducer producer = new TransferenciaProducer();

        TransferenciaEvent event1 = new TransferenciaEvent("evt-1001", "tr-987", "cta-101", "cta-202", "150000", "COP");
        TransferenciaEvent event2 = new TransferenciaEvent("evt-1002", "tr-988", "cta-303", "cta-404", "200000", "COP");
        TransferenciaEvent event3 = new TransferenciaEvent("evt-1003", "tr-989", "cta-505", "cta-606", "75000", "COP");

        producer.publish(event1);
        producer.publish(event2);
        producer.publish(event3);
    }
}
