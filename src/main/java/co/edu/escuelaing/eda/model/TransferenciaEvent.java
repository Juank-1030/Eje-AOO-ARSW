package co.edu.escuelaing.eda.model;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

public class TransferenciaEvent {

    private String eventId;
    private String transferId;
    private String from;
    private String to;
    private String amount;
    private String currency;
    private String createdAt;

    public TransferenciaEvent(String eventId, String transferId, String from, String to,
                              String amount, String currency) {
        this.eventId = eventId;
        this.transferId = transferId;
        this.from = from;
        this.to = to;
        this.amount = amount;
        this.currency = currency;
        this.createdAt = Instant.now().toString();
    }

    public Map<String, String> toMap() {
        Map<String, String> map = new HashMap<>();
        map.put("eventType", "TransferenciaCreada");
        map.put("eventId", eventId);
        map.put("transferId", transferId);
        map.put("from", from);
        map.put("to", to);
        map.put("amount", amount);
        map.put("currency", currency);
        map.put("createdAt", createdAt);
        return map;
    }

    public String getEventId() { return eventId; }
    public String getTransferId() { return transferId; }
    public String getAmount() { return amount; }
    public String getFrom() { return from; }
    public String getTo() { return to; }
    public String getCurrency() { return currency; }

    public static TransferenciaEvent fromMap(Map<String, String> map) {
        TransferenciaEvent event = new TransferenciaEvent(
                map.get("eventId"),
                map.get("transferId"),
                map.get("from"),
                map.get("to"),
                map.get("amount"),
                map.get("currency")
        );
        event.createdAt = map.get("createdAt");
        return event;
    }

    @Override
    public String toString() {
        return String.format("TransferenciaCreada{eventId='%s', transferId='%s', from='%s', to='%s', amount=%s %s, createdAt='%s'}",
                eventId, transferId, from, to, amount, currency, createdAt);
    }
}
