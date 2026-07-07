package ais.speedjump;

/**
 * Event emitted when a vessel's position implies an implausible speed.
 * Replace with (or map to) the pipeline's existing Avro event type if there is one.
 */
public class UnplausibleSpeedEvent {

    public static final String EVENT_TYPE = "UNPLAUSIBLE_SPEED";

    public long mmsi;
    public long timestamp;
    public double latitude;
    public double longitude;
    public String eventType;

    public UnplausibleSpeedEvent() {
    }

    public UnplausibleSpeedEvent(long mmsi, long timestamp, double latitude, double longitude) {
        this.mmsi = mmsi;
        this.timestamp = timestamp;
        this.latitude = latitude;
        this.longitude = longitude;
        this.eventType = EVENT_TYPE;
    }
}
