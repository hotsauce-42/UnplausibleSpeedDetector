package ais.speedjump;

/** Last accepted position fix of a vessel (Flink POJO, kept as ValueState). */
public class TrackPoint {

    public double latitude;
    public double longitude;
    public long timestamp;

    public TrackPoint() {
    }

    public TrackPoint(double latitude, double longitude, long timestamp) {
        this.latitude = latitude;
        this.longitude = longitude;
        this.timestamp = timestamp;
    }
}
