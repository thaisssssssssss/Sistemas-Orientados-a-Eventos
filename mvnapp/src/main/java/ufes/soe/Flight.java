package ufes.soe;

import java.io.Serializable;

public class Flight implements Serializable {
    private String icao24;
    private String callsign;
    private String origin_country;
    private int time_position;
    private int last_contact;
    private float longitude;
    private float latitude;
    private float baro_altitude;
    private boolean on_ground;
    private float velocity;
    private float true_track;
    private float vertical_rate;
    private int[] sensors;
    private float geo_altitude;
    private String sqawk;
    private boolean spi;
    private int position_source;
    private int category;

    public Flight() {
    }

}