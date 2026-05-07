package ufes.soe;

import java.io.Serializable;

public class Flight implements Serializable {
    private String icao24;
    private String callsign;
    private String originCountry;
    private int timePosition;
    private int lastContact;
    private float longitude;
    private float latitude;
    private float baroAltitude;
    private boolean onGround;
    private float velocity;
    private float trueTrack;
    private float verticalRate;
    private int[] sensors;
    private float geoAltitude;
    private String sqawk;
    private boolean spi;
    private int positionSource;
    private int category;

    public Flight(String icao24, String callsign, String originCountry, int timePosition,
                  int lastContact, float longitude, float latitude, float baroAltitude,
                  boolean onGround, float velocity, float trueTrack, float verticalRate,
                  int[] sensors, float geoAltitude, String sqawk, boolean spi, 
                  int positionSource, int category) {

        setIcao24(icao24);
        setCallsign(callsign);
        setOriginCountry(originCountry);
        setTimePosition(timePosition);
        setLastContact(lastContact);
        setLongitude(longitude);
        setLatitude(latitude);
        setBaroAltitude(baroAltitude);
        setOnGround(onGround);
        setVelocity(velocity);
        setTrueTrack(trueTrack);
        setVerticalRate(verticalRate);
        setSensors(sensors);
        setGeoAltitude(geoAltitude);
        setSqawk(sqawk);
        setSpi(spi);
        setPositionSource(positionSource);
        setCategory(category);
    }

    public Flight(){}

    public String getIcao24(){
        return icao24;
    }

    public void setIcao24(String icao24){
        this.icao24 = icao24;
    }

    public String getCallsign(){
        return callsign;
    }

    public void setCallsign(String callsign){
        this.callsign = callsign;
    }

    public String getOriginCountry(){
        return originCountry;
    }

    public void setOriginCountry(String originCountry){
        this.originCountry = originCountry;
    }

    public int getTimePosition(){
        return timePosition;
    }

    public void setTimePosition(int timePosition){
        this.timePosition = timePosition;
    }

    public int getLastContact(){
        return lastContact;
    }

    public void setLastContact(int lastContact){
        this.lastContact = lastContact;
    }

    public float getLongitude(){
        return longitude;
    }

    public void setLongitude(float longitude){
        this.longitude = longitude;
    }

    public float getLatitude(){
        return latitude;
    }

    public void setLatitude(float latitude){
        this.latitude = latitude;
    }

    public float getBaroAltitude(){
        return baroAltitude;
    }

    public void setBaroAltitude(float baroAltitude){
        this.baroAltitude = baroAltitude;
    }

    public boolean getOnGround(){
        return onGround;
    }

    public void setOnGround(boolean onGround){
        this.onGround = onGround;
    }

    public float getVelocity(){
        return velocity;
    }

    public void setVelocity(float velocity){
        this.velocity = velocity;
    }

    public float getTrueTrack(){
        return trueTrack;
    }

    public void setTrueTrack(float trueTrack){
        this.trueTrack = trueTrack;
    }

    public float getVerticalRate(){
        return verticalRate;
    }

    public void setVerticalRate(float verticalRate){
        this.verticalRate = verticalRate;
    }

    public int[] getSensors(){
        return sensors;
    }

    public void setSensors(int[] sensors){
        this.sensors = sensors;
    }

    public float getGeoAltitude(){
        return geoAltitude;
    }

    public void setGeoAltitude(float geoAltitude){
        this.geoAltitude = geoAltitude;
    }

    public String getSqawk(){
        return sqawk;
    }

    public void setSqawk(String sqawk){
        this.sqawk = sqawk;
    }

    public boolean getSpi(){
        return spi;
    }

    public void setSpi(boolean spi){
        this.spi = spi;
    }

    public int getPositionSource(){
        return positionSource;
    }

    public void setPositionSource(int positionSource){
        this.positionSource = positionSource;
    }

    public int getCategory(){
        return category;
    }

    public void setCategory(int category){
        this.category = category;
    }
    
}