package ufes.soe;

import okhttp3.*;

public class FlightProducer {

    public static void main(String[] args) throws Exception {

        OkHttpClient client = new OkHttpClient();

        Request request = new Request.Builder()
                .url("https://opensky-network.org/api/states/all")
                .build();

        Response response = client.newCall(request).execute();

        String json = response.body().string();

        System.out.println(json);
    }
}

["a4359b","UPS5957 ","United States",1777047229,1777047229,-91.8884,40.798,11887.2,false,259.36,93.87,0,null,12009.12,"1410",false,0]
icao24 (id), callsign, origin_country, time_position, last_contact, longitude, latitude, baro_altitude, on_ground, velocity, true_track, vertical_rate, sensors, geo_altitude, sqawk, spi, position_source, category