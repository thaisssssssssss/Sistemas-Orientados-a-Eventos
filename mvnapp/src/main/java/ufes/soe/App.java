package ufes.soe;

/**
 * Hello world!
 *
 */

USERNAME="lhrscopel";PASSWORD="Trabalhosoe1";

public class App {
    public static void main(String[] args) {
        OpenSkyApi api = new OpenSkyApi(USERNAME, PASSWORD);
        // no filter on icao24 or sensor serial number
        OpenSkyStates os = api.getMyStates(0, null, null);

    }
}
