import truststore
truststore.inject_into_ssl()

import requests
import json

API_URL = "https://api.open-meteo.com/v1/forecast"

#cities
CITIES = {
    "Chennai": (13.0827, 80.2707),
    "Bengaluru": (12.9716, 77.5946),
    "Hyderabad": (17.3850, 78.4867),
    "Mumbai": (19.0760, 72.8777),
    "Delhi": (28.6139, 77.2090)
}

def get_weather(latitude,longitude):
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "current": (
            "temperature_2m,"
            "relative_humidity_2m,"
            "wind_speed_10m,"
            "weather_code"
        ),
        "timezone": "Asia/Kolkata"
    }
    response = requests.get(
        API_URL,
        params=params,
        timeout=20,
    )

    #error handling
    response.raise_for_status()

    weather_data = response.json()

    return weather_data

def main():

    for city, coordinates in CITIES.items():
        latitude, longitude = coordinates

        try:
            weather = get_weather(latitude, longitude)
            current = weather["current"]

            weather_data = {
                "city": city,
                "timestamp": current["time"],
                "temperature": current["temperature_2m"],
                "humidity": current["relative_humidity_2m"],
                "wind_speed": current["wind_speed_10m"],
                "weather_code": current["weather_code"]
            }

            print(json.dumps(weather_data, indent=4))

        except requests.RequestException as error:
            print(f"Failed to get weather for {city}: {error}")

if __name__ == "__main__":
    main()