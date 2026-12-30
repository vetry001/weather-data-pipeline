CREATE TABLE IF NOT EXISTS weather_observations (

    city VARCHAR(100) NOT NULL,

    observed_at TIMESTAMPTZ NOT NULL,

    ingested_at TIMESTAMPTZ NOT NULL,

    temperature_c DOUBLE PRECISION NOT NULL,

    humidity_pct INTEGER,

    wind_speed_kmh DOUBLE PRECISION,

    weather_code INTEGER,

    temperature_category VARCHAR(20) NOT NULL,

    PRIMARY KEY (city, observed_at)

);

CREATE INDEX IF NOT EXISTS idx_weather_observed_at
ON weather_observations (observed_at DESC);
