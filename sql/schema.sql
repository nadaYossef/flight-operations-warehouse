CREATE SCHEMA IF NOT EXISTS ops;
CREATE SCHEMA IF NOT EXISTS warehouse;
CREATE SCHEMA IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS warehouse.dim_date (
    date_key DATE PRIMARY KEY,
    year SMALLINT NOT NULL,
    month TINYINT NOT NULL,
    iso_weekday TINYINT NOT NULL
);

CREATE TABLE IF NOT EXISTS warehouse.dim_airport (
    airport_key INTEGER PRIMARY KEY,
    airport_code VARCHAR NOT NULL,
    city_market VARCHAR NOT NULL,
    state_code VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS warehouse.dim_carrier (
    carrier_key INTEGER PRIMARY KEY,
    carrier_code VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS warehouse.fact_flight (
    source_month DATE NOT NULL,
    source_record BIGINT NOT NULL,
    date_key DATE NOT NULL,
    carrier_key INTEGER NOT NULL,
    origin_airport_key INTEGER NOT NULL,
    destination_airport_key INTEGER NOT NULL,
    flight_number VARCHAR NOT NULL,
    scheduled_departure_hhmm VARCHAR NOT NULL,
    cancelled BOOLEAN NOT NULL,
    diverted BOOLEAN NOT NULL,
    cancellation_code VARCHAR,
    departure_delay_minutes DOUBLE,
    arrival_delay_minutes DOUBLE,
    distance_miles DOUBLE NOT NULL,
    PRIMARY KEY (source_month, source_record)
);

CREATE TABLE IF NOT EXISTS ops.batch (
    source_month DATE PRIMARY KEY,
    sha256 VARCHAR NOT NULL,
    engine VARCHAR NOT NULL,
    source_rows BIGINT NOT NULL,
    fact_rows BIGINT NOT NULL,
    duration_seconds DOUBLE NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT current_timestamp
);

CREATE TABLE IF NOT EXISTS ops.airport_observation (
    source_month DATE NOT NULL,
    airport_key INTEGER NOT NULL,
    airport_code VARCHAR NOT NULL,
    city_market VARCHAR NOT NULL,
    state_code VARCHAR NOT NULL,
    PRIMARY KEY (source_month, airport_key)
);

CREATE TABLE IF NOT EXISTS ops.carrier_observation (
    source_month DATE NOT NULL,
    carrier_key INTEGER NOT NULL,
    carrier_code VARCHAR NOT NULL,
    PRIMARY KEY (source_month, carrier_key)
);

CREATE OR REPLACE VIEW mart.route_monthly AS
SELECT
    f.source_month AS flight_month,
    f.carrier_key,
    c.carrier_code,
    f.origin_airport_key,
    o.airport_code AS origin_airport,
    f.destination_airport_key,
    d.airport_code AS destination_airport,
    count(*) AS reported_flights,
    count(*) FILTER (WHERE f.cancelled) AS cancelled_flights,
    count(*) FILTER (WHERE f.diverted) AS diverted_flights,
    count(*) FILTER (WHERE NOT f.cancelled AND NOT f.diverted
                     AND f.arrival_delay_minutes IS NOT NULL) AS eligible_arrivals,
    count(*) FILTER (WHERE NOT f.cancelled AND NOT f.diverted
                     AND f.arrival_delay_minutes >= 15) AS late_arrivals,
    round(100.0 * cancelled_flights / reported_flights, 2) AS cancellation_pct,
    round(100.0 * late_arrivals / nullif(eligible_arrivals, 0), 2) AS late_arrival_pct
FROM warehouse.fact_flight AS f
JOIN warehouse.dim_carrier AS c ON f.carrier_key = c.carrier_key
JOIN warehouse.dim_airport AS o ON f.origin_airport_key = o.airport_key
JOIN warehouse.dim_airport AS d ON f.destination_airport_key = d.airport_key
GROUP BY ALL;
