INSERT INTO warehouse.dim_date
SELECT DISTINCT date_key, year(date_key), month(date_key), isodow(date_key)
FROM staged
ON CONFLICT DO NOTHING;

INSERT INTO ops.airport_observation
WITH airport_roles AS (
    SELECT origin_airport_key AS airport_key, origin_airport AS airport_code,
           origin_city AS city_market, origin_state AS state_code
    FROM staged
    UNION ALL
    SELECT destination_airport_key, destination_airport, destination_city, destination_state
    FROM staged
)
SELECT batch_context.source_month, airport_key, airport_code, city_market, state_code
FROM airport_roles CROSS JOIN batch_context
GROUP BY batch_context.source_month, airport_key, airport_code, city_market, state_code
QUALIFY row_number() OVER (
    PARTITION BY airport_key
    ORDER BY count(*) DESC, airport_code, city_market, state_code
) = 1;

INSERT INTO ops.carrier_observation
SELECT batch_context.source_month, carrier_key, carrier_code
FROM staged CROSS JOIN batch_context
GROUP BY batch_context.source_month, carrier_key, carrier_code
QUALIFY row_number() OVER (
    PARTITION BY carrier_key ORDER BY count(*) DESC, carrier_code
) = 1;

DELETE FROM warehouse.dim_airport;
INSERT INTO warehouse.dim_airport
SELECT airport_key, airport_code, city_market, state_code
FROM ops.airport_observation
QUALIFY row_number() OVER (PARTITION BY airport_key ORDER BY source_month DESC) = 1;

DELETE FROM warehouse.dim_carrier;
INSERT INTO warehouse.dim_carrier
SELECT carrier_key, carrier_code
FROM ops.carrier_observation
QUALIFY row_number() OVER (PARTITION BY carrier_key ORDER BY source_month DESC) = 1;

INSERT INTO warehouse.fact_flight
SELECT
    batch_context.source_month,
    row_number() OVER (
        ORDER BY date_key, carrier_key, origin_airport_key, destination_airport_key,
                 flight_number, scheduled_departure_hhmm, cancelled, diverted,
                 cancellation_code, departure_delay_minutes, arrival_delay_minutes, distance_miles
    ),
    date_key, carrier_key, origin_airport_key, destination_airport_key,
    flight_number, scheduled_departure_hhmm, CAST(cancelled AS BOOLEAN),
    CAST(diverted AS BOOLEAN), cancellation_code, departure_delay_minutes,
    arrival_delay_minutes, distance_miles
FROM staged CROSS JOIN batch_context;
