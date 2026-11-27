CREATE TEMP TABLE staged AS
SELECT
    CAST(FlightDate AS DATE) AS date_key,
    CAST(DOT_ID_Reporting_Airline AS INTEGER) AS carrier_key,
    trim(Reporting_Airline) AS carrier_code,
    CAST(OriginAirportID AS INTEGER) AS origin_airport_key,
    trim(Origin) AS origin_airport,
    trim(OriginCityName) AS origin_city,
    trim(OriginState) AS origin_state,
    CAST(DestAirportID AS INTEGER) AS destination_airport_key,
    trim(Dest) AS destination_airport,
    trim(DestCityName) AS destination_city,
    trim(DestState) AS destination_state,
    trim(Flight_Number_Reporting_Airline) AS flight_number,
    lpad(trim(CRSDepTime), 4, '0') AS scheduled_departure_hhmm,
    CAST(Cancelled AS DOUBLE) AS cancelled,
    CAST(Diverted AS DOUBLE) AS diverted,
    nullif(trim(CancellationCode), '') AS cancellation_code,
    CAST(nullif(trim(DepDelay), '') AS DOUBLE) AS departure_delay_minutes,
    CAST(nullif(trim(ArrDelay), '') AS DOUBLE) AS arrival_delay_minutes,
    CAST(Distance AS DOUBLE) AS distance_miles
FROM read_parquet(?, hive_partitioning = false);
