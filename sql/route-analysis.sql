-- Rank directional carrier routes against peers in the same month.
SELECT
    flight_month,
    carrier_code,
    origin_airport,
    destination_airport,
    reported_flights,
    eligible_arrivals,
    late_arrivals,
    late_arrival_pct,
    cancellation_pct
FROM mart.route_monthly
WHERE eligible_arrivals >= 300
QUALIFY row_number() OVER (
    PARTITION BY flight_month
    ORDER BY late_arrival_pct DESC, eligible_arrivals DESC,
             carrier_key, origin_airport_key, destination_airport_key
) <= 5
ORDER BY flight_month, late_arrival_pct DESC, eligible_arrivals DESC,
         carrier_key, origin_airport_key, destination_airport_key;
