-- Weight the rate by flights when aggregating route groups.
SELECT
    flight_month,
    sum(reported_flights) AS reported_flights,
    sum(cancelled_flights) AS cancellations,
    sum(diverted_flights) AS diversions,
    sum(eligible_arrivals) AS eligible_arrivals,
    sum(late_arrivals) AS late_arrivals,
    round(100.0 * sum(late_arrivals) / nullif(sum(eligible_arrivals), 0), 2) AS late_arrival_pct
FROM mart.route_monthly
GROUP BY flight_month
ORDER BY flight_month;
