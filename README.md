# Flight Operations Warehouse

An incremental warehouse for public U.S. domestic flight reports. Use it to answer which carrier and directional route combinations have a high late-arrival rate and enough flights to make the comparison meaningful.

## What the project demonstrates

- **Incremental ingestion.** Track monthly archives by checksum, skip unchanged inputs, and replay a single month.
- **Warehouse modeling.** Use a flight fact table, shared airport dimension, and a monthly route mart with explicit KPI denominators.
- **Verification.** Compare the DuckDB and Dockerized Spark paths and check that replay and rollback preserve the expected results.

Start with the schema below or jump to [Verified results](#verified-results) for the two-month example. The [route-ranking query](sql/route-analysis.sql) shows how the mart is used.

## Source and pipeline

The U.S. Bureau of Transportation Statistics publishes monthly ZIP archives of Reporting Carrier On-Time Performance. Coverage is limited to flights in the BTS reporting program. [Source and data dictionary](https://www.transtats.bts.gov/TableInfo.asp?QO_fu146_anzr=b0-gvzr&gnoyr_VQ=FGJ) · [January 2024 archive](https://www.transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2024_1.zip) · [February 2024 archive](https://www.transtats.bts.gov/PREZIP/On_Time_Reporting_Carrier_On_Time_Performance_1987_present_2024_2.zip)

1. Download the official monthly ZIP and cache it locally. Record its SHA-256 so a refreshed source can be recognized.
2. Project the CSV onto the fields needed by the warehouse. Write columnar staging files under `data/parquet/flight_month=YYYY-MM/<engine>/<sha256>/`. Both ingestion engines use the same downstream data contract.
3. Validate dates and measures, load dimensions and facts, then reconcile row counts and dimension links. Commit the fact slice and batch manifest in one DuckDB transaction. An identical archive and engine skip the warehouse write. A forced replay or revised archive replaces only the requested month's facts.
4. Query `mart.route_monthly` for reported flights, cancellations, diversions and late arrivals, including their denominators.

## Schema

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_FLIGHT : "flight date"
    DIM_CARRIER ||--o{ FACT_FLIGHT : "reporting carrier"
    DIM_AIRPORT ||--o{ FACT_FLIGHT : "origin"
    DIM_AIRPORT ||--o{ FACT_FLIGHT : "destination"
    DIM_AIRPORT {
        int airport_key PK
        string airport_code
        string city_market
        string state_code
    }
    DIM_CARRIER {
        int carrier_key PK
        string carrier_code
    }
    DIM_DATE {
        date date_key PK
        int iso_weekday
    }
    FACT_FLIGHT {
        date source_month PK
        bigint source_record PK
        date date_key FK
        int carrier_key FK
        int origin_airport_key FK
        int destination_airport_key FK
        boolean cancelled
        boolean diverted
        double arrival_delay_minutes
    }
```

| Model | Grain and key |
|---|---|
| `warehouse.fact_flight` | One row per BTS source record. The composite key is the month and a deterministic ordinal over the modeled fields. It identifies a row within a monthly snapshot and can change if BTS revises the month. Identical projected rows are preserved because the source has no declared unique flight-instance ID. |
| `warehouse.dim_airport` | One row per BTS airport ID. Origin and destination both join here. |
| `warehouse.dim_carrier` | One row per reporting airline DOT ID. The display code can change. |
| `warehouse.dim_date` | One row per observed flight date. |
| `mart.route_monthly` | One row per month, reporting carrier, origin airport and destination airport. This is a logical view over the star. |

Airport and carrier attributes are Type 1. The pipeline retains monthly observations and selects the most recent loaded month per ID. Within a month, it selects the most frequently observed label and breaks ties alphabetically. This makes attribute selection independent of backfill order. Primary keys enforce uniqueness and the loader verifies referential integrity before committing.

**KPI definitions.** Cancellation percentage uses all reported flights as its denominator. Late-arrival percentage uses flights with recorded arrival delays, excluding cancellations and diversions. An arrival delay of 15 minutes or more counts as late. A route with zero eligible arrivals has a null rate. Roll up a rate by summing its numerator and denominator before dividing.

## Run it locally

Python 3.12 and a few GB of free disk space are enough for the two-month demo. Run these from the project folder. On Windows, `py -3.12` can substitute for `python`.

```console
python -m pip install -r requirements.txt
python pipeline.py load 2024-01
python pipeline.py load 2024-02
python pipeline.py report
python pipeline.py report --routes
python verify.py 2024-01
```

The database is `data/flights.duckdb`. The report commands emit CSV to standard output.

For the Spark ingestion engine, use Python 3.12, Java 17 and `pyspark==4.0.1`, or run the Docker recipe below. Spark handles CSV projection and Parquet writes. DuckDB handles type conversion, validation, and warehouse SQL. The Docker example uses a persistent data volume and Spark local mode.

```console
docker build -t flight-warehouse .
docker run --rm -v flight-data:/app/data flight-warehouse load 2024-01 2024-02 --engine spark
docker run --rm -v flight-data:/app/data flight-warehouse report
docker run --rm -v flight-data:/app/data --entrypoint python flight-warehouse verify.py 2024-01 --engine spark
```

To check for an upstream revision, run `python pipeline.py load 2024-01 --refresh`. A failed validation leaves the last committed warehouse month queryable. Keep warehouse writes to one process at a time. Older content-addressed Parquet snapshots can accumulate when the upstream archive changes.

## Verified results

The local run and the Dockerized Spark run loaded the same archives. Both matched an independent count of records read directly from each BTS ZIP and produced identical fact and mart fingerprints.

| Month | BTS records and warehouse facts | Cancelled | Eligible arrivals | Late arrivals | Late arrival rate |
|---|---:|---:|---:|---:|---:|
| January 2024 | 547,271 | 20,389 | 525,370 | 126,410 | 24.06% |
| February 2024 | 519,221 | 3,002 | 515,269 | 82,036 | 15.92% |

After loading February, an unchanged January load skipped the warehouse write. A forced January replay preserved the fact and mart fingerprints for both months. A January load with a March date was rejected. A separate test triggered a dimension constraint failure after the old month was deleted inside the transaction. The rollback restored the previous fact and mart snapshots.

The 19-column DuckDB Parquet projection for both months occupies about 7 MB on disk. The model covers 334 airports and 15 carriers across 19,018 route-month groups. The route ranking surfaced 137 late arrivals out of 304 eligible flights for SkyWest's Los Angeles-to-San Francisco route in February. The reverse route had 108 out of 303. Keeping origin and destination separate preserves that distinction.

## Interview demo

1. Open the schema and explain why airport has two roles and why carrier IDs are safer join keys than reporting codes.
2. Load January, load February, and show both monthly entries in `ops.batch` and the matching report totals.
3. Run `verify.py` to exercise the unchanged path and force a replay. It compares fingerprints of all fact and mart rows before and after and checks that counts reconcile.
4. Run the route ranking in [route-analysis.sql](sql/route-analysis.sql). Explain the minimum eligible volume and show why averaging percentages across routes gives a different answer from weighting by eligible flights.

If scaled to a managed AWS deployment, the natural extension would be S3 for raw and staged partitions, Glue for Spark ingestion, and Redshift for the dimensional warehouse. This local project measures performance on a single machine.
