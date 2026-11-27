"""Load public BTS flight reports into a local analytical warehouse."""

import argparse
import csv
from datetime import date
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from urllib.request import urlopen
from zipfile import ZipFile, is_zipfile

import duckdb


ROOT = Path(__file__).resolve().parent
SOURCE = (
    "https://www.transtats.bts.gov/PREZIP/"
    "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{year}_{month}.zip"
)
FIELDS = (
    "FlightDate", "DOT_ID_Reporting_Airline", "Reporting_Airline",
    "OriginAirportID", "Origin", "OriginCityName", "OriginState",
    "DestAirportID", "Dest", "DestCityName", "DestState",
    "Flight_Number_Reporting_Airline", "CRSDepTime", "Cancelled", "Diverted",
    "CancellationCode", "DepDelay", "ArrDelay", "Distance",
)


def month_arg(value):
    try:
        month = date.fromisoformat(value + "-01")
        if month.isoformat()[:7] == value:
            return month
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("Use YYYY-MM.")


def sql(name):
    return (ROOT / "sql" / (name + ".sql")).read_text(encoding="utf-8")


def download(raw_dir, month, refresh):
    raw_dir.mkdir(parents=True, exist_ok=True)
    archive = raw_dir / (month.isoformat()[:7] + ".zip")
    if not refresh and is_zipfile(archive):
        return archive
    url = SOURCE.format(year=month.year, month=month.month)
    with TemporaryDirectory(dir=raw_dir) as work:
        temp = Path(work) / "flights.zip"
        with urlopen(url, timeout=120) as response, temp.open("wb") as output:
            shutil.copyfileobj(response, output)
        with ZipFile(temp) as zipped:
            if not any(name.lower().endswith(".csv") for name in zipped.namelist()):
                raise ValueError(f"No CSV in {url}")
        os.replace(temp, archive)
    return archive


def stage_parquet(archive, target, engine):
    target.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=target.parent) as work:
        csv_path = Path(work) / "bts.csv"
        result = Path(work) / "result"
        with ZipFile(archive) as zipped:
            csv_files = [name for name in zipped.namelist() if name.lower().endswith(".csv")]
            if len(csv_files) != 1:
                raise ValueError(f"Expected one BTS data CSV, found {csv_files}")
            with zipped.open(csv_files[0]) as source, csv_path.open("wb") as output:
                shutil.copyfileobj(source, output)

        if engine == "spark":
            from pyspark.sql import SparkSession

            spark = (SparkSession.builder.master("local[2]").appName("flight-warehouse")
                     .config("spark.ui.enabled", "false").getOrCreate())
            try:
                (spark.read.option("header", True).option("mode", "FAILFAST")
                 .csv(csv_path.as_posix()).select(*FIELDS)
                 .coalesce(2).write.parquet(result.as_posix()))
            finally:
                spark.stop()
        else:
            result.mkdir()
            columns = ", ".join(f'"{field}"' for field in FIELDS)
            with duckdb.connect(config={"threads": 2}) as db:
                db.execute(
                    f"""COPY (
                        SELECT {columns}
                        FROM read_csv($source_path, header = true, all_varchar = true,
                                      delim = ',', quote = '"', escape = '"')
                    ) TO $parquet_path (FORMAT PARQUET, COMPRESSION ZSTD)""",
                    {"source_path": str(csv_path), "parquet_path": str(result / "part-0.parquet")},
                )

        try:
            result.rename(target)
        except OSError:
            if not target.is_dir():
                raise


def check_stage(db, month):
    source_rows, invalid = db.execute(
        """SELECT count(*), count(*) FILTER (
            WHERE date_key IS NULL OR date_trunc('month', date_key) <> ?
               OR carrier_key IS NULL OR carrier_key <= 0
               OR nullif(carrier_code, '') IS NULL
               OR origin_airport_key IS NULL OR origin_airport_key <= 0
               OR destination_airport_key IS NULL OR destination_airport_key <= 0
               OR nullif(origin_airport, '') IS NULL OR nullif(destination_airport, '') IS NULL
               OR nullif(flight_number, '') IS NULL
               OR NOT coalesce(regexp_full_match(scheduled_departure_hhmm, '[0-9]{4}'), false)
               OR cancelled IS NULL OR cancelled NOT IN (0, 1)
               OR diverted IS NULL OR diverted NOT IN (0, 1)
               OR distance_miles IS NULL OR NOT isfinite(distance_miles) OR distance_miles < 0
        ) FROM staged""",
        [month],
    ).fetchone()
    if not source_rows or invalid:
        raise ValueError(f"{month}: {invalid} invalid records out of {source_rows}")
    return source_rows


def load(data, month, engine, replay, refresh):
    start = perf_counter()
    archive = download(data / "raw", month, refresh)
    with archive.open("rb") as source:
        checksum = hashlib.file_digest(source, "sha256").hexdigest()
    target = data / "parquet" / f"flight_month={month:%Y-%m}" / engine / checksum
    if not target.is_dir():
        stage_parquet(archive, target, engine)

    with duckdb.connect(str(data / "flights.duckdb"), config={"threads": 2}) as db:
        db.execute(sql("schema"))
        db.begin()
        try:
            existing = db.execute(
                "SELECT sha256, engine FROM ops.batch WHERE source_month = ?", [month]
            ).fetchone()
            if existing == (checksum, engine) and not replay:
                db.rollback()
                return {"month": str(month), "status": "unchanged"}

            db.execute(sql("stage"), [str(target / "*.parquet")])
            source_rows = check_stage(db, month)
            db.execute("CREATE TEMP TABLE batch_context (source_month DATE)")
            db.execute("INSERT INTO batch_context VALUES (?)", [month])
            for table in (
                "warehouse.fact_flight", "ops.airport_observation",
                "ops.carrier_observation", "ops.batch",
            ):
                db.execute(f"DELETE FROM {table} WHERE source_month = ?", [month])
            db.execute(sql("load"))
            facts, unmatched = db.execute(
                """SELECT count(*), count(*) FILTER (
                    WHERE c.carrier_key IS NULL OR o.airport_key IS NULL
                       OR d.airport_key IS NULL OR dt.date_key IS NULL
                )
                FROM warehouse.fact_flight AS f
                LEFT JOIN warehouse.dim_carrier AS c USING (carrier_key)
                LEFT JOIN warehouse.dim_airport AS o ON o.airport_key = f.origin_airport_key
                LEFT JOIN warehouse.dim_airport AS d ON d.airport_key = f.destination_airport_key
                LEFT JOIN warehouse.dim_date AS dt USING (date_key)
                WHERE f.source_month = ?""",
                [month],
            ).fetchone()
            if facts != source_rows or unmatched:
                raise ValueError(f"{month}: source={source_rows}, facts={facts}, unmatched={unmatched}")
            duration = round(perf_counter() - start, 2)
            db.execute(
                """INSERT INTO ops.batch
                   (source_month, sha256, engine, source_rows, fact_rows, duration_seconds)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                [month, checksum, engine, source_rows, facts, duration],
            )
            db.commit()
        except Exception:
            db.rollback()
            raise
    return {
        "month": str(month), "status": "loaded", "engine": engine, "sha256": checksum,
        "rows": facts, "duration_seconds": duration,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=ROOT / "data")
    commands = parser.add_subparsers(dest="command", required=True)
    ingest = commands.add_parser("load")
    ingest.add_argument("months", type=month_arg, metavar="YYYY-MM", nargs="+")
    ingest.add_argument("--engine", choices=("duckdb", "spark"), default="duckdb")
    ingest.add_argument("--replay", action="store_true")
    ingest.add_argument("--refresh", action="store_true")
    report = commands.add_parser("report")
    report.add_argument("--routes", action="store_true")
    args = parser.parse_args()
    data = args.data_dir.resolve()
    if args.command == "load":
        for month in args.months:
            print(json.dumps(load(data, month, args.engine, args.replay, args.refresh)), flush=True)
    else:
        with duckdb.connect(str(data / "flights.duckdb"), read_only=True) as db:
            result = db.execute(sql("route-analysis" if args.routes else "examples"))
            writer = csv.writer(sys.stdout, lineterminator="\n")
            writer.writerow(column[0] for column in result.description)
            writer.writerows(result.fetchall())


if __name__ == "__main__":
    main()
