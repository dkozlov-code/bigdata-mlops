import argparse
import json
import time
from datetime import date, datetime, timedelta

from pytz import AmbiguousTimeError, NonExistentTimeError, timezone
from redis import Redis
from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="file:///opt/spark/work-dir/hourly.csv.gz")
    parser.add_argument("--release", default="2016-04-01")
    parser.add_argument("--delta", default="/delta/demand")
    parser.add_argument("--redis", default="redis://redis:6379")
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args()
    started = time.time()
    zone = timezone("America/New_York")
    release = datetime.now(zone).date() if args.release == "today" else date.fromisoformat(args.release)
    cutoff = f"{release} 00:00:00"
    spark = SparkSession.builder.appName("taxi-demand").getOrCreate()
    try:
        raw = spark.read.csv(args.input, header=True, schema="timestamp STRING, trips LONG")
        valid = raw.where(F.to_timestamp("timestamp").isNotNull() & (F.col("trips") > 0))
        total = raw.count()
        if not total:
            raise ValueError("No hourly observations")
        compliance = valid.count() / total
        if compliance != 1 or valid.select("timestamp").distinct().count() != total:
            raise ValueError("Invalid or duplicate hourly observations")
        history = valid.where(F.col("timestamp") < cutoff)
        history.write.format("delta").mode("overwrite").save(args.delta)
        escaped_path = args.delta.replace("`", "``")
        version = spark.sql(f"DESCRIBE HISTORY delta.`{escaped_path}` LIMIT 1").first()["version"]
        history = spark.read.format("delta").option("versionAsOf", version).load(args.delta)
        actual = valid.where(F.col("timestamp").between("2016-03-01", cutoff))
        if release == date(2016, 4, 1):
            lag = history.selectExpr("timestamp as prior", "trips as predicted")
            backtest = actual.join(lag, F.col("prior") == F.date_format(
                F.to_timestamp("timestamp") - F.expr("INTERVAL 7 DAYS"), "yyyy-MM-dd HH:mm:ss"))
            mape = backtest.select(F.avg(F.abs(F.col("trips") - F.col("predicted")) / F.col("trips"))).first()[0]
        else:
            mape = None
        recent = history.where(F.col("timestamp") >= F.date_sub(F.lit(str(release)), 7)).agg(F.avg("trips")).first()[0]
        reference = history.where(F.col("timestamp") < F.date_sub(F.lit(str(release)), 7)).agg(F.avg("trips")).first()[0]
        if recent is None or reference is None:
            raise ValueError("Insufficient history for drift measurement")
        drift = abs(recent - reference) / reference
        first = datetime.combine(release, datetime.min.time()) + timedelta(hours=6)
        slots = []
        for slot in range(24):
            local = first + timedelta(hours=slot)
            # Skip the non-existent civil hour on spring-forward days.
            try:
                aware = zone.localize(local, is_dst=None)
            except NonExistentTimeError:
                continue
            except AmbiguousTimeError:
                # The supplied TLC series has one observation per civil hour.
                aware = zone.localize(local, is_dst=True)
            slots.append((slot, aware.isoformat(), str(local - timedelta(days=7))))
        schedule = spark.createDataFrame(slots, ["slot", "starts_at", "timestamp"])
        rows = schedule.join(history, "timestamp").select("slot", "starts_at", "trips").orderBy("slot").collect()
        if len(rows) != len(slots):
            raise ValueError("Incomplete forecast")
        metrics = {
            "schema_compliance": compliance,
            "data_drift_score": drift,
            "processing_seconds": time.time() - started,
            "delta_version": version,
        }
        if args.release == "today":
            metrics["deadline_met"] = int(datetime.now(zone) <= zone.localize(first))
        if mape is not None:
            metrics["backtest_mape"] = mape
        print("BATCH_METRICS=" + json.dumps(metrics), flush=True)
        print("SPARK_APP_ID=" + spark.sparkContext.applicationId, flush=True)
        if args.publish:
            store = Redis.from_url(args.redis, socket_timeout=5)
            with store.pipeline(transaction=True) as txn:
                txn.set("taxi:forecast", json.dumps({"release": str(release), "hours": [r.asDict() for r in rows]}))
                txn.set("taxi:batch_metrics", json.dumps(metrics))
                txn.execute()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
