import argparse, json, pathlib, time
from pyspark.sql import SparkSession, functions as F, types as T

SCHEMA=T.StructType([T.StructField(n,t) for n,t in [('schema_version',T.IntegerType()),('event_id',T.StringType()),('site_id',T.StringType()),('event_time',T.StringType()),('temp_c',T.DoubleType()),('device_id',T.StringType()),('door_open',T.BooleanType()),('door_id',T.StringType())]])
SILVER_SCHEMA='event_id string, site_id string, event_time timestamp, source string, temp_c double, door_open boolean, city string, max_temp_c double, alert boolean, event_age_ms long, topic string, partition int, offset long'

def kafka(spark, cap):
    return (spark.readStream.format('kafka').option('kafka.bootstrap.servers','kafka:9092').option('subscribe','coldchain.sensors,coldchain.doors').option('startingOffsets','earliest').option('maxOffsetsPerTrigger',cap).load().select(F.col('key').cast('string').alias('key'),F.col('value').cast('string').alias('raw'), 'topic','partition','offset',F.col('timestamp').alias('kafka_time')))

def classify(raw, sites):
    sites_ref = sites.dropDuplicates(["site_id"])

    parsed = (
        raw.withColumn("p", F.from_json(F.col("raw"), SCHEMA))
        .select(
            "raw",
            "topic",
            "partition",
            "offset",
            "kafka_time",
            F.col("p").isNotNull().alias("_json_ok"),
            F.col("p.schema_version").alias("schema_version"),
            F.col("p.event_id").alias("event_id"),
            F.col("p.site_id").alias("site_id"),
            F.col("p.event_time").alias("event_time_str"),
            F.col("p.temp_c").alias("temp_c"),
            F.col("p.device_id").alias("device_id"),
            F.col("p.door_open").alias("door_open"),
            F.col("p.door_id").alias("door_id"),
        )
        .withColumn("event_time", F.try_to_timestamp(F.col("event_time_str")))
        .drop("event_time_str")
        .withColumn(
            "source",
            F.when(F.col("topic") == "coldchain.sensors", F.lit("sensor"))
            .when(F.col("topic") == "coldchain.doors", F.lit("door"))
            .otherwise(F.lit(None)),
        )
    )

    return (
        parsed.join(F.broadcast(sites_ref), on="site_id", how="left")
        .withColumn(
            "reason",
            F.when(
                (~F.col("_json_ok"))
                | F.col("event_id").isNull()
                | (F.trim(F.col("event_id")) == ""),
                F.lit("missing_id_or_invalid_json"),
            )
            .when(
                F.col("schema_version").isNull() | (F.col("schema_version") != F.lit(1)),
                F.lit("schema_version"),
            )
            .when(F.col("event_time").isNull(), F.lit("invalid_timestamp"))
            .when(
                F.col("site_id").isNull()
                | F.col("city").isNull()
                | F.col("max_temp_c").isNull(),
                F.lit("unknown_site"),
            )
            .when(
                (F.col("source") == F.lit("sensor"))
                & (
                    F.col("device_id").isNull()
                    | (F.trim(F.col("device_id")) == "")
                    | F.col("temp_c").isNull()
                    | F.isnan(F.col("temp_c"))
                    | (F.col("temp_c") < F.lit(-50.0))
                    | (F.col("temp_c") > F.lit(60.0))
                ),
                F.lit("invalid_sensor"),
            )
            .when(
                (F.col("source") == F.lit("door"))
                & (
                    F.col("door_id").isNull()
                    | (F.trim(F.col("door_id")) == "")
                    | F.col("door_open").isNull()
                ),
                F.lit("invalid_door"),
            )
            .otherwise(F.lit(None).cast("string")),
        )
        .drop("_json_ok")
    )


def clean(classified):
    valid = classified.filter(F.col("reason").isNull())

    deduped = valid.withWatermark("event_time", "30 seconds").dropDuplicatesWithinWatermark(
        ["event_id"]
    )

    enriched = (
        deduped.withColumn("proc_ts", F.current_timestamp())
        .withColumn(
            "temp_c",
            F.when(F.col("source") == F.lit("sensor"), F.col("temp_c").cast("double")).otherwise(
                F.lit(None).cast("double")
            ),
        )
        .withColumn(
            "door_open",
            F.when(F.col("source") == F.lit("door"), F.col("door_open").cast("boolean")).otherwise(
                F.lit(None).cast("boolean")
            ),
        )
        .withColumn(
            "alert",
            F.when(
                (F.col("source") == F.lit("sensor"))
                & F.col("temp_c").isNotNull()
                & F.col("max_temp_c").isNotNull()
                & (F.col("temp_c") > F.col("max_temp_c")),
                F.lit(True),
            ).otherwise(F.lit(False)),
        )
        .withColumn(
            "event_age_ms",
            (
                (F.col("proc_ts").cast("double") - F.col("event_time").cast("double"))
                * F.lit(1000.0)
            ).cast("long"),
        )
    )

    return enriched.select(
        F.col("event_id").cast("string").alias("event_id"),
        F.col("site_id").cast("string").alias("site_id"),
        F.col("event_time").cast("timestamp").alias("event_time"),
        F.col("source").cast("string").alias("source"),
        F.col("temp_c").cast("double").alias("temp_c"),
        F.col("door_open").cast("boolean").alias("door_open"),
        F.col("city").cast("string").alias("city"),
        F.col("max_temp_c").cast("double").alias("max_temp_c"),
        F.col("alert").cast("boolean").alias("alert"),
        F.col("event_age_ms").cast("long").alias("event_age_ms"),
        F.col("topic").cast("string").alias("topic"),
        F.col("partition").cast("int").alias("partition"),
        F.col("offset").cast("long").alias("offset"),
    )

def aggregate(silver):
    w = F.window(F.col("event_time"), "20 seconds")
    return (
        silver
        .withWatermark("event_time", "15 seconds")
        .groupBy(
            w.alias("w"),
            F.col("site_id"),
            F.col("city"),
        )
        .agg(
            F.count(F.lit(1)).cast("long").alias("events"),
            F.sum(F.when(F.col("temp_c").isNotNull(), 1).otherwise(0)).cast("long").alias("sensor_count"),
            F.avg("temp_c").cast("double").alias("avg_temp_c"),
            F.max("temp_c").cast("double").alias("max_temp_c"),
            F.sum(F.when(F.col("door_open") == True, 1).otherwise(0)).cast("long").alias("door_opens"),
            F.sum(F.when(F.col("alert") == True, 1).otherwise(0)).cast("long").alias("alerts"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            F.col("site_id"),
            F.col("city"),
            F.col("events"),
            F.col("sensor_count"),
            F.col("avg_temp_c"),
            F.col("max_temp_c"),
            F.col("door_opens"),
            F.col("alerts"),
        )
    )

def aggregate_sliding(silver):
    w = F.window(F.col("event_time"), "60 seconds", "20 seconds")
    return (
        silver
        .withWatermark("event_time", "15 seconds")
        .groupBy(
            w.alias("w"),
            F.col("site_id"),
            F.col("city"),
        )
        .agg(
            F.count(F.lit(1)).cast("long").alias("events"),
            F.sum(F.when(F.col("temp_c").isNotNull(), 1).otherwise(0)).cast("long").alias("sensor_count"),
            F.avg("temp_c").cast("double").alias("avg_temp_c"),
            F.max("temp_c").cast("double").alias("max_temp_c"),
            F.sum(F.when(F.col("door_open") == True, 1).otherwise(0)).cast("long").alias("door_opens"),
            F.sum(F.when(F.col("alert") == True, 1).otherwise(0)).cast("long").alias("alerts"),
            F.max(
                F.when(
                    F.col("temp_c").isNotNull(),
                    F.col("temp_c") - F.col("max_temp_c"),
                )
            ).cast("double").alias("_raw_max_excess_c"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            F.col("site_id"),
            F.col("city"),
            F.col("events"),
            F.col("sensor_count"),
            F.col("avg_temp_c"),
            F.col("max_temp_c"),
            F.col("door_opens"),
            F.col("alerts"),
            F.when(
                F.col("events") > 0,
                (F.col("alerts").cast("double") / F.col("events").cast("double")),
            ).cast("double").alias("alert_rate"),
            F.when(
                F.col("sensor_count") > 0,
                F.when(F.col("_raw_max_excess_c") > 0.0, F.col("_raw_max_excess_c")).otherwise(F.lit(0.0)),
            ).cast("double").alias("max_excess_c"),
        )
    )


def sink(df,name,trigger):
    return (df.writeStream.queryName(name).format('parquet').outputMode('append').option('path',f'output/{name}').option('checkpointLocation',f'checkpoints/{name}').trigger(processingTime=f'{trigger} seconds').start())

def main():
    p=argparse.ArgumentParser(); p.add_argument('--stage',choices=['bronze','quality','gold','sliding','goldplus','all','all_plus'],default='bronze'); p.add_argument('--trigger',type=int,default=5); p.add_argument('--cap',type=int,default=10000); p.add_argument('--shuffle',type=int,default=4); a=p.parse_args()
    spark=(SparkSession.builder.appName('ColdChain').master('local[2]').config('spark.jars.packages','org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3').config('spark.sql.shuffle.partitions',a.shuffle).config('spark.sql.session.timeZone','UTC').config('spark.driver.memory','2g').getOrCreate()); spark.sparkContext.setLogLevel('WARN')
    queries=[]; seen={}; pathlib.Path('metrics').mkdir(exist_ok=True)
    try:
        if a.stage in ('bronze','all'): queries.append(sink(kafka(spark,a.cap).withColumn('processed_at',F.current_timestamp()),'bronze',a.trigger))
        if a.stage in ('quality','all'):
            sites=spark.read.option('header',True).schema('site_id string, city string, max_temp_c double').csv('data/sites.csv')
            c=classify(kafka(spark,a.cap),sites)
            queries.append(sink(c.filter(F.col('reason').isNotNull()).select('raw','topic','partition','offset','kafka_time','reason'),'rejects',a.trigger))
            queries.append(sink(clean(c),'silver',a.trigger))
        if a.stage in ('gold','sliding','goldplus','all','all_plus'):
            pathlib.Path('output/silver').mkdir(parents=True,exist_ok=True)
            silver=spark.readStream.schema(SILVER_SCHEMA).parquet('output/silver')
            if a.stage in ('gold','goldplus','all','all_plus'):
                queries.append(sink(aggregate(silver),'gold',a.trigger))
            if a.stage in ('sliding','goldplus','all_plus'):
                queries.append(sink(aggregate_sliding(silver),'gold_sliding',a.trigger))
        while True:
            for q in queries:
                if not q.isActive: raise RuntimeError(f'{q.name} stopped: {q.exception()}')
                for progress in q.recentProgress:
                    batch=progress['batchId']
                    if batch<=seen.get(q.name,-1): continue
                    seen[q.name]=batch
                    with open(f'metrics/{q.name}.jsonl','a') as f: f.write(json.dumps(progress)+'\n')
                    print(q.name,batch,'rows',progress['numInputRows'],'rate',round(progress['processedRowsPerSecond'],1),'duration',progress['durationMs'])
            time.sleep(2)
    except KeyboardInterrupt: pass
    finally:
        for q in queries: q.stop()
        spark.stop()
if __name__=='__main__': main()
