# Databricks notebook source
# ruff: noqa: F821
"""Process an Airflow-landed Kafka batch into Bronze and Silver Delta tables.

Create a Databricks Workflow job for this notebook with job parameters
`landing_path` and `entities_json`. The batch is replay-safe because Bronze
uses Kafka topic/partition/offset as its event identity and Silver MERGEs by
natural key.
"""
import json

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# COMMAND ----------

# Job parameters are supplied by the Airflow DAG.
dbutils.widgets.text("landing_path", "")
dbutils.widgets.text("entities_json", "{}")
landing_path = dbutils.widgets.get("landing_path").rstrip("/")
entities = json.loads(dbutils.widgets.get("entities_json"))

if not landing_path:
    raise ValueError("The landing_path job parameter is required")

TYPE_MAP = {
    "long": T.LongType(),
    "int": T.IntegerType(),
    "string": T.StringType(),
    "timestamp": T.TimestampType(),
    "decimal(12,2)": T.DecimalType(12, 2),
}

# COMMAND ----------


def _envelope_schema(entity_cfg):
    after_schema = T.StructType([
        T.StructField(field["name"], TYPE_MAP[field["type"]])
        for field in entity_cfg["after"]
    ])
    return T.StructType([
        T.StructField("before", after_schema),
        T.StructField("after", after_schema),
        T.StructField("op", T.StringType()),
        T.StructField("ts_ms", T.LongType()),
    ])


def _event_schema():
    return T.StructType([
        T.StructField("event_key", T.StringType()),
        T.StructField("payload", T.StringType()),
        T.StructField("topic", T.StringType()),
        T.StructField("partition", T.IntegerType()),
        T.StructField("offset", T.LongType()),
        T.StructField("kafka_timestamp", T.TimestampType()),
        T.StructField("ingested_at", T.TimestampType()),
    ])


def _process_entity(entity, cfg, file_path):
    events = (
        spark.read.schema(_event_schema()).json(file_path)
        .dropDuplicates(["topic", "partition", "offset"])
    )
    bronze_table = cfg["bronze"]
    if spark.catalog.tableExists(bronze_table):
        bronze_target = DeltaTable.forName(spark, bronze_table)
        (bronze_target.alias("t")
         .merge(
             events.alias("s"),
             "t.topic = s.topic AND t.partition = s.partition AND t.offset = s.offset",
         )
         .whenNotMatchedInsertAll()
         .execute())
    else:
        events.write.format("delta").mode("append").saveAsTable(bronze_table)

    key = cfg["key"]
    parsed = events.withColumn("e", F.from_json("payload", _envelope_schema(cfg)))
    parsed = parsed.select(
        "e.before", "e.after", "e.op", "topic", "partition", "offset", "ingested_at"
    )
    invalid = parsed.filter(
        "op IS NULL OR (op <> 'd' AND after IS NULL) "
        f"OR coalesce(after.{key}, before.{key}) IS NULL"
    )
    if invalid.limit(1).count():
        raise ValueError(f"Invalid Debezium envelope in {entity} batch")

    payload_columns = [
        F.col(f"after.{field['name']}").alias(field["name"])
        for field in cfg["after"]
        if field["name"] != key
    ]
    source = parsed.select(
        F.coalesce(F.col(f"after.{key}"), F.col(f"before.{key}")).alias(key),
        *payload_columns,
        "op",
        "partition",
        "offset",
        "ingested_at",
    ).filter(f"{key} IS NOT NULL")

    # A primary key is consistently assigned to one Kafka partition. Keep its
    # latest event in this batch so Delta MERGE sees at most one source row/key.
    latest = (
        Window.partitionBy(key)
        .orderBy(F.col("partition").desc(), F.col("offset").desc())
    )
    source = (
        source.withColumn("_row_number", F.row_number().over(latest))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )

    silver_table = cfg["silver"]
    if not spark.catalog.tableExists(silver_table):
        (source.filter("op <> 'd'").limit(0)
         .write.format("delta").saveAsTable(silver_table))
    silver_target = DeltaTable.forName(spark, silver_table)
    (silver_target.alias("t")
     .merge(source.alias("s"), f"t.{key} = s.{key}")
     .whenMatchedDelete(condition="s.op = 'd'")
     .whenMatchedUpdateAll(condition="s.op <> 'd'")
     .whenNotMatchedInsertAll(condition="s.op <> 'd'")
     .execute())

# COMMAND ----------

dbutils.fs.mkdirs(landing_path)
available_files = {entry.name: entry.path for entry in dbutils.fs.ls(landing_path)}
processed = []
for entity, cfg in entities.items():
    filename = f"{entity}.jsonl"
    if filename not in available_files:
        continue
    _process_entity(entity, cfg, available_files[filename])
    processed.append(entity)

print(f"Bronze/Silver batch complete. Processed entities: {processed}")
