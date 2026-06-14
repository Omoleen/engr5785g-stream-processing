from pyspark.sql.types import (
    IntegerType,
    StructField,
    StructType,
    TimestampType,
)

RECORD_SCHEMA = StructType(
    [
        StructField("event_time", TimestampType(), False),
        StructField("patient_id", IntegerType(), False),
        StructField("hr_bpm", IntegerType(), False),
    ]
)

RECORD_FIELDS = [f.name for f in RECORD_SCHEMA.fields]
