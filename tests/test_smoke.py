import os
import subprocess


def _java17_home():
    # brew prefix takes priority: java_home -v treats version as a floor, not exact match
    prefix = subprocess.run(
        ["brew", "--prefix", "openjdk@17"], capture_output=True, text=True
    ).stdout.strip()
    candidate = os.path.join(prefix, "libexec", "openjdk.jdk", "Contents", "Home")
    if prefix and os.path.isdir(candidate):
        return candidate
    out = subprocess.run(
        ["/usr/libexec/java_home", "-v", "17"], capture_output=True, text=True
    ).stdout.strip()
    return out if out and os.path.isdir(out) else ""


def test_spark_session_starts():
    java_home = _java17_home()
    assert java_home, "Java 17 not installed (brew install openjdk@17)"
    os.environ["JAVA_HOME"] = java_home
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.master("local[2]").appName("smoke").getOrCreate()
    try:
        assert spark.range(5).count() == 5
    finally:
        spark.stop()
