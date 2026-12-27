import os
import sys

import pytest
from pyspark.sql import SparkSession

from heatlake.java import find_java

# Spark starts its own Python workers. Without this they may use the system Python, for example
# when the tests are started from an editor.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["JAVA_HOME"] = find_java()


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    yield session
    session.stop()
