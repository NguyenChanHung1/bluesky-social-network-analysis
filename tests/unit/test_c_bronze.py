"""to_bronze keeps every message byte for byte, and files it under the day of its time_us."""
from datetime import date

import pytest
from pyspark.sql import SparkSession

from batch.bronze.ingest_job import to_bronze


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[2]").appName("c-bronze-check")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_should_keep_every_message_unchanged_with_the_utc_day_of_its_event_time(spark):
    messages = [
        # 2026-12-27T23:59:59.999999Z and one microsecond later: event time decides, in UTC
        '{"did":"did:plc:a",  "time_us":1798415999999999,"kind":"commit"}',
        '{"time_us":1798416000000000,"kind":"account","did":"did:plc:b","text":"Cà phê 💖"}',
        '{"did":"did:plc:c","kind":"identity"}',  # no time_us
        'not json {',
        '',
    ]
    raw = spark.createDataFrame([(bytearray(m, "utf-8"),) for m in messages], "value binary")

    rows = {row.value: row.event_date for row in to_bronze(raw).collect()}

    assert to_bronze(raw).schema.simpleString() == "struct<value:string,event_date:date>"
    assert rows == {
        messages[0]: date(2026, 12, 27),
        messages[1]: date(2026, 12, 28),
        messages[2]: None,
        messages[3]: None,
        messages[4]: None,
    }
