from pyspark.sql import functions as F


def add_flag(df, ctx, column="flag", value=True):
    return df.withColumn(column, F.lit(value))


def make_numbers(ctx, n=3):  # extract
    return ctx.spark.range(n).withColumnRenamed("id", "n")


def not_a_dataframe(df, ctx):
    return 42


def record_load(df, ctx, sink):
    """Load that records what it saw (rows + timing) into a shared dict."""
    import threading
    import time

    from helpers import RECORDED

    start = time.monotonic()
    rows = sorted(tuple(r) for r in df.collect())
    time.sleep(0.5)  # long enough that parallel loads overlap measurably
    RECORDED[sink] = {
        "rows": rows,
        "cached": df.is_cached,
        "start": start,
        "end": time.monotonic(),
        "thread": threading.current_thread().name,
    }


def explode(df, ctx):
    raise RuntimeError("boom")
