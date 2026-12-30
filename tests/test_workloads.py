"""Check that Pandas and Spark give the same answers. Without this, comparing
their speed would mean nothing."""
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from generate_data import generate
from spark_env import create_spark
from workloads import WORKLOADS


@pytest.fixture(scope="module")
def spark():
    session = create_spark(threads=2, memory="1g")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def folder(tmp_path_factory):
    return generate(600_000, tmp_path_factory.mktemp("data"))  # spans two files


def test_data_is_complete(folder):
    sales = pd.read_parquet(folder / "sales")
    assert len(sales) == 600_000
    assert sales["sale_id"].is_unique


@pytest.mark.parametrize("name", WORKLOADS)
def test_same_answer(name, spark, folder):
    pandas_fn, spark_fn, keys = WORKLOADS[name]
    expected = pandas_fn(folder).sort_values(keys).reset_index(drop=True)
    actual = spark_fn(spark, folder).sort_values(keys).reset_index(drop=True)
    assert len(expected) > 0
    pd.testing.assert_frame_equal(actual[expected.columns], expected, check_dtype=False)
