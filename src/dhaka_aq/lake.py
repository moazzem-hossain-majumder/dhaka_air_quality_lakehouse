"""Lake helpers for the Python side (ingestion and warehouse load) using delta rs."""
from __future__ import annotations

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from .config import lake_path


def append_delta(df: pd.DataFrame, layer: str, table: str) -> int:
    if df.empty:
        return 0
    write_deltalake(lake_path(layer, table), pa.Table.from_pandas(df, preserve_index=False), mode="append")
    return len(df)


def read_delta(layer: str, table: str) -> pd.DataFrame:
    return DeltaTable(lake_path(layer, table)).to_pandas()
