"""Regression checks for schema updates in a shared catalog file."""

from pathlib import Path

import polars as pl
import yaml

from cli.commands.schema import sync_catalog_command
from optimuskg.utils import calculate_checksum


def test_selected_schema_keeps_siblings_and_options(tmp_path: Path) -> None:
    """Updating one entry must leave the shared template and its other user alone."""
    layer = tmp_path / "bronze"
    layer.mkdir()
    path = layer / "example.yml"
    data = tmp_path / "example.parquet"
    pl.DataFrame({"value": ["a"]}).write_parquet(data)
    path.write_text(
        f"""_defaults: &defaults
  type: custom.ParquetDataset
  filepath: {data.as_posix()}
  load_args:
    low_memory: true
    schema: {{old: pl.String}}
first:
  <<: *defaults
  save_args: {{compression: zstd}}
second:
  <<: *defaults
"""
    )
    before = yaml.safe_load(path.read_text())

    sync_catalog_command(catalog_dir=tmp_path, dataset="first")

    after = yaml.safe_load(path.read_text())
    assert after.keys() == before.keys()
    assert after["_defaults"] == before["_defaults"]
    assert after["second"] == before["second"]
    assert after["first"] == {
        **before["first"],
        "load_args": {"low_memory": True, "schema": {"value": "pl.String"}},
    }


def test_second_schema_keeps_first_checksum(tmp_path: Path) -> None:
    """A later write must include earlier schema and checksum edits."""
    layer = tmp_path / "silver"
    layer.mkdir()
    path = layer / "pair.yaml"
    entries = {}
    for name in ("left", "right"):
        data = tmp_path / f"{name}.parquet"
        pl.DataFrame({name: [1]}).write_parquet(data)
        entries[name] = {
            "type": "optimuskg.datasets.polars.ParquetDataset",
            "filepath": str(data),
            "metadata": {"checksum": f"old-{name}"},
        }
    path.write_text(yaml.safe_dump(entries))

    sync_catalog_command(catalog_dir=tmp_path)

    after = yaml.safe_load(path.read_text())
    assert after.keys() == entries.keys()
    for name, entry in after.items():
        assert entry["load_args"]["schema"] == {name: "pl.Int64"}
        assert entry["metadata"]["checksum"] == calculate_checksum(
            Path(entry["filepath"])
        )
