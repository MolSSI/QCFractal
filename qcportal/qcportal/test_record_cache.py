from __future__ import annotations

import datetime

import apsw
import pytest

from qcportal.cache import RecordCache, read_dataset_metadata
from qcportal.record_models import RecordStatusEnum
from qcportal.serialization import serialize
from qcportal.singlepoint import QCSpecification, SinglepointRecord


def _make_record(record_id: int) -> SinglepointRecord:
    ts = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)
    return SinglepointRecord(
        id=record_id,
        is_service=False,
        properties=None,
        manager_name=None,
        owner_user=None,
        status=RecordStatusEnum.complete,
        created_on=ts,
        modified_on=ts,
        specification=QCSpecification(program="psi4", driver="energy", method="hf", basis="sto-3g"),
        molecule_id=1,
    )


def test_record_cache_get_record():
    cache = RecordCache(":memory:", read_only=False)
    rec = _make_record(42)
    cache.update_records([rec])

    fetched = cache.get_record(42, SinglepointRecord)
    assert fetched is not None
    assert fetched.id == 42
    assert fetched._record_cache is cache
    assert cache.get_record(99, SinglepointRecord) is None


def test_record_cache_get_existing_records():
    cache = RecordCache(":memory:", read_only=False)
    cache.update_records([_make_record(10), _make_record(20)])

    existing = cache.get_existing_records([10, 20, 30])
    assert sorted(existing) == [10, 20]
    assert all(isinstance(rid, int) for rid in existing)


def test_read_dataset_metadata_missing_key(tmp_path):
    cache_file = tmp_path / "empty.sqlite"
    conn = apsw.Connection(str(cache_file))
    conn.execute("CREATE TABLE metadata (key TEXT PRIMARY KEY, value BLOB NOT NULL)")
    conn.close()

    with pytest.raises(RuntimeError, match="Cannot find appropriate metadata"):
        read_dataset_metadata(str(cache_file))


def test_read_dataset_metadata_present(tmp_path):
    cache_file = tmp_path / "meta.sqlite"
    conn = apsw.Connection(str(cache_file))
    conn.execute("CREATE TABLE metadata (key TEXT PRIMARY KEY, value BLOB NOT NULL)")
    conn.execute(
        "INSERT INTO metadata (key, value) VALUES (?, ?)",
        ("dataset_metadata", serialize({"dataset_type": "singlepoint"}, "msgpack")),
    )
    conn.close()

    assert read_dataset_metadata(str(cache_file)) == {"dataset_type": "singlepoint"}
