import pyarrow as arrow
from deltalake import DeltaTable, write_deltalake

from fintel_v6.common.spark import append_arrow_transaction


def test_arrow_delta_resume_reuses_committed_application_transaction(tmp_path):
    path = str(tmp_path / 'silver')
    first_tick = arrow.table({'event_id': ['tick-1']})
    second_tick = arrow.table({'event_id': ['tick-2']})
    write_deltalake(path, first_tick.slice(0, 0))
    assert append_arrow_transaction(DeltaTable(path), first_tick, 'checkpoint-id', 7)

    restarted = DeltaTable(path)
    assert not append_arrow_transaction(restarted, first_tick, 'checkpoint-id', 7)
    assert not append_arrow_transaction(restarted, first_tick, 'checkpoint-id', 6)
    assert append_arrow_transaction(restarted, second_tick, 'checkpoint-id', 8)
    assert restarted.transaction_version('checkpoint-id') == 8
    assert sorted(restarted.to_pyarrow_table()['event_id'].to_pylist()) == ['tick-1', 'tick-2']


def test_bronze_raw_arrow_transaction_preserves_offsets_and_payload(tmp_path):
    from datetime import datetime, timezone

    path = str(tmp_path / 'bronze')
    schema = arrow.schema([
        ('topic', arrow.string()), ('partition', arrow.int32()),
        ('offset', arrow.int64()), ('kafka_timestamp', arrow.timestamp('us', tz='UTC')),
        ('kafka_key', arrow.string()), ('raw_payload', arrow.string()),
        ('bronze_ingested_at', arrow.timestamp('us', tz='UTC')),
    ])
    at = datetime(2026, 1, 1, tzinfo=timezone.utc)
    rows = arrow.Table.from_pylist([
        dict(topic='market-ticks', partition=0, offset=41, kafka_timestamp=at,
             kafka_key='RELIANCE', raw_payload='{"price":123}', bronze_ingested_at=at),
        dict(topic='market-ticks', partition=1, offset=41, kafka_timestamp=at,
             kafka_key=None, raw_payload='not valid JSON', bronze_ingested_at=at),
        dict(topic='market-ticks', partition=1, offset=42, kafka_timestamp=at,
             kafka_key=None, raw_payload=None, bronze_ingested_at=at),
    ], schema=schema)
    write_deltalake(path, rows.slice(0, 0))
    assert append_arrow_transaction(DeltaTable(path), rows, 'bronze-checkpoint', 5)
    restarted = DeltaTable(path)
    assert not append_arrow_transaction(restarted, rows, 'bronze-checkpoint', 5)
    actual = restarted.to_pyarrow_table().to_pylist()
    assert sorted(actual, key=lambda r: (r['partition'], r['offset'])) == rows.to_pylist()
