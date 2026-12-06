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
