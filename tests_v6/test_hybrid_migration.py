import json
from types import SimpleNamespace

import pytest

from fintel_v6.bronze.incremental import atomic_json, recover, spark_offsets


def test_pending_manifest_recovers_after_delta_commit(tmp_path):
    path=tmp_path/'state.json'
    state=dict(id='app',batch=7,offsets={'0':10},pending={'batch':7,'end':{'0':20}})
    atomic_json(path,state)
    assert recover(json.loads(path.read_text()),SimpleNamespace(transaction_version=lambda _:6))==state
    resumed=recover(json.loads(path.read_text()),SimpleNamespace(transaction_version=lambda _:7))
    assert resumed==dict(id='app',batch=8,offsets={'0':20},pending=None)


def test_migration_uses_durable_delta_transaction_after_spark_crash(tmp_path):
    cp=tmp_path/'checkpoint'
    (cp/'commits').mkdir(parents=True)
    (cp/'offsets').mkdir()
    (cp/'metadata').write_text(json.dumps({'id':'spark-query'}))
    (cp/'commits'/'4').touch()
    for batch,offset in ((4,100),(5,200)):
        (cp/'offsets'/str(batch)).write_text('v1\n{}\n'+json.dumps({'ticks':{'0':offset}}))
    table=SimpleNamespace(transaction_version=lambda _:5,version=lambda:10)
    assert spark_offsets(cp,table,'ticks')=={'0':200}
    table.transaction_version=lambda _:4
    assert spark_offsets(cp,table,'ticks')=={'0':100}


def test_refuse_unowned_existing_bronze(tmp_path):
    with pytest.raises(RuntimeError,match='no Spark checkpoint'):
        spark_offsets(tmp_path,SimpleNamespace(version=lambda:9),'ticks')
