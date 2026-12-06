"""Opt-in committed Parquet file source for isolated/fresh runs.

Only append-only dataChange adds are exposed. Hard links are atomic and do
not duplicate Parquet storage. Existing Delta-source checkpoints are never
converted or reused by this experimental source.
"""
import json
import os
import time
from urllib.parse import unquote

from deltalake import DeltaTable
from ..bronze.incremental import atomic_json
from ..common.settings import DATA, flag


def directory(kind):
    return DATA / 'committed_files' / kind


def initialize(kind):
    source = DATA / 'bronze' / kind
    dest = directory(kind)
    state = DATA / 'checkpoints' / ('committed_files_' + kind) / 'state.json'
    names = ('silver_stock', 'silver_stock_rejected') if kind == 'stock' else ('silver_news',)
    table_id = DeltaTable(str(source)).metadata().id
    if state.exists():
        value = json.loads(state.read_text())
        if value['table_id'] != table_id:
            raise RuntimeError('Committed file source table identity changed')
        if not dest.is_dir():
            raise RuntimeError('Committed file directory missing')
        return
    if any((DATA / 'checkpoints' / n / 'metadata').exists() for n in names):
        raise RuntimeError('Existing Delta Silver checkpoint: file-source migration not supported; use isolated fresh data')
    if (DATA / 'silver' / kind / '_delta_log').exists():
        raise RuntimeError('Existing Silver table: refusing fresh file-source bootstrap')
    dest.mkdir(parents=True, exist_ok=True)
    atomic_json(state, {'table_id': table_id, 'next_version': 0})


def publish(source, dest, version):
    """Expose one committed version; repeat safely after an interruption."""
    log = source / '_delta_log' / f'{version:020d}.json'
    adds = []
    for line in log.read_text().splitlines():
        action = json.loads(line)
        if 'remove' in action:
            raise RuntimeError('File source requires append-only Bronze without compaction')
        add = action.get('add')
        if add and add.get('dataChange', True):
            path = (source / unquote(add['path'])).resolve()
            if not path.is_relative_to(source.resolve()):
                raise RuntimeError('Unexpected external Bronze data file')
            adds.append(path)
    for i, path in enumerate(adds):
        target = dest / f'{version:020d}-{i:06d}.parquet'
        try:
            os.link(path, target)
        except FileExistsError:
            if not os.path.samefile(path, target):
                raise RuntimeError('Committed file identity mismatch')
    fd = os.open(dest, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def run(kind, stop):
    source = DATA / 'bronze' / kind
    dest = directory(kind)
    state = DATA / 'checkpoints' / ('committed_files_' + kind) / 'state.json'
    value = json.loads(state.read_text())
    table = DeltaTable(str(source))
    next_check = 0.
    while not stop.is_set():
        version = value['next_version']
        log = source / '_delta_log' / f'{version:020d}.json'
        if log.exists():
            publish(source, dest, version)
            value['next_version'] += 1
            atomic_json(state, value)
        else:
            if time.monotonic() >= next_check:
                table.update_incremental()
                if table.version() >= version and not log.exists():
                    raise RuntimeError('Required Bronze transaction log unavailable')
                next_check = time.monotonic() + 5
            stop.wait(.05)


def reader(spark, kind, max_files):
    source = DATA / 'bronze' / kind
    if flag('V6_COMMITTED_FILE_SOURCE'):
        schema = spark.read.format('delta').load(str(source)).schema
        return (spark.readStream.schema(schema).format('parquet')
                .option('maxFilesPerTrigger', max_files)
                .option('maxFileAge', '36500d')
                .load(str(directory(kind))))
    return (spark.readStream.format('delta').option('maxFilesPerTrigger', max_files)
            .load(str(source)))
