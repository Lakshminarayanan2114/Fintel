"""Read-only check of existing hybrid migration boundaries; run with ETL stopped."""
from deltalake import DeltaTable
from .common.settings import DATA, STOCK_TOPIC, NEWS_TOPIC
from .bronze.incremental import spark_offsets
from .gold.incremental import committed_version


def main():
    for kind,topic in (('stock',STOCK_TOPIC),('news',NEWS_TOPIC)):
        path=DATA/'bronze'/kind
        state=DATA/'checkpoints'/('bronze_'+kind+'_python')/'state.json'
        if state.exists():
            print(kind,'existing Python cursor; resume hybrid only')
        elif (path/'_delta_log').exists():
            print(kind,'Spark next Kafka offsets',spark_offsets(DATA/'checkpoints'/('bronze_'+kind),DeltaTable(str(path)),topic))
        else:
            print(kind,'fresh Bronze')
    source=DATA/'silver'/'stock'
    cp=DATA/'checkpoints'/'serving_stock'
    state=DATA/'checkpoints'/'serving_stock_python'/'state.json'
    if state.exists():
        print('stock serving existing Python cursor')
    elif (source/'_delta_log').exists():
        qidfile=cp/'fintel-lineage'
        if not qidfile.exists():
            if (cp/'commits').exists() and any(p.name.isdigit() for p in (cp/'commits').iterdir()):
                raise RuntimeError('Stock serving lineage missing')
            qid='fresh'
        else:
            qid=qidfile.read_text().strip()
        print('stock serving next Delta version',committed_version(cp,qid,source))
    print('Migration boundary check passed; integration tests still required')


if __name__=='__main__':
    main()
