import logging
import threading
from collections import OrderedDict
import os
import time
import pandas as pd
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import StructType,StructField,StringType,DoubleType
_FIN=None
_FIN_LOCK=threading.RLock()
_PREDICTIONS=OrderedDict()
def model_device():
    import torch
    device=os.getenv('MODEL_DEVICE','auto')
    return ('cuda' if torch.cuda.is_available() else 'cpu') if device=='auto' else device

def _infer(texts):
    global _FIN
    import torch
    from transformers import AutoTokenizer,AutoModelForSequenceClassification
    if _FIN is None:
        torch.set_num_threads(int(os.getenv('NLP_CPU_THREADS','2')))
        path=os.getenv('FINBERT_PATH','ProsusAI/finbert')
        tokenizer=AutoTokenizer.from_pretrained(path)
        device=model_device()
        model=AutoModelForSequenceClassification.from_pretrained(path).to(device).eval()
        labels={int(k):v.lower() for k,v in model.config.id2label.items()}
        if set(labels.values())!={'positive','negative','neutral'}:
            raise ValueError('FinBERT checkpoint must have positive/negative/neutral classification labels')
        _FIN=(tokenizer,model,labels,device)
    tokenizer,model,labels,device=_FIN
    out=[]
    with torch.inference_mode():
        for i in range(0,len(texts),8):
            tokens=tokenizer(texts[i:i+8],padding=True,truncation=True,max_length=int(os.getenv('NLP_MAX_TOKENS','128')),return_tensors='pt').to(device)
            for row in model(**tokens).logits.softmax(-1).cpu().numpy():
                d={labels[j]:float(v) for j,v in enumerate(row)}
                out.append(dict(sentiment=max(d,key=d.get),positive=d['positive'],negative=d['negative'],neutral=d['neutral'],score=d['positive']-d['negative']))
    return out
def finbert(texts, metrics=None):
    """Bounded process-local prediction cache; durable decisions remain authoritative.

    Cache only the exact model input. Do not cache delivery identity or duplicate
    outcomes. Serialize model use so priority and Silver do not compete for CPU.
    A model change requires a process restart, as before.
    """
    texts=list(texts)
    if not texts:
        return []
    limit=max(0,int(os.getenv('V6_FINBERT_CACHE_SIZE','4096')))
    with _FIN_LOCK:
        if not limit:
            if metrics is not None:
                metrics['finbert_inferred']=metrics.get('finbert_inferred',0)+len(texts)
            return _infer(texts)
        keys=[(os.getenv('FINBERT_PATH','ProsusAI/finbert'),
               os.getenv('NLP_MAX_TOKENS','128'),text) for text in texts]
        missing=list(dict.fromkeys(key for key in keys if key not in _PREDICTIONS))
        if metrics is not None:
            metrics['finbert_inferred']=metrics.get('finbert_inferred',0)+len(missing)
            metrics['finbert_cache_hits']=metrics.get('finbert_cache_hits',0)+len(keys)-len(missing)
        for key,prediction in zip(missing,_infer([key[2] for key in missing]) if missing else []):
            _PREDICTIONS[key]=dict(prediction)
        # Return independent dicts before evicting (one batch can exceed limit).
        result=[dict(_PREDICTIONS[key]) for key in keys]
        for key in keys:
            _PREDICTIONS.move_to_end(key)
        while len(_PREDICTIONS)>limit:
            _PREDICTIONS.popitem(last=False)
        return result

SENTIMENT=StructType([StructField('sentiment',StringType())]+[StructField(k,DoubleType()) for k in ('positive','negative','neutral','score')])
@pandas_udf(SENTIMENT)
def classify(texts: pd.Series) -> pd.DataFrame:
    valid=texts.notna()
    cols=['sentiment','positive','negative','neutral','score']
    output=pd.DataFrame(index=texts.index,columns=cols)
    if valid.any():
        start=time.perf_counter()
        predictions=pd.DataFrame(finbert(texts[valid].tolist()),index=texts[valid].index,columns=cols)
        output.loc[valid,cols]=predictions
        logging.getLogger(__name__).warning('FinBERT worker inference: rows=%d duration_ms=%.1f',
                                            len(predictions),(time.perf_counter()-start)*1000)
    return output.astype({key:'float64' for key in cols[1:]})
