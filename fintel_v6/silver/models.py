import os
import pandas as pd
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import StructType,StructField,StringType,DoubleType
_FIN=None
def finbert(texts):
    global _FIN
    import torch
    from transformers import AutoTokenizer,AutoModelForSequenceClassification
    if _FIN is None:
        torch.set_num_threads(int(os.getenv('NLP_CPU_THREADS','2')))
        path=os.getenv('FINBERT_PATH','ProsusAI/finbert')
        tokenizer=AutoTokenizer.from_pretrained(path)
        model=AutoModelForSequenceClassification.from_pretrained(path).eval()
        labels={int(k):v.lower() for k,v in model.config.id2label.items()}
        if set(labels.values())!={'positive','negative','neutral'}:
            raise ValueError('FinBERT checkpoint must have positive/negative/neutral classification labels')
        _FIN=(tokenizer,model,labels)
    tokenizer,model,labels=_FIN
    out=[]
    with torch.inference_mode():
        for i in range(0,len(texts),8):
            tokens=tokenizer(texts[i:i+8],padding=True,truncation=True,max_length=int(os.getenv('NLP_MAX_TOKENS','128')),return_tensors='pt')
            for row in model(**tokens).logits.softmax(-1).cpu().numpy():
                d={labels[j]:float(v) for j,v in enumerate(row)}
                out.append(dict(sentiment=max(d,key=d.get),positive=d['positive'],negative=d['negative'],neutral=d['neutral'],score=d['positive']-d['negative']))
    return out
SENTIMENT=StructType([StructField('sentiment',StringType())]+[StructField(k,DoubleType()) for k in ('positive','negative','neutral','score')])
@pandas_udf(SENTIMENT)
def classify(texts: pd.Series) -> pd.DataFrame:
    return pd.DataFrame(finbert(texts.tolist()),columns=['sentiment','positive','negative','neutral','score'])
