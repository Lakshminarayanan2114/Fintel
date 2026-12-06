"""Exact search for small sets, HNSW for larger recent company-specific sets."""
import os,re
from collections import defaultdict
import numpy as np
from ..common.settings import flag
from .models import model_device
def financial_signature(text):
    # Conservative guard against reusing sentiment for changed numeric facts or negation.
    return (tuple(sorted(re.findall(r'\d+(?:[.,]\d+)*%?',text.lower()))),
            bool(re.search(r'\b(not|no|never|denies|denied|cancelled|canceled|rejects|cuts|falls|declines)\b',text,re.I)))
class SemanticIndex:
    def __init__(self):
        self.enabled=flag('SEMANTIC_ENABLED',False)
        self.rows=defaultdict(list); self.indices={}; self.model=None
        self.limit=int(os.getenv('SEMANTIC_MAX_VECTORS','50000'))
        self.hours=int(os.getenv('SEMANTIC_HOURS','48'))
        self.threshold=float(os.getenv('SEMANTIC_THRESHOLD','.90'))
    def warm(self):
        if not self.enabled: return
        try:
            import torch,faiss
            from sentence_transformers import SentenceTransformer
            torch.set_num_threads(int(os.getenv('NLP_CPU_THREADS','2')))
            faiss.omp_set_num_threads(1)
            self.model=SentenceTransformer(os.getenv('MINILM_PATH','sentence-transformers/all-MiniLM-L6-v2'),device=model_device())
            self.model.encode(['Financial market warmup'],normalize_embeddings=True,show_progress_bar=False)
        except Exception as exc:
            raise RuntimeError('MiniLM/FAISS initialization failed') from exc
    def embed(self,texts):
        if not self.enabled: return None
        return np.asarray(self.model.encode(texts,batch_size=8,normalize_embeddings=True,show_progress_bar=False),dtype='float32')
    def rebuild(self,symbol):
        rows=self.rows[symbol]
        self.indices.pop(symbol,None)
        if not rows: return
        mat=np.asarray([r['embedding'] for r in rows],dtype='float32')
        if len(rows)>=256:
            import faiss
            ix=faiss.IndexHNSWFlat(mat.shape[1],16,faiss.METRIC_INNER_PRODUCT)
            ix.hnsw.efConstruction=80; ix.hnsw.efSearch=48
            ix.add(mat); self.indices[symbol]=ix
        else: self.indices[symbol]=mat
    def add(self,row):
        if not self.enabled or row.get('embedding') is None: return
        sym=row['symbol']; rows=self.rows[sym]
        rows.append(row)
        # Incremental index updates rather than rebuilding on every article.
        ix=self.indices.get(sym)
        vector=np.asarray([row['embedding']],dtype='float32')
        if len(rows)==256 or ix is None: self.rebuild(sym)
        elif isinstance(ix,np.ndarray): self.indices[sym]=np.concatenate((ix,vector),axis=0)
        else: ix.add(vector)
    def match(self,symbol,vec,text,published,category=None):
        rows=self.rows.get(symbol,[]); ix=self.indices.get(symbol)
        if ix is None or not rows: return None,0.
        if isinstance(ix,np.ndarray):
            ids=np.argsort(ix@vec)[-20:][::-1]
        else:
            _,indices=ix.search(np.asarray([vec],dtype='float32'),min(20,len(rows)))
            ids=indices[0]
        signature=financial_signature(text)
        for i in ids:
            if i<0: continue
            r=rows[int(i)]
            if category is not None and r.get('category') != category: continue
            if abs((published-r['published_at']).total_seconds())>self.hours*3600: continue
            score=float(np.asarray(r['embedding'],dtype='float32')@vec)
            if score>=self.threshold and financial_signature(r['text'])==signature:
                return r,score
        return None,0.
