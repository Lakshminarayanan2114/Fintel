"""Exact search for small sets, HNSW for larger recent company-specific sets."""
import logging,os,re,time
from collections import defaultdict
from datetime import timedelta
import numpy as np
from ..common.settings import DATA,flag,now
from .models import model_device
LOG=logging.getLogger(__name__)
def financial_signature(text):
    # Conservative guard against reusing sentiment for changed numeric facts or negation.
    return (tuple(sorted(re.findall(r'\d+(?:[.,]\d+)*%?',text.lower()))),
            bool(re.search(r'\b(not|no|never|denies|denied|cancelled|canceled|rejects|cuts|falls|declines)\b',text,re.I)))
class SemanticIndex:
    def __init__(self):
        self.disabled=DATA/'semantic-disabled.txt'
        self.enabled=flag('SEMANTIC_ENABLED',True) and not self.disabled.exists()
        self.rows=defaultdict(list); self.indices={}; self.model=None
        self.limit=int(os.getenv('SEMANTIC_MAX_VECTORS','50000'))
        self.hours=int(os.getenv('SEMANTIC_HOURS','48'))
        self.threshold=float(os.getenv('SEMANTIC_THRESHOLD','.90'))
        self.budget=float(os.getenv('SEMANTIC_BUDGET_MS','350'))
    def disable(self,reason):
        if self.enabled:
            self.enabled=False
            self.disabled.write_text(str(reason))
            LOG.warning('SEMANTIC PRUNED: %s; exact dedup and FinBERT remain active',reason)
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
            self.disable('MiniLM/FAISS initialization: '+type(exc).__name__)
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
    def prune(self):
        cutoff=now()-timedelta(hours=self.hours)
        for symbol in list(self.rows):
            old=self.rows[symbol]; fresh=[r for r in old if r['published_at']>=cutoff]
            if len(old)!=len(fresh): self.rows[symbol]=fresh; self.rebuild(symbol)
        total=sum(len(v) for v in self.rows.values())
        if total>self.limit:
            # Explicit bounded recent-event index; older archive remains on Delta.
            oldest=sorted((r['published_at'],s,r['article_id']) for s,rs in self.rows.items() for r in rs)[:total-self.limit]
            remove=defaultdict(set)
            for _,s,a in oldest: remove[s].add(a)
            for s,ids in remove.items():
                self.rows[s]=[r for r in self.rows[s] if r['article_id'] not in ids]; self.rebuild(s)
    def match(self,symbol,vec,text,published):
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
            if abs((published-r['published_at']).total_seconds())>self.hours*3600: continue
            score=float(np.asarray(r['embedding'],dtype='float32')@vec)
            if score>=self.threshold and financial_signature(r['text'])==signature:
                return r,score
        return None,0.
