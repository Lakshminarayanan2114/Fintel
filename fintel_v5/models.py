import logging, os, time
LOG=logging.getLogger(__name__)
class Models:
    def __init__(self):
        import torch
        from transformers import AutoModelForSequenceClassification, AutoTokenizer
        from sentence_transformers import SentenceTransformer
        requested=os.getenv('MODEL_DEVICE','auto')
        self.device=('cuda' if torch.cuda.is_available() else 'cpu') if requested=='auto' else requested
        if self.device.startswith('cuda') and not torch.cuda.is_available(): raise RuntimeError('CUDA requested but unavailable')
        self.torch=torch
        torch.set_num_threads(max(1,int(os.getenv('NLP_CPU_THREADS','2'))))
        self.embedder=SentenceTransformer('sentence-transformers/all-MiniLM-L6-v2',device=self.device)
        self.tokenizer=AutoTokenizer.from_pretrained('ProsusAI/finbert')
        self.model=AutoModelForSequenceClassification.from_pretrained('ProsusAI/finbert').to(self.device).eval()
        LOG.info('MiniLM=%s FinBERT=%s',self.embedder.device,next(self.model.parameters()).device)
    def sync(self):
        if self.device.startswith('cuda'): self.torch.cuda.synchronize()
    def infer(self,texts):
        if not texts: return []
        self.sync()
        t=time.monotonic()
        embeddings=self.embedder.encode(texts,batch_size=32,normalize_embeddings=True,convert_to_numpy=True,show_progress_bar=False)
        result=[]
        with self.torch.inference_mode():
            for i in range(0,len(texts),24):
                tokens=self.tokenizer(texts[i:i+24],padding=True,truncation=True,max_length=512,return_tensors='pt').to(self.device)
                probs=self.model(**tokens).logits.softmax(-1).cpu().numpy()
                for j,p in enumerate(probs):
                    scores={self.model.config.id2label[k].lower():float(v) for k,v in enumerate(p)}
                    label=max(scores,key=scores.get)
                    result.append((label,scores['positive']-scores['negative'],scores[label],embeddings[i+j].astype(float).tolist()))
        self.sync()
        elapsed=time.monotonic()-t
        LOG.info('NLP articles=%d seconds=%.3f device=%s',len(texts),elapsed,self.device)
        from .health import heartbeat
        telemetry={'device':self.device,'articles':len(texts),'inference_seconds':round(elapsed,3),'articles_per_second':round(len(texts)/max(elapsed,0.001),2)}
        if self.device.startswith('cuda'):
            telemetry.update(cuda_allocated_mb=round(self.torch.cuda.memory_allocated()/1048576,1),cuda_reserved_mb=round(self.torch.cuda.memory_reserved()/1048576,1))
        heartbeat('nlp-models','inference complete',**telemetry)
        return result

if __name__=='__main__':
    from .settings import log_setup
    log_setup()
    Models().infer(['The company reported higher profits.'])
