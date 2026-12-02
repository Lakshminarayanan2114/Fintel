import json
import os
from .settings import DATA, now

def heartbeat(service,status,**details):
    path=DATA/(service+'.health.json')
    temporary=path.with_suffix('.tmp')
    temporary.write_text(json.dumps(dict(service=service,status=status,updated_at=now().isoformat(),pid=os.getpid(),**details),default=str))
    temporary.replace(path)

def lag_from_progress(progress):
    try:
        src=progress['sources'][0]
        end=src['endOffset']
        latest=src['latestOffset']
        if isinstance(end,str): end=json.loads(end)
        if isinstance(latest,str): latest=json.loads(latest)
        return sum(max(0,int(v)-int(end.get(topic,{}).get(part,0))) for topic,parts in latest.items() for part,v in parts.items())
    except (KeyError,ValueError,TypeError,AttributeError):
        return None
