
import sys, pathlib, json, random, time
sys.path.insert(0,str(pathlib.Path(__file__).parent/"src"))
from streamfeat import Pipeline
rng=random.Random(42); N=20000
events=[]
for i in range(N):
    acct=f"acct-{rng.randrange(500)}"; t=1_700_000_000+i*rng.uniform(0.5,3)
    amt=round(rng.lognormvariate(4.0,0.9),2)
    if i%3==0: events.append({"id":f"e{i}","acct":acct,"ts":t,"amt":amt,"schema_version":1})
    else: events.append({"event_id":f"e{i}","account_id":acct,"event_time":t,"amount":{"value":amt},"schema_version":2})
events.sort(key=lambda e:e.get("event_time",e.get("ts")))
# inject 5% duplicate deliveries + 200 contract violations
dup=[events[rng.randrange(N)] for _ in range(1000)]
bad=[{"event_id":f"bad{i}","account_id":"x","event_time":1_700_000_100,"amount":{"value":-1},"schema_version":2} for i in range(200)]
p=Pipeline(allowed_lateness_s=900); t0=time.perf_counter()
for i in range(0,N,1000): p.ingest_batch(events[i:i+1000])
p.ingest_batch(dup); p.ingest_batch(bad)
elapsed=time.perf_counter()-t0
replay_ok = p.feature_rows()==p.replay().feature_rows()
out=dict(events=N, duplicates_injected=1000, violations_injected=200, stats=p.stats,
         dlq=len(p.dlq_rows()), seconds=round(elapsed,2),
         events_per_second=round((N+1200)/elapsed), replay_equivalent=replay_ok)
pathlib.Path("results/results.json").write_text(json.dumps(out,indent=2))
print(json.dumps(out,indent=2))
