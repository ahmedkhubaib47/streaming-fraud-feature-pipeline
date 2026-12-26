
import sys, pathlib, random
sys.path.insert(0,str(pathlib.Path(__file__).parents[1]/"src"))
from streamfeat import Pipeline
def ev(i,t,amt=100.0,acct="a1",v=2):
    return ({"event_id":f"e{i}","account_id":acct,"event_time":t,"amount":{"value":amt},"schema_version":2}
            if v==2 else {"id":f"e{i}","acct":acct,"ts":t,"amt":amt,"schema_version":1})
def test_exactly_once_duplicates():
    p=Pipeline(); batch=[ev(i,1000+i*60) for i in range(50)]
    p.ingest_batch(batch); p.ingest_batch(batch); p.ingest_batch(batch[:10])
    assert p.stats["accepted"]==50 and p.stats["duplicates"]==60
    assert len(p.feature_rows())==50
def test_schema_evolution_mixed():
    p=Pipeline(); p.ingest_batch([ev(1,1000,v=1),ev(2,1060,v=2)])
    assert p.stats["accepted"]==2
def test_contract_violations_dlq():
    p=Pipeline(); p.ingest_batch([ev(1,1000,amt=-5),{"schema_version":9},ev(2,1060)])
    assert p.stats["contract_violations"]==2 and len(p.dlq_rows())==2
def test_late_beyond_watermark_dlq():
    p=Pipeline(allowed_lateness_s=900); p.ingest_batch([ev(1,100000)])
    p.ingest_batch([ev(2,100000-901),ev(3,100000-899)])
    assert p.stats["late"]==1 and p.stats["accepted"]==2
def test_velocity_windows_point_in_time():
    p=Pipeline(); p.ingest_batch([ev(i,1000+i*600,amt=10) for i in range(7)])
    last=p.feature_rows()[-1]; assert last[3]==6 and abs(last[4]-60)<1e-9  # trailing 1h excl. exactly-3600s-old
def test_no_future_leakage():
    p=Pipeline(); p.ingest_batch([ev(i,1000+i*60,amt=10) for i in range(10)]+[ev(99,1600,amt=100000)])
    rows={r[0]:r for r in p.feature_rows()}
    assert rows["e0"][3]==1  # first event sees only itself
def test_replay_equivalence_with_duplicates_and_late_allowed():
    rng=random.Random(42); events=[ev(i,1000+i*137,amt=rng.uniform(5,500),acct=f"a{i%7}") for i in range(300)]
    shuffled=events[:]; rng.shuffle(shuffled)
    p=Pipeline(allowed_lateness_s=10**9); p.ingest_batch(shuffled); p.ingest_batch(shuffled[:50])
    assert p.feature_rows()==p.replay().feature_rows()
def test_batch_atomicity_on_error():
    p=Pipeline()
    class Boom(dict):
        def get(self,*a,**k): raise RuntimeError("boom")
    try: p.ingest_batch([ev(1,1000),Boom()])
    except RuntimeError: pass
    assert p.conn.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0]==0
