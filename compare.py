from engine import catalog,session
from pathlib import Path
import pyarrow as pa,pyarrow.compute as pc,csv,json
def verify():
    c=catalog()
    for name in ['bronze.jobs','silver.java','gold.stacks']:
        t=c.load_table(name)
        print(name,t.scan().count(),t.metadata_location)
        assert all(f.file.file_format.value=='PARQUET' for f in t.scan().plan_files())
    prev=t.snapshot_by_name('hw3')
    assert prev and len(t.snapshots())==2
    for snap in t.snapshots():print('snapshot',snap.snapshot_id,'parent',snap.parent_snapshot_id,'operation',snap.summary.operation.value)
    old=t.scan(snapshot_id=prev.snapshot_id).to_arrow()
    new=t.scan().to_arrow()
    def index(tab,n):
        data={}
        for x in tab.to_pylist():
            assert x['threshold']==n and ((x['median_net'] is not None)==(x['paid']>=n))
            data[tuple(x['skills'])]=(x['vacancies'],x['paid'],x['median_net'])
        assert len(data)==tab.num_rows==68458
        return data
    a,b=index(old,30),index(new,10)
    assert a.keys()==b.keys()
    assert all(v[:2]==b[k][:2] and (v[2] is None or v==b[k]) for k,v in a.items())
    print('stable keys, counts and published medians: OK')
    for n in range(1,4):
        keys=[key for key in a if len(key)==n]
        added=[k for k in keys if a[k][2] is None and b[k][2] is not None]
        print(n,len(keys),sum(a[k][2] is not None for k in keys),sum(b[k][2] is not None for k in keys),len(added))
        for k in sorted(added,key=lambda k:(-a[k][0],k))[:3]:print(k,b[k])
    return len([k for k in a if a[k]!=b[k]])
def sql(s):
    queries=Path('audit.sql').read_text('utf-8-sig').split(';')
    for q in queries:
        if q.strip():
            print(q.strip())
            s.sql(q).show(50,truncate=False)
if __name__=='__main__':
    print('new medians',verify())
    s=session()
    try:sql(s)
    finally:s.stop()

