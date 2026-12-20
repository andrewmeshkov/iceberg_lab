from engine import catalog
from pathlib import Path
from statistics import median
from itertools import combinations
from collections import defaultdict
import csv,math
c=catalog()
t=c.load_table('bronze.jobs')
assert t.scan().count()==7347 and all(str(f.field_type)=='string' for f in t.schema().fields)
s=c.load_table('silver.java')
assert s.scan().count()==2078 and len(s.inspect.partitions())==3
gold=c.load_table('gold.stacks')
assert len(gold.snapshots())==2
sums=defaultdict(list)
for row in s.scan().to_arrow().to_pylist():
    for k in (1,2,3):
        for a in combinations(row['tags'],k):sums[a].append(row['net_rub'])
for n,sid in [(30,gold.snapshot_by_name('hw3').snapshot_id),(10,gold.current_snapshot().snapshot_id)]:
    rows=gold.scan(snapshot_id=sid).to_arrow().to_pylist()
    assert len(rows)==len(sums)==68458
    visible=0
    for row in rows:
        sal=sums[tuple(row['skills'])]
        valid=[x for x in sal if x is not None]
        assert len(sal)==row['vacancies'] and len(valid)==row['paid'] and row['threshold']==n
        if len(valid)>=n:
            assert abs(median(valid)-row['median_net'])<0.00501
            visible+=1
        else:assert row['median_net'] is None
    print(sid,n,len(rows),visible,'OK')
print('Bronze, Silver and both Gold snapshots verified.')

