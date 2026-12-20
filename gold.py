from engine import catalog,session
from pathlib import Path
import pyarrow as pa, csv,json,hashlib
from pyspark.sql import functions as F
from pyiceberg.io.pyarrow import _dataframe_to_data_files
out=Path('results')
def reference(a):
    rows=a.to_pylist()
    assert len(rows)==68458
    for k in (1,2,3):
        part=sorted([x for x in rows if x['k']==k],key=lambda x:(-x['vacancies'],x['skills']))
        with open(f'ref/top{k}.csv',encoding='utf-8-sig') as f:
            expected=[(x[:-1],int(x[-1])) for x in list(csv.reader(f))[1:]]
        got=[(x['skills'],x['vacancies']) for x in part]
        print('k',k,'unique',len(part),'frequency',sum(n for _,n in got),'top10_equal',expected[:10]==got[:10],'all_equal',expected==got)
        assert expected==got
        if k>1:
            prev={x['stack']:x for x in csv.DictReader(open(f'ref/pay{k}.csv',encoding='utf-8-sig'))}
            valid=[x for x in part if x['old_paid']>=5]
            assert len(prev)==len(valid)
            for x in valid:
                p=prev[' + '.join(x['skills'])]
                assert float(p['median'])==x['old_mid'] and int(p['paid'])==x['old_paid']
            print('HW3 pay rows matched',len(valid))
        with (out/f'top{k}.csv').open('w',encoding='utf-8-sig',newline='') as f:
            w=csv.writer(f)
            w.writerow(['skills','count_hw3','count_gold','paid_hw3','median_hw3_rebuilt','paid_net','hw3_tag_30','current_10'])
            for x,(_,n) in zip(part[:10],expected):
                w.writerow([' + '.join(x['skills']),n,x['vacancies'],x['old_paid'],x['old_mid'],x['paid'],x['net_mid'] if x['paid']>=30 else None,x['net_mid'] if x['paid']>=10 else None])

def gold(s):
    c=catalog()
    stats=s.sql(Path('stacks.sql').read_text('utf-8-sig')).cache()
    reference(stats.toArrow())
    def version(n):
        return stats.select('k','skills','vacancies','paid',
            F.when(F.col('paid')>=n,F.col('net_mid')).alias('median_net'),F.lit(n).alias('threshold')).toArrow()
    old=version(30)
    t=c.create_table('gold.stacks',schema=old.schema)
    t.append(old,snapshot_properties={'threshold':'30'})
    sid=t.current_snapshot().snapshot_id
    t.manage_snapshots().create_tag(sid,'hw3').commit()
    new=version(10)
    # Одна атомарная замена файлов без промежуточного пустого снимка.
    removed=[x.file for x in t.scan().plan_files()]
    with t.transaction() as tx:
        with tx.update_snapshot(snapshot_properties={'threshold':'10'}).overwrite() as op:
            for file in removed:op.delete_data_file(file)
            for file in _dataframe_to_data_files(table_metadata=tx.table_metadata,df=new,io=t.io,write_uuid=op.commit_uuid):
                op.append_data_file(file)
    t.refresh()
    assert t.snapshot_by_name('hw3').snapshot_id==sid
    assert len(t.snapshots())==2
    print('hw3',sid,'main',t.current_snapshot().snapshot_id)
    stats.unpersist()
if __name__=='__main__':
    s=session()
    try:gold(s)
    finally:s.stop()

