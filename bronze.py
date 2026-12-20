from pathlib import Path
import requests,zipfile,io,csv,hashlib
import pyarrow as pa
from engine import catalog
def bronze():
    src=Path('hh3.zip')
    if not src.exists():
        r=requests.get('https://www.kaggle.com/api/v1/datasets/download/pavfedotov/heaadhunter-vacancies',timeout=120)
        r.raise_for_status()
        src.write_bytes(r.content)
    digest=hashlib.sha256(src.read_bytes()).hexdigest()
    assert digest=='d6594783d3d9251f7edc285e54416028b933993a22ac5d40d3e8f2832c5c04fa'
    print('source sha256',digest)
    rows=[]
    with zipfile.ZipFile(src) as z:
        for name in sorted(z.namelist()):
            reader=csv.DictReader(io.TextIOWrapper(z.open(name),encoding='utf-8-sig',newline=''))
            batch=[dict(r,source_file=name,source_row=str(i)) for i,r in enumerate(reader,1)]
            print(name,len(batch))
            rows.extend(batch)
    assert len(rows)==7347
    data=pa.Table.from_pylist(rows)
    assert all(pa.types.is_string(f.type) for f in data.schema)
    c=catalog()
    for ns in ('bronze','silver','gold'):c.create_namespace_if_not_exists(ns)
    if c.table_exists('bronze.jobs'):raise RuntimeError('Use a clean project directory')
    t=c.create_table('bronze.jobs',schema=data.schema)
    t.append(data)
    print(t.metadata_location,t.scan().count(),data.column_names)
if __name__=='__main__':bronze()

