from pathlib import Path
import requests,xml.etree.ElementTree as ET
import datetime as dt,csv
def get(curr,id):
    url='https://www.cbr.ru/scripts/XML_dynamic.asp?date_req1=01/06/2021&date_req2=05/08/2021&VAL_NM_RQ='+id
    r=requests.get(url,timeout=30)
    r.raise_for_status()
    root=ET.fromstring(r.content)
    records={dt.datetime.strptime(x.attrib['Date'],'%d.%m.%Y').date():float(x.findtext('Value').replace(',','.'))/int(x.findtext('Nominal')) for x in root}
    assert len(records)>40
    print(curr,len(records),min(records),max(records))
    return records
data={c:get(c,i) for c,i in [('USD','R01235'),('EUR','R01239')]}
with open('rates.csv','w',encoding='utf8',newline='') as f:
    w=csv.writer(f)
    w.writerow(['day','currency','rate','effective'])
    for i in range(50):
        d=dt.date(2021,6,20)+dt.timedelta(days=i)
        for c,r in data.items():
            effective=max(x for x in r if x<=d)
            w.writerow([d,c,r[effective],effective])
