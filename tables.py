import csv
from pathlib import Path
pretty={'java':'Java','spring framework':'Spring Framework','sql':'SQL','git':'Git','postgresql':'PostgreSQL','hibernate orm':'Hibernate ORM','ооп':'ООП','apache maven':'Apache Maven','java se':'Java SE','kotlin':'Kotlin'}
def money(x):return f'{float(x):,.2f}'.removesuffix('.00').replace(',','~').replace('.',',')
with open('report/tables.tex','w',encoding='utf8') as f:
 for k,h in enumerate(['Отдельные навыки','Пары навыков','Тройки навыков'],1):
    print(r'\tbl{'+h+r'}',file=f)
    print(r"""{\small\renewcommand{\arraystretch}{1.01}
\begin{tabular*}{.99\linewidth}{@{\extracolsep{\fill}}lrrrr@{}}
\toprule
Состав & ДЗ 3 & Gold & Зарплат & Медиана, руб.\\\midrule""",file=f)
    for x in csv.DictReader(open('results/top%d.csv'%k,encoding='utf-8-sig')):
        title=', '.join(pretty[i] for i in x['skills'].split(' + '))
        print(' & '.join([title,x['count_hw3'],x['count_gold'],x['paid_net'],money(x['current_10'])])+r'\\',file=f)
    print(r'\bottomrule\end{tabular*}}\par',file=f)

