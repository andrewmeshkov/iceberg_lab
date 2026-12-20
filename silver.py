from engine import catalog,session
from pyspark.sql import functions as F,Window
from pyiceberg.partitioning import PartitionSpec,PartitionField
from pyiceberg.transforms import MonthTransform
import pyarrow as pa
from datetime import date
from pathlib import Path
C=F.col
def silver(s):
    c=catalog()
    allrows=s.sql('select * from lake.bronze.jobs')
    assert allrows.count()==7347 and all(t=='string' for _,t in allrows.dtypes)
    # Как в ДЗ3: при равных датах сохраняется первая строка по файлу и позиции.
    w=Window.partitionBy('id').orderBy(F.desc('created'),'source_file',C('source_row').cast('int'))
    unique=(allrows.withColumn('id',F.regexp_extract('url',r'vacancyId=(\d+)',1).try_cast('bigint'))
         .withColumn('seq',F.row_number().over(w)).where('seq=1'))
    print('unique',unique.count())
    java=unique.filter(F.lower('vacancy').rlike(r'(?U)\bjava\b'))
    x=(java.withColumn('day',F.substring('created',1,10).try_cast('date'))
       .withColumn('published',F.try_to_timestamp('created',F.lit("yyyy-MM-dd'T'HH:mm:ssZ")))
       .withColumn('lo',C('salary_from').try_cast('double'))
       .withColumn('hi',C('salary_to').try_cast('double'))
       .withColumn('test',C('has_test').try_cast('boolean'))
       .withColumn('tags',F.array_sort(F.array_distinct(F.filter(
           F.transform(F.split(F.coalesce('skills',F.lit('')),';'),lambda z:F.lower(F.trim(z))),lambda z:z!='')))))
    # Курс действует с даты ЦБ до следующей публикации. В рублях коэффициент равен 1.
    import pyarrow.csv as pcsv
    rates=s.createDataFrame(pcsv.read_csv('rates.csv'))
    x=(x.join(F.broadcast(rates.select(C('day').cast('date'),'currency',C('rate').cast('double'))),['day','currency'],'left')
       .withColumn('fx',F.when(C('currency')=='RUR',1.0).otherwise(C('rate')))
       .withColumn('offer',F.coalesce((C('lo')+C('hi'))/2,'lo','hi'))
       .withColumn('old_rub',F.when(C('currency')=='RUR',C('offer')))
       .withColumn('rub',C('offer')*C('fx')))
    desc=F.lower(F.regexp_replace('description',r'<[^>]+>',' '))
    gross=desc.rlike(r'(?U)(до\s+вычета|\bgross\b)')
    # В архиве отсутствует gross. Не трактуем технологию .NET как зарплатную отметку.
    net=desc.rlike(r'(?U)(на\s+руки|после\s+вычета|чистыми)')
    basis=(F.when(C('offer').isNull(),'missing').when(net & ~gross,'net_marker')
           .when(gross & ~net,'gross_marker').otherwise('assumed_gross'))
    annual=12*C('rub')
    # Сценарий 2021: резидент РФ, постоянная месячная ставка, без вычетов.
    tax=0.13*F.least(annual,F.lit(5000000.))+0.15*F.greatest(annual-5000000.,F.lit(0.))
    x=(x.withColumn('basis',basis).withColumn('net_calc',F.round(F.when(C('basis')=='net_marker',C('rub')).otherwise(C('rub')-tax/12),2)))
    checks={
        # Потеря ID или названия делает невозможными исключение дублей и отбор по Java.
        'required':C('id').isNotNull() & (F.length(F.trim('vacancy'))>0) & (F.length(F.trim('area'))>0),
        # Отсекаем невалидную дату, сдвиг часового пояса и невозможную публикацию после даты отчёта.
        'date':C('published').isNotNull() & (F.to_date('published')==C('day')) & (C('day')<=F.lit(date(2026,12,20))),
        # После разбора теги не должны быть пустыми или повторными, иначе завышаются частоты.
        'skills':(F.size('tags')==F.size(F.array_distinct('tags'))) & ~F.exists('tags',lambda z:(z=='') | (z!=F.lower(F.trim(z)))),
        # Непустую, но испорченную границу нельзя молча заменить второй стороной вилки.
        'parse':((C('salary_from')=='')|C('lo').isNotNull()) & ((C('salary_to')=='')|C('hi').isNotNull()),
        # Проверяем перепутанные границы и отрицательные суммы.
        'bounds':(C('lo').isNull()|(C('lo')>0)) & (C('hi').isNull()|(C('hi')>0)) & (C('lo').isNull()|C('hi').isNull()|(C('lo')<=C('hi'))),
        # Отсутствие курса не должно превратить доллары или евро в рубли.
        'rate':C('offer').isNull()|(C('fx').isNotNull()&(C('fx')>0)),
        # Ошибки в разрядности или периоде оплаты исключаем только из зарплатной части.
        'range':C('offer').isNull()|C('net_calc').between(10000.,2000000.)}
    for key,condition in checks.items():x=x.withColumn('ok_'+key,F.coalesce(condition,F.lit(False)))
    x=x.withColumn('net_rub',F.when(F.expr('ok_parse AND ok_bounds AND ok_rate AND ok_range'),C('net_calc')))
    x=x.select('id','vacancy','area','employer','experience','published','day','test','lo','hi','currency','fx','tags','old_rub','rub','basis','net_rub',*['ok_'+key for key in checks]).cache()
    flags=x.agg(*[F.count_if(~C('ok_'+key)).alias(key) for key in checks]).first().asDict()
    print('failed checks',flags)
    assert not any(flags[k] for k in ('required','date','skills'))
    assert x.count()==x.select('id').distinct().count()==2078
    x.groupBy('currency','basis').count().orderBy('currency','basis').show(30)
    x.groupBy(F.date_format('day','yyyy-MM').alias('month')).agg(F.count('*'),F.count('old_rub'),F.count('net_rub')).orderBy('month').show()
    a=x.toArrow()
    # Spark возвращает timestamp с локальной зоной, Iceberg хранит момент в UTC.
    a=a.set_column(a.schema.get_field_index('published'),'published',a['published'].cast(pa.timestamp('us',tz='UTC')))
    from pyiceberg.io.pyarrow import pyarrow_to_schema
    from pyiceberg.schema import assign_fresh_schema_ids
    from pyiceberg.io.pyarrow import _pyarrow_to_schema_without_ids
    schema=assign_fresh_schema_ids(_pyarrow_to_schema_without_ids(a.schema))
    part=PartitionSpec(PartitionField(source_id=schema.find_field('day').field_id,field_id=1000,transform=MonthTransform(),name='published_month'))
    t=c.load_table('silver.java') if c.table_exists('silver.java') else c.create_table('silver.java',schema=schema,partition_spec=part)
    assert t.current_snapshot() is None
    t.append(a)
    print(t.spec(),t.inspect.partitions().select(['partition','record_count']).to_pylist())
    x.unpersist()
if __name__=='__main__':
    s=session()
    try:silver(s)
    finally:s.stop()



