from pathlib import Path
import os,sys
def session():
    os.environ.setdefault('SPARK_LOCAL_IP','127.0.0.1')
    os.environ['PYSPARK_PYTHON']=sys.executable
    from pyspark.sql import SparkSession
    return (SparkSession.builder.master('local[3]').appName('HH-Java-Iceberg')
        .config('spark.driver.extraClassPath',os.pathsep.join(str(p) for p in Path('.').glob('*.jar')))
        .config('spark.ui.enabled','false').config('spark.sql.shuffle.partitions','6')
        .config('spark.sql.session.timeZone','Europe/Moscow')
        .config('spark.sql.catalog.lake','org.apache.iceberg.spark.SparkCatalog')
        .config('spark.sql.catalog.lake.type','jdbc')
        .config('spark.sql.catalog.lake.uri','jdbc:sqlite:catalog.db')
        .config('spark.sql.catalog.lake.warehouse','warehouse')
        .config('spark.sql.catalog.lake.cache-enabled','false')
        .config('spark.sql.catalog.lake.jdbc.schema-version','V1')
        .config('spark.sql.catalog.lake.jdbc.init-catalog-tables','false')
        .config('spark.sql.catalog.lake.io-impl','org.apache.iceberg.hadoop.HadoopFileIO')
        .config('spark.sql.extensions','org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions')
        .getOrCreate())
def catalog():
    from pyiceberg.catalog.sql import SqlCatalog
    return SqlCatalog('lake',uri='sqlite:///catalog.db',warehouse='warehouse')
