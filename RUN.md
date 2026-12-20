# Как запустить

Я использовал Python 3.13 и JDK 21. В JAVA_HOME нужно указать папку с JDK.

## Проверить готовые таблицы

Распакуй Iceberg_Java_Tables.zip в отдельную папку и открой в ней терминал. Внутри уже есть каталог SQLite и все три слоя Iceberg.

    python -m pip install -r requirements.txt
    python check_archive.py

Чтобы сравнить две версии через Spark SQL, выполни ещё две команды.

    python fetch_jars.py
    python compare.py

## Посчитать всё заново

Эти команды запускай из корня проекта в чистой копии, без catalog.db и warehouse.

    python -m pip install -r requirements.txt
    python fetch_jars.py
    python bronze.py
    python silver.py
    python gold.py
    python compare.py
    python check_archive.py

[Исходные CSV с вакансиями](https://www.kaggle.com/datasets/pavfedotov/heaadhunter-vacancies) скачивает bronze.py. Курсы валют уже есть в rates.csv.

В ref лежат результаты третьей лабы. В results/top1.csv, top2.csv и top3.csv можно сравнить частоты и зарплаты. Метка hw3 указывает на первую версию витрины с порогом 30. Зарплаты по правилам третьей лабы вынесены в отдельный столбец median_hw3_rebuilt.

В 525 объявлениях не было понятно, вычтен ли налог. В основном расчёте я считал, что он ещё не вычтен. В audit.sql проверил и второй вариант.

В старых логах Windows есть сообщение Access denied при завершении PySpark. Запросы к этому моменту уже выполнились. После распаковки архива я повторно проверил обе версии. Вывод сохранил в results/recheck.txt и results/spark_sql.txt.

Отчёт собирается командой xelatex main.tex из папки report.
