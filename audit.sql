SELECT count(*) AS raw_rows FROM lake.bronze.jobs;
SELECT date_format(day,'yyyy-MM') AS month, count(*) AS n,
 count(net_rub) AS paid, median(net_rub) AS estimated_net,
 median(CASE WHEN basis='assumed_gross' THEN round(rub,2) ELSE net_rub END) AS alternative_net
FROM lake.silver.java GROUP BY 1 ORDER BY 1;
SELECT count(*) AS n, count(net_rub) AS paid,
 median(old_rub) AS original_rur, median(net_rub) AS estimated_net,
 median(CASE WHEN basis='assumed_gross' THEN round(rub,2) ELSE net_rub END) AS alternative_net
FROM lake.silver.java;
SELECT committed_at, snapshot_id, parent_id, operation, summary['threshold'] AS threshold
FROM lake.gold.stacks.snapshots ORDER BY committed_at;
SELECT name,type,snapshot_id FROM lake.gold.stacks.refs ORDER BY name;
SELECT k,count(*) AS stacks, count(median_net) AS visible30
FROM lake.gold.stacks VERSION AS OF 'hw3' GROUP BY k ORDER BY k;
SELECT k,count(*) AS stacks, count(median_net) AS visible10
FROM lake.gold.stacks GROUP BY k ORDER BY k;
WITH earlier AS (SELECT * FROM lake.gold.stacks VERSION AS OF 'hw3')
SELECT a.k,count(*) AS matched,
 count_if(a.vacancies<>b.vacancies OR a.paid<>b.paid) AS count_diff,
 count_if(a.median_net IS NULL AND b.median_net IS NOT NULL) AS added,
 count_if(a.median_net IS NOT NULL AND NOT (a.median_net <=> b.median_net)) AS changed
FROM earlier a JOIN lake.gold.stacks b ON a.skills=b.skills
GROUP BY a.k ORDER BY a.k;
SELECT k,skills,vacancies,paid,median_net FROM
 (SELECT *, row_number() OVER (PARTITION BY k ORDER BY vacancies DESC,skills ASC) AS rn
 FROM lake.gold.stacks) v WHERE rn<=10 ORDER BY k,rn;
