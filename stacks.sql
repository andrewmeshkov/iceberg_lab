WITH a AS (
  SELECT id, tags, net_rub, old_rub, i, x
  FROM lake.silver.java LATERAL VIEW posexplode(tags) s AS i,x
), b AS (
  SELECT id,tags,net_rub,old_rub,i,x,j,y
  FROM a LATERAL VIEW posexplode(tags) t AS j,y WHERE i<j
), stacks AS (
  SELECT array(x) AS skills,net_rub,old_rub FROM a
  UNION ALL SELECT array(x,y),net_rub,old_rub FROM b
  UNION ALL SELECT array(x,y,z),net_rub,old_rub FROM b
    LATERAL VIEW posexplode(tags) u AS k,z WHERE j<k
)
SELECT size(skills) AS k, skills, count(*) AS vacancies,
       count(net_rub) AS paid, round(median(net_rub),2) AS net_mid,
       count(old_rub) AS old_paid, median(old_rub) AS old_mid
FROM stacks GROUP BY skills
