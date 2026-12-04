import random, itertools, sys
random.seed(int(sys.argv[1]) if len(sys.argv)>1 else 7)
preds_a = ["a1.v > 15","a1.v IS NULL","a1.g = 2","a1.g IS NOT NULL","a1.k < 5","a1.w = 'p'","a1.v IS NOT DISTINCT FROM 10","a1.v IS DISTINCT FROM 20","NOT (a1.v < 20)","a1.v BETWEEN 10 AND 40","a1.k IN (1,3,5)","a1.w LIKE 'p%'"]
preds_b = ["b1.v > 150","b1.v IS NULL","b1.g = 2","b1.k < 4","b1.g IS NOT NULL"]
aggs = ["count(*)","count(a1.v)","sum(a1.v)","min(a1.v)","max(a1.v)","avg(a1.v)","count(DISTINCT a1.g)"]
joins = ["JOIN b1 ON a1.g = b1.g","LEFT JOIN b1 ON a1.g = b1.g","JOIN b1 ON a1.g = b1.g AND b1.v > 100","LEFT JOIN b1 ON a1.k = b1.k"]
subq = [
 "a1.g IN (SELECT g FROM b1)",
 "a1.g NOT IN (SELECT g FROM b1)",
 "a1.g NOT IN (SELECT g FROM b1 WHERE g IS NOT NULL)",
 "EXISTS (SELECT 1 FROM b1 WHERE b1.g = a1.g)",
 "NOT EXISTS (SELECT 1 FROM b1 WHERE b1.g = a1.g)",
 "a1.v = (SELECT max(v) FROM b1 WHERE b1.g = a1.g)",
 "(SELECT count(*) FROM b1 WHERE b1.g = a1.g) > 1",
 "a1.v > (SELECT avg(v) FROM b1)",
 "EXISTS (SELECT 1 FROM b1 WHERE b1.v > a1.v)",
]
sel_sub = [
 "(SELECT count(*) FROM b1 WHERE b1.g = a1.g)",
 "(SELECT max(v) FROM b1 WHERE b1.g = a1.g)",
 "a1.g IN (SELECT g FROM b1)",
 "EXISTS (SELECT 1 FROM b1 WHERE b1.g = a1.g)",
 "CASE WHEN a1.g IN (SELECT g FROM b1) THEN 1 ELSE 0 END",
 "(SELECT v FROM b1 WHERE b1.k = a1.k)",
]
wins = [
 "row_number() OVER (ORDER BY a1.k)",
 "rank() OVER (PARTITION BY a1.g ORDER BY a1.k)",
 "dense_rank() OVER (PARTITION BY a1.g ORDER BY a1.k)",
 "sum(a1.v) OVER (PARTITION BY a1.g)",
 "sum(a1.v) OVER (ORDER BY a1.k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)",
 "count(*) OVER (PARTITION BY a1.g ORDER BY a1.k)",
 "lag(a1.v) OVER (ORDER BY a1.k)",
 "lead(a1.v, 1) OVER (PARTITION BY a1.g ORDER BY a1.k)",
 "first_value(a1.v) OVER (PARTITION BY a1.g ORDER BY a1.k)",
 "last_value(a1.v) OVER (PARTITION BY a1.g ORDER BY a1.k)",
 "avg(a1.v) OVER (PARTITION BY a1.g ORDER BY a1.k ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
]
setops = ["UNION","UNION ALL","INTERSECT","EXCEPT"]
out=[]
for i in range(90):
    kind = random.choice(["simple","agg","join","sub","selsub","win","setop","cte","derived","nested"])
    if kind=="simple":
        out.append(f"SELECT a1.k, a1.v FROM a1 WHERE {random.choice(preds_a)} AND {random.choice(preds_a)}")
    elif kind=="agg":
        out.append(f"SELECT a1.g, {random.choice(aggs)}, {random.choice(aggs)} FROM a1 WHERE {random.choice(preds_a)} GROUP BY a1.g")
    elif kind=="join":
        out.append(f"SELECT a1.k, b1.v FROM a1 {random.choice(joins)} WHERE {random.choice(preds_a)}")
    elif kind=="sub":
        out.append(f"SELECT a1.k FROM a1 WHERE {random.choice(subq)}")
    elif kind=="selsub":
        out.append(f"SELECT a1.k, {random.choice(sel_sub)} FROM a1")
    elif kind=="win":
        out.append(f"SELECT a1.k, {random.choice(wins)}, {random.choice(wins)} FROM a1")
    elif kind=="setop":
        op=random.choice(setops)
        out.append(f"SELECT g, v FROM a1 {op} SELECT g, v FROM b1")
    elif kind=="cte":
        out.append(f"WITH c AS (SELECT k, g, v FROM a1 WHERE {random.choice(preds_a).replace('a1.','')}) SELECT c1.k, c2.v FROM c c1 JOIN c c2 ON c1.g = c2.g WHERE c1.k < c2.k")
    elif kind=="derived":
        out.append(f"SELECT d.g, count(*) FROM (SELECT g, v FROM a1 WHERE {random.choice(preds_a)}) d GROUP BY d.g")
    else:
        out.append(f"SELECT a1.g, {random.choice(aggs)} FROM a1 {random.choice(joins)} WHERE {random.choice(preds_a)} GROUP BY a1.g HAVING count(*) > 1")
print("\n".join(dict.fromkeys(out)))
