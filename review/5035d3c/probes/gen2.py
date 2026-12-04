import random, sys
random.seed(int(sys.argv[1]))
pa=["a1.v > 15","a1.v IS NULL","a1.g = 2","a1.g IS NOT NULL","a1.k < 5","a1.w = 'p'","a1.v BETWEEN 10 AND 40","a1.k IN (1,3,5)","a1.v IS DISTINCT FROM 20"]
inner=["b1.g = a1.g","b1.v > a1.v","b1.k = a1.k","b1.g IS NOT DISTINCT FROM a1.g","b1.v < a1.v OR b1.v IS NULL"]
agg=["count(*)","sum(b1.v)","max(b1.v)","min(b1.v)","avg(b1.v)","count(b1.v)","count(DISTINCT b1.g)"]
out=[]
for i in range(140):
    t=random.randrange(10)
    p=random.choice(pa); ic=random.choice(inner); ag=random.choice(agg)
    if t==0:
        out.append(f"SELECT a1.k, (SELECT {ag} FROM b1 WHERE {ic}) FROM a1 WHERE {p}")
    elif t==1:
        out.append(f"SELECT a1.k FROM a1 WHERE EXISTS (SELECT 1 FROM b1 WHERE {ic}) AND {p}")
    elif t==2:
        out.append(f"SELECT a1.k FROM a1 WHERE NOT EXISTS (SELECT 1 FROM b1 WHERE {ic})")
    elif t==3:
        out.append(f"SELECT a1.k FROM a1 WHERE a1.g IN (SELECT b1.g FROM b1 WHERE {ic})")
    elif t==4:
        out.append(f"SELECT a1.k FROM a1 WHERE a1.g NOT IN (SELECT b1.g FROM b1 WHERE {ic})")
    elif t==5:
        out.append(f"SELECT a1.g, {ag.replace('b1.','a1.')} FROM a1 GROUP BY a1.g HAVING {ag.replace('b1.','a1.')} IS NOT NULL")
    elif t==6:
        out.append(f"SELECT x.g, count(*) FROM (SELECT g, v FROM a1 WHERE {p} UNION ALL SELECT g, v FROM b1) x GROUP BY x.g")
    elif t==7:
        out.append(f"SELECT a1.k, sum(a1.v) OVER (PARTITION BY a1.g ORDER BY a1.k ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM a1 WHERE {p}")
    elif t==8:
        out.append(f"WITH c AS (SELECT g, v, k FROM a1 WHERE {p}) SELECT c.g, count(*) FROM c JOIN b1 ON c.g = b1.g GROUP BY c.g")
    else:
        out.append(f"SELECT a1.k, (SELECT {ag} FROM b1 WHERE {ic}) FROM a1 WHERE EXISTS (SELECT 1 FROM b1 WHERE {ic})")
print("\n".join(dict.fromkeys(out)))
