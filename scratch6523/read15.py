import sys, glob
sys.path.insert(0, "C:/runner/labout/dd15")
import duckdb
print("duckdb", duckdb.__version__)
files = sorted(glob.glob("C:/runner/labout/pq6523/*.parquet"))
bad = 0
for f in files:
    try:
        n = duckdb.sql("select count(*) from read_parquet('%s')" % f).fetchone()[0]
        duckdb.sql("select * from read_parquet('%s')" % f).fetchall()
        if n < 2998:
            print("SHORT", f, n)
    except Exception as e:
        bad += 1
        print("FAIL", f, str(e).splitlines()[0])
try:
    n = duckdb.sql("select count(*) from read_parquet('C:/runner/labout/pq6523/*.merged.parquet', union_by_name=true)").fetchone()[0]
    print("union_by_name merged rows", n)
except Exception as e:
    print("FAIL union", str(e).splitlines()[0])
print("files", len(files), "failed", bad)
