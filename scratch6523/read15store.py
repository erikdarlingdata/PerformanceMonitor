import sys, glob
sys.path.insert(0, "C:/runner/labout/dd15")
import duckdb
print("KEEP: duckdb", duckdb.__version__)
files = sorted(glob.glob("C:/runner/labout/store6523/**/*.duckdb", recursive=True))
for f in files:
    name = f.replace("\\", "/").split("store6523/")[1]
    try:
        con = duckdb.connect(f, read_only=True)
        tables = [r[0] for r in con.sql("select table_name from information_schema.tables where table_schema='main' and table_type='BASE TABLE' order by 1").fetchall()]
        rows = 0
        nonempty = 0
        bad = 0
        for t in tables:
            try:
                n = con.sql('select count(*) from "%s"' % t).fetchone()[0]
                con.sql('select * from "%s"' % t).fetchall()
                rows += n
                nonempty += 1 if n > 0 else 0
            except Exception as e:
                bad += 1
                print("KEEP: FAIL", name, t, str(e).splitlines()[0][:150])
        print("KEEP: OPENED", name, "tables", len(tables), "nonempty", nonempty, "rows", rows, "failed reads", bad)
        con.close()
    except Exception as e:
        print("KEEP: OPEN FAILED", name, str(e).splitlines()[0][:250])
