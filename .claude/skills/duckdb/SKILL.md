---
name: duckdb
description: Query the Lite app's DuckDB database read-only while Lite is closed (a running Lite holds the file, so use its MCP tools then)
argument-hint: [SQL query or description of what to look up]
disable-model-invocation: false
---

# Query Lite's DuckDB Database

Safely query the PerformanceMonitor Lite DuckDB database using Python. This skill exists because DuckDB only allows one read-write connection at a time. A running Lite holds `monitor.duckdb` open, and DuckDB then refuses every other process, read-only included (the error reads "File is already open in ...PerformanceMonitorLite.exe (PID n)"). So this skill works only while Lite is closed. While Lite runs, read collected data through Lite's MCP tools, or close Lite first.

## Database Location

The store lives at:
```
%LOCALAPPDATA%\PerformanceMonitorLite-Data\monitor.duckdb
```
Lite 3.3.0 and earlier kept it at the path below, and the file moves to the path above only when a newer build first runs. Check the path above first, and fall back to this one when it does not exist:
```
%LOCALAPPDATA%\PerformanceMonitorLite\monitor.duckdb
```

## How to Query

Use Python with the `duckdb` module, always with this pattern:

```python
python -c "
import duckdb, os
la = os.environ['LOCALAPPDATA']
p = la + '/PerformanceMonitorLite-Data/monitor.duckdb'
if not os.path.exists(p):
    p = la + '/PerformanceMonitorLite/monitor.duckdb'
con = duckdb.connect(p, read_only=True)
result = con.execute('YOUR SQL HERE').fetchall()
for row in result:
    print(row)
con.close()
"
```

## Rules

1. **Pass `read_only=True` to `duckdb.connect()`.** The default is read-write. A read-write open can change the file. While any reader holds the file, Lite cannot open its store, so close the connection as soon as the query ends.
2. **Use forward slashes** in the path (Python on Windows handles this fine)
3. **Close the connection** when done, so no read lock is left dangling
4. **Use Python** with its `duckdb` module
