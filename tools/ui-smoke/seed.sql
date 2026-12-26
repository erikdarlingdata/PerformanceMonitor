-- Seed for the web UI smoke check (#5701). Run with psql AFTER the service has started against the throwaway store
-- (it migrates the store and seeds config.config_monitored_servers from darling.ui-smoke.json).
--
--   psql -h 127.0.0.1 -p <port> -U darling -d darling -v ON_ERROR_STOP=1 -f seed.sql
--
-- Rules, so the assertions in pages.json can be exact:
--   * Every time is relative to ONE anchor: the store's own clock in UTC, cut to the minute, or the psql variable `anchor` when the
--     caller sets it (-v anchor=...; run-ui-smoke.ps1 does, so the screenshot step knows it, #5744). Nothing is dated.
--   * Every count is fixed: the same rows on every run, whatever the minute.
--   * The targets are the servers the config registers: "ui-sql" (SQL Server), "ui-pg" (PostgreSQL), a long-name SQL
--     Server (#7479), "ui-down-sql" (#7590), "ui-cloud-pg" (Aurora PostgreSQL) and "ui-cloud-sql" (SQL Server on Amazon RDS), all at an
--     address nothing listens on, so the service never collects and never overwrites what is seeded here. It does store each
--     failed connect on the registry row (connect_down_since and two more columns, #7590), which would turn every other
--     card Offline and overwrite the error of ui-down-sql: a trigger at the end of this file keeps those three columns as seeded.
--   * To cover another table, add one more section below, in the same shape, and name what it feeds. Keep the
--     collection_id / log_id ranges apart (the ranges are listed in each section) so rows never collide.
--
-- Seeded (SQL Server target "ui-sql", 6 hours back, one row a minute unless said otherwise):
--   cpu_utilization_stats 360 | memory_stats 360 | wait_stats 4 types x 360 | file_io_stats 2 files x 360
--   query_stats 12 queries (3 databases x 4) x 36 collections (every 10 minutes), plus (#7479) 2 queries in a 77-character database name x 36, and 300 queries in
--   BulkDb x 1 collection (a grid of several hundred rows) | server_properties 1
--   database_size_stats 4 databases x 2 files, newest minute (the fourth has a 77-character name, #7479) | collection_log 5 collectors x 72 (every 5 minutes), all success
--   blocked_process_reports 2 | deadlocks 1 | analysis_findings 2 | config_alert_log 1 (metric 'High CPU', the name #/triage resolves)
--   ag_replica_states 2 (one group, SalesAG: UISQL01 primary, UISQL02 secondary) | ag_database_replica_states 4 (2 databases x 2 replicas), newest minute
-- Seeded (PostgreSQL target "ui-pg"):
--   pg_database_stats 2 databases x 360 | pg_wait_stats 3 events x 360 | pg_statement_stats 6 queries x 36 (every 10 minutes)
--   pg_statement_text 6 | collection_log 3 collectors x 72
-- Seeded (the unreachable SQL Server "ui-down-sql", #7590): a stored failed connect (down 3 hours, retry in 4 minutes) over one cpu_utilization_stats row and one
--   collection_log row from 3 hours back (the last collection before the outage), so the card reads Offline with its last values
-- Seeded (the long-name SQL Server): collection_log 1 (cpu_utilization_stats at the anchor, #7569), so its card reads stale
--   like the other two and not Offline
--   plus (#8841) cpu_scheduler_stats 1 (24 runnable tasks) and identity_capacity 1 scan (an int identity at 82 percent used), for the fleet card's Threads reason and Identity capacity tile
-- Seeded (#13365, the two cloud servers): 7 events, 8 metrics x 2 and 2 hourly snapshots each, under a short CPU history, for the panels fed by the provider

\set ON_ERROR_STOP on
-- The anchor, as UTC text. Set by the caller (-v anchor='2026-01-01 12:00:00'), else taken once here, from the store's clock.
\if :{?anchor}
\else
SELECT to_char(date_trunc('minute', now() AT TIME ZONE 'UTC'), 'YYYY-MM-DD HH24:MI:SS') AS anchor
\gset
\endif
BEGIN;
-- A rerun against a seeded store: the freeze trigger (end of this file) would hold the connect columns at the earlier values.
DROP TRIGGER IF EXISTS ui_smoke_freeze_connect_state ON collect.servers;

-- The registry row the config seed made. server_name in every collect table is the STORAGE name (the host, for a SQL
-- Server entry without a database), the name in the sidebar and the URL is the config name "ui-sql".
SELECT server_id AS sid, host AS sname
FROM config.config_monitored_servers
WHERE name = 'ui-sql'
\gset

-- The observed-registry row (the service writes it on a first connect, which never happens here).
INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_engine_edition, sql_major_version, engine_kind, created_date, modified_date)
VALUES (:sid, :'sname', 'ui-sql', TRUE, 3, 16, 'sqlserver',
        (:'anchor'::timestamp) - interval '7 days', :'anchor'::timestamp)
ON CONFLICT (server_id) DO UPDATE SET
    server_name = EXCLUDED.server_name, display_name = EXCLUDED.display_name, is_enabled = TRUE,
    sql_engine_edition = 3, sql_major_version = 16, engine_kind = 'sqlserver', modified_date = EXCLUDED.modified_date;

-- A third SQL Server with a 70-character name (#7479), so the sidebar, the fleet card and the page header have a long name to lay out. It
-- has an observed-registry row and one collection_log row (below, #7569): like the other two it is at an address nothing listens on.
SELECT server_id AS lsid, host AS lname
FROM config.config_monitored_servers
WHERE name = 'ui-long-name-sql-server-production-east-region-cluster-demo-01-primary'
\gset
INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_engine_edition, sql_major_version, engine_kind, created_date, modified_date)
VALUES (:lsid, :'lname', 'ui-long-name-sql-server-production-east-region-cluster-demo-01-primary', TRUE, 3, 16, 'sqlserver',
        (:'anchor'::timestamp) - interval '7 days', :'anchor'::timestamp)
ON CONFLICT (server_id) DO UPDATE SET
    server_name = EXCLUDED.server_name, display_name = EXCLUDED.display_name, is_enabled = TRUE,
    sql_engine_edition = 3, sql_major_version = 16, engine_kind = 'sqlserver', modified_date = EXCLUDED.modified_date;

-- A fourth SQL Server, seeded as unreachable (#7590): the registry row carries a stored failed connect, the way the service writes one when a
-- connect fails. It reads Offline with "Server unreachable since ...", greyed last-known tiles and a Server Connection panel on Collection Health.
-- Its last collection (one cpu_utilization_stats row, collection_id 6100000, and one collection_log row, log_id 8900001) is 3 hours back,
-- the moment the outage began.
SELECT server_id AS dsid, host AS dname
FROM config.config_monitored_servers
WHERE name = 'ui-down-sql'
\gset
INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_engine_edition, sql_major_version, engine_kind, created_date, modified_date,
    connect_down_since, last_connect_error, next_connect_attempt)
VALUES (:dsid, :'dname', 'ui-down-sql', TRUE, 3, 16, 'sqlserver',
        (:'anchor'::timestamp) - interval '7 days', :'anchor'::timestamp,
        (:'anchor'::timestamp) - interval '3 hours', 'Login failed for user ''pm_monitor''. Reason: Password did not match that for the login provided.',
        (:'anchor'::timestamp) + interval '4 minutes')
ON CONFLICT (server_id) DO UPDATE SET
    server_name = EXCLUDED.server_name, display_name = EXCLUDED.display_name, is_enabled = TRUE,
    sql_engine_edition = 3, sql_major_version = 16, engine_kind = 'sqlserver', modified_date = EXCLUDED.modified_date,
    connect_down_since = EXCLUDED.connect_down_since, last_connect_error = EXCLUDED.last_connect_error, next_connect_attempt = EXCLUDED.next_connect_attempt;

INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization, sample_time_utc)
VALUES (6100000, (:'anchor'::timestamp) - interval '3 hours', :dsid, :'dname', (:'anchor'::timestamp) - interval '3 hours', 38, 6, (:'anchor'::timestamp) - interval '3 hours');
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES (8900001, :dsid, :'dname', 'cpu_utilization_stats', (:'anchor'::timestamp) - interval '3 hours', 120, 'SUCCESS', 1);

-- The minutes: m = 0 is the current minute, m = 359 is six hours earlier.
CREATE TEMP TABLE ui_minutes ON COMMIT DROP AS
SELECT m, :'anchor'::timestamp - make_interval(mins => m) AS t
FROM generate_series(0, 359) AS m;

-- cpu_utilization_stats: Overview and CPU tabs. collection_id 1000000 + m.
INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization, sample_time_utc)
SELECT 1000000 + m, t, :sid, :'sname', t, 20 + (m % 30), 5 + (m % 3), t
FROM ui_minutes;

-- memory_stats: Overview and Memory tabs. collection_id 2000000 + m.
INSERT INTO collect.memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, available_physical_memory_mb,
    total_page_file_mb, available_page_file_mb, system_memory_state, sql_memory_model, target_server_memory_mb, total_server_memory_mb,
    buffer_pool_mb, plan_cache_mb, max_workers_count, current_workers_count)
SELECT 2000000 + m, t, :sid, :'sname', 32768, 6000 + (m % 40) * 50, 40960, 30000, 'Available physical memory is high', 'CONVENTIONAL',
       28672, 24000 + (360 - m) * 5, 18000, 1200 + (m % 20), 512, 80 + (m % 10)
FROM ui_minutes;

-- wait_stats: Overview and Wait Stats tabs. Four types, cumulative counters plus the per-interval deltas the reads use.
-- collection_id 3000000 + 1000 * type + m.
INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, waiting_tasks_count, wait_time_ms, signal_wait_time_ms,
    delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms, sample_interval_seconds)
SELECT 3000000 + 1000 * w.n + m.m, m.t, :sid, :'sname', w.wait_type,
       (360 - m.m) * w.tasks, (360 - m.m) * w.ms, (360 - m.m) * w.sig,
       w.tasks, w.ms, w.sig, 60
FROM ui_minutes m
CROSS JOIN (VALUES (1, 'PAGEIOLATCH_SH', 40, 4000, 40), (2, 'CXPACKET', 120, 9000, 600),
                   (3, 'LCK_M_X', 6, 3000, 5), (4, 'WRITELOG', 90, 1500, 30)) AS w(n, wait_type, tasks, ms, sig);

-- file_io_stats: Overview and I/O tabs. Two files of one database. collection_id 4000000 + 1000 * file + m.
INSERT INTO collect.file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, physical_name, size_mb,
    num_of_reads, num_of_writes, read_bytes, write_bytes, io_stall_read_ms, io_stall_write_ms,
    delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
SELECT 4000000 + 1000 * f.n + m.m, m.t, :sid, :'sname', 'SalesDb', f.file_name, f.file_type, f.physical_name, f.size_mb,
       (360 - m.m) * f.reads, (360 - m.m) * f.writes, (360 - m.m) * f.reads * 8192, (360 - m.m) * f.writes * 8192,
       (360 - m.m) * f.reads * 2, (360 - m.m) * f.writes,
       f.reads, f.writes, f.reads * 8192, f.writes * 8192, f.reads * 2 + (m.m % 5), f.writes + (m.m % 3), 60
FROM ui_minutes m
CROSS JOIN (VALUES (1, 'SalesDb', 'ROWS', 'D:\data\SalesDb.mdf', 20480, 300, 80), (2, 'SalesDb_log', 'LOG', 'L:\log\SalesDb_log.ldf', 4096, 5, 200))
    AS f(n, file_name, file_type, physical_name, size_mb, reads, writes);

-- query_stats: Queries tab, 12 queries over 3 databases, 36 collections each (every 10 minutes).
-- collection_id 5000000 + 1000 * query + c. Cumulative counters rise with c; the delta columns are one interval.
INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, creation_time,
    last_execution_time, execution_count, total_worker_time, total_elapsed_time, total_logical_reads, total_logical_writes, total_physical_reads, total_rows,
    min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time, query_text, sql_handle, plan_handle,
    delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads, delta_rows,
    sample_interval_seconds)
SELECT 5000000 + 1000 * q.n + c.c, c.t, :sid, :'sname', q.db, '0x' || lpad(to_hex(q.n * 4099), 16, '0'), '0x' || lpad(to_hex(q.n * 7919), 16, '0'),
       c.t - interval '2 days', c.t,
       (36 - c.c) * q.execs, (36 - c.c) * q.execs * q.cpu_us, (36 - c.c) * q.execs * q.cpu_us * 2, (36 - c.c) * q.execs * q.reads, (36 - c.c) * q.execs / 10,
       (36 - c.c) * q.execs / 50, (36 - c.c) * q.execs * 3,
       q.cpu_us / 2, q.cpu_us * 3, q.cpu_us, q.cpu_us * 6,
       q.query_text, '0x02' || lpad(to_hex(q.n), 8, '0'), '0x06' || lpad(to_hex(q.n), 8, '0'),
       q.execs, q.execs * q.cpu_us, q.execs * q.cpu_us * 2, q.execs * q.reads, q.execs / 10, q.execs / 50, q.execs * 3, 600
FROM (SELECT cc AS c, :'anchor'::timestamp - make_interval(mins => cc * 10) AS t FROM generate_series(0, 35) AS cc) c
CROSS JOIN (VALUES
    (1,  'SalesDb',     'SELECT TOP (100) o.OrderId, o.Total FROM dbo.Orders AS o WHERE o.CustomerId = @CustomerId ORDER BY o.OrderDate DESC;', 600, 4200, 900),
    (2,  'SalesDb',     'UPDATE dbo.Orders SET Status = @Status WHERE OrderId = @OrderId;', 900, 800, 120),
    (3,  'SalesDb',     'SELECT c.CustomerId, SUM(o.Total) FROM dbo.Customers AS c JOIN dbo.Orders AS o ON o.CustomerId = c.CustomerId GROUP BY c.CustomerId;', 40, 95000, 24000),
    (4,  'SalesDb',     'INSERT dbo.OrderLines (OrderId, ProductId, Qty) VALUES (@OrderId, @ProductId, @Qty);', 1200, 300, 30),
    (5,  'InventoryDb', 'SELECT p.ProductId, p.OnHand FROM dbo.Products AS p WHERE p.WarehouseId = @WarehouseId;', 500, 2500, 600),
    (6,  'InventoryDb', 'UPDATE dbo.Products SET OnHand = OnHand - @Qty WHERE ProductId = @ProductId;', 700, 900, 150),
    (7,  'InventoryDb', 'SELECT w.WarehouseId, COUNT(*) FROM dbo.Warehouses AS w JOIN dbo.Products AS p ON p.WarehouseId = w.WarehouseId GROUP BY w.WarehouseId;', 30, 60000, 15000),
    (8,  'InventoryDb', 'DELETE dbo.StockMoves WHERE MovedAt < @Cutoff;', 5, 150000, 80000),
    (9,  'ReportingDb', 'SELECT * FROM dbo.DailySales WHERE SaleDate >= @From;', 80, 30000, 7000),
    (10, 'ReportingDb', 'SELECT TOP (50) * FROM dbo.TopCustomers ORDER BY Revenue DESC;', 60, 22000, 5000),
    (11, 'ReportingDb', 'EXEC dbo.RefreshDailySales;', 2, 400000, 90000),
    (12, 'ReportingDb', 'SELECT COUNT(*) FROM dbo.AuditTrail WHERE ActorId = @ActorId;', 150, 8000, 1800),
    (13, 'ReportingWarehouse_ArchiveFinancialTransactionsHistory_2019_2025_ReadOnlyCopy', 'SELECT t.TransactionId, t.AccountIdentifierWithAVeryLongColumnNameThatHasNoSpacesAtAllAndKeepsGoingForQuiteAWhile, t.PostedAmountInReportingCurrency FROM dbo.ArchivedFinancialTransactionsHistoryPartitionedByFiscalQuarterAndLegalEntity AS t WHERE t.PostedOn >= @From AND t.PostedOn < @To ORDER BY t.PostedOn DESC;', 20, 70000, 12000),
    (14, 'ReportingWarehouse_ArchiveFinancialTransactionsHistory_2019_2025_ReadOnlyCopy', 'EXEC dbo.usp_RebuildArchivedFinancialTransactionsHistorySummaryForEveryLegalEntityAndFiscalQuarterInTheReportingWarehouse;', 1, 500000, 100000))
    AS q(n, db, query_text, execs, cpu_us, reads);

-- query_stats, BulkDb (#7479): 300 queries, one collection each, so the Queries grid and the triage list have several hundred rows to lay out.
-- collection_id 5500000 + n. Low CPU, so they sort below the 12 queries above.
INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, creation_time,
    last_execution_time, execution_count, total_worker_time, total_elapsed_time, total_logical_reads, total_logical_writes, total_physical_reads, total_rows,
    min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time, query_text, sql_handle, plan_handle,
    delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads, delta_rows,
    sample_interval_seconds)
SELECT 5500000 + n, :'anchor'::timestamp, :sid, :'sname', 'BulkDb', '0x' || lpad(to_hex(n * 4099), 16, '0'), '0x' || lpad(to_hex(n * 7919), 16, '0'),
       :'anchor'::timestamp - interval '2 days', :'anchor'::timestamp,
       10 + n % 7, (10 + n % 7) * 40, (10 + n % 7) * 80, (10 + n % 7) * 12, 0, 0, 10 + n % 7,
       20, 60, 40, 120,
       'SELECT Col' || n || ' FROM dbo.BulkTable' || n || ' WHERE Id = @Id;', '0x02' || lpad(to_hex(n), 8, '0'), '0x06' || lpad(to_hex(n), 8, '0'),
       10 + n % 7, (10 + n % 7) * 40, (10 + n % 7) * 80, (10 + n % 7) * 12, 0, 0, 10 + n % 7, 600
FROM generate_series(100, 399) AS n;

-- server_properties: Overview. One row, the newest minute. collection_id 6000000.
INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition,
    cpu_count, hyperthread_ratio, physical_memory_mb, socket_count, cores_per_socket, is_hadr_enabled, is_clustered, sqlserver_start_time)
SELECT 6000000, t, :sid, :'sname', 'Enterprise Edition (64-bit)', '16.0.4135.4', 'RTM', 3, 8, 2, 32768, 1, 8, FALSE, FALSE, t - interval '9 days'
FROM ui_minutes WHERE m = 0;

-- database_size_stats: Overview and Health. 3 databases x data and log file, the newest minute. collection_id 7000000 + 10 * db + file.
INSERT INTO collect.database_size_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, file_id, file_type_desc,
    file_name, physical_name, total_size_mb, used_size_mb, auto_growth_mb, max_size_mb, recovery_model_desc, compatibility_level, state_desc,
    volume_mount_point, volume_total_mb, volume_free_mb)
SELECT 7000000 + 10 * d.n + f.fid, mm.t, :sid, :'sname', d.db, 4 + d.n, f.fid, f.kind,
       d.db || f.suffix, f.dir || d.db || f.suffix, f.total_mb, f.total_mb / 2, 256, -1, 'FULL', 160, 'ONLINE',
       f.dir, 512000, 300000
FROM (SELECT t FROM ui_minutes WHERE m = 0) mm
CROSS JOIN (VALUES (1, 'SalesDb'), (2, 'InventoryDb'), (3, 'ReportingDb'), (4, 'ReportingWarehouse_ArchiveFinancialTransactionsHistory_2019_2025_ReadOnlyCopy')) AS d(n, db)
CROSS JOIN (VALUES (1, 'ROWS', '.mdf', 'D:\data\', 20480), (2, 'LOG', '_log.ldf', 'L:\log\', 4096)) AS f(fid, kind, suffix, dir, total_mb);

-- collection_log: Health and Collection Health. 5 collectors, every 5 minutes, all success. log_id 8000000 + 1000 * collector + k.
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT 8000000 + 1000 * cl.n + k.k, :sid, :'sname', cl.name,
       :'anchor'::timestamp - make_interval(mins => k.k * 5), 120 + k.k, 'SUCCESS', cl.rows_collected
FROM generate_series(0, 71) AS k(k)
CROSS JOIN (VALUES (1, 'wait_stats', 4), (2, 'cpu_utilization_stats', 1), (3, 'memory_stats', 1), (4, 'file_io_stats', 2), (5, 'query_stats', 12))
    AS cl(n, name, rows_collected);

-- collection_log, the long-name server (#7569): one successful row at the anchor. With none, the fleet reads that card Offline from the first poll
-- (registered, never collected), so the screenshot step, which waits for every card to be collection stale, took it for a fleet that had aged
-- past 30 minutes. With one row it turns stale 2 minutes after the anchor and Offline 30 minutes after, like the other two. log_id 8900000.
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES (8900000, :lsid, :'lname', 'cpu_utilization_stats', :'anchor'::timestamp, 120, 'SUCCESS', 1);

-- blocked_process_reports: Blocking tab. Two reports, 1 and 2 hours back. blocked_report_id 9000001 and 9000002.
INSERT INTO collect.blocked_process_reports (blocked_report_id, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid,
    wait_time_ms, wait_resource, lock_mode, blocked_status, blocked_client_app, blocked_host_name, blocked_login_name, blocked_sql_text,
    blocking_status, blocking_client_app, blocking_host_name, blocking_login_name, blocking_sql_text, contentious_object)
SELECT 9000000 + r.n, mm.t - make_interval(hours => r.n), :sid, :'sname', mm.t - make_interval(hours => r.n), 'SalesDb', 60 + r.n, 80 + r.n,
       15000 * r.n, 'KEY: 5:72057594038452224 (8194443284a0)', 'U', 'suspended', 'SalesApp', 'APP01', 'sales_app',
       'UPDATE dbo.Orders SET Status = @Status WHERE OrderId = @OrderId;',
       'sleeping', 'SalesApp', 'APP02', 'sales_batch', 'UPDATE dbo.Orders SET Total = Total * 1.01 WHERE CustomerId = @CustomerId;', 'dbo.Orders'
FROM (SELECT t FROM ui_minutes WHERE m = 0) mm
CROSS JOIN (VALUES (1), (2)) AS r(n);

-- deadlocks: Blocking tab. One deadlock 3 hours back. deadlock_id 9100001.
INSERT INTO collect.deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, victim_process_id, victim_sql_text, database_name, deadlock_graph_xml)
SELECT 9100001, t - interval '3 hours', :sid, :'sname', t - interval '3 hours', 'process1a2b3c',
       'UPDATE dbo.Orders SET Status = @Status WHERE OrderId = @OrderId;', 'SalesDb',
       '<deadlock><victim-list><victimProcess id="process1a2b3c"/></victim-list><process-list>'
       || '<process id="process1a2b3c" spid="61" currentdbname="SalesDb" lockMode="U" waitresource="KEY: 5:72 (a1b2)" waittime="900" clientapp="SalesApp" hostname="APP01" loginname="sales_app" status="suspended"><inputbuf>UPDATE dbo.Orders SET Status = @Status WHERE OrderId = @OrderId;</inputbuf></process>'
       || '<process id="process4d5e6f" spid="72" currentdbname="SalesDb" lockMode="X" waitresource="KEY: 5:73 (c3d4)" waittime="800" clientapp="SalesApp" hostname="APP02" loginname="sales_batch" status="suspended"><inputbuf>UPDATE dbo.Orders SET Total = Total * 1.01 WHERE CustomerId = @CustomerId;</inputbuf></process>'
       || '</process-list><resource-list/></deadlock>'
FROM ui_minutes WHERE m = 0;

-- analysis_findings: Overview. Two findings from the newest minute. finding_id 9200001 and 9200002.
INSERT INTO collect.analysis_findings (finding_id, analysis_time, server_id, server_name, database_name, time_range_start, time_range_end, severity, confidence,
    category, story_path, story_path_hash, story_text, root_fact_key, root_fact_value, fact_count)
SELECT 9200000 + f.n, t, :sid, :'sname', NULL, t - interval '6 hours', t, f.severity, 0.9,
       f.category, f.story_path, md5(f.story_path), f.story_text, f.root_key, f.root_value, 2
FROM (SELECT t FROM ui_minutes WHERE m = 0) mm
CROSS JOIN (VALUES
    (1, 0.8, 'waits', 'CXPACKET > PAGEIOLATCH_SH', 'Parallelism waits lead the wait profile, with page I/O latch waits behind them.', 'CXPACKET', 9000.0),
    (2, 0.5, 'queries', 'query_stats > SalesDb', 'A reporting query in SalesDb takes the largest share of CPU.', 'CPU_SQL_PERCENT', 40.0))
    AS f(n, severity, category, story_path, story_text, root_key, root_value);

-- config_alert_log: Alert History. One alert, an hour back, sent.
INSERT INTO config.config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, alert_sent, notification_type, dismissed, muted, detail_text)
SELECT t - interval '1 hour', :sid, :'sname', 'High CPU', 96, 90, TRUE, 'email', FALSE, FALSE, 'CPU stayed above 90 percent for 5 minutes.'
FROM ui_minutes WHERE m = 0;

-- Availability Group: the #/ag page (its nav entry shows only when the store has AG rows) and get_ag_health. One group,
-- "SalesAG", seen by ui-sql: two replicas (UISQL01 primary and local, UISQL02 secondary) and two databases on each, from
-- the newest minute. DarlingAgStatesReader reads the newest snapshot per server inside its staleness horizon, so a single
-- snapshot is the whole story. collection_id 9300001 and up (replicas), 9310001 and up (databases).
INSERT INTO collect.ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc,
    operational_state_desc, connected_state_desc, recovery_health_desc, synchronization_health_desc, availability_mode_desc,
    failover_mode_desc, endpoint_url, is_local, group_id)
SELECT 9300000 + r.n, mm.t, :sid, :'sname', 'SalesAG', r.replica, r.role, 'ONLINE', 'CONNECTED', 'ONLINE', 'HEALTHY',
       'SYNCHRONOUS_COMMIT', 'AUTOMATIC', 'TCP://' || lower(r.replica) || '.example.test:5022', r.is_local,
       '5f3c1a52-0a5e-4d0e-9b53-6f6f5b0c0001'
FROM (SELECT t FROM ui_minutes WHERE m = 0) mm
CROSS JOIN (VALUES (1, 'UISQL01', 'PRIMARY', TRUE), (2, 'UISQL02', 'SECONDARY', FALSE)) AS r(n, replica, role, is_local);

INSERT INTO collect.ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name,
    is_local, synchronization_state_desc, last_hardened_lsn, last_commit_lsn, log_send_queue_size, redo_queue_size, log_send_rate, redo_rate,
    is_suspended, suspend_reason_desc, availability_mode_desc, secondary_lag_seconds, last_commit_time, last_hardened_time, last_redone_time,
    last_received_time, est_redo_completion_time_min, est_send_drain_time_min, group_id)
SELECT 9310000 + 10 * d.n + r.n, mm.t, :sid, :'sname', 'SalesAG', d.db, r.replica, r.is_local,
       CASE WHEN r.is_local THEN 'SYNCHRONIZED' ELSE 'SYNCHRONIZING' END,
       '00000042:000000a8:0001', '00000042:000000a8:0001',
       CASE WHEN r.is_local THEN 0 ELSE 128 END, CASE WHEN r.is_local THEN 0 ELSE 256 END,
       CASE WHEN r.is_local THEN 0 ELSE 2048 END, CASE WHEN r.is_local THEN 0 ELSE 4096 END,
       FALSE, NULL, 'SYNCHRONOUS_COMMIT', CASE WHEN r.is_local THEN 0 ELSE 2 END,
       mm.t, mm.t, mm.t, mm.t, 0, 0, '5f3c1a52-0a5e-4d0e-9b53-6f6f5b0c0001'
FROM (SELECT t FROM ui_minutes WHERE m = 0) mm
CROSS JOIN (VALUES (1, 'SalesDb'), (2, 'OrdersDb')) AS d(n, db)
CROSS JOIN (VALUES (1, 'UISQL01', TRUE), (2, 'UISQL02', FALSE)) AS r(n, replica, is_local);

-- The long-name server's fleet card (#8841): an Identity capacity tile with data, and a Threads chip with a reason. It is the one server with no
-- cpu_utilization_stats, so neither row moves a page that expects one (ui-sql's Triage scheduler pressure stays empty). collection_id 9400001 and up.
--   cpu_scheduler_stats 1 row at the newest minute: 24 runnable tasks, nothing queued for a worker, 40 workers over a 960 ceiling. 20 or more runnable
--     tasks band the chip Warning and it reads "24 runnable".
--   identity_capacity 1 scan of one database (the marker row, then the column row): an int identity at 82 percent used. One scan has no rate, so the
--     column is banded on its percent alone, Warning, and the tile reads "1 column".
INSERT INTO collect.cpu_scheduler_stats (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
    total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT 9400001, t, :lsid, :'lname', 960, 4, 4, 24, 0, 40, 6, 0
FROM ui_minutes WHERE m = 0;

INSERT INTO collect.identity_capacity (collection_id, collection_time, server_id, server_name, database_name)
SELECT 9400011, t, :lsid, :'lname', 'SalesDb'
FROM ui_minutes WHERE m = 0;

INSERT INTO collect.identity_capacity (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, column_name,
    data_type, type_precision, last_value, seed_value, increment_value, percent_used)
SELECT 9400012, t, :lsid, :'lname', 'SalesDb', 'dbo', 'OrderLines', 'OrderLineId', 'int', 10, 1760000000, 1, 1, 81.94
FROM ui_minutes WHERE m = 0;

-- ---------------------------------------------------------------------------------------------------------------
-- ui-pg: the PostgreSQL target. Its storage name is the config host. Ids ride 20000000 and up, clear of ui-sql's.
-- ---------------------------------------------------------------------------------------------------------------
SELECT server_id AS pgid, host AS pgname
FROM config.config_monitored_servers
WHERE name = 'ui-pg'
\gset

INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, engine_kind, postgres_major_version, created_date, modified_date)
VALUES (:pgid, :'pgname', 'ui-pg', TRUE, 'postgres', 16,
        (:'anchor'::timestamp) - interval '7 days', :'anchor'::timestamp)
ON CONFLICT (server_id) DO UPDATE SET
    server_name = EXCLUDED.server_name, display_name = EXCLUDED.display_name, is_enabled = TRUE,
    engine_kind = 'postgres', postgres_major_version = 16, modified_date = EXCLUDED.modified_date;

-- pg_database_stats: Activity (database) panels. Cumulative pg_stat_database counters, two databases.
-- collection_id 20000000 + 1000 * db + m.
INSERT INTO collect.pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback,
    blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset, numbackends)
SELECT 20000000 + 1000 * d.n + m.m, m.t, :pgid, :'pgname', d.db,
       (360 - m.m) * d.commits, (360 - m.m) * d.rollbacks, (360 - m.m) * d.reads, (360 - m.m) * d.hits,
       (360 - m.m) / 30, (360 - m.m) * 4096, (360 - m.m) / 120,
       (:'anchor'::timestamp) - interval '30 days', d.backends + (m.m % 3)
FROM ui_minutes m
CROSS JOIN (VALUES (1, 'appdb', 900, 4, 120, 9000, 12), (2, 'analytics', 150, 1, 800, 3000, 3)) AS d(n, db, commits, rollbacks, reads, hits, backends);

-- pg_wait_stats: Waits tab. Three wait events with the per-interval deltas the read sums. collection_id 21000000 + 1000 * event + m.
INSERT INTO collect.pg_wait_stats (collection_id, collection_time, server_id, server_name, wait_type_id, wait_event_id, wait_type, wait_event,
    waits, wait_time_us, delta_waits, delta_wait_time_us, sample_interval_seconds)
SELECT 21000000 + 1000 * w.n + m.m, m.t, :pgid, :'pgname', w.n, w.n * 10, w.wait_type, w.wait_event,
       (360 - m.m) * w.waits, (360 - m.m) * w.us, w.waits, w.us, 60
FROM ui_minutes m
CROSS JOIN (VALUES (1, 'IO', 'DataFileRead', 50, 400000), (2, 'Lock', 'transactionid', 8, 900000), (3, 'LWLock', 'WALWrite', 30, 120000))
    AS w(n, wait_type, wait_event, waits, us);

-- pg_statement_text + pg_statement_stats: Activity tab "Top Query Shapes". Six statements over two databases, 36
-- collections each (every 10 minutes); the read groups on (queryid, database_id), so the grid has exactly 6 rows.
-- collection_id 22000000 + 1000 * query + c.
INSERT INTO collect.pg_statement_text (server_id, queryid, query_text, first_seen, last_seen)
SELECT :pgid, q.n, q.query_text, (:'anchor'::timestamp) - interval '2 days', :'anchor'::timestamp
FROM (VALUES
    (1, 'SELECT id, total FROM orders WHERE customer_id = $1 ORDER BY created_at DESC LIMIT 100'),
    (2, 'UPDATE orders SET status = $1 WHERE id = $2'),
    (3, 'SELECT customer_id, sum(total) FROM orders GROUP BY customer_id'),
    (4, 'INSERT INTO order_lines (order_id, product_id, qty) VALUES ($1, $2, $3)'),
    (5, 'SELECT date_trunc($1, created_at), count(*) FROM events GROUP BY 1'),
    (6, 'REFRESH MATERIALIZED VIEW daily_sales')) AS q(n, query_text);

INSERT INTO collect.pg_statement_stats (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls,
    total_exec_time_ms, min_exec_time_ms, max_exec_time_ms, mean_exec_time_ms, rows_returned, shared_blks_hit, shared_blks_read, shared_blks_dirtied,
    shared_blks_written, temp_blks_read, temp_blks_written, wal_records, wal_fpi, wal_bytes,
    delta_calls, delta_total_exec_time_ms, delta_rows, sample_interval_seconds)
SELECT 22000000 + 1000 * q.n + c.c, c.t, :pgid, :'pgname', q.n, CASE WHEN q.n <= 4 THEN 16384 ELSE 16385 END, 10, TRUE,
       (36 - c.c) * q.calls, (36 - c.c) * q.calls * q.ms, q.ms / 4, q.ms * 5, q.ms, (36 - c.c) * q.calls * 3,
       (36 - c.c) * q.calls * 40, (36 - c.c) * q.calls, (36 - c.c) * q.calls / 20, (36 - c.c) * q.calls / 40, 0, (36 - c.c) * q.calls / 100,
       (36 - c.c) * q.calls / 10, (36 - c.c) * q.calls / 500, (36 - c.c) * q.calls * 64,
       q.calls, q.calls * q.ms, q.calls * 3, 600
FROM (SELECT cc AS c, :'anchor'::timestamp - make_interval(mins => cc * 10) AS t FROM generate_series(0, 35) AS cc) c
CROSS JOIN (VALUES (1, 800, 3), (2, 1200, 2), (3, 40, 250), (4, 1500, 1), (5, 90, 120), (6, 2, 4000)) AS q(n, calls, ms);

-- collection_log (ui-pg): 3 collectors, every 5 minutes, all success. log_id 23000000 + 1000 * collector + k.
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT 23000000 + 1000 * cl.n + k.k, :pgid, :'pgname', cl.name,
       :'anchor'::timestamp - make_interval(mins => k.k * 5), 90 + k.k, 'SUCCESS', cl.rows_collected
FROM generate_series(0, 71) AS k(k)
CROSS JOIN (VALUES (1, 'pg_database_stats', 2), (2, 'pg_wait_stats', 3), (3, 'pg_statement_stats', 6)) AS cl(n, name, rows_collected);

-- ui-pg: the panels added in 3.16.0 and the Timeline tab (#11400). Ids ride 30000000 and up, one million per table.
-- Every relation and function name is made up. One relation name and one function name are over 70 characters.

-- pg_connection_stats: one capture a minute for 6 hours, a total row and four groups. total = 42 + (m % 5), so the peak is 46.
INSERT INTO collect.pg_connection_stats (collection_id, collection_time, server_id, server_name, is_total, is_other, total_connections,
    groups_total, sessions_established, state_is_redacted)
SELECT 30000000 + m.m, m.t, :pgid, :'pgname', TRUE, FALSE, 42 + (m.m % 5), 4, (360 - m.m) * 3 + 1000, FALSE
FROM ui_minutes m;

INSERT INTO collect.pg_connection_stats (collection_id, collection_time, server_id, server_name, is_total, is_other, state, database_name,
    username, application_name, client_addr, connections, new_connections, long_idle_connections, max_state_seconds, state_is_redacted)
SELECT 30100000 + 1000 * g.n + m.m, m.t, :pgid, :'pgname', FALSE, FALSE, g.state, g.db, g.usr, g.app, g.addr,
       g.conns + CASE WHEN g.n = 1 THEN m.m % 5 ELSE 0 END, 1, g.idle, g.secs, FALSE
FROM ui_minutes m
CROSS JOIN (VALUES
    (1, 'active', 'appdb', 'app_rw', 'orders-api', '10.0.0.11', 12, 0, 3),
    (2, 'idle', 'appdb', 'app_rw', 'orders-api', '10.0.0.11', 20, 0, 90),
    (3, 'idle in transaction', 'analytics', 'reporter', 'nightly-revenue-reconciliation-and-ledger-export-worker-for-the-finance-reporting-team', '10.0.0.12', 4, 2, 1900),
    (4, 'active', 'analytics', 'etl', NULL, NULL, 6, 0, NULL)) AS g(n, state, db, usr, app, addr, conns, idle, secs);

-- pg_server_config: a capture before the 24 hour window and one an hour back, where work_mem went from 4MB to 16MB.
INSERT INTO collect.pg_server_config (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype,
    source, boot_val, reset_val, pending_restart, short_desc)
SELECT 31000000 + 100 * c.n + s.n, c.t, :pgid, :'pgname', s.name,
       CASE WHEN s.name = 'work_mem' AND c.n = 1 THEN '4096' ELSE s.setting END, s.unit, s.category, s.context, s.vartype,
       s.source, s.boot, s.setting, FALSE, s.descr
FROM (VALUES (1, :'anchor'::timestamp - interval '26 hours'), (2, :'anchor'::timestamp - interval '1 hour')) AS c(n, t)
CROSS JOIN (VALUES
    (1, 'max_connections', '100', NULL, 'Connections', 'postmaster', 'integer', 'configuration file', '100', 'Sets the maximum number of concurrent connections.'),
    (2, 'superuser_reserved_connections', '3', NULL, 'Connections', 'postmaster', 'integer', 'default', '3', 'Sets the number of connection slots reserved for superusers.'),
    (3, 'shared_buffers', '524288', '8kB', 'Resource Usage', 'postmaster', 'integer', 'configuration file', '16384', 'Sets the number of shared memory buffers.'),
    (4, 'work_mem', '16384', 'kB', 'Resource Usage', 'user', 'integer', 'configuration file', '4096', 'Sets the maximum memory for query workspaces.'),
    (5, 'autovacuum_max_workers', '3', NULL, 'Autovacuum', 'postmaster', 'integer', 'default', '3', NULL))
    AS s(n, name, setting, unit, category, context, vartype, source, boot, descr);

-- pg_database_size_stats: daily for 60 days, appdb growing 100 MB a day, analytics flat at 5 GB.
INSERT INTO collect.pg_database_size_stats (collection_id, collection_time, server_id, server_name, database_name, size_bytes, total_bytes,
    is_template, allows_connections)
SELECT 32000000 + 1000 * db.n + d, :'anchor'::timestamp - make_interval(days => d, mins => 10), :pgid, :'pgname', db.name,
       db.base - d * db.step, 16106127360 - d * 104857600::bigint, FALSE, TRUE
FROM generate_series(0, 60) AS d
CROSS JOIN (VALUES (1, 'appdb', 10737418240::bigint, 104857600::bigint), (2, 'analytics', 5368709120::bigint, 0::bigint)) AS db(n, name, base, step);

-- pg_host_stats: every 10 minutes for 6 hours, then one a day for 30 days. The data volume is 500 GiB and fills 2 GiB a day.
INSERT INTO collect.pg_host_stats (collection_id, collection_time, server_id, server_name, cpu_busy_percent, cpu_user_percent,
    cpu_system_percent, cpu_iowait_percent, cpu_count, cpu_cores, memory_total_bytes, memory_used_bytes, memory_free_bytes, memory_cache_bytes,
    swap_total_bytes, swap_used_bytes, load_avg_1m, load_avg_5m, load_avg_15m, data_dir_mount, data_dir_total_bytes, data_dir_used_bytes, data_dir_free_bytes)
SELECT 33000000 + h.k, h.t, :pgid, :'pgname', 35 + (h.k % 10), 25 + (h.k % 10), 8, 2, 8, 4,
       34359738368, 21474836480, 4294967296, 8589934592, 8589934592, 0, 2.5, 2.2, 2.0, '/var/lib/postgresql',
       536870912000, 322122547200 - h.days * 2147483648, 214748364800 + h.days * 2147483648
FROM (SELECT c AS k, :'anchor'::timestamp - make_interval(mins => c * 10) AS t, 0 AS days FROM generate_series(0, 35) AS c
      UNION ALL SELECT 100 + d, :'anchor'::timestamp - make_interval(days => d), d FROM generate_series(1, 30) AS d) AS h;

-- pg_cpu_utilization: the Timeline CPU strip, one a minute for 6 hours.
INSERT INTO collect.pg_cpu_utilization (collection_id, collection_time, server_id, server_name, sample_time, cpu_percent)
SELECT 34000000 + m.m, m.t, :pgid, :'pgname', m.t, 30 + (m.m % 20) FROM ui_minutes m;

-- pg_wait_sampling: the Timeline wait strip. Cumulative sample counts every 5 minutes, two events.
INSERT INTO collect.pg_wait_sampling (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count,
    profile_period_ms, backend_count, sampled_ms)
SELECT 35000000 + 1000 * w.n + k, :'anchor'::timestamp - make_interval(mins => k * 5), :pgid, :'pgname', w.etype, w.event, 0,
       (72 - k) * w.per, 10, 4, 300000
FROM generate_series(0, 71) AS k
CROSS JOIN (VALUES (1, 'IO', 'DataFileRead', 2000), (2, 'Lock', 'transactionid', 900)) AS w(n, etype, event, per);

-- pg_progress: three captures a minute apart. A vacuum moving on a long-named relation, an index build, and an analyze with no totals.
INSERT INTO collect.pg_progress (collection_id, collection_time, server_id, server_name, pid, backend_start, query_start, datname, relid,
    relation, operation, command, phase, done, total, unit)
SELECT 36000000 + 100 * o.n + c, :'anchor'::timestamp - make_interval(mins => c), :pgid, :'pgname', o.pid,
       :'anchor'::timestamp - interval '3 hours', :'anchor'::timestamp - interval '20 minutes', o.db, o.relid, o.relation, o.op, o.command,
       o.phase, o.done - c * o.step, o.total, o.unit
FROM generate_series(0, 2) AS c
CROSS JOIN (VALUES
    (1, 4411, 'appdb', 16500, 'public.customer_order_line_adjustment_history_archive_partitioned_by_fiscal_month', 'VACUUM', 'VACUUM', 'scanning heap', 4000::bigint, 500::bigint, 10000::bigint, 'blocks'),
    (2, 4412, 'appdb', 16501, 'public.orders', 'CREATE INDEX', 'CREATE INDEX CONCURRENTLY', 'building index: scanning table', 7500, 0, 10000, 'blocks'),
    (3, 4413, 'analytics', 16502, NULL, 'ANALYZE', 'ANALYZE', 'acquiring sample rows', NULL, NULL, NULL, NULL))
    AS o(n, pid, db, relid, relation, op, command, phase, done, step, total, unit);

INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT 37000000 + 1000 * cl.n + k, :pgid, :'pgname', cl.name, :'anchor'::timestamp - make_interval(mins => k + cl.back), 100, 'SUCCESS', 3
FROM generate_series(0, 2) AS k
CROSS JOIN (VALUES (1, 'pg_progress', 0), (2, 'pg_index_gaps', 20), (3, 'pg_blocking', 90)) AS cl(n, name, back)
WHERE cl.n <> 2 OR k = 0;

-- pg_function_stats: cumulative counters every 10 minutes. Three functions, one long name, one with no argument list.
INSERT INTO collect.pg_function_stats (collection_id, collection_time, server_id, server_name, database_name, function_oid, schema_name,
    function_name, identity_arguments, language_name, calls, total_time_ms, self_time_ms)
SELECT 38000000 + 1000 * f.n + c, :'anchor'::timestamp - make_interval(mins => c * 10), :pgid, :'pgname', 'appdb', 17000 + f.n, f.schema_name,
       f.name, f.args, f.lang, (36 - c) * f.calls, (36 - c) * f.calls * f.total_ms, (36 - c) * f.calls * f.self_ms
FROM generate_series(0, 35) AS c
CROSS JOIN (VALUES
    (1, 'public', 'order_total', 'p_order_id bigint', 'plpgsql', 100, 2.5::float8, 2.0::float8),
    (2, 'billing', 'recalculate_customer_lifetime_value_including_refunds_and_chargebacks_by_region', 'p_customer_id bigint, p_region text', 'plpgsql', 5, 400, 150),
    (3, 'public', 'touch_updated_at', NULL, 'plpgsql', 1000, 0.1, 0.1)) AS f(n, schema_name, name, args, lang, calls, total_ms, self_ms);

-- pg_replication_slot_stats: a capture every 10 minutes. A logical and a physical slot, and one idle slot holding WAL.
INSERT INTO collect.pg_replication_slot_stats (collection_id, collection_time, server_id, server_name, slot_name, slot_type, plugin,
    database_name, is_active, active_pid, is_temporary, two_phase, wal_status, safe_wal_size_bytes, retained_wal_bytes, xmin_age, catalog_xmin_age,
    inactive_since, spill_txns, spill_count, spill_bytes, stream_txns, stream_count, stream_bytes, total_txns, total_bytes)
SELECT 39000000 + 1000 * s.n + c, :'anchor'::timestamp - make_interval(mins => c * 10), :pgid, :'pgname', s.name, s.type, s.plugin, s.db,
       s.active, s.pid, FALSE, FALSE, s.wal_status, s.safe, s.retained, s.xmin, s.cxmin,
       CASE WHEN s.n = 3 THEN :'anchor'::timestamp - interval '2 days' END,
       CASE WHEN s.n = 1 THEN (36 - c) * 2 END, CASE WHEN s.n = 1 THEN (36 - c) * 5 END, CASE WHEN s.n = 1 THEN (36 - c) * 1048576 END,
       CASE WHEN s.n = 1 THEN 0 END, CASE WHEN s.n = 1 THEN 0 END, CASE WHEN s.n = 1 THEN 0 END,
       CASE WHEN s.n = 1 THEN (36 - c) * 600 END, CASE WHEN s.n = 1 THEN (36 - c) * 10485760 END
FROM generate_series(0, 35) AS c
CROSS JOIN (VALUES
    (1, 'analytics_logical', 'logical', 'pgoutput', 'appdb', TRUE, 5101::bigint, 'reserved', 10737418240::bigint, 536870912::bigint, NULL::bigint, 120::bigint),
    (2, 'standby_a_slot', 'physical', NULL, NULL, TRUE, 5102, 'reserved', 10737418240, 16777216, 45, NULL),
    (3, 'retired_reporting_subscription_slot_that_nobody_dropped_after_the_migration', 'logical', 'pgoutput', 'analytics', FALSE, NULL, 'extended', NULL, 12884901888, NULL, 250000))
    AS s(n, name, type, plugin, db, active, pid, wal_status, safe, retained, xmin, cxmin);

-- pg_replication_stats and pg_standby_stats: a capture every 5 minutes, two replicas and one standby-side row.
INSERT INTO collect.pg_replication_stats (collection_id, collection_time, server_id, server_name, application_name, client_addr, state,
    sync_state, sync_priority, sent_bytes_behind, write_bytes_behind, flush_bytes_behind, replay_bytes_behind, write_lag_ms, flush_lag_ms, replay_lag_ms, backend_start)
SELECT 40000000 + 1000 * r.n + k, :'anchor'::timestamp - make_interval(mins => k * 5), :pgid, :'pgname', r.app, r.addr, r.state, r.sync, r.prio,
       r.sent, r.sent, r.sent, r.replay, r.lag, r.lag, r.lag * 2, :'anchor'::timestamp - interval '3 days'
FROM generate_series(0, 71) AS k
CROSS JOIN (VALUES (1, 'standby-a', '10.0.0.21', 'streaming', 'sync', 1, 0::bigint, 8192::bigint, 1.5::float8),
    (2, 'standby-b', '10.0.0.22', 'catchup', 'async', 0, 1048576, 52428800, 4500),
    (3, 'backup-stream', NULL, 'backup', NULL, NULL, NULL, NULL, NULL)) AS r(n, app, addr, state, sync, prio, sent, replay, lag);

INSERT INTO collect.pg_standby_stats (collection_id, collection_time, server_id, server_name, receiver_status, sender_host, slot_name,
    written_lsn, flushed_lsn, replay_lsn, last_msg_receipt_time, latest_end_time, last_replay_time, replay_pause_state, replay_lag_bytes,
    replay_lag_seconds, confl_tablespace, confl_lock, confl_snapshot, confl_bufferpin, confl_deadlock, apply_delay_seconds)
SELECT 41000000 + k, t.at, :pgid, :'pgname', 'streaming', '10.0.0.5', 'cascade_slot', '0/5000060', '0/5000060', '0/5000000',
       t.at, t.at, t.at - interval '1 second', 'not paused', 65536, 0.8, 0, 0, (71 - k) / 10, 0, 0, NULL
FROM generate_series(0, 71) AS k CROSS JOIN LATERAL (SELECT :'anchor'::timestamp - make_interval(mins => k * 5) AS at) AS t;

-- pg_autovacuum_workers: every 5 minutes, two of three workers busy.
INSERT INTO collect.pg_autovacuum_workers (collection_id, collection_time, server_id, server_name, pid, datname, relid, relation, is_analyze,
    phase, heap_blks_total, heap_blks_scanned, heap_blks_vacuumed, index_vacuum_count, max_dead_tuples, num_dead_tuples, to_prevent_wraparound,
    backend_start, xact_start, workers_running, max_workers, autovacuum_on, readable)
SELECT 42000000 + 1000 * w.n + k, t.at, :pgid, :'pgname', w.pid, w.db, w.relid, w.relation, w.is_analyze, w.phase, w.total, w.scanned, w.vacuumed,
       w.index_count, w.max_dead, w.dead, w.wrap, t.at - interval '10 minutes', CASE WHEN w.n = 1 THEN t.at - interval '10 minutes' END, 2, 3, TRUE, TRUE
FROM generate_series(0, 71) AS k
CROSS JOIN LATERAL (SELECT :'anchor'::timestamp - make_interval(mins => k * 5) AS at) AS t
CROSS JOIN (VALUES
    (1, 5201, 'appdb', 16500::bigint, 'public.customer_order_line_adjustment_history_archive_partitioned_by_fiscal_month', FALSE, 'vacuuming indexes', 100000::bigint, 45000::bigint, 20000::bigint, 1::bigint, 11000000::bigint, 5500000::bigint, TRUE),
    (2, 5202, 'analytics', 16503, 'public.events', TRUE, 'acquiring sample rows', NULL, NULL, NULL, NULL, NULL, NULL, FALSE))
    AS w(n, pid, db, relid, relation, is_analyze, phase, total, scanned, vacuumed, index_count, max_dead, dead, wrap);

-- pg_disk_usage: every 5 minutes. WAL, temp and log directories, and an archiver with three failures.
INSERT INTO collect.pg_disk_usage (collection_id, collection_time, server_id, server_name, archive_mode, archived_count, failed_count,
    last_archived_time, last_failed_wal, last_failed_time, archive_ready_files, archive_status_readable, wal_dir_bytes, wal_dir_files, wal_readable,
    temp_dir_bytes, temp_dir_files, temp_readable, log_dir_bytes, log_dir_files, log_readable, logging_collector)
SELECT 43000000 + k, t.at, :pgid, :'pgname', 'on', 5000 - k, 3, t.at - interval '30 seconds', '000000010000000000000042',
       :'anchor'::timestamp - interval '4 hours', 2, TRUE, 1073741824, 64, TRUE, 268435456, 12, TRUE, 524288000 - k * 1048576, 20, TRUE, TRUE
FROM generate_series(0, 71) AS k CROSS JOIN LATERAL (SELECT :'anchor'::timestamp - make_interval(mins => k * 5) AS at) AS t;

-- pg_sequence_capacity: now and one day back. orders_id_seq is at 88.5% of int4 and used 10 million in a day.
INSERT INTO collect.pg_sequence_capacity (collection_id, collection_time, server_id, server_name, database_name, schema_name, sequence_name,
    owner_schema, owner_table, owner_column, owner_kind, column_type, data_type, last_value, min_value, max_value, increment_by, cycle, readable)
SELECT 44000000 + 100 * s.n + c.n, c.t, :pgid, :'pgname', 'appdb', 'public', s.name, s.oschema, s.otable, s.ocolumn, s.okind, s.coltype, s.dtype,
       s.last - c.back * s.step, 1, s.maxv, 1, FALSE, s.readable
FROM (VALUES (1, :'anchor'::timestamp, 0), (2, :'anchor'::timestamp - interval '1 day', 1)) AS c(n, t, back)
CROSS JOIN (VALUES
    (1, 'orders_id_seq', 'public', 'orders', 'id', 'serial', 'integer', 'integer', 1900000000::bigint, 10000000::bigint, 2147483647::bigint, TRUE),
    (2, 'customer_order_line_adjustment_history_archive_partitioned_adjustment_id_seq', 'public', 'customer_order_line_adjustment_history_archive_partitioned_by_fiscal_month', 'adjustment_id', 'identity', 'integer', 'integer', 500000000, 1000000, 2147483647, TRUE),
    (3, 'ticket_number_seq', NULL, NULL, NULL, NULL, NULL, 'bigint', NULL, NULL, 9223372036854775807, FALSE))
    AS s(n, name, oschema, otable, ocolumn, okind, coltype, dtype, last, step, maxv, readable);

-- pg_wraparound_stats (daily for 30 days, XID age rising 1 million a day) and the tables holding the floor.
INSERT INTO collect.pg_wraparound_stats (collection_id, collection_time, server_id, server_name, database_name, frozen_xid_age, min_multixid_age,
    autovacuum_freeze_max_age, autovacuum_multixact_freeze_max_age, pct_toward_emergency_vacuum, pct_toward_wraparound,
    pct_toward_multixact_emergency, pct_toward_multixact_wraparound, xids_remaining, multixids_remaining, allows_connections)
SELECT 45000000 + 1000 * db.n + d, :'anchor'::timestamp - make_interval(days => d, mins => 10), :pgid, :'pgname', db.name, db.age - d * 1000000, 1000,
       200000000, 400000000, (db.age - d * 1000000) / 2000000.0, (db.age - d * 1000000) / 21474836.47, 0.00025, 0.00005,
       2147483647 - (db.age - d * 1000000), 2147482647, TRUE
FROM generate_series(0, 30) AS d
CROSS JOIN (VALUES (1, 'appdb', 150000000::bigint), (2, 'analytics', 60000000)) AS db(n, name, age);

INSERT INTO collect.pg_wraparound_tables (collection_id, collection_time, server_id, server_name, database_name, schema_name, relation_name,
    relkind, owner_schema, owner_table, xid_age, multixid_age, relpages, is_temp)
SELECT 46000000 + r.n, :'anchor'::timestamp - interval '5 minutes', :pgid, :'pgname', 'appdb', r.s, r.rel, r.kind, r.os, r.ot, r.xid, r.mx, r.pages, FALSE
FROM (VALUES (1, 'public', 'customer_order_line_adjustment_history_archive_partitioned_by_fiscal_month', 'r', NULL, NULL, 150000000::bigint, 1000::bigint, 250000::bigint),
    (2, 'pg_toast', 'pg_toast_16500', 't', 'public', 'orders', 120000000, 500, 4096),
    (3, 'public', 'audit_log', 'r', NULL, NULL, 90000000, NULL, NULL)) AS r(n, s, rel, kind, os, ot, xid, mx, pages);

-- pg_write_stats: every 5 minutes. One timed checkpoint a capture, one requested every tenth, and a postmaster restart 3 hours back.
INSERT INTO collect.pg_write_stats (collection_id, collection_time, server_id, server_name, num_timed, num_requested,
    checkpoint_write_time_ms, checkpoint_sync_time_ms, buffers_written_checkpoint, buffers_clean, maxwritten_clean, buffers_alloc, buffers_backend,
    buffers_backend_fsync, wal_records, wal_fpi, wal_bytes, wal_buffers_full, wal_write, wal_sync, wal_write_time_ms, wal_sync_time_ms,
    postmaster_start_time, timeline_id, in_recovery)
SELECT 47000000 + k, :'anchor'::timestamp - make_interval(mins => k * 5), :pgid, :'pgname', 72 - k, (72 - k) / 10,
       (72 - k) * 1200.0, (72 - k) * 15.0, (72 - k) * 800, (72 - k) * 100, 0, (72 - k) * 2000, (72 - k) * 50, 0,
       (72 - k) * 10000, (72 - k) * 500, (72 - k) * 16777216, 0, (72 - k) * 300, (72 - k) * 200, (72 - k) * 30.0, (72 - k) * 40.0,
       CASE WHEN k <= 36 THEN :'anchor'::timestamp - interval '3 hours' ELSE :'anchor'::timestamp - interval '10 days' END, 1, FALSE
FROM generate_series(0, 71) AS k;

-- pg_index_gaps: one finding of each kind.
INSERT INTO collect.pg_index_gaps (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, kind,
    index_name, covering_index_name, index_columns, covering_columns, constraint_name, referenced_schema, referenced_table, index_bytes,
    covering_bytes, table_bytes, index_is_unique, index_backs_constraint, droppable, is_partitioned)
SELECT 48000000 + g.n, :'anchor'::timestamp - interval '20 minutes', :pgid, :'pgname', 'appdb', 'public', g.tbl, g.kind, g.ix, g.cover,
       g.cols, g.ccols, g.cons, g.rs, g.rt, g.ib, g.cb, g.tb, FALSE, FALSE, g.drop, FALSE
FROM (VALUES
    (1, 'orders', 'duplicate_index', 'orders_customer_id_idx', 'orders_customer_id_dup_idx', 'customer_id', 'customer_id', NULL, NULL, NULL, 104857600::bigint, 104857600::bigint, 2147483648::bigint, TRUE),
    (2, 'customer_order_line_adjustment_history_archive_partitioned_by_fiscal_month', 'overlapping_index', 'customer_order_line_adjustment_history_archive_partitioned_by_fisc_idx', 'customer_order_line_adjustment_history_archive_pkey', 'order_id', 'order_id, line_id', NULL, NULL, NULL, 52428800, 209715200, 4294967296, TRUE),
    (3, 'order_lines', 'fk_without_index', NULL, NULL, 'product_id', NULL, 'order_lines_product_id_fkey', 'public', 'products', NULL, NULL, 1073741824, NULL))
    AS g(n, tbl, kind, ix, cover, cols, ccols, cons, rs, rt, ib, cb, tb, "drop");

-- pg_io_stats: cumulative counters every 10 minutes for a client backend, an autovacuum worker and the checkpointer.
INSERT INTO collect.pg_io_stats (collection_id, collection_time, server_id, server_name, backend_type, object_type, context, reads, read_time_ms,
    writes, write_time_ms, writebacks, writeback_time_ms, extends, extend_time_ms, op_bytes, hits, evictions, reuses, fsyncs, fsync_time_ms)
SELECT 49000000 + 1000 * b.n + c, :'anchor'::timestamp - make_interval(mins => c * 10), :pgid, :'pgname', b.backend, 'relation', b.ctx,
       (36 - c) * b.reads, (36 - c) * b.reads * 0.5, (36 - c) * b.writes, (36 - c) * b.writes * 0.2, 0, 0, 0, 0, 8192,
       (36 - c) * b.hits, (36 - c) * 10, NULL::bigint, (36 - c) * b.fsyncs, (36 - c) * b.fsyncs * 2.0
FROM generate_series(0, 35) AS c
CROSS JOIN (VALUES (1, 'client backend', 'normal', 6000::bigint, 600::bigint, 600000::bigint, 0::bigint),
    (2, 'autovacuum worker', 'vacuum', 1200, 300, 20000, 0),
    (3, 'checkpointer', 'normal', 0, 1800, 0, 6)) AS b(n, backend, ctx, reads, writes, hits, fsyncs);

-- Timeline marker rows: a blocking chain 90 minutes back, a deadlock 2 hours back, and three log errors.
INSERT INTO collect.pg_blocking_edges (collection_id, collection_time, server_id, server_name, blocked_backend_id, blocked_pid,
    blocking_backend_id, blocking_pid, database_name, blocked_username, blocked_application_name, blocked_state, blocked_wait_event_type,
    blocked_wait_event, blocked_query, blocked_xact_duration_ms, blocked_query_duration_ms, blocking_username, blocking_application_name,
    blocking_state, blocking_query, blocking_xact_duration_ms, blocked_pid_count, blocking_is_idle_in_transaction, blocked_lock_type,
    blocked_lock_mode, blocked_wait_ms)
VALUES (50000001, :'anchor'::timestamp - interval '90 minutes', :pgid, :'pgname', 61, 6001, 60, 6000, 'appdb', 'app_rw', 'orders-api', 'active',
    'Lock', 'transactionid', 'UPDATE orders SET status = $1 WHERE id = $2', 45000, 42000, 'reporter', NULL, 'idle in transaction',
    'UPDATE orders SET status = $1 WHERE id = $2', 120000, 1, TRUE, 'transactionid', 'ShareLock', 42000);

INSERT INTO collect.pg_deadlocks (collection_id, collection_time, server_id, server_name, occurred_at, victim_pid, participant_count,
    deadlock_hash, lock_modes, resources, victim_statement, graph_text)
VALUES (51000001, :'anchor'::timestamp - interval '2 hours', :pgid, :'pgname', :'anchor'::timestamp - interval '2 hours', 6100, 2,
    'ui-smoke-deadlock-1', 'ShareLock', 'transaction 1001, transaction 1002', 'UPDATE order_lines SET qty = $1 WHERE id = $2',
    'Process 6100 waits for ShareLock on transaction 1001; blocked by process 6101. Process 6101 waits for ShareLock on transaction 1002; blocked by process 6100.');

INSERT INTO collect.pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, sqlstate,
    database_name, user_name, application_name, pid, message, raw_line_hash)
SELECT 52000000 + e.n, :'anchor'::timestamp - make_interval(mins => e.back), :pgid, :'pgname', :'anchor'::timestamp - make_interval(mins => e.back),
       e.family, e.sev, e.state, e.db, e.usr, e.app, e.pid, e.msg, 'ui-smoke-' || e.n
FROM (VALUES (1, 30, 'error', 'ERROR', '23505', 'appdb', 'app_rw', 'orders-api', 7001, 'duplicate key value violates unique constraint "orders_pkey"'),
    (2, 150, 'connection', 'FATAL', '53300', 'appdb', 'app_rw', NULL, 7002, 'sorry, too many clients already'),
    (3, 240, 'error', 'ERROR', NULL, NULL, NULL, NULL, NULL, 'could not extend file: No space left on device'))
    AS e(n, back, family, sev, state, db, usr, app, pid, msg);

-- Schema changes (#12809): every change kind, over two databases, one name over 70 characters. Ids 53000000 and up.
INSERT INTO collect.pg_schema_capture_state (server_id, database_name, database_oid, server_major, baseline_at, last_complete_read_at)
SELECT :pgid, d.db, d.oid, 16, :'anchor'::timestamp - interval '3 days', :'anchor'::timestamp - interval '5 minutes'
FROM (VALUES ('appdb', 16384), ('analytics', 16385)) AS d(db, oid);

INSERT INTO collect.pg_schema_changes (collection_id, collection_time, server_id, server_name, database_name, object_kind, object_oid,
    schema_name, object_name, parent_name, change_kind, previous_name, detail)
SELECT 53000000 + c.n, :'anchor'::timestamp - make_interval(mins => c.back), :pgid, :'pgname', c.db, c.kind, 16500 + c.n, c.sch, c.name,
       c.parent, c.change, c.previous, c.detail
FROM (VALUES
    (1, 15, 'appdb', 'table', 'public', 'orders', NULL, 'altered', NULL, '{"columns_added":["discount_code"],"columns_removed":["legacy_flag"],"columns_changed":[{"name":"total","field":"type","from":"numeric(10,2)","to":"numeric(12,2)"}]}'),
    (2, 35, 'appdb', 'index', 'public', 'orders_discount_code_idx', 'public.orders', 'created', NULL, NULL),
    (3, 50, 'analytics', 'table', 'reporting', 'customer_order_line_adjustment_history_archive_partitioned_by_fiscal_month', NULL, 'partitions_changed', NULL, '{"partitions_added":2,"partitions_dropped":1,"partition_names":["history_2027_01","history_2027_02","history_2025_01"]}'),
    (4, 80, 'analytics', 'table', 'public', 'events', NULL, 'size_jump', NULL, '{"bytes_before":1073741824,"bytes_after":5368709120}'),
    (5, 100, 'appdb', 'table', 'public', 'customer_archive', NULL, 'renamed', 'public.customer_old', NULL),
    (6, 130, 'appdb', 'function', 'public', 'order_total', NULL, 'altered', NULL, '{"body_changed":true,"properties_changed":[{"name":"security_definer","from":"false","to":"true"}]}'),
    (7, 170, 'analytics', 'view', 'reporting', 'daily_revenue', NULL, 'dropped', NULL, NULL),
    (8, 200, 'appdb', 'database', '', 'appdb', NULL, 'truncated_list', NULL, '{"not_listed":140}'))
    AS c(n, back, db, kind, sch, name, parent, change, previous, detail);

-- Security checks (#12816): each state, one check the login cannot see, and the two database checks in both databases. Ids 54000000 and up.
INSERT INTO collect.pg_security_checks (collection_id, collection_time, server_id, server_name, database_name, check_name, scope, state,
    item_count, items, reason)
SELECT 54000000 + c.n, :'anchor'::timestamp - interval '10 minutes', :pgid, :'pgname', c.db, c.name, c.scope, c.state, c.found, c.items, c.reason
FROM (VALUES
    (1, 'appdb', 'hba_no_password', 'server', 'warning', 5::bigint, '[{"line":12,"type":"host","database":["all"],"user":["all"],"address":"10.0.0.0","method":"trust"},{"line":13,"type":"local","database":["all"],"user":["all"],"method":"trust"},{"line":14,"type":"host","database":["appdb"],"user":["app_rw"],"address":"10.1.0.0","method":"trust"}]', NULL),
    (2, 'appdb', 'hba_clear_password', 'server', 'ok', 0, '[]', NULL),
    (3, 'appdb', 'hba_md5', 'server', 'not_visible', NULL, NULL, 'Grant EXECUTE ON FUNCTION pg_catalog.pg_hba_file_rules() to the monitoring login in this database.'),
    (4, 'appdb', 'hba_errors', 'server', 'not_applicable', NULL, NULL, 'pg_hba_file_rules needs PostgreSQL 10 or later.'),
    (5, 'appdb', 'password_encryption', 'server', 'warning', 1, '[]', NULL),
    (6, 'appdb', 'superuser_logins', 'server', 'review', 2, '[{"role":"deploy_admin"},{"role":"legacy_dba"}]', NULL),
    (7, 'appdb', 'server_access_logins', 'server', 'review', 1, '[{"role":"etl_loader","granted":"pg_read_server_files"}]', NULL),
    (8, 'appdb', 'unencrypted_sessions', 'database', 'warning', 1, '[{"user":"app_rw","application":"orders-api","client_address":"10.0.0.11","sessions":32}]', NULL),
    (9, 'analytics', 'unencrypted_sessions', 'database', 'ok', 0, '[]', NULL),
    (10, 'appdb', 'public_schema_create', 'database', 'ok', 0, '[]', NULL),
    (11, 'analytics', 'public_schema_create', 'database', 'warning', 1, '[]', NULL))
    AS c(n, db, name, scope, state, found, items, reason);

-- Log events (#12817): error, fatal and log severities over six hours, from an IPv4 client, an IPv6 client and none. Ids 55000000 and up.
INSERT INTO collect.pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, sqlstate,
    database_name, user_name, application_name, pid, message, raw_line_hash, client_address, relation_name, statement_fingerprint, bytes,
    duration_ms, pages_removed)
SELECT 55000000 + 1000 * e.n + k, t.at, :pgid, :'pgname', t.at, e.family, e.sev, e.state, e.db, e.usr, e.app, 7100 + e.n, e.msg,
       'ui-smoke-log-' || e.n || '-' || k, e.client, e.relation, e.fingerprint, e.bytes, e.ms, e.pages
FROM (VALUES
    (1, 14, 25, 'error', 'ERROR', '57014', 'appdb', 'app_rw', 'orders-api', '10.0.0.11', 'canceling statement due to statement timeout', NULL, NULL, NULL::bigint, NULL::bigint, NULL::bigint),
    (2, 9, 37, 'connection', 'FATAL', '28P01', 'analytics', 'reporter', NULL, '2001:db8:85a3::8a2e:370:7334', 'password authentication failed for user "reporter"', NULL, NULL, NULL, NULL, NULL),
    (3, 6, 55, 'checkpoint', 'LOG', NULL, NULL, NULL, NULL, NULL, 'checkpoint complete: wrote 12873 buffers (2.5%)', NULL, NULL, NULL, 42000, NULL),
    (4, 4, 80, 'lock_wait', 'LOG', NULL, 'appdb', 'app_rw', 'orders-api', '10.0.0.11', 'process 7104 still waiting for ShareLock on transaction 1001 after 1000.123 ms', 'public.orders', NULL, NULL, 1000, NULL),
    (5, 5, 65, 'temp_file', 'LOG', NULL, 'analytics', 'etl', NULL, NULL, 'temporary file: path "base/pgsql_tmp/pgsql_tmp7105.0", size 268435456', NULL, 'ui-smoke-temp', 268435456, NULL, NULL),
    (6, 3, 100, 'autovacuum', 'LOG', NULL, 'appdb', NULL, NULL, NULL, 'automatic vacuum of table "appdb.public.orders": index scans: 1', 'public.orders', NULL, NULL, 8500, 320))
    AS e(n, times, step, family, sev, state, db, usr, app, client, msg, relation, fingerprint, bytes, ms, pages)
CROSS JOIN LATERAL generate_series(0, e.times - 1) AS k
CROSS JOIN LATERAL (SELECT :'anchor'::timestamp - make_interval(mins => 3 + e.n + k * e.step) AS at) AS t;

-- Patroni (#12875): one cluster (a leader, a lagging replica, a replica that failed to start) and three promotions.
-- The panels show only for a server with an address. Nothing reads this one: the collectors need the connection, and ui-pg never has one.
UPDATE config.config_monitored_servers SET patroni_urls = 'http://127.0.0.1:1' WHERE server_id = :pgid;

INSERT INTO collect.pg_patroni_cluster (collection_id, collection_time, server_id, server_name, row_kind, scope, patroni_version, paused,
    system_identifier, member_name, role, state, timeline, lag_bytes, receive_lag_bytes, replay_lag_bytes)
SELECT 43000000 + m.n, :'anchor'::timestamp, :pgid, :'pgname', 'member', 'ui-cluster', '4.0.4', FALSE, '7300000000000000001',
       m.name, m.role, m.state, m.timeline, m.lag, m.lag, m.lag
FROM (VALUES (1, 'pg-node-1', 'leader', 'running', 4, NULL::bigint), (2, 'pg-node-2', 'replica', 'streaming', 4, 12582912),
    (3, 'pg-node-3', 'replica', 'start failed', NULL, NULL)) AS m(n, name, role, state, timeline, lag);

INSERT INTO collect.pg_patroni_history (collection_id, collection_time, server_id, server_name, system_identifier, timeline, lsn, reason,
    event_time, new_leader)
SELECT 44000000 + h.timeline, :'anchor'::timestamp, :pgid, :'pgname', '7300000000000000001', h.timeline, h.timeline * 67108864,
       'no recovery target specified', :'anchor'::timestamp - make_interval(days => 4 - h.timeline), h.leader
FROM (VALUES (1, 'pg-node-2'), (2, ''), (3, 'pg-node-1')) AS h(timeline, leader);

-- PostgreSQL panels, first block (#13365). Ids ride 60000000 to 76999999, one million per table, and the log rows ride 77000000.
-- pg_lock_stats: every 5 minutes for an hour. One session waits over 3 minutes behind an ungranted lock.
INSERT INTO collect.pg_lock_stats (collection_id, collection_time, server_id, server_name, database_name, lock_type, mode, granted, relation_oid,
    relation_name, backend_count, oldest_wait_ms)
SELECT 60000000 + 100 * l.n + k, :'anchor'::timestamp - make_interval(mins => k * 5), :pgid, :'pgname', l.db, l.type, l.mode, l.granted, l.oid,
       l.rel, l.backends, l.wait_ms
FROM generate_series(0, 11) AS k
CROSS JOIN (VALUES
    (1, 'appdb', 'relation', 'AccessExclusiveLock', FALSE, 16501::bigint, 'public.orders', 4::bigint, 185000::float8),
    (2, 'appdb', 'transactionid', 'ShareLock', FALSE, NULL, NULL, 2, 4200),
    (3, 'appdb', 'relation', 'RowExclusiveLock', TRUE, 16501, 'public.orders', 38, NULL),
    (4, 'appdb', 'relation', 'ShareUpdateExclusiveLock', TRUE, 16500, 'public.customer_order_line_adjustment_history_archive_partitioned_by_fiscal_month', 1, NULL),
    (5, 'analytics', 'relation', 'AccessShareLock', TRUE, 16502, 'public.events', 12, NULL),
    (6, 'analytics', 'advisory', 'ExclusiveLock', TRUE, NULL, NULL, 1, NULL))
    AS l(n, db, type, mode, granted, oid, rel, backends, wait_ms);

-- pg_session_states: every 5 minutes for an hour. Session 1 is idle in a transaction and holds the horizon.
INSERT INTO collect.pg_session_states (collection_id, collection_time, server_id, server_name, backend_id, pid, database_name, username,
    application_name, client_addr, backend_type, state, wait_event_type, wait_event, command_tag, query_id, state_duration_ms, xact_duration_ms,
    query_duration_ms, backend_duration_ms, xmin_age, xid_age, horizon_age, is_idle_in_transaction, is_horizon_holder, state_is_redacted,
    total_sessions, active_sessions, idle_in_transaction_sessions, reportable_sessions)
SELECT 61000000 + 100 * s.n + k, :'anchor'::timestamp - make_interval(mins => k * 5), :pgid, :'pgname', 6200 + s.n, 6200 + s.n, s.db, s.usr,
       s.app, s.addr, s.kind, s.state, s.wtype, s.wevent, s.tag, s.qid, s.ms - k * 300000, s.ms - k * 300000, s.ms - k * 300000, 86400000,
       s.xmin_age, s.xid_age, s.xmin_age, s.n = 1, s.n = 1, s.n = 5, 46, 9, 1, 5
FROM generate_series(0, 11) AS k
CROSS JOIN (VALUES
    (1, 'appdb', 'app_rw', 'orders-api', '10.0.0.11', 'client backend', 'idle in transaction', 'Client', 'ClientRead', 'UPDATE', 2::bigint, 9000000::bigint, 1850000::bigint, 1850000::bigint),
    (2, 'analytics', 'etl', 'nightly_revenue_recognition_and_customer_segmentation_loader_worker_07', '10.0.0.20', 'client backend', 'active', 'IO', 'DataFileRead', 'SELECT', 5, 5400000, 920000, NULL),
    (3, 'appdb', 'app_rw', 'billing', '10.0.0.13', 'client backend', 'active', 'Lock', 'transactionid', 'UPDATE', 2, 3700000, 1200, 1200),
    (4, 'appdb', NULL, '', NULL, 'autovacuum worker', 'active', NULL, NULL, 'VACUUM', NULL, 3600000, 0, NULL),
    (5, 'appdb', 'reporter', 'psql', '10.0.0.31', 'client backend', NULL, NULL, NULL, NULL, NULL, 3400000, 300, NULL))
    AS s(n, db, usr, app, addr, kind, state, wtype, wevent, tag, qid, ms, xmin_age, xid_age);

-- pg_xmin_horizon: every 5 minutes for an hour, one row per cause. The idle session of pg_session_states wins. The read leaves out a cause at age 0.
INSERT INTO collect.pg_xmin_horizon (collection_id, collection_time, server_id, server_name, source, xmin_age, holder, detail, is_winner)
SELECT 62000000 + 100 * x.n + k, :'anchor'::timestamp - make_interval(mins => k * 5), :pgid, :'pgname', x.source, greatest(x.age - k * x.step, 0),
       x.holder, x.detail, x.n = 1
FROM generate_series(0, 11) AS k
CROSS JOIN (VALUES
    (1, 'session', 1850000::bigint, 60000, '6201', 'user=app_rw application=orders-api state=idle in transaction'),
    (2, 'replication_slot_catalog', 250000, 5000, 'retired_reporting_subscription_slot_that_nobody_dropped_after_the_migration', 'slot_type=logical active=false'),
    (3, 'prepared_transaction', 90000, 5000, 'order-export-2041', NULL),
    (4, 'replication_slot', 45, 0, 'standby_a_slot', 'slot_type=physical active=true'),
    (5, 'standby_feedback', 0, 0, 'standby-a', 'state=streaming')) AS x(n, source, age, step, holder, detail);

-- pg_kernel_stats: cumulative counters every 10 minutes for the six statements of pg_statement_text. Statement 4 has no byte counts.
INSERT INTO collect.pg_kernel_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, exec_user_time_ms,
    exec_system_time_ms, plan_cpu_time_ms, exec_read_bytes, exec_write_bytes, minor_faults, major_faults, stats_since)
SELECT 63000000 + 1000 * q.n + c, :'anchor'::timestamp - make_interval(mins => c * 10), :pgid, :'pgname', q.db, q.n, (36 - c) * q.user_ms,
       (36 - c) * q.sys_ms, (36 - c) * 2, (36 - c) * q.read_bytes, (36 - c) * q.write_bytes, (36 - c) * 400, (36 - c) * q.faults,
       :'anchor'::timestamp - interval '30 days'
FROM generate_series(0, 35) AS c
CROSS JOIN (VALUES
    (1, 'appdb', 1900::float8, 210::float8, 1048576::bigint, 0::bigint, 0::bigint),
    (2, 'appdb', 1500, 420, 8388608, 41943040, 0),
    (3, 'appdb', 8800, 900, 53687091200, 0, 12),
    (4, 'appdb', 900, 380, NULL, NULL, 0),
    (5, 'analytics', 9900, 700, 8589934592, 134217728, 3),
    (6, 'analytics', 6100, 1500, 4294967296, 2147483648, 1)) AS q(n, db, user_ms, sys_ms, read_bytes, write_bytes, faults);

-- pg_predicate_stats: every 5 minutes for an hour. No index of pg_index_usage_stats covers orders.customer_id.
INSERT INTO collect.pg_predicate_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, column_name,
    operator, query_id, sample_count, rows_evaluated, rows_filtered, worst_estimate_error_ratio, sample_rate)
SELECT 64000000 + 100 * p.n + k, :'anchor'::timestamp - make_interval(mins => k * 5), :pgid, :'pgname', p.db, 'public', p.tbl, p.col, p.op, p.qid,
       p.samples * (12 - k), p.evaluated * (12 - k), p.filtered * (12 - k), p.ratio, 0.01
FROM generate_series(0, 11) AS k
CROSS JOIN (VALUES
    (1, 'appdb', 'orders', 'customer_id', '=', 1::bigint, 800::bigint, 4000000000::bigint, 3999200000::bigint, 420.5::float8),
    (2, 'appdb', 'orders', 'id', '=', 2, 1200, 1200, 0, 1),
    (3, 'analytics', 'events', 'created_at', '>=', 5, 90, 90000000, 61000000, 14.2),
    (4, 'appdb', 'customer_order_line_adjustment_history_archive_partitioned_by_fiscal_month', 'original_adjustment_reason_code_before_the_fiscal_year_migration', '=', 3, 40, 2400000, 2100000, NULL),
    (5, 'appdb', 'order_lines', 'product_id', '=', 3, 40, 800000, 640000, 3.1),
    (6, 'appdb', 'orders', 'status', '<>', 3, 40, 500000, 25000, 1.4))
    AS p(n, db, tbl, col, op, qid, samples, evaluated, filtered, ratio);

-- pg_autovacuum_stats: hourly for 6 hours. orders is far past its threshold, events only gets inserts, and user_sessions has autovacuum off.
INSERT INTO collect.pg_autovacuum_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name,
    live_tuples, dead_tuples, mods_since_analyze, inserts_since_vacuum, vacuum_threshold, insert_vacuum_threshold, analyze_threshold,
    autovacuum_disabled, total_bytes, last_vacuum, last_autovacuum, last_analyze, last_autoanalyze, vacuum_count, autovacuum_count, analyze_count,
    autoanalyze_count, is_partitioned_parent)
SELECT 65000000 + 100 * t.n + k, :'anchor'::timestamp - make_interval(hours => k), :pgid, :'pgname', t.db, 'public', t.tbl, t.live,
       t.dead - k * t.dead / 20, t.mods, t.ins - k * t.ins / 20, 50 + t.live / 5, 1000 + t.live / 5, 50 + t.live / 10, t.off, t.bytes, NULL,
       :'anchor'::timestamp - make_interval(hours => t.vac_h), NULL, :'anchor'::timestamp - make_interval(hours => t.ana_h), 0, t.vacs, 0, t.vacs * 2, FALSE
FROM generate_series(0, 5) AS k
CROSS JOIN (VALUES
    (1, 'appdb', 'orders', 12000000::bigint, 9600000::bigint, 7100000::bigint, 400000::bigint, FALSE, 21474836480::bigint, 216, 190, 41::bigint),
    (2, 'analytics', 'events', 900000000, 0, 310000000, 310000000, FALSE, 412316860416, NULL, 700, 0),
    (3, 'appdb', 'user_sessions', 500000, 2100000, 2600000, 90000, TRUE, 1610612736, NULL, NULL, 0),
    (4, 'appdb', 'customer_order_line_adjustment_history_archive_partitioned_by_fiscal_month', 40000000, 7900000, 300000, 12000, FALSE, 64424509440, 90, 80, 6),
    (5, 'appdb', 'customers', 250000, 1200, 900, 300, FALSE, 134217728, 3, 3, 212),
    (6, 'appdb', 'feature_flags', 0, 0, 0, 0, FALSE, 8192, NULL, NULL, 0))
    AS t(n, db, tbl, live, dead, mods, ins, off, bytes, vac_h, ana_h, vacs);

-- pg_plan_capture_readiness: two hourly checks of the eight facets. The threshold and the query id facets need work.
INSERT INTO collect.pg_plan_capture_readiness (collection_id, collection_time, server_id, server_name, facet, is_satisfied, observed, detail)
SELECT 66000000 + 100 * f.n + k, :'anchor'::timestamp - make_interval(hours => k), :pgid, :'pgname', f.facet, f.ok, f.observed, f.detail
FROM generate_series(0, 1) AS k
CROSS JOIN (VALUES
    (1, 'extension_available', FALSE, NULL, 'auto_explain is preload-only, so the extension list does not name it.'),
    (2, 'library_loaded', TRUE, 'shared_preload_libraries=pg_stat_statements,auto_explain,pg_stat_kcache,pg_qualstats,pg_cron', 'auto_explain is loaded through shared_preload_libraries.'),
    (3, 'capture_threshold', FALSE, '0', 'auto_explain is capturing EVERY statement, which is the setting to move off. Set auto_explain.log_min_duration to 1s.'),
    (4, 'plan_text_setting', TRUE, 'json', 'auto_explain writes plans as JSON, the format the plan capture reads.'),
    (5, 'plan_attribution', FALSE, '%m [%p] ', 'A captured plan has no query id, so it cannot be joined to its statement. Set log_line_prefix to ''%m [%p] %Q ''.'),
    (6, 'message_locale', TRUE, 'C', 'PostgreSQL writes its messages untranslated under this locale.'),
    (7, 'log_line_prefix_readable', TRUE, '%m [%p] ', 'log_line_prefix starts with a timestamp and carries the process id in brackets.'),
    (8, 'log_capture', TRUE, 'logging_collector=on', 'The server log is readable.')) AS f(n, facet, ok, observed, detail);

-- pg_plan_capture: one plan of statement 1 captured three times, and one plan with no query id.
INSERT INTO collect.pg_plan_capture (collection_id, collection_time, server_id, server_name, query_id, plan_hash, duration_ms, node_count,
    top_node_type, plan_json)
SELECT 67000000 + p.n, :'anchor'::timestamp - make_interval(mins => p.back), :pgid, :'pgname', p.qid, p.hash, p.ms, p.nodes, p.top, p.plan
FROM (VALUES
    (1, 15, 1::bigint, 'a1b2c3d4e5f60718', 8450.5::float8, 2, 'Limit', '{"Plan": {"Node Type": "Limit", "Startup Cost": 0.0, "Total Cost": 2510.4, "Plan Rows": 100, "Plan Width": 16, "Actual Rows": 100, "Actual Loops": 1, "Plans": [{"Node Type": "Seq Scan", "Parent Relationship": "Outer", "Relation Name": "orders", "Alias": "orders", "Startup Cost": 0.0, "Total Cost": 310220.0, "Plan Rows": 12, "Plan Width": 16, "Actual Rows": 5046, "Actual Loops": 1, "Filter": "(customer_id = $1)"}]}}'),
    (2, 45, 1, 'a1b2c3d4e5f60718', 7900, 2, 'Limit', NULL),
    (3, 95, 1, 'a1b2c3d4e5f60718', 9120, 2, 'Limit', NULL),
    (4, 70, NULL, '0f1e2d3c4b5a6978', 1201, 1, 'Seq Scan', '{"Plan": {"Node Type": "Seq Scan", "Relation Name": "events", "Alias": "events", "Startup Cost": 0.0, "Total Cost": 990.0, "Plan Rows": 1000, "Plan Width": 8}}'))
    AS p(n, back, qid, hash, ms, nodes, top, plan);

-- pg_table_bloat_stats: hourly for 6 hours. daily_sales has no statistics, so it has no estimate.
INSERT INTO collect.pg_table_bloat_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, heap_bytes,
    heap_pages, toast_bytes, index_bytes, live_tuples, dead_tuples, mods_since_analyze, last_analyzed, estimated_tuple_bytes, estimated_heap_pages,
    fillfactor, bloat_bytes_estimate, bloat_pct_estimate, estimate_unavailable, alignment_bytes, pgstattuple_available, seq_scan, seq_tup_read,
    idx_scan, idx_tup_fetch, n_tup_ins, n_tup_upd, n_tup_del, n_tup_hot_upd)
SELECT 68000000 + 100 * t.n + k, :'anchor'::timestamp - make_interval(hours => k), :pgid, :'pgname', t.db, 'public', t.tbl, t.pages * 8192, t.pages,
       t.toast, t.ix, t.live, t.dead, t.dead, CASE WHEN t.pct IS NOT NULL THEN :'anchor'::timestamp - interval '2 days' END,
       CASE WHEN t.pct IS NOT NULL THEN 120 END, (t.pages * (100 - t.pct) / 100)::bigint, 100, (t.pages * 8192 * t.pct / 100)::bigint, t.pct,
       t.pct IS NULL, 8, t.db = 'appdb', (6 - k) * 50, (6 - k) * t.live, (6 - k) * t.scans, (6 - k) * t.scans * 3, (6 - k) * 9000, (6 - k) * 40000,
       (6 - k) * 100, (6 - k) * 11000
FROM generate_series(0, 5) AS k
CROSS JOIN (VALUES
    (1, 'appdb', 'orders', 2097152::bigint, 0::bigint, 4294967296::bigint, 12000000::bigint, 9600000::bigint, 200000::bigint, 61.50::numeric),
    (2, 'analytics', 'events', 41943040, 0, 68719476736, 900000000, 0, 9000, 0.00),
    (3, 'appdb', 'customer_order_line_adjustment_history_archive_partitioned_by_fiscal_month', 6291456, 1073741824, 12884901888, 40000000, 7900000, 300, 22.75),
    (4, 'appdb', 'user_sessions', 131072, 536870912, 268435456, 500000, 2100000, 70000, 84.10),
    (5, 'appdb', 'customers', 8192, 0, 67108864, 250000, 1200, 95000, 3.20),
    (6, 'analytics', 'daily_sales', 4096, 0, 0, 80000, 0, 0, NULL)) AS t(n, db, tbl, pages, toast, ix, live, dead, scans, pct);

-- pg_index_bloat: hourly for 6 hours. Two measured indexes, three estimated ones and one that was skipped.
INSERT INTO collect.pg_index_bloat (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, index_name,
    index_bytes, tree_level, internal_pages, leaf_pages, empty_pages, deleted_pages, avg_leaf_density, leaf_fragmentation, skipped_reason,
    index_pages, table_rows, fillfactor, est_tuple_bytes, est_leaf_pages, est_bloat_pct, est_reclaimable_bytes, pgstattuple_available)
SELECT 69000000 + 100 * i.n + k, :'anchor'::timestamp - make_interval(hours => k), :pgid, :'pgname', i.db, 'public', i.tbl, i.ix, i.pages * 8192,
       CASE WHEN i.density IS NOT NULL THEN 2 END, CASE WHEN i.density IS NOT NULL THEN i.pages / 200 END,
       CASE WHEN i.density IS NOT NULL THEN i.pages * 99 / 100 END, CASE WHEN i.density IS NOT NULL THEN 0 END,
       CASE WHEN i.density IS NOT NULL THEN i.pages / 300 END, i.density, CASE WHEN i.density IS NOT NULL THEN round((100 - i.density)::numeric, 2) END, i.skipped,
       i.pages, i.live, 90, CASE WHEN i.pct IS NOT NULL THEN 24 END, (i.pages * (100 - i.pct) / 100)::bigint, i.pct,
       (i.pages * 8192 * i.pct / 100)::bigint, i.db = 'appdb'
FROM generate_series(0, 5) AS k
CROSS JOIN (VALUES
    (1, 'appdb', 'orders', 'orders_status_idx', 131072::bigint, 12000000::bigint, 31.5::float8, NULL::float8, NULL::text),
    (2, 'appdb', 'orders', 'orders_pkey', 98304, 12000000, 89.9, NULL, NULL),
    (3, 'appdb', 'customer_order_line_adjustment_history_archive_partitioned_by_fiscal_month', 'customer_order_line_adjustment_history_archive_reason_code_idx', 524288, 40000000, NULL, 47.2, NULL),
    (4, 'appdb', 'order_lines', 'order_lines_order_id_product_id_key', 65536, 30000000, NULL, 12.0, NULL),
    (5, 'analytics', 'events', 'events_pkey', 4194304, 900000000, NULL, 0, NULL),
    (6, 'analytics', 'events', 'events_payload_idx', 2097152, 900000000, NULL, NULL, 'not a btree index')) AS i(n, db, tbl, ix, pages, live, density, pct, skipped);

-- pg_index_usage_stats: hourly for 6 hours. One index is never scanned, one is invalid, and one backs a constraint.
INSERT INTO collect.pg_index_usage_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, index_name,
    index_scans, tuples_read, tuples_fetched, blocks_read, blocks_hit, index_bytes, table_bytes, is_unique, is_primary_key, is_valid, is_ready,
    is_replica_identity, is_partial, is_expression, supports_constraint, index_method, column_count, index_definition, last_scan, stats_reset, is_attached)
SELECT 70000000 + 100 * i.n + k, :'anchor'::timestamp - make_interval(hours => k), :pgid, :'pgname', i.db, 'public', i.tbl, i.ix,
       (6 - k) * i.scans, (6 - k) * i.scans * 4, (6 - k) * i.scans * 3, (6 - k) * i.scans / 50, (6 - k) * i.scans * 5, i.bytes, i.tbytes,
       i.uniq, i.pk, i.valid, TRUE, FALSE, FALSE, FALSE, i.cons, i.method, i.cols, i.def,
       CASE WHEN i.scans > 0 THEN :'anchor'::timestamp - make_interval(hours => k, mins => 1) END, :'anchor'::timestamp - interval '30 days', FALSE
FROM generate_series(0, 5) AS k
CROSS JOIN (VALUES
    (1, 'appdb', 'orders', 'orders_pkey', 900000::bigint, 805306368::bigint, 17179869184::bigint, TRUE, TRUE, TRUE, TRUE, 'btree', 1, 'CREATE UNIQUE INDEX orders_pkey ON public.orders USING btree (id)'),
    (2, 'appdb', 'orders', 'orders_status_idx', 0, 1073741824, 17179869184, FALSE, FALSE, TRUE, FALSE, 'btree', 1, 'CREATE INDEX orders_status_idx ON public.orders USING btree (status)'),
    (3, 'appdb', 'orders', 'orders_created_at_idx_ccnew', 0, 402653184, 17179869184, FALSE, FALSE, FALSE, FALSE, 'btree', 1, 'CREATE INDEX orders_created_at_idx_ccnew ON public.orders USING btree (created_at)'),
    (4, 'appdb', 'order_lines', 'order_lines_order_id_product_id_key', 0, 536870912, 6442450944, TRUE, FALSE, TRUE, TRUE, 'btree', 2, 'CREATE UNIQUE INDEX order_lines_order_id_product_id_key ON public.order_lines USING btree (order_id, product_id)'),
    (5, 'appdb', 'customer_order_line_adjustment_history_archive_partitioned_by_fiscal_month', 'customer_order_line_adjustment_history_archive_reason_code_idx', 12, 4294967296, 51539607552, FALSE, FALSE, TRUE, FALSE, 'btree', 1, 'CREATE INDEX customer_order_line_adjustment_history_archive_reason_code_idx ON public.customer_order_line_adjustment_history_archive_partitioned_by_fiscal_month USING btree (reason_code)'),
    (6, 'analytics', 'events', 'events_payload_idx', 40, 17179869184, 343597383680, FALSE, FALSE, TRUE, FALSE, 'gin', 1, 'CREATE INDEX events_payload_idx ON public.events USING gin (payload)'))
    AS i(n, db, tbl, ix, scans, bytes, tbytes, uniq, pk, valid, cons, method, cols, def);

-- pg_column_stats: two hourly captures. orders.status is skewed, and payload has no ordering.
INSERT INTO collect.pg_column_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, column_name,
    n_distinct, null_frac, avg_width, correlation, top_value_frequency, common_value_count)
SELECT 71000000 + 100 * s.n + k, :'anchor'::timestamp - make_interval(hours => k), :pgid, :'pgname', s.db, 'public', s.tbl, s.col, s.nd, s.nulls,
       s.width, s.corr, s.top, s.common
FROM generate_series(0, 1) AS k
CROSS JOIN (VALUES
    (1, 'appdb', 'orders', 'status', 5::float8, 0::float8, 9, 0.31::float8, 0.968::float8, 5),
    (2, 'appdb', 'orders', 'id', -1, 0, 8, 1, NULL, 0),
    (3, 'appdb', 'orders', 'customer_id', 248000, 0, 8, 0.002, 0.0012, 100),
    (4, 'analytics', 'events', 'payload', -0.42, 0.11, 812, NULL, 0.0004, 12),
    (5, 'appdb', 'customer_order_line_adjustment_history_archive_partitioned_by_fiscal_month', 'original_adjustment_reason_code_before_the_fiscal_year_migration', 14, 0.93, 4, -0.08, 0.041, 14),
    (6, 'analytics', 'events', 'created_at', 2147483647, 0, 8, 0.999, 0.0001, 100)) AS s(n, db, tbl, col, nd, nulls, width, corr, top, common);

-- pg_buffer_usage: every 5 minutes for an hour. An 8 GB pool of 1048576 buffers, with no free ones.
INSERT INTO collect.pg_buffer_usage (collection_id, collection_time, server_id, server_name, database_name, relation_name, relation_kind, buffers,
    dirty_buffers, avg_usage_count, pool_buffers_total, pool_buffers_used)
SELECT 72000000 + 100 * b.n + k, :'anchor'::timestamp - make_interval(mins => k * 5), :pgid, :'pgname', b.db, b.rel, b.kind, b.buffers, b.dirty,
       b.usage, 1048576, 1048576
FROM generate_series(0, 11) AS k
CROSS JOIN (VALUES
    (1, 'appdb', 'public.orders', 'table', 612000::bigint, 401000::bigint, 4.8::float8),
    (2, 'appdb', 'public.customer_order_line_adjustment_history_archive_partitioned_by_fiscal_month', 'table', 190000, 1200, 1.2),
    (3, 'analytics', 'public.events', 'table', 121000, 0, 0.6),
    (4, 'appdb', 'public.orders_pkey', 'index', 84000, 3100, 5),
    (5, NULL, 'pg_catalog.pg_authid', 'table', 12, 0, 3.5)) AS b(n, db, rel, kind, buffers, dirty, usage);

-- pg_extension_availability: two hourly captures, eight extensions in each of two databases.
INSERT INTO collect.pg_extension_availability (collection_id, collection_time, server_id, server_name, database_name, extension_name, state,
    installed_version, default_version, is_monitoring_relevant, comment)
SELECT 73000000 + 100 * e.n + 10 * d.n + k, :'anchor'::timestamp - make_interval(hours => k), :pgid, :'pgname', d.db, e.name,
       CASE WHEN d.n = 2 AND e.state = 'installed' AND e.n > 1 THEN 'available' ELSE e.state END,
       CASE WHEN d.n = 2 AND e.state = 'installed' AND e.n > 1 THEN NULL ELSE e.ver END, e.dflt, TRUE, e.comment
FROM generate_series(0, 1) AS k
CROSS JOIN (VALUES (1, 'appdb'), (2, 'analytics')) AS d(n, db)
CROSS JOIN (VALUES
    (1, 'pg_stat_statements', 'installed', '1.10', '1.10', 'Per-statement execution counters.'),
    (2, 'pgstattuple', 'installed', '1.5', '1.5', 'Exact heap and index bloat.'),
    (3, 'pg_buffercache', 'installed', '1.4', '1.4', 'What is resident in shared buffers, by relation.'),
    (4, 'pg_stat_kcache', 'outdated', '2.2.1', '2.3.0', 'Real OS CPU and disk per query, on top of pg_stat_statements.'),
    (5, 'pg_qualstats', 'installed', '2.1.1', '2.1.1', 'Predicate statistics.'),
    (6, 'hypopg', 'absent', NULL, NULL, 'Hypothetical indexes, for testing an index without building it.'),
    (7, 'pg_trgm', 'available', NULL, '1.6', NULL),
    (8, 'pg_cron', 'installed', '1.6', '1.6', 'In-database scheduling.')) AS e(n, name, state, ver, dflt, comment);

-- pg_subscription_stats: every 5 minutes for an hour. One healthy, one that keeps failing to apply, and one disabled.
INSERT INTO collect.pg_subscription_stats (collection_id, collection_time, server_id, server_name, subscription_name, database_name, enabled,
    apply_pid, sync_worker_count, received_lsn, latest_end_lsn, last_msg_receipt_time, latest_end_time, lag_seconds, apply_error_count,
    sync_error_count, stats_reset)
SELECT 74000000 + 100 * s.n + k, t.at, :pgid, :'pgname', s.name, s.db, s.enabled, s.pid, 0, s.lsn, s.lsn,
       t.at - make_interval(secs => s.lag), t.at - make_interval(secs => s.lag), s.lag, greatest(s.errors - k * 6, 0), 0,
       :'anchor'::timestamp - interval '30 days'
FROM generate_series(0, 11) AS k
CROSS JOIN LATERAL (SELECT :'anchor'::timestamp - make_interval(mins => k * 5) AS at) AS t
CROSS JOIN (VALUES
    (1, 'orders_from_primary', 'appdb', TRUE, 7101::bigint, '3A/5F0012C8', 2::float8, 0::bigint),
    (2, 'billing_ledger_changes_from_the_legacy_accounting_cluster_for_month_end', 'appdb', TRUE, 7102, '12/0000A120', 5400, 384),
    (3, 'reference_data', 'analytics', FALSE, NULL, NULL, NULL, 0)) AS s(n, name, db, enabled, pid, lsn, lag, errors);

-- pg_slru_stats: cumulative counters every 10 minutes for 6 hours. Subtrans reads from disk most.
INSERT INTO collect.pg_slru_stats (collection_id, collection_time, server_id, server_name, name, blks_zeroed, blks_hit, blks_read, blks_written,
    blks_exists, flushes, truncates, stats_reset, postmaster_start_time)
SELECT 75000000 + 1000 * s.n + c, :'anchor'::timestamp - make_interval(mins => c * 10), :pgid, :'pgname', s.name, (36 - c) * s.zeroed,
       (36 - c) * s.hit, (36 - c) * s.read, (36 - c) * s.written, 0, (36 - c), (36 - c) / 12, :'anchor'::timestamp - interval '30 days',
       :'anchor'::timestamp - interval '30 days'
FROM generate_series(0, 35) AS c
CROSS JOIN (VALUES
    (1, 'Subtrans', 40::bigint, 90000000000::bigint, 1200000::bigint, 900::bigint), (2, 'Xact', 2, 4000000, 300, 120),
    (3, 'MultiXactMember', 6, 800000, 45000, 700), (4, 'MultiXactOffset', 1, 600000, 9000, 200), (5, 'CommitTs', 0, 0, 0, 0),
    (6, 'Notify', 0, 0, 0, 0), (7, 'Serial', 0, 0, 0, 0), (8, 'other', 0, 0, 0, 0)) AS s(n, name, zeroed, hit, read, written);

-- pg_cron_job_runs: the job list 4 hours back (a marker row and four jobs) and the finished runs since. The table never holds an
-- unfinished run, so job 3 (still in its first run) has none. The last run of job 2 failed.
INSERT INTO collect.pg_cron_job_runs (collection_id, collection_time, server_id, server_name, database_name, job_id, job_name, schedule,
    job_database, job_username, active)
SELECT 76000000 + j.n, :'anchor'::timestamp - interval '4 hours', :pgid, :'pgname', 'appdb', j.id, j.name, j.schedule, j.db, j.usr, j.active
FROM (VALUES
    (0, NULL::bigint, NULL, NULL, NULL, NULL, NULL::boolean),
    (1, 1, 'refresh-daily-sales', '*/30 * * * *', 'analytics', 'etl', TRUE),
    (2, 2, 'purge-user-sessions', '0 * * * *', 'appdb', 'app_rw', TRUE),
    (3, 3, 'rebuild_customer_order_line_adjustment_history_archive_summary_by_region', '0 3 * * *', 'appdb', 'app_rw', TRUE),
    (4, 4, NULL, '0 0 1 * *', 'appdb', 'reporter', FALSE)) AS j(n, id, name, schedule, db, usr, active);

INSERT INTO collect.pg_cron_job_runs (collection_id, collection_time, server_id, server_name, database_name, job_id, job_name, schedule,
    job_database, job_username, active, run_id, status, return_message, start_time, end_time)
SELECT 76001000 + 100 * j.id + r, e.at + interval '1 minute', :pgid, :'pgname', 'appdb', j.id, j.name, j.schedule, j.db, j.usr, TRUE, j.id * 100 - r,
       CASE WHEN j.id = 2 AND r = 0 THEN 'failed' ELSE 'succeeded' END,
       CASE WHEN j.id = 2 AND r = 0 THEN 'ERROR:  canceling statement due to lock timeout' ELSE '1 row' END, e.at - make_interval(secs => j.secs), e.at
FROM (VALUES (1::bigint, 'refresh-daily-sales', '*/30 * * * *', 'analytics', 'etl', 30, 95, 8), (2, 'purge-user-sessions', '0 * * * *', 'appdb', 'app_rw', 60, 0, 4))
    AS j(id, name, schedule, db, usr, every, secs, runs)
CROSS JOIN LATERAL generate_series(0, j.runs - 1) AS r
CROSS JOIN LATERAL (SELECT :'anchor'::timestamp - make_interval(mins => 5 + r * j.every) AS at) AS e;

-- collection_log for every ui-pg collector that has rows and no log row above. A reader calls a row current when it is newer than the
-- collector's second newest run, so each log time is the time of a capture. log_id 77000000 + 1000 * collector + k.
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT 77000000 + 1000 * cl.n + k, :pgid, :'pgname', cl.name, :'anchor'::timestamp - make_interval(mins => cl.back + k * cl.every), 80 + cl.n, 'SUCCESS', cl.row_count
FROM (VALUES
    (1, 'pg_lock_stats', 5, 12, 0, 6), (2, 'pg_session_states', 5, 12, 0, 5), (3, 'pg_xmin_horizon', 5, 12, 0, 5),
    (4, 'pg_kernel_stats', 10, 36, 0, 6), (5, 'pg_predicate_stats', 5, 12, 0, 6), (6, 'pg_autovacuum_stats', 60, 6, 0, 6),
    (7, 'pg_plan_capture_readiness', 60, 2, 0, 8), (8, 'pg_plan_capture', 5, 20, 0, 0), (9, 'pg_table_bloat_stats', 60, 6, 0, 6),
    (10, 'pg_index_bloat', 60, 6, 0, 6), (11, 'pg_index_usage_stats', 60, 6, 0, 6), (12, 'pg_column_stats', 60, 2, 0, 6),
    (13, 'pg_buffer_usage', 5, 12, 0, 5), (14, 'pg_extension_availability', 60, 2, 0, 16), (15, 'pg_subscription_stats', 5, 12, 0, 3),
    (16, 'pg_slru_stats', 10, 36, 0, 8), (17, 'pg_cron_job_runs', 5, 48, 0, 0),
    (18, 'pg_connection_stats', 1, 360, 0, 5), (19, 'pg_server_config', 1500, 2, 60, 5), (20, 'pg_database_size_stats', 1440, 7, 10, 2),
    (21, 'pg_host_stats', 10, 36, 0, 1), (22, 'pg_cpu_utilization', 1, 360, 0, 1), (23, 'pg_wait_sampling', 5, 72, 0, 2),
    (24, 'pg_function_stats', 10, 36, 0, 3), (25, 'pg_replication_slots', 10, 36, 0, 3), (26, 'pg_replication_stats', 5, 72, 0, 3),
    (27, 'pg_standby_stats', 5, 72, 0, 1), (28, 'pg_autovacuum_workers', 5, 72, 0, 2), (29, 'pg_disk_usage', 5, 72, 0, 1),
    (30, 'pg_sequence_capacity', 1440, 2, 0, 3), (31, 'pg_wraparound_stats', 1440, 7, 10, 2), (32, 'pg_wraparound_tables', 60, 1, 5, 3),
    (33, 'pg_write_stats', 5, 72, 0, 1), (34, 'pg_io_stats', 10, 36, 0, 3), (35, 'pg_deadlocks', 5, 72, 0, 0), (36, 'pg_log_events', 5, 72, 0, 1),
    (37, 'pg_schema_changes', 5, 72, 0, 0), (38, 'pg_security_checks', 60, 1, 10, 11), (39, 'pg_patroni_cluster', 5, 1, 0, 3),
    (40, 'pg_patroni_history', 5, 1, 0, 3), (41, 'pg_pgbouncer_pools', 5, 73, 0, 4), (42, 'pg_pgbouncer_stats', 5, 73, 0, 2),
    (43, 'pg_pgbouncer_clients', 5, 1, 0, 5)) AS cl(n, name, every, runs, back, row_count)
CROSS JOIN LATERAL generate_series(0, cl.runs - 1) AS k;

-- PgBouncer (#12844): one address with a console and three pools (one with clients waiting, one paused) every 5 minutes for 6 hours,
-- two databases with rising counters, and one snapshot of five client groups.
INSERT INTO collect.pg_pgbouncer_pools (collection_id, collection_time, server_id, server_name, pgbouncer_address, is_total, console_status,
    version, default_pool_size, max_client_conn, database_name, username, pool_mode, clients_active, clients_waiting, max_wait_us,
    servers_active, servers_idle, servers_used, servers_tested, servers_login, backend_host, backend_port, pool_size, paused)
SELECT 45000000 + k * 10 + p.n, :'anchor'::timestamp - make_interval(mins => k * 5), :pgid, :'pgname', 'pgbouncer:6432', p.total,
       CASE WHEN p.total THEN 'ok' END, CASE WHEN p.total THEN '1.23.1' END, CASE WHEN p.total THEN 20 END, CASE WHEN p.total THEN 500 END,
       p.db, p.usr, p.mode, p.active, p.waiting, p.wait_us, p.sv, p.idle, 0, 0, 0, p.host, p.port, p.size, p.paused
FROM generate_series(0, 72) AS k
CROSS JOIN (VALUES
    (0, TRUE, NULL::varchar, NULL::varchar, NULL::varchar, 63::bigint, 14::bigint, 12000000::bigint, NULL::bigint, NULL::bigint, NULL::varchar, NULL::int, NULL::bigint, NULL::boolean),
    (1, FALSE, 'appdb', 'app_rw', 'transaction', 40, 14, 12000000, 20, 0, 'db1', 5432, 20, FALSE),
    (2, FALSE, 'analytics', 'etl', 'session', 3, 0, 0, 3, 5, 'db1', 5432, 10, FALSE),
    (3, FALSE, 'reports', 'reporter', 'session', 0, 0, 0, 0, 2, 'db1', 5432, 5, TRUE))
    AS p(n, total, db, usr, mode, active, waiting, wait_us, sv, idle, host, port, size, paused);

INSERT INTO collect.pg_pgbouncer_stats (collection_id, collection_time, server_id, server_name, pgbouncer_address, database_name,
    transactions, queries, server_assignments, received_bytes, sent_bytes, transaction_time_us, query_time_us, wait_time_us, client_logins)
SELECT 46000000 + k * 10 + d.n, :'anchor'::timestamp - make_interval(mins => k * 5), :pgid, :'pgname', 'pgbouncer:6432', d.db,
       t.q / 2, t.q, t.q / 2, t.q * 200, t.q * 900, t.q * 2000, t.q * 1500, t.q * 100, t.q / 100
FROM generate_series(0, 72) AS k
CROSS JOIN (VALUES (1, 'appdb', 30000), (2, 'analytics', 3000)) AS d(n, db, step)
CROSS JOIN LATERAL (SELECT (73 - k)::bigint * d.step AS q) AS t;

INSERT INTO collect.pg_pgbouncer_clients (collection_id, collection_time, server_id, server_name, pgbouncer_address, is_other, state,
    database_name, username, application_name, client_addr, clients, max_wait_us, groups_total)
SELECT 47000000 + c.n, :'anchor'::timestamp, :pgid, :'pgname', 'pgbouncer:6432', c.other, c.state, c.db, c.usr, c.app, c.addr, c.clients, c.wait_us, 9
FROM (VALUES
    (1, FALSE, 'active', 'appdb', 'app_rw', 'orders-api', '10.0.0.11', 34::bigint, 0::bigint),
    (2, FALSE, 'waiting', 'appdb', 'app_rw', 'orders-api', '10.0.0.12', 14, 12000000),
    (3, FALSE, 'active', 'analytics', 'etl', 'loader', '10.0.0.20', 3, 0),
    (4, FALSE, 'active', 'appdb', 'app_rw', 'billing', '10.0.0.13', 6, 0),
    (5, TRUE, NULL, NULL, NULL, NULL, NULL, 6, 0))
    AS c(n, other, state, db, usr, app, addr, clients, wait_us);

-- ---------------------------------------------------------------------------------------------------------------
-- ui-cloud-pg (#13365): an Aurora PostgreSQL cluster, for the panels fed by the cloud provider. Ids ride 70000000 and up.
-- ---------------------------------------------------------------------------------------------------------------
SELECT server_id AS cpgid, host AS cpgname
FROM config.config_monitored_servers
WHERE name = 'ui-cloud-pg'
\gset

INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, engine_kind, postgres_major_version, is_aws_rds, created_date, modified_date)
VALUES (:cpgid, :'cpgname', 'ui-cloud-pg', TRUE, 'aurora-postgres', 16, TRUE,
        (:'anchor'::timestamp) - interval '7 days', :'anchor'::timestamp)
ON CONFLICT (server_id) DO UPDATE SET
    server_name = EXCLUDED.server_name, display_name = EXCLUDED.display_name, is_enabled = TRUE,
    engine_kind = 'aurora-postgres', postgres_major_version = 16, is_aws_rds = TRUE, modified_date = EXCLUDED.modified_date;

INSERT INTO collect.pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback,
    blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset, numbackends)
SELECT 70000000 + 1000 * d.n + m.m, m.t, :cpgid, :'cpgname', d.db,
       (360 - m.m) * d.commits, (360 - m.m) * d.rollbacks, (360 - m.m) * d.reads, (360 - m.m) * d.hits,
       (360 - m.m) / 30, (360 - m.m) * 4096, 0,
       (:'anchor'::timestamp) - interval '30 days', d.backends + (m.m % 3)
FROM ui_minutes m
CROSS JOIN (VALUES (1, 'appdb', 2400, 6, 300, 60000, 40), (2, 'analytics', 90, 0, 5000, 9000, 4)) AS d(n, db, commits, rollbacks, reads, hits, backends);

INSERT INTO collect.pg_wait_stats (collection_id, collection_time, server_id, server_name, wait_type_id, wait_event_id, wait_type, wait_event,
    waits, wait_time_us, delta_waits, delta_wait_time_us, sample_interval_seconds)
SELECT 71000000 + 1000 * w.n + m.m, m.t, :cpgid, :'cpgname', w.n, w.n * 10, w.wait_type, w.wait_event,
       (360 - m.m) * w.waits, (360 - m.m) * w.us, w.waits, w.us, 60
FROM ui_minutes m
CROSS JOIN (VALUES (1, 'IO', 'XactSync', 900, 2500000), (2, 'IO', 'DataFileRead', 300, 1100000), (3, 'LWLock', 'buffer_content', 40, 90000))
    AS w(n, wait_type, wait_event, waits, us);

-- Instance CPU: one a minute, with a 20 minute peak at 97 percent an hour back. The capacity follows the CPU, up to the 16 ACU maximum.
INSERT INTO collect.pg_cpu_utilization (collection_id, collection_time, server_id, server_name, sample_time, cpu_percent,
    acu_utilization_percent, serverless_capacity_acu, max_configured_acu)
SELECT 72000000 + m.m, m.t, :cpgid, :'cpgname', m.t, c.cpu, c.cpu, 16 * c.cpu / 100, 16
FROM ui_minutes m
CROSS JOIN LATERAL (SELECT CASE WHEN m.m BETWEEN 60 AND 79 THEN 97 ELSE 25 + (m.m % 20) END::float8 AS cpu) AS c;

INSERT INTO collect.pg_instance_events (collection_id, collection_time, server_id, server_name, event_time, source_type, source_id, event_kind,
    categories, message)
SELECT 73000000 + e.n, :'anchor'::timestamp - make_interval(mins => e.back - 2), :cpgid, :'cpgname', :'anchor'::timestamp - make_interval(mins => e.back),
       e.stype, e.sid, e.kind, e.categories, e.message
FROM (VALUES
    (1, 75, 'db-cluster', 'orders-cluster', 'failover', 'failover', 'Started cross AZ failover to DB instance: orders-writer'),
    (2, 74, 'db-instance', 'orders-reader-a', 'restart', 'availability', 'DB instance restarted'),
    (3, 73, 'db-cluster', 'orders-cluster', 'failover', 'failover', 'Completed failover to DB instance: orders-writer'),
    (4, 130, 'db-instance', 'orders-reporting-reader-for-the-finance-month-end-close-jobs', 'low_storage', 'low storage',
        'The free storage capacity for DB instance orders-reporting-reader-for-the-finance-month-end-close-jobs is low at 2% of the provisioned local storage. Sorts, hash joins and temporary tables that do not fit in memory are written there, and a statement that needs more than what is left fails. Move the instance to a larger class or lower work_mem use.'),
    (5, 200, 'db-instance', 'orders-writer', 'parameter_change', 'configuration change', 'Updated to use DBParameterGroup orders-pg16'),
    (6, 260, 'db-cluster', 'orders-cluster', 'maintenance', 'maintenance', 'Database cluster engine version upgrade is available'),
    (7, 330, 'db-cluster', 'orders-cluster', 'other', NULL, 'Automated cluster snapshot created'))
    AS e(n, back, stype, sid, kind, categories, message);

-- Two datapoints of each metric. The read shows the newer one, and the newest ReplicaLag reading is 3 hours old.
INSERT INTO collect.pg_instance_metrics (collection_id, collection_time, server_id, server_name, metric_time, source_id, metric_name, metric_value, unit)
SELECT 74000000 + 100 * k + s.n, :'anchor'::timestamp - make_interval(mins => s.back + k * 5), :cpgid, :'cpgname',
       :'anchor'::timestamp - make_interval(mins => s.back + k * 5 + 1), s.sid, s.metric, s.value, s.unit
FROM generate_series(0, 1) AS k
CROSS JOIN (VALUES
    (1, 0, 'orders-writer', 'FreeLocalStorage', 64424509440::float8, 'bytes'),
    (2, 0, 'orders-reporting-reader-for-the-finance-month-end-close-jobs', 'FreeLocalStorage', 734003200, 'bytes'),
    (3, 0, 'orders-writer', 'ServerlessDatabaseCapacity', 6.5, 'ACU'),
    (4, 0, 'orders-reader-a', 'AuroraReplicaLag', 18.4, 'milliseconds'),
    (5, 0, 'orders-cluster', 'AuroraReplicaLagMaximum', 45210, 'milliseconds'),
    (6, 0, 'orders-cluster', 'VolumeReadIOPs', 9876543210, 'count'),
    (7, 0, 'orders-reader-a', 'DatabaseConnections', 0, 'count'),
    (8, 180, 'orders-reader-a', 'CPUUtilization', 3.25, 'percent')) AS s(n, back, sid, metric, value, unit);

-- Two hourly snapshots. The read takes the newest whole one.
INSERT INTO collect.pg_instance_cluster (collection_id, collection_time, server_id, server_name, row_kind, item_id, role, parameter_group_status,
    observed_time, instance_class, storage_type, min_acu, max_acu)
SELECT 75000000 + 100 * k + c.n, :'anchor'::timestamp - make_interval(hours => k), :cpgid, :'cpgname', 'member', c.item, c.role, c.params,
       :'anchor'::timestamp - make_interval(hours => k, mins => 12), c.class, c.storage, c.min_acu, c.max_acu
FROM generate_series(0, 1) AS k
CROSS JOIN (VALUES
    (1, 'orders-writer', 'writer', 'in-sync', 'db.serverless', 'aurora', 2::float8, 16::float8),
    (2, 'orders-reader-a', 'reader', 'pending-reboot', 'db.r6g.large', 'aurora', NULL, NULL),
    (3, 'orders-reporting-reader-for-the-finance-month-end-close-jobs', 'reader', NULL, NULL, NULL, NULL, NULL))
    AS c(n, item, role, params, class, storage, min_acu, max_acu);

INSERT INTO collect.pg_instance_cluster (collection_id, collection_time, server_id, server_name, row_kind, item_id, action, description,
    current_apply_date, auto_applied_after_date, opt_in_status)
SELECT 75000050 + 100 * k + c.n, :'anchor'::timestamp - make_interval(hours => k), :cpgid, :'cpgname', 'maintenance', c.item, c.action, c.descr,
       :'anchor'::timestamp + c.applies, :'anchor'::timestamp + c.auto, c.opt
FROM generate_series(0, 1) AS k
CROSS JOIN (VALUES
    (1, 'orders-cluster', 'system-update', 'New Operating System update is available', interval '2 days', interval '9 days', 'next-maintenance'),
    (2, 'orders-writer', 'ca-certificate-rotation', 'Rotate the CA certificate of the instance', NULL, NULL, NULL))
    AS c(n, item, action, descr, applies, auto, opt);

INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT 76000000 + 1000 * cl.n + k, :cpgid, :'cpgname', cl.name,
       :'anchor'::timestamp - make_interval(mins => k * 5), 90 + k, 'SUCCESS', cl.rows_collected
FROM generate_series(0, 71) AS k
CROSS JOIN (VALUES (1, 'pg_database_stats', 2), (2, 'pg_wait_stats', 3), (3, 'pg_cpu_utilization', 5), (4, 'pg_instance_events', 0),
    (5, 'pg_instance_metrics', 8), (6, 'pg_instance_cluster', 5)) AS cl(n, name, rows_collected)
WHERE cl.n <> 6 OR k % 12 = 0;

-- ---------------------------------------------------------------------------------------------------------------
-- ui-cloud-sql (#13365): a SQL Server on Amazon RDS, for the cloud panels of the changes tab. Ids ride 80000000 and up.
-- ---------------------------------------------------------------------------------------------------------------
SELECT server_id AS csid, host AS csname
FROM config.config_monitored_servers
WHERE name = 'ui-cloud-sql'
\gset

INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_engine_edition, sql_major_version, engine_kind, is_aws_rds,
    is_aws_rds_web_or_express, is_cloud_sql, created_date, modified_date)
VALUES (:csid, :'csname', 'ui-cloud-sql', TRUE, 2, 16, 'sqlserver', TRUE, FALSE, FALSE,
        (:'anchor'::timestamp) - interval '7 days', :'anchor'::timestamp)
ON CONFLICT (server_id) DO UPDATE SET
    server_name = EXCLUDED.server_name, display_name = EXCLUDED.display_name, is_enabled = TRUE,
    sql_engine_edition = 2, sql_major_version = 16, engine_kind = 'sqlserver', is_aws_rds = TRUE, is_aws_rds_web_or_express = FALSE,
    is_cloud_sql = FALSE, modified_date = EXCLUDED.modified_date;

INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization, sample_time_utc)
SELECT 80000000 + m, t, :csid, :'csname', t, 35 + (m % 25), 2 + (m % 3), t
FROM ui_minutes;

INSERT INTO collect.instance_cloud_events (collection_id, collection_time, server_id, server_name, event_time, source_type, source_id, event_kind,
    categories, message)
SELECT 81000000 + e.n, :'anchor'::timestamp - make_interval(mins => e.back - 2), :csid, :'csname', :'anchor'::timestamp - make_interval(mins => e.back),
       'db-instance', 'billing-sql', e.kind, e.categories, e.message
FROM (VALUES
    (1, 45, 'failover', 'failover', 'Multi-AZ instance failover completed'),
    (2, 46, 'restart', 'availability', 'DB instance restarted'),
    (3, 47, 'failover', 'failover', 'Multi-AZ instance failover started'),
    (4, 120, 'low_storage', 'low storage', 'The free storage capacity for DB instance billing-sql is low at 4% of the provisioned storage [Provisioned Storage: 500 GB, Free Storage: 20 GB]. Increase the provisioned storage, or turn on storage autoscaling, so that the instance does not stop accepting writes when the volume is full. New backups can fail before that point.'),
    (5, 210, 'parameter_change', 'configuration change', 'Updated parameter max degree of parallelism to 8 with apply method immediate'),
    (6, 300, 'maintenance', 'maintenance', 'Offline maintenance of the instance is scheduled'),
    (7, 340, 'other', NULL, 'Finished DB Instance backup')) AS e(n, back, kind, categories, message);

INSERT INTO collect.instance_cloud_metrics (collection_id, collection_time, server_id, server_name, metric_time, source_id, metric_name, metric_value, unit)
SELECT 82000000 + 100 * k + s.n, :'anchor'::timestamp - make_interval(mins => s.back + k * 5), :csid, :'csname',
       :'anchor'::timestamp - make_interval(mins => s.back + k * 5 + 1), 'billing-sql', s.metric, s.value, s.unit
FROM generate_series(0, 1) AS k
CROSS JOIN (VALUES
    (1, 0, 'FreeStorageSpace', 21474836480::float8, 'bytes'),
    (2, 0, 'ReadIOPS', 2875.5, 'count'),
    (3, 0, 'WriteThroughput', 131072000, 'bytes_per_second'),
    (4, 0, 'WriteLatency', 48.7, 'milliseconds'),
    (5, 0, 'DiskQueueDepth', 0, 'count'),
    (6, 0, 'FreeableMemory', 1099511627776, 'bytes'),
    (7, 0, 'BurstBalance', 3, 'percent'),
    (8, 180, 'CPUCreditBalance', 144, 'count')) AS s(n, back, metric, value, unit);

INSERT INTO collect.instance_cloud_state (collection_id, collection_time, server_id, server_name, row_kind, item_id, role, parameter_group_status,
    observed_time, instance_class, storage_type)
SELECT 83000000 + 100 * k + c.n, :'anchor'::timestamp - make_interval(hours => k), :csid, :'csname', 'member', c.item, c.role, c.params,
       :'anchor'::timestamp - make_interval(hours => k, mins => 12), c.class, c.storage
FROM generate_series(0, 1) AS k
CROSS JOIN (VALUES
    (1, 'billing-sql', 'instance', 'pending-reboot', 'db.m6i.xlarge', 'gp3'),
    (2, 'billing-sql-read-replica-for-the-finance-month-end-close-reports', 'replica', NULL, NULL, NULL))
    AS c(n, item, role, params, class, storage);

INSERT INTO collect.instance_cloud_state (collection_id, collection_time, server_id, server_name, row_kind, item_id, action, description,
    current_apply_date, auto_applied_after_date, opt_in_status)
SELECT 83000050 + 100 * k + c.n, :'anchor'::timestamp - make_interval(hours => k), :csid, :'csname', 'maintenance', 'billing-sql', c.action, c.descr,
       :'anchor'::timestamp + c.applies, :'anchor'::timestamp + c.auto, c.opt
FROM generate_series(0, 1) AS k
CROSS JOIN (VALUES
    (1, 'db-upgrade', 'A required minor version upgrade is available', interval '1 day', interval '5 days', 'immediate'),
    (2, 'system-update', 'New Operating System update is available', NULL, NULL, NULL)) AS c(n, action, descr, applies, auto, opt);

INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT 84000000 + 1000 * cl.n + k, :csid, :'csname', cl.name,
       :'anchor'::timestamp - make_interval(mins => k * 5), 90 + k, 'SUCCESS', cl.rows_collected
FROM generate_series(0, 71) AS k
CROSS JOIN (VALUES (1, 'cpu_utilization_stats', 5), (2, 'instance_cloud_events', 0), (3, 'instance_cloud_metrics', 8),
    (4, 'instance_cloud_state', 4)) AS cl(n, name, rows_collected)
WHERE cl.n <> 4 OR k % 12 = 0;

-- A running store has planner statistics from autovacuum. Without them a read over rows loaded a moment ago can time out.
ANALYZE collect.pg_connection_stats,
    collect.pg_server_config,
    collect.pg_database_stats,
    collect.pg_database_size_stats,
    collect.pg_host_stats,
    collect.pg_cpu_utilization,
    collect.pg_wait_sampling,
    collect.pg_progress,
    collect.pg_function_stats,
    collect.pg_replication_slot_stats,
    collect.pg_replication_stats,
    collect.pg_standby_stats,
    collect.pg_autovacuum_workers,
    collect.pg_disk_usage,
    collect.pg_sequence_capacity,
    collect.pg_wraparound_stats,
    collect.pg_wraparound_tables,
    collect.pg_write_stats,
    collect.pg_index_gaps,
    collect.pg_io_stats,
    collect.pg_blocking_edges,
    collect.pg_deadlocks,
    collect.pg_log_events,
    collect.pg_schema_changes,
    collect.pg_security_checks,
    collect.pg_patroni_cluster,
    collect.pg_patroni_history,
    collect.pg_lock_stats,
    collect.pg_session_states,
    collect.pg_xmin_horizon,
    collect.pg_kernel_stats,
    collect.pg_predicate_stats,
    collect.pg_autovacuum_stats,
    collect.pg_plan_capture_readiness,
    collect.pg_plan_capture,
    collect.pg_table_bloat_stats,
    collect.pg_index_bloat,
    collect.pg_index_usage_stats,
    collect.pg_column_stats,
    collect.pg_buffer_usage,
    collect.pg_extension_availability,
    collect.pg_subscription_stats,
    collect.pg_slru_stats,
    collect.pg_cron_job_runs,
    collect.pg_pgbouncer_pools,
    collect.pg_pgbouncer_stats,
    collect.pg_pgbouncer_clients,
    collect.pg_wait_stats,
    collect.pg_instance_events,
    collect.pg_instance_metrics,
    collect.pg_instance_cluster,
    collect.instance_cloud_events,
    collect.instance_cloud_metrics,
    collect.instance_cloud_state;

-- Keep the three connect-state columns as seeded (#7590). The service retries each unreachable server on a backoff of 1 to 4 minutes and writes the failure
-- onto the registry row every time: every other server would turn Offline in the middle of the run and ui-down-sql's error and retry time would move.
-- The trigger is part of the throwaway store only, and runs after the inserts above, so those still land.
CREATE OR REPLACE FUNCTION collect.ui_smoke_freeze_connect_state() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.connect_down_since := OLD.connect_down_since;
    NEW.last_connect_error := OLD.last_connect_error;
    NEW.next_connect_attempt := OLD.next_connect_attempt;
    RETURN NEW;
END $$;
CREATE TRIGGER ui_smoke_freeze_connect_state BEFORE UPDATE ON collect.servers
    FOR EACH ROW EXECUTE FUNCTION collect.ui_smoke_freeze_connect_state();

COMMIT;

-- One line a person (or the log) can read to see what landed.
SELECT 'ui-smoke seed: server_id ' || :sid || ' (' || :'sname' || ')' AS seeded,
       (SELECT count(*) FROM collect.cpu_utilization_stats WHERE server_id = :sid) AS cpu_rows,
       (SELECT count(*) FROM collect.query_stats WHERE server_id = :sid) AS query_rows,
       (SELECT count(*) FROM collect.wait_stats WHERE server_id = :sid) AS wait_rows;
