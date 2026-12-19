/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.RegularExpressions;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12065: a stderr server with <c>log_error_verbosity = verbose</c> writes the SQLSTATE after the severity of every
/// primary line and a <c>LOCATION:</c> companion line per entry. The assembler reads such an entry like its csvlog twin
/// (clean message, SQLSTATE, location), and leaves an entry with no <c>LOCATION:</c> line exactly as written. The
/// fixtures are lines of real PostgreSQL 16 and 17 output (made-up schema and role names), default and verbose.
/// </summary>
public sealed class PgVerboseStderrEntryTests
{
    /* ---- Fixtures: PostgreSQL 16 and 17, log_line_prefix '%m [%p] %Q ', default then verbose ---------------- */

    private const string K3Verbose16 = """
2026-12-18 16:09:07.575 UTC [961] -8367725318678152245 LOG:  00000: process 961 still waiting for ShareLock on transaction 813 after 1000.047 ms
2026-12-18 16:09:07.575 UTC [961] -8367725318678152245 DETAIL:  Process holding the lock: 952. Wait queue: 961.
2026-12-18 16:09:07.575 UTC [961] -8367725318678152245 CONTEXT:  while updating tuple (0,187) in relation "orders"
2026-12-18 16:09:07.575 UTC [961] -8367725318678152245 LOCATION:  ProcSleep, proc.c:1539
2026-12-18 16:09:07.575 UTC [961] -8367725318678152245 STATEMENT:  UPDATE app.orders SET total = total + 5 WHERE order_id = 3;
2026-12-18 16:09:08.782 UTC [961] -8367725318678152245 LOG:  00000: process 961 acquired ShareLock on transaction 813 after 2206.903 ms
2026-12-18 16:09:08.782 UTC [961] -8367725318678152245 CONTEXT:  while updating tuple (0,187) in relation "orders"
2026-12-18 16:09:08.782 UTC [961] -8367725318678152245 LOCATION:  ProcSleep, proc.c:1546
2026-12-18 16:09:08.782 UTC [961] -8367725318678152245 STATEMENT:  UPDATE app.orders SET total = total + 5 WHERE order_id = 3;
2026-12-18 16:09:08.782 UTC [952] 0 LOG:  00000: disconnection: session time: 0:00:03.004 user=app_user database=postgres host=[local]
2026-12-18 16:09:08.782 UTC [952] 0 LOCATION:  log_disconnections, postgres.c:5190
""";

    private const string K3Default16 = """
2026-12-18 16:08:05.872 UTC [299] -8367725318678152245 LOG:  process 299 still waiting for ShareLock on transaction 793 after 1000.047 ms
2026-12-18 16:08:05.872 UTC [299] -8367725318678152245 DETAIL:  Process holding the lock: 290. Wait queue: 299.
2026-12-18 16:08:05.872 UTC [299] -8367725318678152245 CONTEXT:  while updating tuple (0,3) in relation "orders"
2026-12-18 16:08:05.872 UTC [299] -8367725318678152245 STATEMENT:  UPDATE app.orders SET total = total + 5 WHERE order_id = 3;
2026-12-18 16:08:07.075 UTC [299] -8367725318678152245 LOG:  process 299 acquired ShareLock on transaction 793 after 2202.904 ms
2026-12-18 16:08:07.075 UTC [299] -8367725318678152245 CONTEXT:  while updating tuple (0,3) in relation "orders"
2026-12-18 16:08:07.075 UTC [299] -8367725318678152245 STATEMENT:  UPDATE app.orders SET total = total + 5 WHERE order_id = 3;
2026-12-18 16:08:07.075 UTC [290] 0 LOG:  disconnection: session time: 0:00:03.004 user=app_user database=postgres host=[local]
""";

    private const string K3Verbose17 = """
2026-12-18 16:09:07.918 UTC [961] 1553720027812881586 LOG:  00000: process 961 still waiting for ShareLock on transaction 822 after 1000.031 ms
2026-12-18 16:09:07.918 UTC [961] 1553720027812881586 DETAIL:  Process holding the lock: 952. Wait queue: 961.
2026-12-18 16:09:07.918 UTC [961] 1553720027812881586 CONTEXT:  while updating tuple (0,187) in relation "orders"
2026-12-18 16:09:07.918 UTC [961] 1553720027812881586 LOCATION:  ProcSleep, proc.c:1605
2026-12-18 16:09:07.918 UTC [961] 1553720027812881586 STATEMENT:  UPDATE app.orders SET total = total + 5 WHERE order_id = 3;
2026-12-18 16:09:09.121 UTC [961] 1553720027812881586 LOG:  00000: process 961 acquired ShareLock on transaction 822 after 2202.490 ms
2026-12-18 16:09:09.121 UTC [961] 1553720027812881586 CONTEXT:  while updating tuple (0,187) in relation "orders"
2026-12-18 16:09:09.121 UTC [961] 1553720027812881586 LOCATION:  ProcSleep, proc.c:1612
2026-12-18 16:09:09.121 UTC [961] 1553720027812881586 STATEMENT:  UPDATE app.orders SET total = total + 5 WHERE order_id = 3;
2026-12-18 16:09:09.121 UTC [952] 0 LOG:  00000: disconnection: session time: 0:00:03.003 user=app_user database=postgres host=[local]
2026-12-18 16:09:09.121 UTC [952] 0 LOCATION:  log_disconnections, postgres.c:5240
""";

    private const string K3Default17 = """
2026-12-18 16:08:06.251 UTC [299] 1553720027812881586 LOG:  process 299 still waiting for ShareLock on transaction 801 after 1000.031 ms
2026-12-18 16:08:06.251 UTC [299] 1553720027812881586 DETAIL:  Process holding the lock: 290. Wait queue: 299.
2026-12-18 16:08:06.251 UTC [299] 1553720027812881586 CONTEXT:  while updating tuple (0,3) in relation "orders"
2026-12-18 16:08:06.251 UTC [299] 1553720027812881586 STATEMENT:  UPDATE app.orders SET total = total + 5 WHERE order_id = 3;
2026-12-18 16:08:07.451 UTC [299] 1553720027812881586 LOG:  process 299 acquired ShareLock on transaction 801 after 2199.281 ms
2026-12-18 16:08:07.451 UTC [299] 1553720027812881586 CONTEXT:  while updating tuple (0,3) in relation "orders"
2026-12-18 16:08:07.451 UTC [299] 1553720027812881586 STATEMENT:  UPDATE app.orders SET total = total + 5 WHERE order_id = 3;
2026-12-18 16:08:07.451 UTC [290] 0 LOG:  disconnection: session time: 0:00:03.003 user=app_user database=postgres host=[local]
""";

    /* The managed parameter-group prefix '%t:%r:%u@%d:[%p]:', verbose. */
    private const string K3VerbosePrefixed16 = """
2026-12-18 16:13:13 UTC:[local]:app_other@postgres:[252]:LOG:  00000: process 252 still waiting for ShareLock on transaction 791 after 1000.035 ms
2026-12-18 16:13:13 UTC:[local]:app_other@postgres:[252]:DETAIL:  Process holding the lock: 243. Wait queue: 252.
2026-12-18 16:13:13 UTC:[local]:app_other@postgres:[252]:CONTEXT:  while updating tuple (0,3) in relation "orders"
2026-12-18 16:13:13 UTC:[local]:app_other@postgres:[252]:LOCATION:  ProcSleep, proc.c:1539
2026-12-18 16:13:13 UTC:[local]:app_other@postgres:[252]:STATEMENT:  UPDATE app.orders SET total = total + 5 WHERE order_id = 3;
2026-12-18 16:13:14 UTC:[local]:app_other@postgres:[252]:LOG:  00000: process 252 acquired ShareLock on transaction 791 after 2198.113 ms
2026-12-18 16:13:14 UTC:[local]:app_other@postgres:[252]:CONTEXT:  while updating tuple (0,3) in relation "orders"
2026-12-18 16:13:14 UTC:[local]:app_other@postgres:[252]:LOCATION:  ProcSleep, proc.c:1546
2026-12-18 16:13:14 UTC:[local]:app_other@postgres:[252]:STATEMENT:  UPDATE app.orders SET total = total + 5 WHERE order_id = 3;
2026-12-18 16:13:14 UTC:[local]:app_user@postgres:[243]:LOG:  00000: disconnection: session time: 0:00:03.003 user=app_user database=postgres host=[local]
2026-12-18 16:13:14 UTC:[local]:app_user@postgres:[243]:LOCATION:  log_disconnections, postgres.c:5190
""";

    private const string K5Verbose16 = """
2026-12-18 16:09:10.844 UTC [1047] 0 LOG:  00000: connection received: host=[local]
2026-12-18 16:09:10.844 UTC [1047] 0 LOCATION:  BackendInitialize, postmaster.c:4363
2026-12-18 16:09:10.844 UTC [1047] 6865378226349601843 LOG:  00000: connection authorized: user=app_user database=postgres application_name=psql
2026-12-18 16:09:10.844 UTC [1047] 6865378226349601843 LOCATION:  PerformAuthentication, postinit.c:299
2026-12-18 16:09:10.845 UTC [1047] 0 LOG:  00000: disconnection: session time: 0:00:00.001 user=app_user database=postgres host=[local]
2026-12-18 16:09:10.845 UTC [1047] 0 LOCATION:  log_disconnections, postgres.c:5190
""";

    private const string K5Default16 = """
2026-12-18 16:08:09.172 UTC [385] 0 LOG:  connection received: host=[local]
2026-12-18 16:08:09.172 UTC [385] 6865378226349601843 LOG:  connection authorized: user=app_user database=postgres application_name=psql
2026-12-18 16:08:09.173 UTC [385] 0 LOG:  disconnection: session time: 0:00:00.001 user=app_user database=postgres host=[local]
""";

    /* PostgreSQL 17 writes one more entry between received and authorized. */
    private const string K5Verbose17 = """
2026-12-18 16:09:11.182 UTC [1047] 0 LOG:  00000: connection received: host=[local]
2026-12-18 16:09:11.182 UTC [1047] 0 LOCATION:  BackendInitialize, backend_startup.c:212
2026-12-18 16:09:11.182 UTC [1047] 0 LOG:  00000: connection authenticated: user="app_user" method=trust (/var/lib/postgresql/data/pg_hba.conf:117)
2026-12-18 16:09:11.182 UTC [1047] 0 LOCATION:  ClientAuthentication, auth.c:663
2026-12-18 16:09:11.182 UTC [1047] 0 LOG:  00000: connection authorized: user=app_user database=postgres application_name=psql
2026-12-18 16:09:11.182 UTC [1047] 0 LOCATION:  PerformAuthentication, postinit.c:299
2026-12-18 16:09:11.183 UTC [1047] 0 LOG:  00000: disconnection: session time: 0:00:00.001 user=app_user database=postgres host=[local]
2026-12-18 16:09:11.183 UTC [1047] 0 LOCATION:  log_disconnections, postgres.c:5240
""";

    private const string K5Default17 = """
2026-12-18 16:08:09.512 UTC [385] 0 LOG:  connection received: host=[local]
2026-12-18 16:08:09.512 UTC [385] 0 LOG:  connection authenticated: user="app_user" method=trust (/var/lib/postgresql/data/pg_hba.conf:117)
2026-12-18 16:08:09.512 UTC [385] 0 LOG:  connection authorized: user=app_user database=postgres application_name=psql
2026-12-18 16:08:09.513 UTC [385] 0 LOG:  disconnection: session time: 0:00:00.001 user=app_user database=postgres host=[local]
""";

    private const string K6Verbose16 = """
2026-12-18 16:09:11.892 UTC [68] 0 LOG:  00000: checkpoint starting: immediate force wait
2026-12-18 16:09:11.892 UTC [68] 0 LOCATION:  LogCheckpointStart, xlog.c:6280
2026-12-18 16:09:11.922 UTC [68] 0 LOG:  00000: checkpoint complete: wrote 136 buffers (0.8%); 0 WAL file(s) added, 0 removed, 0 recycled; write=0.009 s, sync=0.008 s, total=0.030 s; sync files=42, longest=0.004 s, average=0.001 s; distance=625 kB, estimate=1067 kB; lsn=0/16B7E10, redo lsn=0/16B7DD8
2026-12-18 16:09:11.922 UTC [68] 0 LOCATION:  LogCheckpointEnd, xlog.c:6369
""";

    private const string K6Default16 = """
2026-12-18 16:08:10.214 UTC [68] 0 LOG:  checkpoint starting: immediate force wait
2026-12-18 16:08:10.261 UTC [68] 0 LOG:  checkpoint complete: wrote 201 buffers (1.2%); 0 WAL file(s) added, 0 removed, 0 recycled; write=0.019 s, sync=0.017 s, total=0.048 s; sync files=97, longest=0.003 s, average=0.001 s; distance=1116 kB, estimate=1116 kB; lsn=0/161B9D8, redo lsn=0/161B9A0
""";

    private const string K6Verbose17 = """
2026-12-18 16:09:12.215 UTC [68] 0 LOG:  00000: checkpoint starting: immediate force wait
2026-12-18 16:09:12.215 UTC [68] 0 LOCATION:  LogCheckpointStart, xlog.c:6636
2026-12-18 16:09:12.244 UTC [68] 0 LOG:  00000: checkpoint complete: wrote 143 buffers (0.9%); 0 WAL file(s) added, 0 removed, 0 recycled; write=0.006 s, sync=0.012 s, total=0.030 s; sync files=44, longest=0.004 s, average=0.001 s; distance=718 kB, estimate=1219 kB; lsn=0/16F4068, redo lsn=0/16F3FF8
2026-12-18 16:09:12.244 UTC [68] 0 LOCATION:  LogCheckpointEnd, xlog.c:6725
""";

    private const string K6Default17 = """
2026-12-18 16:08:10.570 UTC [68] 0 LOG:  checkpoint starting: immediate force wait
2026-12-18 16:08:10.615 UTC [68] 0 LOG:  checkpoint complete: wrote 207 buffers (1.3%); 0 WAL file(s) added, 0 removed, 0 recycled; write=0.012 s, sync=0.023 s, total=0.046 s; sync files=97, longest=0.005 s, average=0.001 s; distance=1275 kB, estimate=1275 kB; lsn=0/16404C8, redo lsn=0/1640470
""";

    private const string K7Verbose16 = """
2026-12-18 16:09:12.985 UTC [1133] 527498000183547174 LOG:  00000: temporary file: path "base/pgsql_tmp/pgsql_tmp1133.0", size 1007616
2026-12-18 16:09:12.985 UTC [1133] 527498000183547174 LOCATION:  ReportTemporaryFileUsage, fd.c:1492
2026-12-18 16:09:12.985 UTC [1133] 527498000183547174 STATEMENT:  SELECT o.order_id, md5(o.order_id::text || g::text) AS h FROM app.orders o, generate_series(1, 40) g ORDER BY h;
""";

    private const string K7Default16 = """
2026-12-18 16:08:11.329 UTC [471] 527498000183547174 LOG:  temporary file: path "base/pgsql_tmp/pgsql_tmp471.0", size 1007616
2026-12-18 16:08:11.329 UTC [471] 527498000183547174 STATEMENT:  SELECT o.order_id, md5(o.order_id::text || g::text) AS h FROM app.orders o, generate_series(1, 40) g ORDER BY h;
""";

    private const string K7Verbose17 = """
2026-12-18 16:09:13.307 UTC [1133] -1679565678736585981 LOG:  00000: temporary file: path "base/pgsql_tmp/pgsql_tmp1133.0", size 999424
2026-12-18 16:09:13.307 UTC [1133] -1679565678736585981 LOCATION:  ReportTemporaryFileUsage, fd.c:1538
2026-12-18 16:09:13.307 UTC [1133] -1679565678736585981 STATEMENT:  SELECT o.order_id, md5(o.order_id::text || g::text) AS h FROM app.orders o, generate_series(1, 40) g ORDER BY h;
""";

    private const string K7Default17 = """
2026-12-18 16:08:11.675 UTC [471] -1679565678736585981 LOG:  temporary file: path "base/pgsql_tmp/pgsql_tmp471.0", size 999424
2026-12-18 16:08:11.675 UTC [471] -1679565678736585981 STATEMENT:  SELECT o.order_id, md5(o.order_id::text || g::text) AS h FROM app.orders o, generate_series(1, 40) g ORDER BY h;
""";

    private const string K10Verbose16 = """
2026-12-18 16:09:59.286 UTC [1409] 0 LOG:  00000: automatic vacuum of table "postgres.app.audit_verbose": index scans: 0
	pages: 0 removed, 11 remain, 11 scanned (100.00% of total)
	tuples: 0 removed, 2000 remain, 0 are dead but not yet removable
	removable cutoff: 815, which was 0 XIDs old when operation ended
	new relfrozenxid: 810, which is 1 XIDs ahead of previous value
	frozen: 0 pages from table (0.00% of total) had 0 tuples frozen
	index scan not needed: 0 pages from table (0.00% of total) had 0 dead item identifiers removed
	avg read rate: 0.000 MB/s, avg write rate: 51.251 MB/s
	buffer usage: 48 hits, 0 misses, 16 dirtied
	WAL usage: 12 records, 2 full page images, 16479 bytes
	system usage: CPU: user: 0.00 s, system: 0.00 s, elapsed: 0.00 s
2026-12-18 16:09:59.286 UTC [1409] 0 LOCATION:  heap_vacuum_rel, vacuumlazy.c:769
2026-12-18 16:09:59.291 UTC [1409] 0 LOG:  00000: automatic analyze of table "postgres.app.audit_verbose"
	avg read rate: 0.000 MB/s, avg write rate: 4.688 MB/s
	buffer usage: 189 hits, 0 misses, 3 dirtied
	system usage: CPU: user: 0.00 s, system: 0.00 s, elapsed: 0.00 s
2026-12-18 16:09:59.291 UTC [1409] 0 LOCATION:  do_analyze_rel, analyze.c:812
""";

    private const string K10Default16 = """
2026-12-18 16:08:57.575 UTC [746] 0 LOG:  automatic vacuum of table "postgres.app.audit_default": index scans: 0
	pages: 0 removed, 11 remain, 11 scanned (100.00% of total)
	tuples: 0 removed, 2000 remain, 0 are dead but not yet removable
	removable cutoff: 808, which was 0 XIDs old when operation ended
	new relfrozenxid: 790, which is 1 XIDs ahead of previous value
	frozen: 0 pages from table (0.00% of total) had 0 tuples frozen
	index scan not needed: 0 pages from table (0.00% of total) had 0 dead item identifiers removed
	avg read rate: 0.000 MB/s, avg write rate: 52.859 MB/s
	buffer usage: 36 hits, 0 misses, 15 dirtied
	WAL usage: 12 records, 2 full page images, 14619 bytes
	system usage: CPU: user: 0.00 s, system: 0.00 s, elapsed: 0.00 s
2026-12-18 16:08:57.576 UTC [746] 0 LOG:  automatic analyze of table "postgres.app.audit_default"
	avg read rate: 0.000 MB/s, avg write rate: 0.000 MB/s
	buffer usage: 72 hits, 0 misses, 0 dirtied
	system usage: CPU: user: 0.00 s, system: 0.00 s, elapsed: 0.00 s
""";

    private const string K10Verbose17 = """
2026-12-18 16:09:59.636 UTC [1408] 0 LOG:  00000: automatic vacuum of table "postgres.app.audit_verbose": index scans: 0
	pages: 0 removed, 11 remain, 11 scanned (100.00% of total)
	tuples: 0 removed, 2000 remain, 0 are dead but not yet removable
	removable cutoff: 824, which was 0 XIDs old when operation ended
	new relfrozenxid: 819, which is 1 XIDs ahead of previous value
	frozen: 0 pages from table (0.00% of total) had 0 tuples frozen
	index scan not needed: 0 pages from table (0.00% of total) had 0 dead item identifiers removed
	avg read rate: 0.000 MB/s, avg write rate: 51.167 MB/s
	buffer usage: 49 hits, 0 misses, 16 dirtied
	WAL usage: 12 records, 2 full page images, 16479 bytes
	system usage: CPU: user: 0.00 s, system: 0.00 s, elapsed: 0.00 s
2026-12-18 16:09:59.636 UTC [1408] 0 LOCATION:  heap_vacuum_rel, vacuumlazy.c:764
2026-12-18 16:09:59.641 UTC [1408] 0 LOG:  00000: automatic analyze of table "postgres.app.audit_verbose"
	avg read rate: 0.000 MB/s, avg write rate: 4.688 MB/s
	buffer usage: 189 hits, 0 misses, 3 dirtied
	system usage: CPU: user: 0.00 s, system: 0.00 s, elapsed: 0.00 s
2026-12-18 16:09:59.641 UTC [1408] 0 LOCATION:  do_analyze_rel, analyze.c:805
""";

    private const string K10Default17 = """
2026-12-18 16:08:57.977 UTC [746] 0 LOG:  automatic vacuum of table "postgres.app.audit_default": index scans: 0
	pages: 0 removed, 11 remain, 11 scanned (100.00% of total)
	tuples: 0 removed, 2000 remain, 0 are dead but not yet removable
	removable cutoff: 816, which was 0 XIDs old when operation ended
	new relfrozenxid: 798, which is 1 XIDs ahead of previous value
	frozen: 0 pages from table (0.00% of total) had 0 tuples frozen
	index scan not needed: 0 pages from table (0.00% of total) had 0 dead item identifiers removed
	avg read rate: 0.000 MB/s, avg write rate: 52.645 MB/s
	buffer usage: 37 hits, 0 misses, 15 dirtied
	WAL usage: 12 records, 2 full page images, 14619 bytes
	system usage: CPU: user: 0.00 s, system: 0.00 s, elapsed: 0.00 s
2026-12-18 16:08:57.979 UTC [746] 0 LOG:  automatic analyze of table "postgres.app.audit_default"
	avg read rate: 0.000 MB/s, avg write rate: 0.000 MB/s
	buffer usage: 71 hits, 0 misses, 0 dirtied
	system usage: CPU: user: 0.00 s, system: 0.00 s, elapsed: 0.00 s
""";

    private const string K4Verbose = """
2026-12-18 16:11:23.927 UTC [204] -2568934100916838599 FATAL:  28P01: password authentication failed for user "app_user"
2026-12-18 16:11:23.927 UTC [204] -2568934100916838599 DETAIL:  Connection matched file "/var/lib/postgresql/data/pg_hba.conf" line 128: "host all all all scram-sha-256"
2026-12-18 16:11:23.927 UTC [204] -2568934100916838599 LOCATION:  auth_failed, auth.c:331
""";

    private const string K8Verbose = """
2026-12-18 16:09:14.049 UTC [1176] -3567675115290373013 ERROR:  22012: division by zero
2026-12-18 16:09:14.049 UTC [1176] -3567675115290373013 LOCATION:  int4div, int.c:870
2026-12-18 16:09:14.049 UTC [1176] -3567675115290373013 STATEMENT:  SELECT order_id / 0 FROM app.orders;
""";

    private const string K8Csv = """
2026-12-18 16:09:14.049 UTC,"app_user","postgres",1176,"[local]",6b255aaa.498,3,"SELECT",2026-12-18 16:09:14 UTC,3/193,0,ERROR,22012,"division by zero",,,,,,"SELECT order_id / 0 FROM app.orders;",,"int4div, int.c:870","psql","client backend",,-3567675115290373013
""";

    private const string K11Verbose = """
2026-12-18 16:09:16.124 UTC [1262] -7790221123499225495 LOG:  00000: hello
2026-12-18 16:09:16.124 UTC [1262] -7790221123499225495 CONTEXT:  PL/pgSQL function inline_code_block line 1 at RAISE
2026-12-18 16:09:16.124 UTC [1262] -7790221123499225495 LOCATION:  exec_stmt_raise, pl_exec.c:3913
2026-12-18 16:09:16.124 UTC [1262] -7790221123499225495 STATEMENT:  DO $do$ BEGIN RAISE LOG 'hello'; END $do$;
""";

    /* An auto_explain entry: the plan body is tab-indented, the LOCATION line follows it. */
    private const string K1PlanVerbose = """
2026-12-18 16:09:10.845 UTC [1047] 6865378226349601843 LOG:  00000: duration: 0.005 ms  plan:
	{
	  "Query Text": "SELECT 1;",
	  "Plan": {
	    "Node Type": "Result",
	    "Parallel Aware": false,
	    "Async Capable": false,
	    "Startup Cost": 0.00,
	    "Total Cost": 0.01,
	    "Plan Rows": 1,
	    "Plan Width": 4
	  }
	}
2026-12-18 16:09:10.845 UTC [1047] 6865378226349601843 LOCATION:  explain_ExecutorEnd, auto_explain.c:429
""";

    private const string K5Csv = """
2026-12-18 16:09:10.844 UTC,,,1047,"[local]",6b255aa6.417,1,"",2026-12-18 16:09:10 UTC,,0,LOG,00000,"connection received: host=[local]",,,,,,,,"BackendInitialize, postmaster.c:4363","","not initialized",,0
2026-12-18 16:09:10.844 UTC,"app_user","postgres",1047,"[local]",6b255aa6.417,2,"authentication",2026-12-18 16:09:10 UTC,3/185,0,LOG,00000,"connection authorized: user=app_user database=postgres application_name=psql",,,,,,,,"PerformAuthentication, postinit.c:299","","client backend",,6865378226349601843
2026-12-18 16:09:10.845 UTC,"app_user","postgres",1047,"[local]",6b255aa6.417,4,"idle",2026-12-18 16:09:10 UTC,,0,LOG,00000,"disconnection: session time: 0:00:00.001 user=app_user database=postgres host=[local]",,,,,,,,"log_disconnections, postgres.c:5190","psql","client backend",,0
""";

    /* An error whose SQLSTATE class makes the redactor withhold the rejected value: the stderr entry and its csvlog
       twin in the same verbose shape as the samples above. */
    private const string InputErrorVerbose = """
2026-12-18 16:09:14.049 UTC [1176] 0 ERROR:  22P02: invalid input syntax for type integer: "4111111111111111"
2026-12-18 16:09:14.049 UTC [1176] 0 LOCATION:  pg_strtoint32_safe, numutils.c:600
2026-12-18 16:09:14.049 UTC [1176] 0 STATEMENT:  SELECT '4111111111111111'::int;
""";

    private const string InputErrorCsv = """"
2026-12-18 16:09:14.049 UTC,"app_user","postgres",1176,"[local]",6b255aaa.498,3,"SELECT",2026-12-18 16:09:14 UTC,3/193,0,ERROR,22P02,"invalid input syntax for type integer: ""4111111111111111""",,,,,,"SELECT '4111111111111111'::int;",,"pg_strtoint32_safe, numutils.c:600","psql","client backend",,0
"""";

    /* ---- Helpers ------------------------------------------------------------------------------------------ */

    private static string Slab(string raw) => raw.Replace("\r\n", "\n") + "\n";

    private static List<PgLogEntry> Read(string raw) => PgLogEntryAssembler.Assemble(Slab(raw));

    private static PgLogEntry Only(string raw) => Assert.Single(Read(raw));

    /* The event the first parser of the default order claims the entry for. */
    private static PgLogEvent Claim(PgLogEntry entry)
    {
        foreach (var parser in PgLogEventClassifier.DefaultParsers)
        {
            if (parser.TryParse(entry, out var logEvent))
            {
                return logEvent;
            }
        }

        throw new Xunit.Sdk.XunitException("No family parser claims the entry: " + entry.Message);
    }

    /* The text with its numbers, write-ahead log positions and per-pass table name masked: two passes over the same
       statements differ in pids, transaction ids, sizes, timings and positions only. */
    private static string Shape(string? text)
    {
        var masked = Regex.Replace(text ?? string.Empty, "audit_(?:default|verbose)", "audit");
        masked = Regex.Replace(masked, @"\b[0-9A-F]+/[0-9A-F]+\b", "#");
        return Regex.Replace(masked, "[0-9]+", "#");
    }

    public static IEnumerable<object[]> FamilyCases() =>
    [
        ["K3 lock wait, 16", K3Verbose16, K3Default16, "lock_wait,lock_wait,connection"],
        ["K3 lock wait, 17", K3Verbose17, K3Default17, "lock_wait,lock_wait,connection"],
        ["K5 connection, 16", K5Verbose16, K5Default16, "connection,connection,connection"],
        ["K5 connection, 17", K5Verbose17, K5Default17, "connection,connection,connection,connection"],
        ["K6 checkpoint, 16", K6Verbose16, K6Default16, "checkpoint,checkpoint"],
        ["K6 checkpoint, 17", K6Verbose17, K6Default17, "checkpoint,checkpoint"],
        ["K7 temp file, 16", K7Verbose16, K7Default16, "temp_file"],
        ["K7 temp file, 17", K7Verbose17, K7Default17, "temp_file"],
        ["K10 autovacuum, 16", K10Verbose16, K10Default16, "autovacuum,autovacuum"],
        ["K10 autovacuum, 17", K10Verbose17, K10Default17, "autovacuum,autovacuum"],
    ];

    /* ---- The families ------------------------------------------------------------------------------------- */

    [Theory]
    [MemberData(nameof(FamilyCases))]
    public void AVerboseEntryClassifiesLikeItsDefaultTwin(string name, string verbose, string defaultLog, string families)
    {
        var expected = families.Split(',');
        var verboseEntries = Read(verbose);
        var defaultEntries = Read(defaultLog);

        Assert.True(expected.Length == verboseEntries.Count, name + ": verbose entry count");
        Assert.True(expected.Length == defaultEntries.Count, name + ": default entry count");

        for (var i = 0; i < expected.Length; i++)
        {
            var v = verboseEntries[i];
            var d = defaultEntries[i];

            Assert.Equal("00000", v.SqlState);
            Assert.False(string.IsNullOrEmpty(v.Location));
            Assert.Null(d.SqlState);
            Assert.Null(d.Location);
            Assert.Equal(Shape(d.Message), Shape(v.Message));
            Assert.Equal(Shape(d.Detail), Shape(v.Detail));
            Assert.Equal(Shape(d.Context), Shape(v.Context));
            Assert.Equal(Shape(d.Statement), Shape(v.Statement));

            var verboseEvent = Claim(v);
            var defaultEvent = Claim(d);

            Assert.Equal(expected[i], defaultEvent.Family);
            Assert.Equal(defaultEvent.Family, verboseEvent.Family);
            Assert.Equal(defaultEvent.Severity, verboseEvent.Severity);
            Assert.Equal(defaultEvent.UserName, verboseEvent.UserName);
            Assert.Equal(defaultEvent.DatabaseName, verboseEvent.DatabaseName);
            Assert.Equal(defaultEvent.ApplicationName, verboseEvent.ApplicationName);
            Assert.Equal(Shape(defaultEvent.Message), Shape(verboseEvent.Message));

            /* The two passes differ in their numbers and in the autovacuum table name, so the lifted figures are
               compared by which members are filled and in what shape. The spilled size is the same in both. */
            Assert.Equal(Shape(defaultEvent.Metrics.ToString()), Shape(verboseEvent.Metrics.ToString()));
            Assert.Equal(defaultEvent.Metrics.Bytes, verboseEvent.Metrics.Bytes);
            Assert.Equal(defaultEvent.Metrics.IsAnalyze, verboseEvent.Metrics.IsAnalyze);
        }
    }

    [Fact]
    public void ALockWaitUnderTheManagedPrefixClassifiesAndKeepsItsPrefixFields()
    {
        var entries = PgLogEntryAssembler.Assemble(Slab(K3VerbosePrefixed16), true, "%t:%r:%u@%d:[%p]:", out _);
        var defaults = Read(K3Default16);

        Assert.Equal(3, entries.Count);

        for (var i = 0; i < 3; i++)
        {
            Assert.Equal("00000", entries[i].SqlState);
            Assert.False(string.IsNullOrEmpty(entries[i].Location));
            Assert.Equal(Shape(defaults[i].Message), Shape(entries[i].Message));
        }

        var wait = Claim(entries[0]);

        Assert.Equal(PgLogFamilies.LockWait, wait.Family);
        Assert.Equal("app_other", wait.UserName);
        Assert.Equal("postgres", wait.DatabaseName);
        Assert.StartsWith("ProcSleep", entries[0].Location);
        Assert.Equal(PgLogFamilies.LockWait, Claim(entries[1]).Family);
        Assert.Equal(PgLogFamilies.Connection, Claim(entries[2]).Family);
    }

    /* ---- Errors, RAISE and the provenance check ----------------------------------------------------------- */

    [Fact]
    public void AVerboseFatalHasNoTokenInItsMessageAndCarriesItsStateAndLocation()
    {
        var entry = Only(K4Verbose);

        Assert.Equal("FATAL", entry.Severity);
        Assert.False(entry.Message.StartsWith("28P01", StringComparison.Ordinal));
        Assert.StartsWith("password authentication failed for user", entry.Message);
        Assert.Equal("28P01", entry.SqlState);
        Assert.StartsWith("auth_failed", entry.Location);
        Assert.StartsWith("Connection matched file", entry.Detail);
        Assert.Equal(PgLogFamilies.Error, Claim(entry).Family);
    }

    [Fact]
    public void AVerboseErrorHasNoTokenInItsMessageAndCarriesItsStateAndLocation()
    {
        var entry = Only(K8Verbose);

        Assert.Equal("ERROR", entry.Severity);
        Assert.False(entry.Message.StartsWith("22012", StringComparison.Ordinal));
        Assert.StartsWith("division by zero", entry.Message);
        Assert.Equal("22012", entry.SqlState);
        Assert.StartsWith("int4div", entry.Location);
        Assert.StartsWith("SELECT order_id / 0", entry.Statement);
    }

    [Fact]
    public void ARaiseLogIsReportedByAnotherFunctionThanAnAutoExplainCapture()
    {
        var raise = Only(K11Verbose);

        Assert.Equal("hello", raise.Message);
        Assert.StartsWith("exec_stmt_raise", raise.Location);
        Assert.True(PgLogEntryProvenance.ReportedByOther(raise, "explain_ExecutorEnd"));
        Assert.False(PgLogEntryProvenance.ReportedByOther(raise, "exec_stmt_raise"));

        /* A genuine capture names the function the check expects, and its plan body is still in the message. */
        var plan = Only(K1PlanVerbose);

        Assert.StartsWith("duration: 0.005 ms  plan:", plan.Message);
        Assert.Contains("\"Node Type\": \"Result\"", plan.Message);
        Assert.StartsWith("explain_ExecutorEnd", plan.Location);
        Assert.False(PgLogEntryProvenance.ReportedByOther(plan, "explain_ExecutorEnd"));
    }

    /* ---- What is not a verbose entry ---------------------------------------------------------------------- */

    [Fact]
    public void ADefaultEntryWhoseMessageStartsLikeATokenIsLeftWhole()
    {
        var hello = Only("2026-12-18 16:09:10.844 UTC [1047] 0 LOG:  HELLO: world");

        Assert.Equal("HELLO: world", hello.Message);
        Assert.Null(hello.SqlState);
        Assert.Null(hello.Location);

        /* Even an exact SQLSTATE shape stays whole without a LOCATION line, which only a verbose server writes. */
        var shaped = Only("2026-12-18 16:09:14.049 UTC [1176] 0 ERROR:  22012: division by zero");

        Assert.Equal("22012: division by zero", shaped.Message);
        Assert.Null(shaped.SqlState);
        Assert.Null(shaped.Location);
    }

    [Fact]
    public void LocationShapedTextInATabContinuationLineIsPartOfTheMessage()
    {
        var entry = Only(
            "2026-12-18 16:09:14.049 UTC [1176] 0 LOG:  00000: hello\n"
            + "\tLOCATION:  exec_stmt_raise, pl_exec.c:3913");

        Assert.Equal("00000: hello\nLOCATION:  exec_stmt_raise, pl_exec.c:3913", entry.Message);
        Assert.Null(entry.SqlState);
        Assert.Null(entry.Location);
    }

    [Fact]
    public void LocationShapedTextInAMessageIsPartOfTheMessage()
    {
        /* A prefix with no client field after the pid applies no forged-label rule, so the line is read as written. */
        var entry = Assert.Single(PgLogEntryAssembler.Assemble(
            Slab("2026-12-18 16:09:14.049 UTC [1176] 0 LOG:  00000: LOCATION:  exec_stmt_raise, pl_exec.c:3913"),
            true,
            "%m [%p] %Q ",
            out _));

        Assert.Equal("00000: LOCATION:  exec_stmt_raise, pl_exec.c:3913", entry.Message);
        Assert.Null(entry.SqlState);
        Assert.Null(entry.Location);
    }

    [Fact]
    public void LocationShapedTextInAStatementEchoIsPartOfTheStatement()
    {
        const string text =
            "2026-12-18 16:09:14.049 UTC [1176] 0 ERROR:  22012: division by zero\n"
            + "2026-12-18 16:09:14.049 UTC [1176] 0 STATEMENT:  SELECT 'LOCATION:  int4div, int.c:870';\n";

        /* A prefix with no client field after the pid reads the line as the entry's STATEMENT. */
        var read = Assert.Single(PgLogEntryAssembler.Assemble(text, true, "%m [%p] %Q ", out _));

        Assert.Equal("22012: division by zero", read.Message);
        Assert.Null(read.SqlState);
        Assert.Null(read.Location);
        Assert.Equal("SELECT 'LOCATION:  int4div, int.c:870';", read.Statement);

        /* With the prefix unknown the forged-label rule refuses the line, which closes the entry without it. */
        var refused = Assert.Single(PgLogEntryAssembler.Assemble(text));

        Assert.Equal("22012: division by zero", refused.Message);
        Assert.Null(refused.SqlState);
        Assert.Null(refused.Location);
    }

    [Fact]
    public void ALocationLabelPlantedInAPrefixFieldIsNotACompanionLine()
    {
        /* '%a' renders the client's application_name between the pid and the label. */
        const string text =
            "2026-12-18 16:09:14.049 UTC [1176] psql LOG:  00000: hello\n"
            + "2026-12-18 16:09:14.049 UTC [1176] LOCATION:  exec_stmt_raise, pl_exec.c:3913 LOG:  00000: second\n";

        var entries = PgLogEntryAssembler.Assemble(text, true, "%m [%p] %a ", out _);

        var entry = Assert.Single(entries);

        Assert.Equal("00000: hello", entry.Message);
        Assert.Null(entry.SqlState);
        Assert.Null(entry.Location);
    }

    [Fact]
    public void ALocationLineFromAnotherBackendIsNotThisEntrysCompanion()
    {
        var entry = Assert.Single(Read(
            "2026-12-18 16:09:14.049 UTC [1176] 0 LOG:  00000: hello\n"
            + "2026-12-18 16:09:14.049 UTC [1177] 0 LOCATION:  exec_stmt_raise, pl_exec.c:3913"));

        Assert.Equal("00000: hello", entry.Message);
        Assert.Null(entry.SqlState);
        Assert.Null(entry.Location);
    }

    [Fact]
    public void TheFirstLocationLineWinsAndTheFrontSqlStateWinsOverAFiveDigitPrefixField()
    {
        /* The prefix field is a transaction id (%x) that happens to be five digits long. */
        var entry = Only(
            "2026-12-18 16:09:14.049 UTC [1176] 48213 ERROR:  22012: division by zero\n"
            + "2026-12-18 16:09:14.049 UTC [1176] 48213 LOCATION:  int4div, int.c:870\n"
            + "2026-12-18 16:09:14.049 UTC [1176] 48213 LOCATION:  other, other.c:1");

        Assert.Equal("division by zero", entry.Message);
        Assert.Equal("22012", entry.SqlState);
        Assert.Equal("int4div, int.c:870", entry.Location);
    }

    [Fact]
    public void AVerboseEntryWithoutATokenKeepsItsMessageAndStillCarriesItsLocation()
    {
        var entry = Only(
            "2026-12-18 16:09:14.049 UTC [1176] 0 LOG:  hello world\n"
            + "2026-12-18 16:09:14.049 UTC [1176] 0 LOCATION:  exec_stmt_raise, pl_exec.c:3913");

        Assert.Equal("hello world", entry.Message);
        Assert.Null(entry.SqlState);
        Assert.Equal("exec_stmt_raise, pl_exec.c:3913", entry.Location);
    }

    /* ---- The csvlog twin and the redactor ----------------------------------------------------------------- */

    private static List<PgLogEntry> ReadCsv(string raw) =>
        PgServerLogCsvParser.Parse(
            Slab(raw),
            PgServerLogCsvParser.CsvBodyEdges.StartsOnRecordBoundary | PgServerLogCsvParser.CsvBodyEdges.EndsOnRecordBoundary,
            out _,
            out _);

    [Fact]
    public void AVerboseStderrEntryEqualsTheCsvlogEntryOfTheSameEvent()
    {
        var stderr = Read(K5Verbose16);
        var csv = ReadCsv(K5Csv);

        Assert.Equal(3, stderr.Count);
        Assert.Equal(3, csv.Count);

        for (var i = 0; i < 3; i++)
        {
            Assert.Equal(csv[i].Message, stderr[i].Message);
            Assert.Equal(csv[i].SqlState, stderr[i].SqlState);
            Assert.Equal(csv[i].Severity, stderr[i].Severity);
            Assert.Equal(csv[i].Pid, stderr[i].Pid);
            Assert.Equal(csv[i].OccurredAtUtc, stderr[i].OccurredAtUtc);
            Assert.Equal(csv[i].Location!.Split(',')[0], stderr[i].Location!.Split(',')[0]);
        }
    }

    [Theory]
    [InlineData("division by zero")]
    [InlineData("input value")]
    public void ARedactedVerboseStderrErrorIsStoredLikeItsCsvlogTwin(string which)
    {
        var stderrRaw = which == "input value" ? InputErrorVerbose : K8Verbose;
        var csvRaw = which == "input value" ? InputErrorCsv : K8Csv;

        var stderr = PgLogEvent.From(Only(stderrRaw), PgLogFamilies.Error);
        var csv = PgLogEvent.From(Assert.Single(ReadCsv(csvRaw)), PgLogFamilies.Error);

        Assert.Equal(csv.Message, stderr.Message);
        Assert.Equal(csv.Detail, stderr.Detail);
        Assert.Equal(csv.Context, stderr.Context);
        Assert.Equal(csv.SqlState, stderr.SqlState);
        Assert.DoesNotContain("4111111111111111", stderr.Message);
    }

    [Fact]
    public void AVerbosePlanReportCutBeforeItsLocationLineIsStoredWithItsPlanWithheld()
    {
        /* auto_explain.log_level = warning sends the report to the error family. The read ended before the
           LOCATION line, so the entry keeps its SQLSTATE front. */
        var entry = Only(
            "2026-12-18 16:09:14.049 UTC [1176] 0 WARNING:  01000: duration: 12.345 ms  plan:\n"
            + "\t{\n"
            + "\t  \"Query Text\": \"SELECT 1 FROM app.orders WHERE card = '4111111111111111'\",\n"
            + "\t  \"Plan\": { \"Node Type\": \"Seq Scan\" }\n"
            + "\t}");

        Assert.Null(entry.Location);
        Assert.StartsWith("01000: duration: 12.345 ms  plan:", entry.Message);

        var stored = PgLogEvent.From(entry, PgLogFamilies.Error);

        Assert.DoesNotContain("4111111111111111", stored.Message);
        Assert.DoesNotContain("Query Text", stored.Message);
        Assert.Contains(PgLogTextRedactor.WithheldPlan, stored.Message);
    }
}
