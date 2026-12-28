/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common.QueryTags;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Always-on DMV blocking snapshot (blocker to blocked pair rows from sys.dm_os_waiting_tasks and sys.dm_exec_*), the
/// BPR-independent fallback for when the blocked_process_report XE captured nothing. The layered minimum-wait floors stay in
/// lockstep with install/56. The monitor_loop is SYNTHETIC and NEGATIVE (seconds since 2020-01-01, negated) so a DMV episode
/// never collides with a real, non-negative BPR monitorLoop. On Azure SQL Database one run reads every database (#13667).
/// </summary>
public sealed class DmvBlockingSnapshotCollector : CollectorDefinitionBase<DmvBlockingSnapshotCollector.Row>
{
    public static DmvBlockingSnapshotCollector Instance { get; } = new();

    private DmvBlockingSnapshotCollector()
    {
    }

    public readonly record struct Row(
        string? DatabaseName,
        int BlockedSpid,
        int BlockedEcid,
        DateTime? BlockedLastTranStarted,
        int BlockingSpid,
        int BlockingEcid,
        DateTime? BlockingLastTranStarted,
        long WaitTimeMs,
        string? LockMode,
        string? BlockingStatus,
        string? ContentiousObject,
        string? BlockedSqlText,
        string? BlockingSqlText,
        string? BlockedLoginName,
        string? BlockedHostName,
        string? BlockedClientApp,
        string? BlockingLoginName,
        string? BlockingHostName,
        string? BlockingClientApp,
        DateTime? BlockingLoginTime,
        DateTime? BlockingLastRequestEndTime,
        int? BlockingOpenTransactionCount,
        long? BlockingTranLogBytesUsed);

    private static readonly DateTime s_monitorLoopEpoch = new(2020, 1, 1);

    /// <summary>
    /// Synthetic monitor_loop, NEGATIVE so it can never collide with a real (non-negative) BPR
    /// monitorLoop. One value per cycle, the same for every database it reads, distinct per second (collection cadence is >= 1 minute).
    /// </summary>
    public static int SyntheticMonitorLoop(DateTime collectionTime)
        => -(int)(collectionTime - s_monitorLoopEpoch).TotalSeconds;

    /* #12635: the rows land in #blocking first and the object names are read after, so a name that cannot be read never
       costs the row. */
    private const string QueryText = @"
SET NOCOUNT ON;
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

/* An unparameterised batch runs at session scope, so a #temp table left on this connection is dropped first (#12725). */
IF OBJECT_ID(N'tempdb..#blocking') IS NOT NULL DROP TABLE #blocking;
IF OBJECT_ID(N'tempdb..#locked_objects') IS NOT NULL DROP TABLE #locked_objects;

SELECT /* PerformanceMonitorLite */
    database_name = DB_NAME(der_b.database_id),
    blocked_spid = CONVERT(integer, wt.session_id),
    blocked_ecid = CONVERT(integer, wt.exec_context_id),
    blocked_last_tran_started = tat_b.transaction_begin_time,
    blocking_spid = CONVERT(integer, wt.blocking_session_id),
    blocking_ecid = CONVERT(integer, ISNULL(wt.blocking_exec_context_id, 0)),
    blocking_last_tran_started = tat_k.transaction_begin_time,
    wait_time_ms = wt.wait_duration_ms,
    lock_mode = REPLACE(REPLACE(REPLACE(wt.wait_type, N'LCK_M_', N''), N'PAGEIOLATCH_', N''), N'PAGELATCH_', N''),
    blocking_status = ISNULL(der_k.status, ses_k.status),
    contentious_object =
        CASE
            WHEN objparse.object_id IS NOT NULL
            THEN der_b.wait_resource
            /* #1893: a lock this collector does not resolve now says WHICH DATABASE the contended object
               lives in, in the blocked_process_report collector's exact sentinel shape, so the two
               collectors' rows for one object fingerprint identically (#1876). The database has to come
               from the RESOURCE, not the session: a cross-database lock is held in one database by a
               session running in another, and database_name above is the session's. */
            WHEN resparse.resource_database_id IS NOT NULL
            THEN N'Unresolved: ' +
                 CASE
                     WHEN resparse.lock_type IS NULL
                     THEN N''
                     ELSE LOWER(resparse.lock_type) + N' lock, '
                 END +
                 N'database: ' + COALESCE(DB_NAME(resparse.resource_database_id), DB_NAME(der_b.database_id), N'unknown')
            ELSE der_b.wait_resource
        END,
    /* #7083: sys.dm_exec_sql_text returns the WHOLE batch or module the request runs, so a statement inside a
       procedure came out as the procedure's CREATE PROCEDURE definition. A running request carries the offsets of
       the statement it is on (statement_start_offset / statement_end_offset, byte offsets into that text, end -1 for
       the rest of the text), so cut the text to them. The blocked side is always a running request. The blocking side
       is one only when der_k has a sql_handle: a sleeping head blocker (idle in an open transaction) has no request,
       so no offsets, and only the last batch it ran is known (con_k.most_recent_sql_handle). That text is labelled
       as such rather than shown as if it were the running statement. */
    blocked_sql_text =
        CASE
            WHEN der_b.sql_handle IS NOT NULL AND dest_b.text IS NOT NULL
            THEN SUBSTRING
                 (
                     dest_b.text,
                     (der_b.statement_start_offset / 2) + 1,
                     (
                         (CASE der_b.statement_end_offset WHEN -1 THEN DATALENGTH(dest_b.text) ELSE der_b.statement_end_offset END
                          - der_b.statement_start_offset) / 2
                     ) + 1
                 )
            ELSE dest_b.text
        END,
    blocking_sql_text =
        CASE
            WHEN der_k.sql_handle IS NOT NULL AND dest_k.text IS NOT NULL
            THEN SUBSTRING
                 (
                     dest_k.text,
                     (der_k.statement_start_offset / 2) + 1,
                     (
                         (CASE der_k.statement_end_offset WHEN -1 THEN DATALENGTH(dest_k.text) ELSE der_k.statement_end_offset END
                          - der_k.statement_start_offset) / 2
                     ) + 1
                 )
            WHEN dest_k.text IS NOT NULL
            THEN N'[no running statement, last batch or module text] ' + dest_k.text
            ELSE dest_k.text
        END,
    blocked_login_name = ses_b.login_name,
    blocked_host_name = ses_b.host_name,
    blocked_client_app = ses_b.program_name,
    blocking_login_name = ses_k.login_name,
    blocking_host_name = ses_k.host_name,
    blocking_client_app = ses_k.program_name,
    /* #5632: what a person needs to judge a head blocker. login_time and last_request_end_time are the
       server's own local-clock values, stored raw (a later kill step compares login_time with the server's
       value, so it must not be shifted). A sleeping head blocker has no request, so blocking_status above
       already reads ses_k.status for it. */
    blocking_login_time = ses_k.login_time,
    blocking_last_request_end_time = ses_k.last_request_end_time,
    blocking_open_transaction_count = ses_k.open_transaction_count,
    blocking_tran_log_bytes_used = tlb_k.log_bytes_used,
    object_database_id = objparse.database_id,
    object_id = objparse.object_id
INTO #blocking
FROM sys.dm_os_waiting_tasks AS wt
JOIN sys.dm_exec_sessions AS ses_b
  ON ses_b.session_id = wt.session_id
/* #12480: a MARS session has several requests and sys.dm_exec_connections rows under one session_id, so each side takes
   one row. The waiting request is the one sys.dm_os_tasks maps from waiting_task_address; if no task matches, the oldest. */
OUTER APPLY
(
    SELECT TOP (1)
        der.database_id,
        der.wait_resource,
        der.sql_handle,
        der.statement_start_offset,
        der.statement_end_offset
    FROM sys.dm_exec_requests AS der
    WHERE der.session_id = wt.session_id
    ORDER BY
        CASE
            WHEN EXISTS
                 (
                     SELECT 1/0
                     FROM sys.dm_os_tasks AS ot
                     WHERE ot.task_address = wt.waiting_task_address
                     AND   ot.request_id = der.request_id
                 )
            THEN 0
            ELSE 1
        END,
        der.start_time,
        der.request_id
) AS der_b
LEFT JOIN sys.dm_exec_sessions AS ses_k
  ON ses_k.session_id = wt.blocking_session_id
/* The blocking side: the request that is running or suspended (the one holding the work up) before an idle or runnable
   one, then the oldest. */
OUTER APPLY
(
    SELECT TOP (1)
        der.status,
        der.sql_handle,
        der.statement_start_offset,
        der.statement_end_offset
    FROM sys.dm_exec_requests AS der
    WHERE der.session_id = wt.blocking_session_id
    ORDER BY
        CASE WHEN der.status IN (N'running', N'suspended') THEN 0 ELSE 1 END,
        der.start_time,
        der.request_id
) AS der_k
/* The physical connection row (parent_connection_id IS NULL) first, then the oldest connection. */
OUTER APPLY
(
    SELECT TOP (1)
        con.most_recent_sql_handle
    FROM sys.dm_exec_connections AS con
    WHERE con.session_id = wt.blocking_session_id
    ORDER BY
        CASE WHEN con.parent_connection_id IS NULL THEN 0 ELSE 1 END,
        con.connect_time
) AS con_k
OUTER APPLY sys.dm_exec_sql_text(der_b.sql_handle) AS dest_b
OUTER APPLY sys.dm_exec_sql_text(COALESCE(der_k.sql_handle, con_k.most_recent_sql_handle)) AS dest_k
OUTER APPLY
(
    SELECT TOP (1) tat.transaction_begin_time
    FROM sys.dm_tran_session_transactions AS stx
    JOIN sys.dm_tran_active_transactions AS tat
      ON tat.transaction_id = stx.transaction_id
    WHERE stx.session_id = wt.session_id
    ORDER BY tat.transaction_begin_time ASC
) AS tat_b
OUTER APPLY
(
    SELECT TOP (1) tat.transaction_begin_time
    FROM sys.dm_tran_session_transactions AS stx
    JOIN sys.dm_tran_active_transactions AS tat
      ON tat.transaction_id = stx.transaction_id
    WHERE stx.session_id = wt.blocking_session_id
    ORDER BY tat.transaction_begin_time ASC
) AS tat_k
/* #5632: exact bytes (not MB) so a person can tell a transaction that wrote no log from one that did. One
   session can have a row per database, so the session's total is the SUM; NULL when it has no transaction row. */
OUTER APPLY
(
    SELECT log_bytes_used = SUM(CONVERT(bigint, ddt.database_transaction_log_bytes_used))
    FROM sys.dm_tran_session_transactions AS stx
    JOIN sys.dm_tran_database_transactions AS ddt
      ON ddt.transaction_id = stx.transaction_id
    WHERE stx.session_id = wt.blocking_session_id
) AS tlb_k
OUTER APPLY
(
    SELECT
        database_id = TRY_CONVERT(integer, PARSENAME(REPLACE(SUBSTRING(der_b.wait_resource, 9, 200), N':', N'.'), 3)),
        object_id = TRY_CONVERT(integer, PARSENAME(REPLACE(SUBSTRING(der_b.wait_resource, 9, 200), N':', N'.'), 2))
    WHERE der_b.wait_resource LIKE N'OBJECT: %'
) AS objparse
/* #1893: the resource's database id, and the lock type to name it with.
   The id comes from sys.dm_os_waiting_tasks.resource_description rather than from wait_resource,
   because MS Learn documents EVERY lock resource type's description as carrying a dbid= token --
   keylock, pagelock, ridlock, objectlock, databaselock, filelock, extentlock, applicationlock,
   metadatalock, hobtlock and allocunitlock all end with (or contain) dbid=<db-id> -- so one parse
   covers every lock shape instead of a per-type positional split of wait_resource. Verified live on
   SQL 2022: a cross-database KEY lock reports
   'keylock hobtid=72057594045726720 dbid=11 id=lock... mode=X associatedObjectId=...'.
   The lock TYPE still comes from wait_resource, using the report collector's classifier verbatim, so
   the two sides produce the same token for the same lock.
   Restricted to LCK_% waits with a wait_resource: latch and RESOURCE_SEMAPHORE rows have no
   'TYPE: ' resource shape and no dbid= to read, and they keep exactly the value they had. */
OUTER APPLY
(
    SELECT
        resource_database_id =
            TRY_CONVERT
            (
                integer,
                NULLIF(LEFT(d.tail, PATINDEX(N'%[^0-9]%', d.tail + N'.') - 1), N'')
            ),
        lock_type =
            CASE
                WHEN der_b.wait_resource LIKE N'%KEY: %'    THEN N'KEY'
                WHEN der_b.wait_resource LIKE N'%OBJECT: %' THEN N'OBJECT'
                WHEN der_b.wait_resource LIKE N'%RID: %'    THEN N'RID'
                WHEN der_b.wait_resource LIKE N'%PAGE: %'   THEN N'PAGE'
                ELSE LEFT(UPPER(LEFT(der_b.wait_resource, CHARINDEX(N':', der_b.wait_resource + N':') - 1)), 32)
            END
    FROM
    (
        SELECT
            tail = SUBSTRING(wt.resource_description, CHARINDEX(N'dbid=', wt.resource_description) + 5, 10)
    ) AS d
    WHERE wt.wait_type LIKE N'LCK[_]%'
    AND   der_b.wait_resource IS NOT NULL
    AND   der_b.wait_resource <> N''
    AND   CHARINDEX(N'dbid=', wt.resource_description) > 0
) AS resparse
WHERE wt.blocking_session_id IS NOT NULL
AND   wt.blocking_session_id <> 0
AND   wt.blocking_session_id <> wt.session_id
/* #12635: -4 and -5 mean the latch owner is not known, so there is no blocker. -2 and -3 own real locks and stay. */
AND   wt.blocking_session_id NOT IN (-4, -5)
/* #6896: a memory-grant wait named this snapshot's own session as the blocker, so the monitor blamed itself. Skip it. */
AND   wt.blocking_session_id <> @@SPID
AND   wt.session_id > 50
/* #6312: session_id > 50 is not a user-session test on Azure SQL Database, where internal sessions carry ids above 50
   and wait on each other; an idle database raised a blocking alert for 5 sessions. Only a user session's wait is blocking. */
AND   ses_b.is_user_process = 1
AND   wt.session_id <> @@SPID
AND   (
          wt.wait_type LIKE N'LCK[_]%'
          OR wt.wait_type LIKE N'PAGELATCH[_]%'
          OR wt.wait_type LIKE N'PAGEIOLATCH[_]%'
          OR wt.wait_type LIKE N'RESOURCE_SEMAPHORE%'
      )
/* Layered minimum-wait floor (kept in lockstep with install/56): locks must persist to matter (2s); page
   latches churn faster (PAGELATCH 0.5s, PAGEIOLATCH 1s); memory-grant / compile-gate waits run long, so 5s. */
AND   wt.wait_duration_ms >=
      CASE
          WHEN wt.wait_type LIKE N'LCK[_]%'             THEN 2000
          WHEN wt.wait_type LIKE N'PAGELATCH[_]%'       THEN 500
          WHEN wt.wait_type LIKE N'PAGEIOLATCH[_]%'     THEN 1000
          WHEN wt.wait_type LIKE N'RESOURCE_SEMAPHORE%' THEN 5000
          ELSE 1000
      END
OPTION(RECOMPILE);

CREATE TABLE
    #locked_objects
(
    database_id integer NOT NULL,
    object_id integer NOT NULL,
    schema_name sysname NULL,
    object_name sysname NULL
);

INSERT
    #locked_objects
(
    database_id,
    object_id
)
SELECT DISTINCT
    b.object_database_id,
    b.object_id
FROM #blocking AS b
WHERE b.object_database_id IS NOT NULL
AND   b.object_id IS NOT NULL;
" + LockSafeObjectNames.ResolveBatch + @"
SELECT /* PerformanceMonitorLite */
    b.database_name,
    b.blocked_spid,
    b.blocked_ecid,
    b.blocked_last_tran_started,
    b.blocking_spid,
    b.blocking_ecid,
    b.blocking_last_tran_started,
    b.wait_time_ms,
    b.lock_mode,
    b.blocking_status,
    contentious_object = ISNULL(QUOTENAME(lo.schema_name) + N'.' + QUOTENAME(lo.object_name), b.contentious_object),
    b.blocked_sql_text,
    b.blocking_sql_text,
    b.blocked_login_name,
    b.blocked_host_name,
    b.blocked_client_app,
    b.blocking_login_name,
    b.blocking_host_name,
    b.blocking_client_app,
    b.blocking_login_time,
    b.blocking_last_request_end_time,
    b.blocking_open_transaction_count,
    b.blocking_tran_log_bytes_used
FROM #blocking AS b
LEFT JOIN #locked_objects AS lo
  ON  lo.database_id = b.object_database_id
  AND lo.object_id = b.object_id
OPTION(RECOMPILE);

IF OBJECT_ID(N'tempdb..#locked_objects') IS NOT NULL DROP TABLE #locked_objects;
IF OBJECT_ID(N'tempdb..#blocking') IS NOT NULL DROP TABLE #blocking;";

    public override string Name => "dmv_blocking_snapshot";

    public override string TargetTable => "dmv_blocking_snapshots";

    /// <summary>
    /// Azure SQL Database limits the session and wait views to the connected database, so the statement runs once in each
    /// (#13667). A server added with a database name has a list of that one database.
    /// </summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => target.IsAzureSqlDb;

    /// <summary>A database that is also monitored as its own server is read there. <c>master</c> is read here (#13667).</summary>
    public override bool SkipsSeparatelyMonitoredDatabases => true;

    /// <summary>A pass over many databases stops starting new ones here, and the next pass goes on after the last one read (#13667).</summary>
    public override TimeSpan? PassWallClockBudget => TimeSpan.FromSeconds(40);

    /// <summary>One snapshot is one write, so a reader of the newest one never sees only some of the databases (#13667).</summary>
    public override bool StoresPassAsOneBatch => true;

    /* #13667: on Azure SQL Database a request's database_id can differ from the id DB_NAME resolves, and every session the
       statement sees is in the connected database. */
    public override CollectorQuery BuildQuery(CollectorContext context) => new(
        context.Target.IsAzureSqlDb
            ? QueryText.Replace("DB_NAME(der_b.database_id)", "DB_NAME()", StringComparison.Ordinal)
            : QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("monitor_loop", CollectorColumnType.Integer),
        new CollectorColumn("event_time", CollectorColumnType.Timestamp),
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("blocked_spid", CollectorColumnType.Integer),
        new CollectorColumn("blocked_ecid", CollectorColumnType.Integer),
        new CollectorColumn("blocked_last_tran_started", CollectorColumnType.Timestamp),
        new CollectorColumn("blocking_spid", CollectorColumnType.Integer),
        new CollectorColumn("blocking_ecid", CollectorColumnType.Integer),
        new CollectorColumn("blocking_last_tran_started", CollectorColumnType.Timestamp),
        new CollectorColumn("wait_time_ms", CollectorColumnType.BigInt),
        new CollectorColumn("lock_mode", CollectorColumnType.Varchar),
        new CollectorColumn("blocking_status", CollectorColumnType.Varchar),
        new CollectorColumn("contentious_object", CollectorColumnType.Varchar),
        new CollectorColumn("blocked_sql_text", CollectorColumnType.Varchar),
        new CollectorColumn("blocking_sql_text", CollectorColumnType.Varchar),
        new CollectorColumn("blocked_login_name", CollectorColumnType.Varchar),
        new CollectorColumn("blocked_host_name", CollectorColumnType.Varchar),
        new CollectorColumn("blocked_client_app", CollectorColumnType.Varchar),
        new CollectorColumn("blocking_login_name", CollectorColumnType.Varchar),
        new CollectorColumn("blocking_host_name", CollectorColumnType.Varchar),
        new CollectorColumn("blocking_client_app", CollectorColumnType.Varchar),
        new CollectorColumn("blocking_login_time", CollectorColumnType.Timestamp),
        new CollectorColumn("blocking_last_request_end_time", CollectorColumnType.Timestamp),
        new CollectorColumn("blocking_open_transaction_count", CollectorColumnType.Integer),
        new CollectorColumn("blocking_tran_log_bytes_used", CollectorColumnType.BigInt),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();
        /* #4348: the two statement columns are judged where they first enter the row. */
        var scrub = context.BeginStatementScrub();

        while (await reader.ReadAsync(cancellationToken))
        {
            /* The blocked process reports carry the registered spelling, and Azure SQL Database accepts any case of a name (#13667). */
            var databaseName = reader.IsDBNull(0) ? null : reader.GetString(0);
            rows.Add(new Row(
                databaseName is null || string.Equals(databaseName, context.CurrentDatabaseName, StringComparison.OrdinalIgnoreCase)
                    ? context.CurrentDatabaseName
                    : databaseName,
                reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
                reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
                reader.IsDBNull(3) ? null : reader.GetDateTime(3),
                reader.IsDBNull(4) ? 0 : reader.GetInt32(4),
                reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
                reader.IsDBNull(6) ? null : reader.GetDateTime(6),
                reader.IsDBNull(7) ? 0L : reader.GetInt64(7),
                reader.IsDBNull(8) ? null : reader.GetString(8),
                reader.IsDBNull(9) ? null : reader.GetString(9),
                reader.IsDBNull(10) ? null : reader.GetString(10),
                reader.IsDBNull(11) ? null : scrub.Text(reader.GetString(11)),
                reader.IsDBNull(12) ? null : scrub.Text(reader.GetString(12)),
                reader.IsDBNull(13) ? null : reader.GetString(13),
                reader.IsDBNull(14) ? null : reader.GetString(14),
                reader.IsDBNull(15) ? null : reader.GetString(15),
                reader.IsDBNull(16) ? null : reader.GetString(16),
                reader.IsDBNull(17) ? null : reader.GetString(17),
                reader.IsDBNull(18) ? null : reader.GetString(18),
                reader.IsDBNull(19) ? null : reader.GetDateTime(19),
                reader.IsDBNull(20) ? null : reader.GetDateTime(20),
                reader.IsDBNull(21) ? null : reader.GetInt32(21),
                reader.IsDBNull(22) ? null : reader.GetInt64(22)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(SyntheticMonitorLoop(context.CollectionTime))  /* monitor_loop INTEGER (negative) */
            .Value(context.CollectionTime)                        /* event_time TIMESTAMP */
            .Value(row.DatabaseName)
            .Value(row.BlockedSpid)
            .Value(row.BlockedEcid)
            .Value(row.BlockedLastTranStarted)
            .Value(row.BlockingSpid)
            .Value(row.BlockingEcid)
            .Value(row.BlockingLastTranStarted)
            .Value(row.WaitTimeMs)
            .Value(row.LockMode)
            .Value(row.BlockingStatus)
            .Value(row.ContentiousObject)
            .Value(row.BlockedSqlText)
            .Value(row.BlockingSqlText)
            .Value(row.BlockedLoginName)
            .Value(row.BlockedHostName)
            .Value(row.BlockedClientApp)
            .Value(row.BlockingLoginName)
            .Value(row.BlockingHostName)
            .Value(row.BlockingClientApp)
            .Value(row.BlockingLoginTime)
            .Value(row.BlockingLastRequestEndTime)
            .Value(row.BlockingOpenTransactionCount)
            .Value(row.BlockingTranLogBytesUsed);
    }

    /// <summary>
    /// #5980: a caller sighting for the blocked side and one for the blocking side, each with its own
    /// application, login, host and statement text. A side that names no application, login or host is left out.
    /// </summary>
    public override IReadOnlyList<QueryTagSighting>? DescribeQueryTagSightings(Row row)
        => QueryTagSightings.Collect(
            QueryTagSightings.Caller(row.DatabaseName, row.BlockedClientApp, row.BlockedLoginName, row.BlockedHostName, row.BlockedSqlText),
            QueryTagSightings.Caller(null, row.BlockingClientApp, row.BlockingLoginName, row.BlockingHostName, row.BlockingSqlText));
}
