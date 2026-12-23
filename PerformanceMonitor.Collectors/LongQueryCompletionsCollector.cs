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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Common.QueryTags;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Long-running query completions from the install's own XE ring-buffer session (<see cref="XeSessionNameFor"/>, #1496):
/// <c>rpc_completed</c> and <c>sql_batch_completed</c> filtered by duration, plus <c>attention</c> UNFILTERED, because its
/// <c>duration</c> is the cancellation handling time and a predicate would drop the cancelled long queries.
///
/// <para>Opt-in, default OFF: the completed events fire per statement, so the session itself is the cost, and disabling DROPS it.
/// Both SKUs build the DDL here (<see cref="BuildCreateSessionSql"/>, <see cref="BuildStartSessionSql"/>,
/// <see cref="BuildDropSessionSql"/>) so they cannot drift.</para>
///
/// <para>Read like <see cref="BlockedProcessReportCollector"/>: server-scoped, or per monitored database on Azure SQL DB (#1535), with an
/// <c>event_time</c> watermark. Azure rejects some actions (#3753), see <see cref="ActionList"/>,
/// <see cref="AzureSqlDbUnavailableActions"/> and <see cref="AzureSqlDbUsernameAction"/>.</para>
/// </summary>
public sealed class LongQueryCompletionsCollector : CollectorDefinitionBase<LongQueryCompletionsCollector.Row>
{
    public static LongQueryCompletionsCollector Instance { get; } = new();

    private LongQueryCompletionsCollector()
    {
    }

    /* We create and manage our own XE session to avoid conflicts with user's existing sessions. Since #4961 the session
       is one per install, named from the product and the install's id (XeSessionNameFor): two installs that monitor the
       same server no longer share one session, so one's drop or restart cannot take the other's trace with it. */

    /// <summary>
    /// The session name every install once shared. Nothing creates, starts or reads it now: each install uses only its own
    /// <see cref="XeSessionNameFor"/> name. A clean-up that drops a session an older version left names it through this constant.
    /// </summary>
    public const string LegacyXeSessionName = "PerformanceMonitor_LongQueryCompletions";

    /// <summary>The product name in a Lite install's session name.</summary>
    public const string LiteProduct = "Lite";

    /// <summary>The product name in a Darling install's session name.</summary>
    public const string DarlingProduct = "Darling";

    private const string SessionNamePrefix = "PerformanceMonitor_";
    private const string SessionNameSuffix = "_LongQueryCompletions";

    /// <summary>
    /// This install's session name: <c>PerformanceMonitor_{product}_{id}_LongQueryCompletions</c>. Throws for a product
    /// other than <see cref="LiteProduct"/> or <see cref="DarlingProduct"/>, and for an id that fails
    /// <see cref="InstallId.IsValid"/>. It never falls back to <see cref="LegacyXeSessionName"/>. The id is hex only, so the
    /// name is safe to put in a statement.
    /// </summary>
    public static string XeSessionNameFor(string product, string? installId)
    {
        if (!string.Equals(product, LiteProduct, StringComparison.Ordinal)
            && !string.Equals(product, DarlingProduct, StringComparison.Ordinal))
        {
            throw new ArgumentException($"The product must be {LiteProduct} or {DarlingProduct}.", nameof(product));
        }

        if (!InstallId.IsValid(installId))
        {
            throw new ArgumentException("The install id is missing or not eight lowercase hex digits.", nameof(installId));
        }

        return SessionNamePrefix + product + "_" + installId + SessionNameSuffix;
    }

    /// <summary>
    /// <see cref="XeSessionNameFor"/>, or null when <paramref name="installId"/> does not pass
    /// <see cref="InstallId.IsValid"/>: a host with no id has no long-query trace to make, and says so as a fault.
    /// </summary>
    public static string? TryXeSessionNameFor(string product, string? installId) =>
        InstallId.IsValid(installId) ? XeSessionNameFor(product, installId) : null;

    /// <summary>
    /// True when <paramref name="name"/> is a name <see cref="XeSessionNameFor"/> makes. The statement builders refuse
    /// any other name, so a statement can only ever name a per-install session, or (for a drop) the legacy one.
    /// </summary>
    public static bool IsInstallSessionName(string? name)
    {
        if (name is null
            || name.Length <= SessionNamePrefix.Length + SessionNameSuffix.Length
            || !name.StartsWith(SessionNamePrefix, StringComparison.Ordinal)
            || !name.EndsWith(SessionNameSuffix, StringComparison.Ordinal))
        {
            return false;
        }

        var middle = name.Substring(SessionNamePrefix.Length, name.Length - SessionNamePrefix.Length - SessionNameSuffix.Length);
        foreach (var product in new[] { LiteProduct, DarlingProduct })
        {
            if (middle.Length == product.Length + 1 + InstallId.Length
                && middle.StartsWith(product + "_", StringComparison.Ordinal)
                && InstallId.IsValid(middle.Substring(product.Length + 1)))
            {
                return true;
            }
        }

        return false;
    }

    /* The statement builders interpolate the name, so each takes only a name that is safe to interpolate: one this class
       made, or (for the drop) the legacy one. A name from anywhere else is a bug in the caller, not a session to touch. */
    private static string RequireInstallSessionName(string sessionName)
    {
        if (!IsInstallSessionName(sessionName))
        {
            throw new ArgumentException("Not a per-install long-query session name.", nameof(sessionName));
        }

        return sessionName;
    }

    /// <summary>
    /// The default duration threshold in MICROSECONDS (2 seconds), matching the Dashboard's long-running-query trace
    /// (install/30_collect_trace_management.sql: <c>@duration_threshold_ms bigint = 2000000</c>, microseconds despite the name).
    /// Schedules carry no numeric knobs, so it is hardcoded.
    /// </summary>
    public const long DefaultDurationThresholdMicroseconds = 2_000_000;

    /// <summary>The XE event names this session captures (the QuickSessionStandard completion trio).</summary>
    public const string RpcCompletedEvent = "rpc_completed";
    public const string SqlBatchCompletedEvent = "sql_batch_completed";
    public const string AttentionEvent = "attention";

    public sealed class Row
    {
        public DateTime? EventTime { get; set; }
        public string? EventType { get; set; }
        public int? DatabaseId { get; set; }
        public string? DatabaseName { get; set; }
        public int? SessionId { get; set; }
        public string? ClientAppName { get; set; }
        public int? ClientPid { get; set; }
        public string? NtUserName { get; set; }
        /* server_principal_name on-prem; on Azure SQL DB the sqlserver.username action's value (the
           connecting login / Entra principal), because server_principal_name is not an action a
           database-scoped session may carry (#3753). NULL when neither action is in the payload. */
        public string? ServerPrincipalName { get; set; }
        public string? QueryHash { get; set; }
        public long? EventSequence { get; set; }
        /* Microseconds, from the completed event's payload. NULL for attention: the attention event's
           own duration is the cancellation-handling time, not the query runtime (see the class doc). */
        public long? DurationMicroseconds { get; set; }
        public long? CpuTimeMicroseconds { get; set; }
        public long? PhysicalReads { get; set; }
        public long? LogicalReads { get; set; }
        public long? Writes { get; set; }
        public long? RowCount { get; set; }
        /* OK / Error / Abort on the completed events (Abort = the long query was cancelled/timed out);
           NULL for attention. */
        public string? Result { get; set; }
        /* rpc_completed.statement or sql_batch_completed.batch_text; NULL for attention. */
        public string? StatementText { get; set; }
        /* rpc_completed.object_name (the module that ran); NULL for sql batches and attention. */
        public string? ObjectName { get; set; }
    }

    public override string Name => "long_query_completions";

    public override string TargetTable => "long_query_completions";

    /// <summary>Lite schema names this table's prefix id "long_query_completion_id"; Darling mirrors it.</summary>
    public override string PrefixIdColumnName => "long_query_completion_id";

    /// <summary>Only events newer than the newest collected completion are fetched, so a ring-buffer lingerer is never inserted twice.</summary>
    public override string? WatermarkColumn => "event_time";

    /// <summary>#6893: not dispatched on an Amazon RDS Web or Express instance, where RDS refuses every Extended Events session create.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => CollectorTargetInfo.XeSessionSupported(target);

    /// <summary>Azure SQL DB capture is a database-scoped session per monitored database (#1535), read per database.</summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => target.IsAzureSqlDb;

    /// <summary>
    /// The read covers the databases the session lifecycle covers (<see cref="LongQueryTraceDatabases"/>). A database
    /// monitored as its own server owns its session, so reading it from the logical server would store its events twice, or
    /// look like a quiet trace while its own trace is off. <c>master</c> is skipped too: the trace never creates a session
    /// there (<see cref="LongQueryTraceDatabases.CanHoldSession"/>) (#4961).
    /// </summary>
    public override bool SkipsSeparatelyMonitoredDatabases => true;

    /// <summary>
    /// The last sentence of the banner Lite and the Darling Viewer show while this trace is off: where enabling creates this
    /// install's session and where disabling drops it. On Azure SQL Database that is each monitored database
    /// (<see cref="RunsPerDatabase"/>), elsewhere the server. Both wordings say when the drop is held back because another
    /// registration of this install keeps the session.
    /// </summary>
    public static string SessionScopeSentence(bool isAzureSqlDatabase) => isAzureSqlDatabase
        ? "Enabling it creates this install's Extended Events session in each monitored database. Disabling it drops that session from every database that has it, except where another registration of that database still has the trace on. A database that is also monitored as its own server follows that server's setting."
        : "Enabling it creates this install's Extended Events session on this server. Disabling it drops that session, unless another registration of this install on the same instance still has the trace on.";

    /// <summary>
    /// Per-database watermark: each database's ring buffer dispatches independently, so one database's newer completion
    /// must not watermark past another's older one. The <c>database_name</c> action carries the capture database.
    /// </summary>
    public override string? PerDatabaseWatermarkColumn => "database_name";

    /* Server- vs database-scoped ring-buffer source is the only engine difference; the event/action
       shred is shared. The session only captures the three long-completion events, so the read shreds
       everything in the ring buffer newer than the watermark — the duration predicate lives in the
       session DDL (BuildCreateSessionSql), not here. The customizable text columns (statement /
       batch_text) are turned on in the DDL's SET clause; object_name is rpc_completed's own default
       data field (#2129 — SETting a collect_object_name there fails the CREATE), so all three are
       present in the payload here.

       Every action read below is an XQuery over action[@name="..."] — an action the session does not
       carry has no node, the path yields NULL, and the column lands NULL. That is what lets ONE shred
       serve both action lists: nt_username is simply absent on Azure and reads NULL, and the
       server_principal_name column COALESCEs the on-prem server_principal_name action with the Azure
       stand-in sqlserver.username (#3753) — exactly one of the two is ever present in a given session's
       payload, so the COALESCE is a selector, not a merge. */
    /* #12802: the new events' own XML is copied out first, so each value() reads one event and not the whole buffer. */
    private const string ShredSelect = @"
DECLARE
    @new_events TABLE
(
    frag xml NOT NULL
);

INSERT
    @new_events
(
    frag
)
SELECT
    frag = evt.query('.')
FROM @PerformanceMonitor_LongQueryCompletions AS rb
CROSS APPLY rb.ring_buffer.nodes('RingBufferTarget/event[@name=""rpc_completed"" or @name=""sql_batch_completed"" or @name=""attention""]') AS q(evt)
WHERE evt.exist('@timestamp[. > sql:variable(""@cutoff_time"")]') = 1
OPTION(RECOMPILE);

SELECT
    event_time = evt.value('(@timestamp)[1]', 'datetime2'),
    event_type = evt.value('(@name)[1]', 'sysname'),
    duration = evt.value('(data[@name=""duration""]/value/text())[1]', 'bigint'),
    cpu_time = evt.value('(data[@name=""cpu_time""]/value/text())[1]', 'bigint'),
    physical_reads = evt.value('(data[@name=""physical_reads""]/value/text())[1]', 'bigint'),
    logical_reads = evt.value('(data[@name=""logical_reads""]/value/text())[1]', 'bigint'),
    writes = evt.value('(data[@name=""writes""]/value/text())[1]', 'bigint'),
    row_count = evt.value('(data[@name=""row_count""]/value/text())[1]', 'bigint'),
    result =
        COALESCE
        (
            evt.value('(data[@name=""result""]/text/text())[1]', 'nvarchar(60)'),
            evt.value('(data[@name=""result""]/value/text())[1]', 'nvarchar(60)')
        ),
    statement_text =
        COALESCE
        (
            evt.value('(data[@name=""statement""]/value/text())[1]', 'nvarchar(max)'),
            evt.value('(data[@name=""batch_text""]/value/text())[1]', 'nvarchar(max)')
        ),
    object_name = evt.value('(data[@name=""object_name""]/value/text())[1]', 'nvarchar(512)'),
    client_app_name = evt.value('(action[@name=""client_app_name""]/value/text())[1]', 'nvarchar(256)'),
    client_pid = evt.value('(action[@name=""client_pid""]/value/text())[1]', 'integer'),
    database_id = evt.value('(action[@name=""database_id""]/value/text())[1]', 'integer'),
    database_name = evt.value('(action[@name=""database_name""]/value/text())[1]', 'sysname'),
    event_sequence = evt.value('(action[@name=""event_sequence""]/value/text())[1]', 'bigint'),
    nt_username = evt.value('(action[@name=""nt_username""]/value/text())[1]', 'nvarchar(256)'),
    query_hash = evt.value('(action[@name=""query_hash""]/value/text())[1]', 'nvarchar(64)'),
    server_principal_name =
        COALESCE
        (
            evt.value('(action[@name=""server_principal_name""]/value/text())[1]', 'nvarchar(256)'),
            evt.value('(action[@name=""username""]/value/text())[1]', 'nvarchar(256)')
        ),
    session_id = evt.value('(action[@name=""session_id""]/value/text())[1]', 'integer')
FROM @new_events AS n
CROSS APPLY n.frag.nodes('event') AS q(evt)
OPTION(RECOMPILE);";

    /* #12802: the first result set of a skipped read. Constants, so the server does not compile the shred. */
    private const string SkippedSelect = @"
SELECT
    event_time = CONVERT(datetime2, NULL),
    event_type = CONVERT(sysname, NULL),
    duration = CONVERT(bigint, NULL),
    cpu_time = CONVERT(bigint, NULL),
    physical_reads = CONVERT(bigint, NULL),
    logical_reads = CONVERT(bigint, NULL),
    writes = CONVERT(bigint, NULL),
    row_count = CONVERT(bigint, NULL),
    result = CONVERT(nvarchar(60), NULL),
    statement_text = CONVERT(nvarchar(max), NULL),
    object_name = CONVERT(nvarchar(512), NULL),
    client_app_name = CONVERT(nvarchar(256), NULL),
    client_pid = CONVERT(integer, NULL),
    database_id = CONVERT(integer, NULL),
    database_name = CONVERT(sysname, NULL),
    event_sequence = CONVERT(bigint, NULL),
    nt_username = CONVERT(nvarchar(256), NULL),
    query_hash = CONVERT(nvarchar(64), NULL),
    server_principal_name = CONVERT(nvarchar(256), NULL),
    session_id = CONVERT(integer, NULL)
WHERE 1 = 0;";

    /// <summary>
    /// #12802: the count and session create time an unchanged read is skipped on. Null with no readable stored position,
    /// and with a truncated one, so the full read keeps the truncation warning's numbers current.
    /// </summary>
    internal static (long? ExecutionCount, DateTime? Created) SkipStamp(CollectorContext context) =>
        context.State.TryGetValue(RingBufferLossAccounting.KeyFor(context.CurrentDatabaseName), out var raw)
        && RingBufferLoss.TryParseState(raw) is { Truncated: false } position
            ? (XeShredGate.ReadLast(context.State, context.CurrentDatabaseName), position.Created)
            : (null, null);

    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        bool databaseScoped = context.Target.IsAzureSqlDb;

        /* The session this install made (#4961): the host puts its name on the context. A context with none means the host
           has no install id, and it says so as a fault before it reads. The read never falls back to the legacy session. */
        var sessionName = context.LongQuerySessionName is { } named
            ? RequireInstallSessionName(named)
            : throw new InvalidOperationException("The long-query completions read needs this install's session name, and the host gave none.");

        var sessionPositionSql = context.Target.IsAzureSqlDb
            ? RingBufferXml.SessionPositionDatabaseSql
            : RingBufferXml.SessionPositionServerSql;

        string query = $@"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

DECLARE
    @execution_count bigint,
    @skip bit = 0;

DECLARE
    @PerformanceMonitor_LongQueryCompletions TABLE
(
    ring_buffer xml NOT NULL
);

{RingBufferXml.DeclareSql}

/* #8146: the position fragments, named for this install's own session. */
{RingBufferXml.PositionDeclareSql}

SET @ring_position_session = N'{sessionName}';

/* #9517: the session is found by name once and the target is read by its address, so the read does not build every other
   running session's target rows. A session that is not running leaves @xe_address NULL, which matches no target row. */
{RingBufferXml.ResolveAddressSql(databaseScoped, sessionName)}

/* #12802: the count is read before target_data, so an event that arrives between the two is read next time. */
SELECT
    @execution_count = xet.execution_count
{RingBufferXml.TargetFromSql(databaseScoped, "ring_buffer")}
OPTION(RECOMPILE);

{sessionPositionSql}

/* #12802: nothing arrived in the same session since the last run. A NULL on either side reads, and so does a 0 (#6868). */
IF  @execution_count = @last_execution_count
AND @execution_count <> 0
AND ABS(DATEDIFF_BIG(MILLISECOND, @last_created, @ring_created)) <= 1000
    SET @skip = 1;

IF @skip = 0
BEGIN
SELECT /* PerformanceMonitorLite */
    @ring_text = CONVERT(nvarchar(max), xet.target_data),
    @ring_session = @xe_name
{RingBufferXml.TargetFromSql(databaseScoped, "ring_buffer")}
OPTION(RECOMPILE);

{RingBufferXml.ParseSql}

{RingBufferXml.TruncationSql}

{RingBufferXml.HeaderSql}

INSERT
    @PerformanceMonitor_LongQueryCompletions
(
    ring_buffer
)
SELECT
    ring_xml = @ring_xml
WHERE @ring_xml IS NOT NULL;
{ShredSelect}
END
ELSE
BEGIN
{SkippedSelect}
END;

/* #6441: whether SQL Server truncated the ring buffer's XML, then #8146's position columns and #12802's count, read by
   ReadAsync after the event rows. */
SELECT
    {RingBufferXml.TruncationColumnsSql},
    {RingBufferXml.PositionColumnsSql},
    execution_count =
        CASE
            WHEN @skip = 0
            AND  @ring_text IS NULL
            THEN NULL /* #12802: the target gave no text, so there is no count to skip on */
            ELSE @execution_count
        END;";

        /* The newest stored event, or with none the last successful read less the window (mirrors the blocked-process /
           deadlock collectors). */
        var cutoffTime = context.Watermark ?? LastReadState.CutoffWithNoStoredEvent(context);
        var (lastExecutionCount, lastCreated) = SkipStamp(context);

        return new CollectorQuery(query, new List<CollectorParameter>
        {
            new("@cutoff_time", cutoffTime, CollectorParameterType.DateTime2),
            new("@last_execution_count", lastExecutionCount, CollectorParameterType.BigInt),
            new("@last_created", lastCreated, CollectorParameterType.DateTime2),
        });
    }

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("event_time", CollectorColumnType.Timestamp),
        new CollectorColumn("event_type", CollectorColumnType.Varchar),
        new CollectorColumn("database_id", CollectorColumnType.Integer),
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("session_id", CollectorColumnType.Integer),
        new CollectorColumn("client_app_name", CollectorColumnType.Varchar),
        new CollectorColumn("client_pid", CollectorColumnType.Integer),
        new CollectorColumn("nt_username", CollectorColumnType.Varchar),
        new CollectorColumn("server_principal_name", CollectorColumnType.Varchar),
        new CollectorColumn("query_hash", CollectorColumnType.Varchar),
        new CollectorColumn("event_sequence", CollectorColumnType.BigInt),
        new CollectorColumn("duration_microseconds", CollectorColumnType.BigInt),
        new CollectorColumn("cpu_time_microseconds", CollectorColumnType.BigInt),
        new CollectorColumn("physical_reads", CollectorColumnType.BigInt),
        new CollectorColumn("logical_reads", CollectorColumnType.BigInt),
        new CollectorColumn("writes", CollectorColumnType.BigInt),
        new CollectorColumn("row_count", CollectorColumnType.BigInt),
        new CollectorColumn("result", CollectorColumnType.Varchar),
        new CollectorColumn("statement_text", CollectorColumnType.Varchar),
        new CollectorColumn("object_name", CollectorColumnType.Varchar),
    };

    /// <summary>#8146: the ring-buffer position the loss accounting compares against the next run, the last successful read, and
    /// the event count the next run may skip on (#12802), per server or per database.</summary>
    public override IReadOnlyList<string> StateKeys { get; } = new[] { RingBufferLossAccounting.StateKey, LastReadState.StateKey, XeShredGate.StateKey };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();
        /* #4348: the statement text goes through the statement filter where it first enters a row. */
        var scrub = context.BeginStatementScrub();

        while (await reader.ReadAsync(cancellationToken))
        {
            var eventType = reader.IsDBNull(1) ? null : reader.GetString(1);
            var isAttention = string.Equals(eventType, AttentionEvent, StringComparison.Ordinal);

            /* Reader ordinals follow the ShredSelect projection order exactly (0-19). */
            var parsedDatabaseName = reader.IsDBNull(14) ? null : reader.GetString(14);

            rows.Add(new Row
            {
                EventTime = reader.IsDBNull(0) ? null : reader.GetDateTime(0),
                EventType = eventType,
                /* duration is the runtime for completed events; for attention it is the
                   cancellation-handling time (not the query runtime), so it is dropped to NULL. */
                DurationMicroseconds = isAttention || reader.IsDBNull(2) ? null : reader.GetInt64(2),
                CpuTimeMicroseconds = reader.IsDBNull(3) ? null : reader.GetInt64(3),
                PhysicalReads = reader.IsDBNull(4) ? null : reader.GetInt64(4),
                LogicalReads = reader.IsDBNull(5) ? null : reader.GetInt64(5),
                Writes = reader.IsDBNull(6) ? null : reader.GetInt64(6),
                RowCount = reader.IsDBNull(7) ? null : reader.GetInt64(7),
                Result = reader.IsDBNull(8) ? null : reader.GetString(8),
                StatementText = reader.IsDBNull(9) ? null : scrub.Text(reader.GetString(9)),
                ObjectName = reader.IsDBNull(10) ? null : reader.GetString(10),
                ClientAppName = reader.IsDBNull(11) ? null : reader.GetString(11),
                ClientPid = reader.IsDBNull(12) ? null : reader.GetInt32(12),
                DatabaseId = reader.IsDBNull(13) ? null : reader.GetInt32(13),
                /* Per-database path (#1535): the capture database is authoritative for the
                   per-database watermark key — a database-scoped session only captures its own
                   database. Server-scoped platforms keep the database_name action (CurrentDatabaseName
                   is null there). */
                DatabaseName = context.CurrentDatabaseName ?? parsedDatabaseName,
                EventSequence = reader.IsDBNull(15) ? null : reader.GetInt64(15),
                NtUserName = reader.IsDBNull(16) ? null : reader.GetString(16),
                QueryHash = reader.IsDBNull(17) ? null : reader.GetString(17),
                ServerPrincipalName = reader.IsDBNull(18) ? null : reader.GetString(18),
                SessionId = reader.IsDBNull(19) ? null : reader.GetInt32(19),
            });
        }

        LastReadState.Stage(context, context.CollectionTime);

        /* #6441: the session's ring buffer is 4096 KB, whose XML can pass SQL Server's 4 MB cut; the cut keeps the
           OLDEST events, so the counts are what bands the collector WARNING when new completions are out of sight. */
        if (await reader.NextResultAsync(cancellationToken) && await reader.ReadAsync(cancellationToken))
        {
            RingBufferXml.MeasureTruncation(reader, 0, context);

            /* #8146: what the ring buffer evicted and the session dropped since the last run. */
            var truncated = reader.FieldCount > 0 && !reader.IsDBNull(0) && reader.GetBoolean(0);
            var observation = RingBufferObservation.Read(reader, 3);
            RingBufferLossAccounting.Apply(context, observation, truncated);

            /* #8146: a session keeps the limit it was created with, so this install's own session is recreated with the
               setting, by the host, after this item's rows are written. */
            LongQuerySessionRecreate.StageWhenBelowSetting(context, observation);

            /* #12802: the count the next run compares. A reader with fewer columns (a test fake) stages none. */
            if (reader.FieldCount > 9 && !reader.IsDBNull(9))
            {
                context.StagedItemState[XeShredGate.KeyFor(context.CurrentDatabaseName)] =
                    XeShredGate.ToStateValue(reader.GetInt64(9));
            }
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.EventTime)
            .Value(row.EventType)
            .Value(row.DatabaseId)
            .Value(row.DatabaseName)
            .Value(row.SessionId)
            .Value(row.ClientAppName)
            .Value(row.ClientPid)
            .Value(row.NtUserName)
            .Value(row.ServerPrincipalName)
            .Value(row.QueryHash)
            .Value(row.EventSequence)
            .Value(row.DurationMicroseconds)
            .Value(row.CpuTimeMicroseconds)
            .Value(row.PhysicalReads)
            .Value(row.LogicalReads)
            .Value(row.Writes)
            .Value(row.RowCount)
            .Value(row.Result)
            .Value(row.StatementText)
            .Value(row.ObjectName);
    }

    /* ---------------------------------------------------------------------------------------------
       Session DDL — shared by both hosts' lifecycle code (Lite's RemoteCollectorService and Darling's
       DarlingXeSessions) so the two can never drift on the 3-event / 9-action (8 on Azure, #3753) /
       SET-collect / duration-predicate CREATE. The lifecycle STRUCTURE (existence check, create, start,
       drop) still lives per-host, mirroring the blocked-process/deadlock pattern; only this DDL TEXT is
       centralized.
       --------------------------------------------------------------------------------------------- */

    /// <summary>The 9 QuickSessionStandard actions (#1496), in the order the server-scoped DDL emits them.</summary>
    private static readonly string[] QuickSessionStandardActions =
    {
        "sqlserver.client_app_name",
        "sqlserver.client_pid",
        "sqlserver.database_id",
        "sqlserver.database_name",
        "package0.event_sequence",
        "sqlserver.nt_username",
        "sqlserver.query_hash",
        "sqlserver.server_principal_name",
        "sqlserver.session_id",
    };

    /// <summary>
    /// The actions Azure SQL DB rejects in a database-scoped session (#3753), the only ones the Azure DDL strips. One rejected action fails
    /// the whole CREATE with error 25744. MS Learn publishes no per-action table
    /// (https://learn.microsoft.com/azure/azure-sql/database/xevent-db-diff-from-svr), so this follows Azure Data Studio's
    /// <c>Standard_Azure</c> template, which substitutes <see cref="AzureSqlDbUsernameAction"/>
    /// (https://github.com/microsoft/azuredatastudio/blob/main/src/sql/workbench/contrib/profiler/browser/profiler.contribution.ts).
    /// </summary>
    public static readonly IReadOnlyList<string> AzureSqlDbUnavailableActions = new[]
    {
        "sqlserver.nt_username",
        "sqlserver.server_principal_name",
    };

    /// <summary>
    /// The action that carries the principal name in an Azure SQL DB database-scoped session, emitted in place of the two
    /// rejected identity actions (#3753) so <c>server_principal_name</c> is populated. It is what the <c>Standard_Azure</c>
    /// template substitutes (see <see cref="AzureSqlDbUnavailableActions"/>). The shred reads either action into the one
    /// column (see <c>ShredSelect</c>). On-prem does not emit it.
    /// </summary>
    public const string AzureSqlDbUsernameAction = "sqlserver.username";

    /// <summary>
    /// The action block shared by the three events. Database-scoped (Azure SQL DB) strips every member of
    /// <see cref="AzureSqlDbUnavailableActions"/> and appends <see cref="AzureSqlDbUsernameAction"/>, so the Azure branch
    /// cannot carry an action the closed list forbids (#3753).
    /// </summary>
    private static string ActionList(bool databaseScoped)
    {
        IEnumerable<string> actions = QuickSessionStandardActions;

        if (databaseScoped)
        {
            actions = actions
                .Where(action => !AzureSqlDbUnavailableActions.Contains(action, StringComparer.Ordinal))
                .Append(AzureSqlDbUsernameAction);
        }

        return string.Join(",", actions.Select(action => "\n        " + action));
    }

    /// <summary>
    /// The <c>CREATE EVENT SESSION</c> for the long-query trace. <paramref name="databaseScoped"/> selects the Azure SQL DB (ON DATABASE)
    /// form. The server form uses MEMORY_PARTITION_MODE = NONE, for one readable ring buffer and AWS RDS.
    /// <paramref name="thresholdMicroseconds"/> filters the two completed events only, never <c>attention</c>. object_name needs no SET
    /// (#2129).
    /// </summary>
    public static string BuildCreateSessionSql(string sessionName, bool databaseScoped, long thresholdMicroseconds, int? ringBufferMaxEvents = RingBufferTarget.DefaultMaxEvents)
    {
        /* Nothing creates the legacy name any more (#4961): a name that is not per-install is refused here. */
        RequireInstallSessionName(sessionName);
        var scope = databaseScoped ? "DATABASE" : "SERVER";
        var actions = ActionList(databaseScoped);
        /* Server-scoped: single, unpartitioned ring buffer (readable target_data on multi-socket boxes,
           AWS RDS compatible). Azure database-scoped sessions do not accept MEMORY_PARTITION_MODE. */
        var partitionMode = databaseScoped ? "" : "\n    MEMORY_PARTITION_MODE = NONE,";

        /* #2129: rpc_completed SETs only collect_statement. object_name is one of that event's
           DEFAULT data fields — the collect_object_name customizable attribute belongs to
           sp_statement_completed, and SETting it here made the CREATE fail on every server. The
           note lives in C# on purpose: the DDL string ships to every monitored server, and the
           test pin asserts the bogus attribute appears NOWHERE in it, comment included. */
        return $@"
CREATE EVENT SESSION [{sessionName}]
ON {scope}
ADD EVENT sqlserver.rpc_completed
(
    SET
        collect_statement = 1
    ACTION
    ({actions}
    )
    WHERE duration >= {thresholdMicroseconds}
),
ADD EVENT sqlserver.sql_batch_completed
(
    SET
        collect_batch_text = 1
    ACTION
    ({actions}
    )
    WHERE duration >= {thresholdMicroseconds}
),
ADD EVENT sqlserver.attention
(
    ACTION
    ({actions}
    )
)
{RingBufferTarget.Sql(ringBufferMaxEvents)}
WITH
(
    MAX_DISPATCH_LATENCY = 5 SECONDS,
    EVENT_RETENTION_MODE = ALLOW_SINGLE_EVENT_LOSS,{partitionMode}
    STARTUP_STATE = OFF
);";
    }

    /// <summary>
    /// Starts the session. CREATE does not start it and the DDL says STARTUP_STATE = OFF, so a never-started or
    /// restart-stopped session stays stopped until an ensure starts it (#4961). The name must be a per-install one.
    /// </summary>
    public static string BuildStartSessionSql(string sessionName, bool databaseScoped) =>
        $"ALTER EVENT SESSION [{RequireInstallSessionName(sessionName)}] ON {(databaseScoped ? "DATABASE" : "SERVER")} STATE = START;";

    /// <summary>
    /// Stops the database-scoped session where it runs (#4961). Run state is per replica, so a session on a read-only replica
    /// is stopped over a connection to that replica, and only then dropped over a connection to the primary. Guarded on
    /// <c>sys.dm_xe_database_sessions</c>, so a replica where it does not run is a no-op. Takes a per-install name or the
    /// legacy one, like <see cref="BuildDropSessionSql"/>.
    /// </summary>
    public static string BuildStopSessionSql(string sessionName)
    {
        if (!string.Equals(sessionName, LegacyXeSessionName, StringComparison.Ordinal))
        {
            RequireInstallSessionName(sessionName);
        }

        return $@"
IF EXISTS
(
    SELECT
        1/0
    FROM sys.dm_xe_database_sessions
    WHERE name = N'{sessionName}'
)
BEGIN
    ALTER EVENT SESSION [{sessionName}] ON DATABASE STATE = STOP;
END;";
    }

    /// <summary>
    /// Idempotently drops the session, the opt-out path: the session on the server is the busy-server cost. An existence
    /// guard makes a drop where the session never existed a no-op. <paramref name="databaseScoped"/> selects the catalog.
    /// </summary>
    public static string BuildDropSessionSql(string sessionName, bool databaseScoped)
    {
        /* A per-install name, or the legacy one, so the one-time drop of the session older versions left can use this
           builder. Nothing else is a session this class may drop. */
        if (!string.Equals(sessionName, LegacyXeSessionName, StringComparison.Ordinal))
        {
            RequireInstallSessionName(sessionName);
        }

        if (databaseScoped)
        {
            return $@"
IF EXISTS
(
    SELECT
        1/0
    FROM sys.database_event_sessions
    WHERE name = N'{sessionName}'
)
BEGIN
    DROP EVENT SESSION [{sessionName}] ON DATABASE;
END;";
        }

        return $@"
IF EXISTS
(
    SELECT
        1/0
    FROM sys.server_event_sessions
    WHERE name = N'{sessionName}'
)
BEGIN
    DROP EVENT SESSION [{sessionName}] ON SERVER;
END;";
    }

    /// <summary>
    /// #5980: one hash sighting for a long-query completion, carrying the client application, server principal,
    /// database and the module (object_name) it ran. Null when the event has no query_hash.
    /// </summary>
    public override IReadOnlyList<QueryTagSighting>? DescribeQueryTagSightings(Row row)
        => QueryTagSightings.Collect(QueryTagSightings.Hash(
            row.QueryHash, row.DatabaseName, QueryTagSightings.NamedObject(row.DatabaseName, row.ObjectName),
            row.ClientAppName, row.ServerPrincipalName, null, row.StatementText));
}
