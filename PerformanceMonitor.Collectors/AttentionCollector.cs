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
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Common.QueryTags;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Client attentions (#5640): queries a client cancelled or timed out, from the install's own Attention XE session
/// (#9895).
/// <para><b>event_counter is the exact count.</b> A <c>count</c> row is written only for a positive delta, and the prior
/// count is staged until the rows are written. A session younger than the last read, or a count below the prior, means it
/// restarted, so all of the count is the delta. An unreadable counter writes nothing and keeps the prior, or 0 after a
/// restart. The first run only stages one. Freshness comes from collection_log, not zero rows.</para>
/// <para><b>ring_buffer is the samples.</b> It holds a capped number of events and receives them after the counter
/// (dispatch latency), so the two are never summed. Rows newer than the watermark become <c>sample</c> rows
/// (attention_count 0). A count row never moves the watermark, so no event counts twice.</para>
/// <para>The ring buffer is shredded only when execution_count or the counter moved (<see cref="XeShredGate"/>). A
/// missing session THROWs 50000, so the Darling runner records SESSION_MISSING, not the SUCCESS
/// <see cref="DeadlocksCollector"/> records.</para>
/// <para>The event has no query_hash or runtime. Statement text passes the statement filter (#4348) and is cut to
/// <see cref="MaxStatementTextLength"/>. The <see cref="QueryHashIdentity.StatementFingerprint"/> is of the filtered
/// text before the cut, NULL when the filter withheld it.</para>
/// </summary>
public sealed class AttentionCollector : CollectorDefinitionBase<AttentionCollector.Row>
{
    public static AttentionCollector Instance { get; } = new();

    private AttentionCollector()
    {
    }

    /// <summary>
    /// The shared name older builds make. Since #9895 a build makes and reads only its own session
    /// (<see cref="AlwaysOnXeSessions.OwnNameFor"/>) and never touches this one, because an older install may still read it.
    /// Kept to cut the own name's suffix from and for the operator's verb that drops sessions by name.
    /// </summary>
    public const string XeSessionName = "PerformanceMonitor_Attention";

    /// <summary>A run's counter row, written only when the delta is above zero: collection_time is the run's time, attention_count the counter delta, event_time NULL.</summary>
    public const string KindCount = AttentionWindowSql.KindCount;

    /// <summary>One kept ring-buffer event: the detail of an attention, attention_count 0, never summed into a count.</summary>
    public const string KindSample = AttentionWindowSql.KindSample;

    /// <summary>
    /// #9507: a sampled <c>rpc_completed</c> or <c>sql_batch_completed</c> call kept because it ended Abort, or Error after
    /// at least 0.9 s. A client cancel looks like that (Abort on SQL Server 2016 to 2022, Error on 2025), but so does a
    /// batch-aborting error, so a row with no attention partner is left out by every read. <c>interrupt_duration_us</c> is
    /// elapsed time. <c>statement_text</c> is <c>sql_text</c>, with no parameter values. No count row is written.
    /// </summary>
    public const string KindAborted = AttentionWindowSql.KindAborted;

    /// <summary>The stored statement text is cut here (after the statement filter).</summary>
    public const int MaxStatementTextLength = 4000;

    /// <summary>State key: the event_counter count the prior run saw. Per database on Azure SQL DB, via <see cref="CountKeyFor"/>.</summary>
    public const string CountStateKey = "attention_event_count";

    public static string CountKeyFor(string? databaseName) =>
        databaseName is null ? CountStateKey : CountStateKey + ":" + databaseName;

    /// <summary>1 when this cycle's gate skipped the cast+shred, else 0.</summary>
    public const string ShredGatedMeasurement = "shred_gated";

    public sealed class Row
    {
        public DateTime? EventTime { get; set; }
        public string EventKind { get; set; } = KindSample;
        public long AttentionCount { get; set; }
        public string? DatabaseName { get; set; }
        public string? ClientAppName { get; set; }
        public string? ClientHostName { get; set; }
        public int? SessionId { get; set; }
        public int? RequestId { get; set; }
        public long? InterruptDurationUs { get; set; }
        public string? StatementFingerprint { get; set; }
        public string? StatementText { get; set; }
    }

    public override string Name => "attention";

    public override string TargetTable => "attention_events";

    /// <summary>
    /// A hypertable outside the compression grid (#8967), so retention drops a whole day's chunk and leaves no dead space. The
    /// 73rd compression slot is a grid decision (#3035, #3044, #3107), so it takes no phase slot and <c>HypertableCount</c> does
    /// not move. <c>TimescaleSupport.EnsureAttentionEventsCompressionAsync</c> adds its compression settings (#9216). A store
    /// without TimescaleDB keeps a plain table and the DELETE.
    /// </summary>
    public override bool CompressionOffGrid => true;

    public override string PrefixIdColumnName => "attention_event_id";

    public override string? WatermarkColumn => "event_time";

    /// <summary>
    /// #8967: the newest <c>event_time</c> a written batch carried, so the Darling runner keeps the server's watermark in memory
    /// (<c>ServerWatermarkCache</c>) instead of reading <c>MAX(event_time)</c> every run. A count row's event_time is NULL and
    /// moves nothing. On Azure SQL Database this collector runs per database, which never uses the cache. Lite ignores it.
    /// </summary>
    public override Func<Row, DateTime?>? WatermarkValueAccessor => static row => row.EventTime;

    /// <summary>#6893: not dispatched on an Amazon RDS Web or Express instance, where RDS refuses every Extended Events session create.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => CollectorTargetInfo.XeSessionSupported(target);

    /// <summary>Azure SQL DB sessions are database-scoped, one per monitored database, like the deadlock and blocked-process ones.</summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => target.IsAzureSqlDb;

    /* #6312: the session is database-scoped on Azure SQL Database and master cannot host one, so the fan-out leaves
       master out instead of counting its "XE session is not running" as a failed database every sweep. */
    public override bool SkipsMasterDatabase => true;

    public override string? PerDatabaseWatermarkColumn => "database_name";

    public override IReadOnlyList<string> StateKeys { get; } = new[] { XeShredGate.StateKey, XeShredGate.CreatedStateKey, CountStateKey, LastReadState.StateKey };

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("event_time", CollectorColumnType.Timestamp),
        new CollectorColumn("event_kind", CollectorColumnType.Varchar),
        new CollectorColumn("attention_count", CollectorColumnType.BigInt),
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("client_app_name", CollectorColumnType.Varchar),
        new CollectorColumn("client_hostname", CollectorColumnType.Varchar),
        new CollectorColumn("session_id", CollectorColumnType.Integer),
        new CollectorColumn("request_id", CollectorColumnType.Integer),
        new CollectorColumn("interrupt_duration_us", CollectorColumnType.BigInt),
        new CollectorColumn("statement_fingerprint", CollectorColumnType.Varchar),
        new CollectorColumn("statement_text", CollectorColumnType.Varchar),
    };

    /// <summary>
    /// The event_counter read (#5754): the attention count as a bigint, NULL with no counter target. XQuery <c>sum()</c>
    /// is <c>xs:double</c> and <c>value()</c> reaches <c>bigint</c> through its text, so a <c>'bigint'</c> read fails on
    /// <c>0E0</c> or <c>1.2E1</c>. So read <c>float</c> and CONVERT (exact to 15 significant digits).
    /// </summary>
    public const string EventCountExpression =
        "CONVERT(bigint, @target_data.value('sum(/CounterTarget/Packages/Package/Event[@name=\"attention\"]/@count)', 'float'))";

    /// <summary>
    /// The batch. <c>{0}</c> = the session name, <c>{1}</c> = <see cref="RingBufferXml.ResolveAddressSql"/>, <c>{2}</c> and
    /// <c>{8}</c> = <see cref="RingBufferXml.TargetFromSql"/> for the ring_buffer and event_counter targets, <c>{3}</c> =
    /// <see cref="EventCountExpression"/>, <c>{9}</c> = the session DMV, <c>{10}</c> = <see cref="XeShredGate.UnchangedSql"/>,
    /// <c>{11}</c> and <c>{12}</c> = the cut-buffer read (<see cref="RingBufferXml.TruncationSql"/>).
    /// The session is found once (#9517) and all three target reads use its address.
    /// </summary>
    private const string QueryTemplate = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

DECLARE
    @execution_count bigint,
    @event_count bigint,
    @shred_needed bit,
    @target_data xml,
    @ring_created datetime2(7);

DECLARE
    @PerformanceMonitor_Attention TABLE
(
    ring_buffer xml NOT NULL
);

{1}

/* A missing session must not read as zero rows and SUCCESS: the host maps ""XE session"" to SESSION_MISSING. */
IF @xe_address IS NULL
BEGIN
    THROW 50000, N'XE session [{0}] is not running', 1;
END;

SELECT
    @execution_count = xet.execution_count
{2}
OPTION(RECOMPILE);

SELECT
    @target_data = TRY_CAST(xet.target_data AS xml)
{8}
OPTION(RECOMPILE);

SELECT
    @event_count = {3};

/* #12812: both counters start over with the session, so the skip also needs the same create time. */
SELECT
    @ring_created = xes.create_time
FROM {9} AS xes
WHERE xes.name = N'{0}'
OPTION(RECOMPILE);

SET @shred_needed =
    CASE
        WHEN {10}
        AND  @event_count = @last_event_count THEN 0
        ELSE 1
    END;

IF @shred_needed = 1
BEGIN
    {4}

    SELECT /* PerformanceMonitorLite */
        @ring_text = CONVERT(nvarchar(max), xet.target_data),
        @ring_session = @xe_name
    {2}
    OPTION(RECOMPILE);

    {5}

    {11}

    INSERT
        @PerformanceMonitor_Attention
    (
        ring_buffer
    )
    SELECT
        ring_xml = @ring_xml
    WHERE @ring_xml IS NOT NULL;
END;

SELECT
    event_time = evt.value('(@timestamp)[1]', 'datetime2'),
    database_name = evt.value('(action[@name=""database_name""]/value)[1]', 'nvarchar(128)'),
    client_app_name = evt.value('(action[@name=""client_app_name""]/value)[1]', 'nvarchar(256)'),
    client_hostname = evt.value('(action[@name=""client_hostname""]/value)[1]', 'nvarchar(256)'),
    session_id = evt.value('(action[@name=""session_id""]/value)[1]', 'integer'),
    request_id = evt.value('(data[@name=""request_id""]/value)[1]', 'integer'),
    interrupt_duration_us = evt.value('(data[@name=""duration""]/value)[1]', 'bigint'),
    statement_text = evt.value('(action[@name=""sql_text""]/value)[1]', 'nvarchar(max)'),
    event_kind = CONVERT(varchar(20), '{6}'),
    object_name = CONVERT(nvarchar(512), NULL)
FROM @PerformanceMonitor_Attention AS pma
CROSS APPLY pma.ring_buffer.nodes('RingBufferTarget/event[@name=""attention""]') AS e(evt)
WHERE evt.exist('@timestamp[. > sql:variable(""@cutoff_time"")]') = 1

UNION ALL

SELECT
    event_time = evt.value('(@timestamp)[1]', 'datetime2'),
    database_name = evt.value('(action[@name=""database_name""]/value)[1]', 'nvarchar(128)'),
    client_app_name = evt.value('(action[@name=""client_app_name""]/value)[1]', 'nvarchar(256)'),
    client_hostname = evt.value('(action[@name=""client_hostname""]/value)[1]', 'nvarchar(256)'),
    session_id = evt.value('(action[@name=""session_id""]/value)[1]', 'integer'),
    request_id = evt.value('(data[@name=""request_id""]/value)[1]', 'integer'),
    interrupt_duration_us = evt.value('(data[@name=""duration""]/value)[1]', 'bigint'),
    statement_text =
        COALESCE
        (
            NULLIF(evt.value('(action[@name=""sql_text""]/value)[1]', 'nvarchar(max)'), N''),
            NULLIF(evt.value('(data[@name=""statement""]/value)[1]', 'nvarchar(max)'), N''),
            NULLIF(evt.value('(data[@name=""batch_text""]/value)[1]', 'nvarchar(max)'), N'')
        ),
    event_kind = CONVERT(varchar(20), '{7}'),
    object_name = evt.value('(data[@name=""object_name""]/value)[1]', 'nvarchar(512)')
FROM @PerformanceMonitor_Attention AS pma
CROSS APPLY pma.ring_buffer.nodes('RingBufferTarget/event[@name=""rpc_completed"" or @name=""sql_batch_completed""]') AS e(evt)
WHERE evt.exist('@timestamp[. > sql:variable(""@cutoff_time"")]') = 1
ORDER BY
    event_time
OPTION(RECOMPILE);

SELECT
    execution_count = @execution_count,
    event_count = @event_count,
    shred_gated = CASE WHEN @shred_needed = 1 THEN CONVERT(bit, 0) ELSE CONVERT(bit, 1) END,
    session_created = @ring_created,
    /* #12812: a read the target gave no text for stores no count. */
    text_missing = CASE WHEN @shred_needed = 1 AND @ring_text IS NULL THEN CONVERT(bit, 1) ELSE CONVERT(bit, 0) END,
    {12},
    session_age_s = CONVERT(bigint, DATEDIFF(SECOND, @ring_created, SYSDATETIME()));";

    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        var sessionName = AlwaysOnXeSessions.ReadNameFor(AlwaysOnXeSessionKind.Attention, context.AlwaysOnSessionName);
        var text = BuildText(sessionName, context.Target.IsAzureSqlDb);

        /* The detail cutoff: the stored watermark, or with none the last read (the sibling XE collectors' rule). */
        var cutoff = context.Watermark ?? LastReadState.CutoffWithNoStoredEvent(context);

        var parameters = new List<CollectorParameter>
        {
            new("@cutoff_time", cutoff, CollectorParameterType.DateTime2),
            new("@last_execution_count", XeShredGate.ReadLast(context.State, context.CurrentDatabaseName), CollectorParameterType.BigInt),
            new("@last_event_count", ReadLastCount(context.State, context.CurrentDatabaseName), CollectorParameterType.BigInt),
            new("@last_created", XeShredGate.ReadOwnCreated(context.State, context.CurrentDatabaseName), CollectorParameterType.DateTime2),
        };

        return new CollectorQuery(text, parameters);
    }

    /// <summary>The batch text for a session name, exposed so a test can pin it.</summary>
    public static string BuildText(string sessionName, bool isAzureSqlDb) =>
        QueryTemplate
            .Replace("{0}", sessionName.Replace("'", "''", StringComparison.Ordinal), StringComparison.Ordinal)
            .Replace("{1}", RingBufferXml.ResolveAddressSql(isAzureSqlDb, sessionName.Replace("'", "''", StringComparison.Ordinal)), StringComparison.Ordinal)
            .Replace("{2}", RingBufferXml.TargetFromSql(isAzureSqlDb, "ring_buffer"), StringComparison.Ordinal)
            .Replace("{8}", RingBufferXml.TargetFromSql(isAzureSqlDb, "event_counter"), StringComparison.Ordinal)
            .Replace("{3}", EventCountExpression, StringComparison.Ordinal)
            .Replace("{4}", RingBufferXml.DeclareSql, StringComparison.Ordinal)
            .Replace("{5}", RingBufferXml.ParseSql, StringComparison.Ordinal)
            .Replace("{6}", KindSample, StringComparison.Ordinal)
            .Replace("{7}", KindAborted, StringComparison.Ordinal)
            .Replace("{9}", isAzureSqlDb ? "sys.dm_xe_database_sessions" : "sys.dm_xe_sessions", StringComparison.Ordinal)
            .Replace("{10}", XeShredGate.UnchangedSql, StringComparison.Ordinal)
            .Replace("{11}", RingBufferXml.TruncationSql, StringComparison.Ordinal)
            .Replace("{12}", RingBufferXml.TruncationColumnsSql, StringComparison.Ordinal);

    /// <summary>The stored prior event_counter count, or null on a first run, a restarted host or an unreadable value.</summary>
    public static long? ReadLastCount(IReadOnlyDictionary<string, string> state, string? databaseName) =>
        state.TryGetValue(CountKeyFor(databaseName), out var raw)
        && long.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value
            : null;

    /// <summary>
    /// The attentions the session counted since the prior run, or null when the counter was unreadable. No prior is the first
    /// run (null: nothing to subtract). With <paramref name="restarted"/>, or a count below the prior, the session started its
    /// counter over, so the delta is the current count.
    /// </summary>
    public static long? CountDelta(long? current, long? prior, bool restarted = false)
    {
        if (current is null || prior is null)
        {
            return null;
        }

        return !restarted && current.Value >= prior.Value ? current.Value - prior.Value : current.Value;
    }

    /// <summary>
    /// True when the session's create time moved and the session is younger than the last read. The create time follows the server's
    /// clock, so a clock change moves it on a running session too, and that session's count goes on (#13385).
    /// </summary>
    private static bool StartedSinceLastRead(CollectorContext context, DateTime? created, long? ageSeconds) =>
        XeShredGate.Restarted(context, created)
        && ageSeconds is { } age
        && LastReadState.ReadAt(context) is { } lastRead
        && TimeSpan.FromSeconds(age) <= context.CollectionTime - lastRead + RunTimeAllowance;

    /// <summary>The age is read during the run, after its collection time.</summary>
    private static readonly TimeSpan RunTimeAllowance = TimeSpan.FromMinutes(1);

    public static string? Truncate(string? text) =>
        text is not null && text.Length > MaxStatementTextLength ? text[..MaxStatementTextLength] : text;

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();
        var scrub = context.BeginStatementScrub();

        while (await reader.ReadAsync(cancellationToken))
        {
            /* An empty string is no text: the completed events still send their statement and batch_text nodes, empty, because the
               session turns those fields off (#9507), so the batch reads the sql_text action first and the C# side never sees them. */
            var rawText = reader.IsDBNull(7) ? null : reader.GetString(7);
            var filtered = scrub.Text(string.IsNullOrEmpty(rawText) ? null : rawText);
            var aborted = !reader.IsDBNull(8) && string.Equals(reader.GetString(8), KindAborted, StringComparison.Ordinal);
            var objectName = aborted && !reader.IsDBNull(9) ? reader.GetString(9) : null;
            if (!string.IsNullOrEmpty(objectName)
                && !string.Equals(filtered, SensitiveStatements.PlaceholderText, StringComparison.Ordinal))
            {
                /* An RPC names its object: "dbo.proc: <statement>", or the object name alone when the call has no sql_text. A batch has
                   no object name. A withheld statement stays the bare marker: prefixed, it would get a fingerprint and group every
                   withheld call of one object together (#4348). */
                filtered = filtered is null ? objectName : objectName + ": " + filtered;
            }

            rows.Add(new Row
            {
                EventTime = reader.IsDBNull(0) ? null : reader.GetDateTime(0),
                EventKind = aborted ? KindAborted : KindSample,
                AttentionCount = 0,
                /* A database-scoped session captures its own database, which the action may also name. */
                DatabaseName = context.CurrentDatabaseName ?? (reader.IsDBNull(1) ? null : reader.GetString(1)),
                ClientAppName = reader.IsDBNull(2) ? null : reader.GetString(2),
                ClientHostName = reader.IsDBNull(3) ? null : reader.GetString(3),
                SessionId = reader.IsDBNull(4) ? null : reader.GetInt32(4),
                RequestId = reader.IsDBNull(5) ? null : reader.GetInt32(5),
                InterruptDurationUs = reader.IsDBNull(6) ? null : reader.GetInt64(6),
                StatementFingerprint = QueryHashIdentity.StatementFingerprint(filtered),
                StatementText = Truncate(filtered),
            });
        }

        LastReadState.Stage(context, context.CollectionTime);

        /* The trailing result set is always one row: this run's counter reads and whether the gate skipped the shred. */
        if (await reader.NextResultAsync(cancellationToken) && await reader.ReadAsync(cancellationToken))
        {
            var executionCount = reader.IsDBNull(0) ? (long?)null : reader.GetInt64(0);
            var eventCount = reader.IsDBNull(1) ? (long?)null : reader.GetInt64(1);
            var sessionCreated = reader.FieldCount > 3 && !reader.IsDBNull(3) ? reader.GetDateTime(3) : (DateTime?)null;
            var priorCount = ReadLastCount(context.State, context.CurrentDatabaseName);
            var restarted = StartedSinceLastRead(context, sessionCreated, reader.FieldCount > 8 && !reader.IsDBNull(8) ? reader.GetInt64(8) : null);

            /* A count row only when the delta is above zero: a quiet run, an unreadable counter and the first run (no prior) write
               none, and the prior is still staged below. event_time stays NULL so it never moves the samples' watermark;
               collection_time is stamped by the writer from the run's time, never from a watermark. */
            if (CountDelta(eventCount, priorCount, restarted) is { } delta and > 0)
            {
                rows.Add(new Row
                {
                    EventKind = KindCount,
                    AttentionCount = delta,
                    DatabaseName = context.CurrentDatabaseName,
                });
            }

            /* Staged, not pending: a count saved ahead of a failed write would drop that run's events from every later delta. */
            /* The count and the create time are written together (#12812). */
            var textMissing = reader.FieldCount > 4 && !reader.IsDBNull(4) && reader.GetBoolean(4);
            if (executionCount is not null || sessionCreated is not null)
            {
                XeShredGate.StageCount(context, textMissing ? null : executionCount, createdStored: true);
                XeShredGate.StageRestart(context, sessionCreated);
                XeShredGate.StageOwnCreated(context, sessionCreated);
            }

            if (eventCount is { } cc)
            {
                context.StagedItemState[CountKeyFor(context.CurrentDatabaseName)] = cc.ToString(CultureInfo.InvariantCulture);
            }
            else if (restarted && priorCount is not null)
            {
                /* The new create time is stored, so the next run sees no restart: the new session counts from 0. */
                context.StagedItemState[CountKeyFor(context.CurrentDatabaseName)] = "0";
            }

            context.Measure(ShredGatedMeasurement, !reader.IsDBNull(2) && reader.GetBoolean(2) ? 1 : 0);
            RingBufferXml.MeasureTruncation(reader, 5, context);
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.EventTime)
            .Value(row.EventKind)
            .Value(row.AttentionCount)
            .Value(row.DatabaseName)
            .Value(row.ClientAppName)
            .Value(row.ClientHostName)
            .Value(row.SessionId)
            .Value(row.RequestId)
            .Value(row.InterruptDurationUs)
            .Value(row.StatementFingerprint)
            .Value(row.StatementText);
    }

    /// <summary>#5980: one caller sighting for the row's client application, client host and database, with its statement text. Null when the row names no application or host.</summary>
    public override IReadOnlyList<QueryTagSighting>? DescribeQueryTagSightings(Row row)
        => QueryTagSightings.Collect(
            QueryTagSightings.Caller(row.DatabaseName, row.ClientAppName, null, row.ClientHostName, row.StatementText));
}
