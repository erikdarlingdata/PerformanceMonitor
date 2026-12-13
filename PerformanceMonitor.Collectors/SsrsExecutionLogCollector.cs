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
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The report executions of SQL Server Reporting Services and Power BI Report Server (#1119), read from the documented view
/// <c>dbo.ExecutionLog3</c> in each report server catalog database on the monitored instance. One row per execution, written by the report
/// server when the execution ends. The status is a code (<c>rsSuccess</c>, <c>rsProcessingAborted</c>, ...); the error text is only in the
/// report server's trace log files and is not collected.
///
/// <para><b>Which databases.</b> The collector's database list when the operator set one, otherwise every online database whose
/// name starts with <c>ReportServer</c> and does not end in <c>TempDB</c> (a named instance's catalog carries a suffix, and an install can
/// name it freely, which is what the list is for). A candidate without <c>dbo.ExecutionLog3</c> returns no result set and writes nothing,
/// so a database that only looks like a catalog costs one metadata lookup. A catalog the login cannot enter is named in the run's note.
/// A server with no catalog collects nothing and succeeds.</para>
///
/// <para><b>Incremental on <c>TimeEnd</c>.</b> The report server writes the row when the execution ends, so a cursor on <c>TimeStart</c>
/// would lose every report that started before the watermark and finished after it (the #10162 lesson of the failed-job read). The read
/// takes rows that ended after the watermark, bounded below on <c>TimeStart</c> by <see cref="LongestExecutionHours"/> so the storage
/// table's <c>(TimeStart, LogEntryId)</c> index seeks, and above by <see cref="CommitLagSeconds"/> so a row still committing is read on
/// the next pass instead of being passed by the watermark.</para>
///
/// <para><b>One watermark per catalog.</b> Each catalog is read on its own, with its own clock, its own row cap and its own failure, so
/// each keeps its own watermark (<see cref="PerDatabaseWatermarkColumn"/>): the newest stored <c>time_end</c> of that catalog. One
/// value for the server would pass a catalog's rows whenever another catalog's newest row is later (a catalog cut by the cap, a catalog
/// whose read failed, a row that ended between the two reads' clocks). The host hands it over unclamped: the catch-up clamp is Query
/// Store's and compares against the UTC collection time, the wrong frame for these local stamps.</para>
///
/// <para><b>Time frame.</b> <c>TimeStart</c> and <c>TimeEnd</c> are the report server machine's local time, stored as read, with the
/// instance's UTC offset at collection beside them in <c>utc_offset_minutes</c> (the failed-job convention). Daylight saving is not
/// handled: when the clock goes back, an execution that ends in the repeated hour is below the watermark and is not collected (so not
/// alerted on); when it goes forward, a failure from the minutes before the change can read as older than the alert's lookback. The
/// offset is the one of the SQL Server host the catalog lives on, which is the report server's only when the two share a time zone. An
/// execution that started more than <see cref="LongestExecutionHours"/> before the watermark is not read, so a report that ran longer than that is not collected.</para>
///
/// <para><b>Parameters.</b> <c>parameters</c> and <c>additional_info</c> are stored only for executions that did not succeed: they are the
/// two wide columns, and only a failure is alerted on. Each parameter pair is judged by the statement filter on its own, and a pair it
/// names keeps its name with its value replaced by <see cref="WithheldValue"/>, so one credential-like value does not hide the others. A parameter whose
/// name says credential (<see cref="IsSensitiveParameterName"/>) has its value withheld without asking the filter, which reads SQL text.
/// <c>additional_info</c> is judged whole (it can carry a data source's connection details); a document the filter names is stored as
/// <see cref="WithheldValue"/>.</para>
/// </summary>
public sealed class SsrsExecutionLogCollector : CollectorDefinitionBase<SsrsExecutionLogCollector.Row>
{
    public static SsrsExecutionLogCollector Instance { get; } = new();

    private SsrsExecutionLogCollector()
    {
    }

    /// <summary>The longest execution the read expects. Older starts are not read, so the <c>TimeStart</c> index bounds the seek.</summary>
    internal const int LongestExecutionHours = 24;

    /// <summary>How far back the first pass reads (no watermark yet). The log's older history is not imported.</summary>
    internal const int FirstRunHours = 24;

    /// <summary>
    /// Rows that ended in the last half minute wait for the next pass: the report server inserts a row after its execution ends, so a row
    /// whose <c>TimeEnd</c> is below the newest one read may not be in the log yet, and the watermark would pass it. It assumes the report
    /// server's clock is not further than this behind the SQL Server's.
    /// </summary>
    internal const int CommitLagSeconds = 30;

    /// <summary>The lock wait a catalog read gets before it gives up: the 5 s the other per-database catalog reads use.</summary>
    internal const int LockTimeoutMilliseconds = IdentityCapacityCollector.LockTimeoutMilliseconds;

    /// <summary>
    /// The most rows one catalog gives one pass. A backlog drains over several passes; <c>WITH TIES</c> keeps the rows that share the last
    /// <c>TimeEnd</c> together, so the next pass's strict <c>&gt;</c> loses none of them.
    /// </summary>
    internal const int MaxRowsPerCatalog = 5000;

    /// <summary>The characters of <c>Parameters</c> kept for a failed execution.</summary>
    internal const int ParametersMaxChars = 8000;

    /// <summary>The characters of <c>AdditionalInfo</c> kept for a failed execution.</summary>
    internal const int AdditionalInfoMaxChars = 16000;

    /// <summary>The status of a successful execution. Any other status is a failure (<c>rrRenderingError</c> has another prefix).</summary>
    public const string SuccessStatus = "rsSuccess";

    /// <summary>What a parameter value or an <c>AdditionalInfo</c> document the statement filter names is replaced with (a parameter value
    /// holds it in its decoded form).</summary>
    public const string WithheldValue = "(withheld)";

    public sealed record Row(
        string DatabaseName,
        string? InstanceName,
        string? ItemPath,
        string? UserName,
        string? ExecutionId,
        string? RequestType,
        string? Format,
        string? ItemAction,
        DateTime TimeStart,
        DateTime TimeEnd,
        int? UtcOffsetMinutes,
        int? TimeDataRetrievalMs,
        int? TimeProcessingMs,
        int? TimeRenderingMs,
        string? Source,
        string? Status,
        long? ByteCount,
        long? RowCount,
        string? Parameters,
        string? AdditionalInfo);

    public override string Name => "ssrs_execution_log";

    public override string TargetTable => "ssrs_execution_log";

    /// <summary>The watermark: the newest stored <c>time_end</c>, of each catalog (<see cref="PerDatabaseWatermarkColumn"/>).</summary>
    public override string? WatermarkColumn => "time_end";

    /// <summary>Each catalog keeps its own watermark (#1119): see the class remarks.</summary>
    public override string? PerDatabaseWatermarkColumn => "database_name";

    /// <summary>Darling stores and reads it; Lite has no twin (ruling 10-21: new collection is Darling-only).</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>
    /// A plain table with a time-sliced DELETE: one row per report execution is a small volume next to the per-query tables, so it stays off
    /// the hypertable grid like <c>resource_governor_stats</c>.
    /// </summary>
    public override bool StaysPlainTable => true;

    /// <summary>
    /// Azure SQL Database hosts no report server catalog. Managed Instance can, and reads it with the same three-part names as a boxed
    /// server.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => target is null || !target.IsAzureSqlDb;

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("instance_name", CollectorColumnType.Varchar),
        new CollectorColumn("item_path", CollectorColumnType.Varchar),
        new CollectorColumn("user_name", CollectorColumnType.Varchar),
        new CollectorColumn("execution_id", CollectorColumnType.Varchar),
        new CollectorColumn("request_type", CollectorColumnType.Varchar),
        new CollectorColumn("format", CollectorColumnType.Varchar),
        new CollectorColumn("item_action", CollectorColumnType.Varchar),
        new CollectorColumn("time_start", CollectorColumnType.Timestamp),
        new CollectorColumn("time_end", CollectorColumnType.Timestamp),
        new CollectorColumn("utc_offset_minutes", CollectorColumnType.Integer),
        new CollectorColumn("time_data_retrieval_ms", CollectorColumnType.Integer),
        new CollectorColumn("time_processing_ms", CollectorColumnType.Integer),
        new CollectorColumn("time_rendering_ms", CollectorColumnType.Integer),
        new CollectorColumn("source", CollectorColumnType.Varchar),
        new CollectorColumn("status", CollectorColumnType.Varchar),
        new CollectorColumn("byte_count", CollectorColumnType.BigInt),
        new CollectorColumn("row_count", CollectorColumnType.BigInt),
        new CollectorColumn("parameters", CollectorColumnType.Varchar),
        new CollectorColumn("additional_info", CollectorColumnType.Varchar),
    };

    /// <summary>
    /// The catalog list. The candidate filter is replaced by the name prefix when the operator set no database list, and by nothing when
    /// one is set (the list's own clause is then in the exclusion slot). A readable Availability Group secondary is left out like every
    /// per-database list: it would store the primary's rows a second time.
    /// </summary>
    internal const string CatalogListQueryText = @"
SET NOCOUNT ON;
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

" + NoDatabaseAccessNote.ScopeProjection + @"
FROM sys.databases AS d
LEFT JOIN sys.dm_hadr_database_replica_states AS drs
    ON d.database_id = drs.database_id
    AND drs.is_local = 1
WHERE d.database_id > 4
AND   d.database_id < 32761
AND   d.state_desc = N'ONLINE'
AND
(
    drs.database_id IS NULL
    OR drs.is_primary_replica = 1
)
/*CANDIDATE_FILTER*/
/*EXCLUSION_FILTER*/
ORDER BY d.name
OPTION(RECOMPILE);" + NoDatabaseAccessNote.ScopeResults;

    /// <summary>The default candidates: the documented catalog names and their suffixed forms, never the session database.</summary>
    internal const string DefaultCandidateFilter = @"AND   d.name LIKE N'ReportServer%'
AND   d.name NOT LIKE N'%TempDB'";

    /// <summary>
    /// The read of one catalog, run inside it through <c>[catalog].sys.sp_executesql</c>. Nothing in it depends on the catalog's
    /// compatibility level (a catalog can sit at an old one). Every column is cast to a fixed type, so a report server version that widens
    /// one changes nothing here. Read uncommitted with a lock timeout, like the other per-database catalog reads: the report server writes
    /// the log while it runs, and a schema lock (an upgrade) fails this catalog's read instead of queueing it. The offset is one expression,
    /// so the two clocks it compares are read together.
    /// </summary>
    internal static readonly string CatalogReadBody = $@"
SET NOCOUNT ON;
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;
SET LOCK_TIMEOUT {LockTimeoutMilliseconds};

IF OBJECT_ID(N'dbo.ExecutionLog3', N'V') IS NULL
BEGIN
    RETURN;
END;

DECLARE
    @now datetime = GETDATE(),
    @utc_offset_minutes integer = DATEDIFF(MINUTE, GETUTCDATE(), GETDATE()),
    @from datetime;

SELECT
    @from = ISNULL(CONVERT(datetime, @watermark), DATEADD(HOUR, -{FirstRunHours}, @now));

SELECT TOP ({MaxRowsPerCatalog}) WITH TIES /* PerformanceMonitorLite */
    instance_name = CONVERT(nvarchar(128), el.InstanceName),
    item_path = CONVERT(nvarchar(4000), el.ItemPath),
    user_name = CONVERT(nvarchar(260), el.UserName),
    execution_id = CONVERT(nvarchar(64), el.ExecutionId),
    request_type = CONVERT(nvarchar(32), el.RequestType),
    format = CONVERT(nvarchar(32), el.Format),
    item_action = CONVERT(nvarchar(32), el.ItemAction),
    time_start = el.TimeStart,
    time_end = el.TimeEnd,
    utc_offset_minutes = @utc_offset_minutes,
    time_data_retrieval_ms = CONVERT(integer, el.TimeDataRetrieval),
    time_processing_ms = CONVERT(integer, el.TimeProcessing),
    time_rendering_ms = CONVERT(integer, el.TimeRendering),
    source = CONVERT(nvarchar(32), el.Source),
    status = CONVERT(nvarchar(64), el.Status),
    byte_count = CONVERT(bigint, el.ByteCount),
    row_count = CONVERT(bigint, el.[RowCount]),
    parameters =
        CASE
            WHEN el.Status <> N'{SuccessStatus}'
            THEN LEFT(CONVERT(nvarchar(max), el.Parameters), {ParametersMaxChars})
        END,
    additional_info =
        CASE
            WHEN el.Status <> N'{SuccessStatus}'
            THEN LEFT(CONVERT(nvarchar(max), el.AdditionalInfo), {AdditionalInfoMaxChars})
        END
FROM dbo.ExecutionLog3 AS el
WHERE el.TimeStart >= DATEADD(HOUR, -{LongestExecutionHours}, @from)
AND   el.TimeEnd > @from
AND   el.TimeEnd <= DATEADD(SECOND, -{CommitLagSeconds}, @now)
ORDER BY
    el.TimeEnd
OPTION(RECOMPILE);";

    public override CollectorQuery? BuildEnumerationQuery(CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        if (context.Target.IsAzureSqlDb)
        {
            return null;
        }

        var (filterClause, parameters) = DatabaseScopeFilter.BuildEnumerationPredicate(context, "d.name");
        var candidates = context.DatabaseScope.Count == 0 ? DefaultCandidateFilter : string.Empty;
        var text = CatalogListQueryText
            .Replace("/*CANDIDATE_FILTER*/", candidates, StringComparison.Ordinal)
            .Replace("/*EXCLUSION_FILTER*/", filterClause, StringComparison.Ordinal);

        return new CollectorQuery(text, parameters);
    }

    /// <summary>The cycle is driven by the catalog list; Azure SQL Database never reaches here (<see cref="AppliesTo"/>).</summary>
    public override CollectorQuery BuildQuery(CollectorContext context) =>
        throw new NotSupportedException("ssrs_execution_log enumerates the report server catalogs; BuildEnumerationQuery drives the cycle.");

    public override CollectorQuery BuildPerItemQuery(string item, CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(item);
        ArgumentNullException.ThrowIfNull(context);

        var text = $@"
EXECUTE [{item.Replace("]", "]]", StringComparison.Ordinal)}].sys.sp_executesql
    N'{CatalogReadBody.Replace("'", "''", StringComparison.Ordinal)}',
    N'@watermark datetime2(7)',
    @watermark = @watermark;";

        return new CollectorQuery(text, new[]
        {
            new CollectorParameter("@watermark", context.Watermark, CollectorParameterType.DateTime2),
        });
    }

    public override async ValueTask ReadItemAsync(string item, DbDataReader reader, List<Row> rows, CollectorContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(item);
        ArgumentNullException.ThrowIfNull(reader);
        ArgumentNullException.ThrowIfNull(rows);
        ArgumentNullException.ThrowIfNull(context);

        var scrub = context.BeginStatementScrub();
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                DatabaseName: item,
                InstanceName: NullableString(reader, 0),
                ItemPath: NullableString(reader, 1),
                UserName: NullableString(reader, 2),
                ExecutionId: NullableString(reader, 3),
                RequestType: NullableString(reader, 4),
                Format: NullableString(reader, 5),
                ItemAction: NullableString(reader, 6),
                TimeStart: reader.GetDateTime(7),
                TimeEnd: reader.GetDateTime(8),
                UtcOffsetMinutes: NullableInt32(reader, 9),
                TimeDataRetrievalMs: NullableInt32(reader, 10),
                TimeProcessingMs: NullableInt32(reader, 11),
                TimeRenderingMs: NullableInt32(reader, 12),
                Source: NullableString(reader, 13),
                Status: NullableString(reader, 14),
                ByteCount: NullableInt64(reader, 15),
                RowCount: NullableInt64(reader, 16),
                Parameters: ScrubParameters(NullableString(reader, 17), scrub.Text),
                AdditionalInfo: ScrubAdditionalInfo(NullableString(reader, 18), scrub.Text)));
        }
    }

    /// <summary>Not called: the cycle enumerates (<see cref="BuildEnumerationQuery"/>).</summary>
    public override ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken) =>
        throw new NotSupportedException("ssrs_execution_log enumerates the report server catalogs; ReadItemAsync reads each one.");

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(row);
        ArgumentNullException.ThrowIfNull(writer);

        writer
            .Value(row.DatabaseName)
            .Value(row.InstanceName)
            .Value(row.ItemPath)
            .Value(row.UserName)
            .Value(row.ExecutionId)
            .Value(row.RequestType)
            .Value(row.Format)
            .Value(row.ItemAction)
            .Value(row.TimeStart)
            .Value(row.TimeEnd)
            .Value(row.UtcOffsetMinutes)
            .Value(row.TimeDataRetrievalMs)
            .Value(row.TimeProcessingMs)
            .Value(row.TimeRenderingMs)
            .Value(row.Source)
            .Value(row.Status)
            .Value(row.ByteCount)
            .Value(row.RowCount)
            .Value(row.Parameters)
            .Value(row.AdditionalInfo);
    }

    /// <summary>
    /// The execution's parameters with every pair the statement filter names withheld (#1119). The log keeps them as a URL-encoded query
    /// string (<c>Region=North&amp;DateFrom:isnull=true</c>). Each <c>name=value</c> pair is decoded and judged on its own, so a credential in
    /// one value withholds that value and leaves the other parameters readable; the pair keeps its name and its value becomes
    /// <see cref="WithheldValue"/> (a named pair with no <c>=</c> becomes <see cref="WithheldValue"/> as a whole). Pairs are kept in order
    /// and in their encoded form, so the stored text is still the log's own shape. A pair that cannot be decoded is judged as it stands.
    /// Null and empty stay as they are.
    /// </summary>
    /// <param name="judge">The filter: returns its input when the text is clean, anything else when it names it.</param>
    public static string? ScrubParameters(string? raw, Func<string?, string?> judge)
    {
        ArgumentNullException.ThrowIfNull(judge);

        if (string.IsNullOrEmpty(raw))
        {
            return raw;
        }

        var result = new StringBuilder(raw.Length);
        var pairs = raw.Split('&');
        for (var i = 0; i < pairs.Length; i++)
        {
            if (i > 0)
            {
                result.Append('&');
            }

            var pair = pairs[i];
            var equals = pair.IndexOf('=', StringComparison.Ordinal);

            // a parameter named like a credential is withheld whatever its value looks like: the statement filter reads SQL text,
            // and a value such as hunter2 under the name UserPassword names nothing it knows
            if (equals >= 0 && equals < pair.Length - 1 && IsSensitiveParameterName(Decode(pair[..equals])))
            {
                result.Append(pair, 0, equals)
                    .Append('=')
                    .Append(Uri.EscapeDataString(WithheldValue));
                continue;
            }

            var decoded = Decode(pair);
            var judged = judge(decoded);
            if (string.Equals(judged, decoded, StringComparison.Ordinal))
            {
                result.Append(pair);
                continue;
            }

            // a named pair with no '=' has no name to keep: the whole pair is the text the filter named
            if (equals < 0)
            {
                result.Append(Uri.EscapeDataString(WithheldValue));
                continue;
            }

            result.Append(pair, 0, equals)
                .Append('=')
                .Append(Uri.EscapeDataString(WithheldValue));
        }

        return result.ToString();
    }

    /// <summary>
    /// Whether a report parameter's name says its value is a credential (#1119): the name, ignoring case and the separators
    /// <c>_</c>, <c>-</c>, <c>.</c> and space, contains <c>pass</c>, <c>pwd</c>, <c>secret</c>, <c>token</c>, <c>credential</c>,
    /// <c>connectionstring</c>, <c>connstr</c>, <c>apikey</c>, <c>accesskey</c>, <c>privatekey</c>, <c>signingkey</c> or <c>encryptionkey</c>,
    /// or is exactly <c>key</c>. A bare <c>key</c> is matched whole and never as a substring, so <c>ProductKey</c>, <c>KeyDate</c> and
    /// <c>Monkey</c> stay visible. The statement filter
    /// reads SQL text and does not know <c>UserPassword=x</c> or <c>ApiKey=x</c> as a credential, so the name decides. A name that matches
    /// by accident (<c>Bypass</c>) has its value withheld, the safe side of the mistake. The <c>:isnull</c> flag of a parameter is a state, not a value,
    /// and is never withheld.
    /// </summary>
    public static bool IsSensitiveParameterName(string? name)
    {
        if (string.IsNullOrWhiteSpace(name))
        {
            return false;
        }

        var normalized = name.Trim();
        if (normalized.EndsWith(":isnull", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        normalized = normalized.Replace("_", string.Empty, StringComparison.Ordinal)
            .Replace("-", string.Empty, StringComparison.Ordinal)
            .Replace(".", string.Empty, StringComparison.Ordinal)
            .Replace(" ", string.Empty, StringComparison.Ordinal);
        if (string.Equals(normalized, BareKeyName, StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        foreach (var marker in SensitiveParameterNameMarkers)
        {
            if (normalized.Contains(marker, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private const string BareKeyName = "key";

    private static readonly string[] SensitiveParameterNameMarkers =
    {
        "pass", "pwd", "secret", "token", "credential", "connectionstring", "connstr", "apikey", "accesskey", "privatekey", "signingkey", "encryptionkey",
    };

    /// <summary>
    /// The execution's <c>AdditionalInfo</c> document as stored (#1119): judged whole by the statement filter, because a data source's
    /// connection details can be in it, and <see cref="WithheldValue"/> when the filter names it. The card reads datasets out of the
    /// document, and reads nothing out of the withheld value. Null and empty stay as they are.
    /// </summary>
    /// <param name="judge">The filter: returns its input when the text is clean, anything else when it names it.</param>
    public static string? ScrubAdditionalInfo(string? raw, Func<string?, string?> judge)
    {
        ArgumentNullException.ThrowIfNull(judge);

        if (string.IsNullOrEmpty(raw))
        {
            return raw;
        }

        return string.Equals(judge(raw), raw, StringComparison.Ordinal) ? raw : WithheldValue;
    }

    /// <summary>URL-decodes one parameter pair or part of it (<c>+</c> is a space), or returns it as it stands when it is not valid encoding.</summary>
    public static string Decode(string value)
    {
        ArgumentNullException.ThrowIfNull(value);

        try
        {
            return Uri.UnescapeDataString(value.Replace('+', ' '));
        }
        catch (UriFormatException)
        {
            return value;
        }
    }

    private static string? NullableString(DbDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);

    private static int? NullableInt32(DbDataReader reader, int ordinal)
        => reader.IsDBNull(ordinal) ? null : Convert.ToInt32(reader.GetValue(ordinal), CultureInfo.InvariantCulture);

    private static long? NullableInt64(DbDataReader reader, int ordinal)
        => reader.IsDBNull(ordinal) ? null : Convert.ToInt64(reader.GetValue(ordinal), CultureInfo.InvariantCulture);
}
