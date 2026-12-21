/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Aurora PostgreSQL waits by statement from AWS Performance Insights (#12055). Performance Insights samples the instance's
/// active sessions every second, so it sees the short statements that the 30 second <c>pg_stat_activity</c> sampler
/// (<see cref="PgWaitSamplingCollector"/>) misses.
///
/// <para>There is no SQL. The source is the Performance Insights API, <c>DescribeDimensionKeys</c> for <c>db.load.avg</c>
/// grouped by <c>db.sql_tokenized</c> and partitioned by <c>db.wait_event</c>. <c>GetResourceMetrics</c> groups by one
/// dimension only, so this needs the extra grant <c>pi:DescribeDimensionKeys</c>. The worker dispatches the name straight to
/// <c>DarlingCollectorRunner.IngestPgWaitInsightsAsync</c>, so <see cref="BuildQuery"/> and <see cref="ReadAsync"/> never
/// run. They exist for the interface and so <see cref="PgSchemaGenerator"/> emits the table.</para>
///
/// <para>One row per statement and wait event for a window, from the end of the last stored one to the cycle's time (at
/// most fifteen minutes back). <c>active_sessions</c> is <c>db.load.avg</c> over the window. Only the busiest statements are
/// stored.</para>
///
/// <para><c>sql_id</c> is <c>db.sql_tokenized.id</c> and <c>sql_text</c> is the tokenized statement. Neither is the
/// <c>query_id</c> that <c>pg_stat_statements</c> and the sampler store, and the documentation promises no mapping, so a
/// reader never joins them.</para>
///
/// <para>A plain table with no <c>query_id</c> column. It applies to Aurora and plain RDS (#12289), the two targets with
/// Performance Insights.</para>
/// </summary>
public sealed class PgWaitInsightsCollector : PostgresCollectorDefinitionBase<PgWaitInsightsCollector.Row>
{
    public static PgWaitInsightsCollector Instance { get; } = new();

    private PgWaitInsightsCollector()
    {
    }

    /// <param name="WindowStart">The start of the window the load was averaged over, UTC.</param>
    /// <param name="WindowEnd">The end of that window, UTC. The resume watermark.</param>
    /// <param name="SqlId">Performance Insights' <c>db.sql_tokenized.id</c>.</param>
    /// <param name="SqlText">The tokenized statement text.</param>
    /// <param name="WaitEventType">PostgreSQL's wait event type (<c>IO</c>, <c>Lock</c>, <c>CPU</c> and so on).</param>
    /// <param name="WaitEvent">PostgreSQL's wait event name.</param>
    /// <param name="ActiveSessions">Average active sessions for the statement and wait over the window.</param>
    /// <param name="SqlDbId">Performance Insights' <c>db.sql_tokenized.db_id</c> as returned (#12055): the engine's statement
    /// id, or a synthetic <c>pi-</c> id when the engine has none. Null when the answer carries no such dimension. It is never
    /// parsed or reformatted, so a read joins it as text.</param>
    public readonly record struct Row(
        System.DateTime WindowStart,
        System.DateTime WindowEnd,
        string SqlId,
        string SqlText,
        string WaitEventType,
        string WaitEvent,
        double ActiveSessions,
        string? SqlDbId = null);

    public override string Name => "pg_wait_insights";

    public override string TargetTable => "pg_wait_insights";

    public override string? WatermarkColumn => "window_end";

    public override bool StaysPlainTable => true;

    public override bool IsDarlingOnly => true;

    /// <summary>Aurora and plain Amazon RDS for PostgreSQL (#12289). Performance Insights serves <c>db.load</c> by wait event and statement on both.
    /// <c>IsAurora</c> is probed from the engine and <c>IsAwsRds</c> is derived from the endpoint host for a PostgreSQL target
    /// (<c>DarlingServerConnector</c>), so a self-hosted server is neither.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => target.IsAurora || target.IsAwsRds;

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("window_start", CollectorColumnType.Timestamp),
        new CollectorColumn("window_end", CollectorColumnType.Timestamp),
        new CollectorColumn("sql_id", CollectorColumnType.Varchar),
        new CollectorColumn("sql_text", CollectorColumnType.Varchar),
        new CollectorColumn("wait_event_type", CollectorColumnType.Varchar),
        new CollectorColumn("wait_event", CollectorColumnType.Varchar),
        new CollectorColumn("active_sessions", CollectorColumnType.Double),
        /* V388 (#12055): last, because the rung adds it with ALTER TABLE ... ADD COLUMN, which appends. */
        new CollectorColumn("sql_db_id", CollectorColumnType.Varchar),
    };

    public override CollectorQuery BuildQuery(CollectorContext context) =>
        throw new System.NotSupportedException(
            $"{Name} has no SQL route. It is always dispatched through the Performance Insights reader "
            + "(DarlingCollectorRunner.IngestPgWaitInsightsAsync). This method exists only to satisfy "
            + "ICollectorDefinition<TRow> and PgSchemaGenerator's DDL generation.");

    public override ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken) =>
        throw new System.NotSupportedException($"{Name} has no SQL route. See {nameof(BuildQuery)}.");

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            /* Naive UTC, per the store contract: Npgsql refuses a Kind=Utc DateTime against a `timestamp` column. */
            .Value(System.DateTime.SpecifyKind(row.WindowStart, System.DateTimeKind.Unspecified))
            .Value(System.DateTime.SpecifyKind(row.WindowEnd, System.DateTimeKind.Unspecified))
            .Value(row.SqlId)
            .Value(row.SqlText)
            .Value(row.WaitEventType)
            .Value(row.WaitEvent)
            .Value(row.ActiveSessions)
            .Value(row.SqlDbId);
    }
}
