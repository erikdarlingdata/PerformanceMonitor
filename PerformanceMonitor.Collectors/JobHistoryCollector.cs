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

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Retained SQL Agent job-run history: every step row and the job-outcome (step_id 0) row from <c>msdb.dbo.sysjobhistory</c>,
/// snapshotted incrementally into a retained <c>job_history</c> table (#1433). Shared by Lite (DuckDB) and Darling (Postgres).
///
/// <para>Dedups on <c>sysjobhistory.instance_id</c>, a monotonic IDENTITY that survives <c>sp_purge_jobhistory</c>: the host
/// reads MAX(instance_id) already collected (<see cref="CollectorContext.NumericWatermark"/>) and this filters
/// <c>jh.instance_id &gt; @last_instance_id</c>. The first run backfills everything in sysjobhistory, as
/// <see cref="DefaultTraceEventsCollector"/> does.</para>
///
/// <para>Lite archival-emptied edge: parquet archival can empty a quiet server's hot <c>job_history</c> table while the parquet tier
/// holds the rows, so MAX(instance_id) is null. Re-collecting everything would double-count, because <c>v_job_history</c> UNIONs
/// hot and parquet with no dedup. Declaring <c>run_datetime</c> as <see cref="WatermarkColumn"/> makes the host set
/// <see cref="CollectorContext.HasCollectedBefore"/>, and the query falls back to the last <see cref="ArchivalEmptyFallbackHours"/>
/// hours, computed server-side against GETDATE() because run_datetime is the server's local clock. Darling has no parquet tier.</para>
///
/// <para>Azure SQL Database (edition 5) has no SQL Agent, so <see cref="AppliesTo"/> is <c>!IsAzureSqlDb</c>, as for
/// <see cref="RunningJobsCollector"/>. Managed Instance, on-prem and AWS RDS collect normally.</para>
/// </summary>
public sealed class JobHistoryCollector : CollectorDefinitionBase<JobHistoryCollector.Row>, INaturalKeyDedupedCollector<JobHistoryCollector.Row>
{
    public static JobHistoryCollector Instance { get; } = new();

    /// <summary>
    /// The natural key <see cref="INaturalKeyDedupedCollector{TRow}"/> dedupes on, excluding server_id (the host's stored-key read is
    /// already per server). <c>instance_id</c> alone is ambiguous across an identity epoch that returns, so the key is the full tuple.
    /// </summary>
    public IReadOnlyList<string> NaturalKeyColumns { get; } =
        new[] { "instance_id", "job_id", "step_id", "run_datetime" };

    /// <inheritdoc />
    public (long InstanceId, string JobId, int StepId, DateTime RunDateTime) GetNaturalKey(Row row) =>
        (row.InstanceId, row.JobId, row.StepId, ToMicroseconds(row.RunDateTime ?? DateTime.MinValue));

    /// <summary>
    /// Truncates a <see cref="DateTime"/> to whole microseconds, so the natural-key comparison matches regardless of tick precision:
    /// PostgreSQL <c>timestamp</c> and DuckDB <c>TIMESTAMP</c> store microseconds, while <see cref="DateTime.UtcNow"/> carries
    /// 100 ns ticks on Windows. <see cref="DateTime.Kind"/> is preserved.
    /// </summary>
    internal static DateTime ToMicroseconds(DateTime t) =>
        new DateTime(t.Ticks - (t.Ticks % 10), t.Kind);

    /// <summary>
    /// Pure filter (#4487): drops rows whose natural key the host says is already stored, keeping order and mutating neither argument.
    /// A null <c>run_datetime</c> maps to <see cref="DateTime.MinValue"/> so it still takes part in the key.
    /// </summary>
    public List<Row> DropAlreadyStored(
        List<Row> rows,
        IReadOnlySet<(long InstanceId, string JobId, int StepId, DateTime RunDateTime)> storedKeys)
    {
        if (storedKeys.Count == 0)
        {
            return rows;
        }

        var kept = new List<Row>(rows.Count);
        foreach (var row in rows)
        {
            if (!storedKeys.Contains(GetNaturalKey(row)))
            {
                kept.Add(row);
            }
        }

        return kept;
    }

    private JobHistoryCollector()
    {
    }

    /// <summary>
    /// The bounded fallback window (hours) used when the numeric watermark is null but the collector has succeeded before
    /// (<see cref="CollectorContext.HasCollectedBefore"/>), meaning Lite's hot store was emptied by parquet archival. Re-collecting
    /// everything would double-count rows already in parquet. Mirrors <see cref="DefaultTraceEventsCollector.ArchivalEmptyFallbackHours"/>.
    /// </summary>
    public const int ArchivalEmptyFallbackHours = 24;

    public sealed class Row
    {
        public long InstanceId { get; set; }
        public string JobId { get; set; } = "";
        public string JobName { get; set; } = "";
        public bool JobEnabled { get; set; }
        public string? CategoryName { get; set; }
        public int StepId { get; set; }
        public string? StepName { get; set; }
        public int RunStatus { get; set; }
        public string? RunStatusDesc { get; set; }
        public DateTime? RunDateTime { get; set; }
        public long RunDurationSeconds { get; set; }
        public int RetriesAttempted { get; set; }
        public string? Message { get; set; }
    }

    /* Every step row AND the job-outcome (step_id 0) row, joined to sysjobs (job name/enabled) and
       syscategories (category), with the HHMMSS-integer decode idioms from FailedJobsQuery /
       RunningJobsCollector. A {0} placeholder is spliced with the per-cycle incremental filter (see
       BuildQuery). READ UNCOMMITTED like every collector; OPTION(RECOMPILE) because the filter selectivity
       varies wildly between the all-history first run and the tiny steady-state instance_id windows. */
    /* Parsed once — the template is re-formatted every collection cycle (CA1863). */
    private static readonly System.Text.CompositeFormat QueryTemplateFormat =
        System.Text.CompositeFormat.Parse(QueryPrefix + QueryTemplate.Replace("'", "''", StringComparison.Ordinal) + QuerySuffix);

    /* #6889: msdb.dbo.syscategories is the one object this collector reads that a login can lack SELECT on and no
       script can fix: Amazon RDS lets its master user read it but refuses to let it GRANT it ("Cannot find the
       object"), so the RDS form of the grant script leaves it out. SQL Server checks object permission when a
       statement compiles, so a LEFT JOIN does not help, and neither does an IF around two statements in one
       batch. The statement therefore runs through sp_executesql, and HAS_PERMS_BY_NAME picks the text: with the
       grant the join and c.name, without it a NULL category (the rows are otherwise identical, and
       job_history.category_name is nullable). READ UNCOMMITTED is set on the outer batch and inherited by the
       inner one. The {0} filter and OPTION(RECOMPILE) are untouched. */
    private const string QueryPrefix = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

DECLARE
    @category_readable bit =
        CASE
            WHEN HAS_PERMS_BY_NAME(N'msdb.dbo.syscategories', N'OBJECT', N'SELECT') = 1
            THEN 1
            ELSE 0
        END,
    @sql nvarchar(max) = N'";

    /* {1} is empty on the first run and otherwise the sp_executesql parameter list the incremental filter needs. */
    private const string QuerySuffix = @"';

SET @sql =
    REPLACE
    (
        REPLACE
        (
            @sql,
            N'$category_select$',
            CASE WHEN @category_readable = 1 THEN N'c.name' ELSE N'CONVERT(sysname, NULL)' END
        ),
        N'$category_join$',
        CASE
            WHEN @category_readable = 1
            THEN N'LEFT JOIN msdb.dbo.syscategories AS c ON c.category_id = j.category_id'
            ELSE N''
        END
    );

EXECUTE sys.sp_executesql @sql{1};";

    private const string QueryTemplate = @"
SELECT /* PerformanceMonitorLite */
    instance_id = jh.instance_id,
    job_id = CONVERT(varchar(36), jh.job_id),
    job_name = j.name,
    job_enabled = j.enabled,
    category_name = $category_select$,
    step_id = jh.step_id,
    step_name = jh.step_name,
    run_status = jh.run_status,
    run_status_desc =
        CASE jh.run_status
            WHEN 0 THEN N'Failed'
            WHEN 1 THEN N'Succeeded'
            WHEN 2 THEN N'Retry'
            WHEN 3 THEN N'Canceled'
            WHEN 4 THEN N'In Progress'
            ELSE N'Unknown'
        END,
    run_datetime =
        DATEADD
        (
            SECOND,
            (jh.run_time / 10000) * 3600 +
            ((jh.run_time / 100) % 100) * 60 +
            (jh.run_time % 100),
            CONVERT(datetime, CONVERT(varchar(8), jh.run_date))
        ),
    run_duration_seconds =
        (jh.run_duration / 10000) * 3600 +
        ((jh.run_duration / 100) % 100) * 60 +
        (jh.run_duration % 100),
    retries_attempted = jh.retries_attempted,
    message = jh.message
FROM msdb.dbo.sysjobhistory AS jh
JOIN msdb.dbo.sysjobs AS j
  ON j.job_id = jh.job_id
$category_join$
WHERE 1 = 1{0}
ORDER BY
    jh.instance_id
OPTION(RECOMPILE);";

    /// <summary>
    /// The archival-emptied fallback predicate: a recent run_datetime window computed server-side against GETDATE(), because
    /// run_datetime is the server's local clock and a host UTC cutoff would be skewed. A sargable run_date pre-filter plus the exact
    /// decoded bound, like FailedJobsQuery. Built from <see cref="ArchivalEmptyFallbackHours"/>.
    /// </summary>
    private static readonly string ArchivalEmptyFilter = string.Format(
        CultureInfo.InvariantCulture,
        @"
AND   jh.run_date >= CONVERT(integer, CONVERT(varchar(8), DATEADD(HOUR, -{0}, GETDATE()), 112))
AND   DATEADD
      (
          SECOND,
          (jh.run_time / 10000) * 3600 +
          ((jh.run_time / 100) % 100) * 60 +
          (jh.run_time % 100),
          CONVERT(datetime, CONVERT(varchar(8), jh.run_date))
      ) >= DATEADD(HOUR, -{0}, GETDATE())",
        ArchivalEmptyFallbackHours);

    /// <summary>
    /// <see cref="ArchivalEmptyFilter"/> with its leading <c>AND</c> stripped, so the regression arm of
    /// <see cref="IdentityGuardedWatermarkFilter"/> nests the same window inside an OR without a second copy of the predicate.
    /// </summary>
    private static readonly string ArchivalEmptyWindowPredicate =
        ArchivalEmptyFilter.StartsWith(ArchivalEmptyFilterPrefix, StringComparison.Ordinal)
            ? ArchivalEmptyFilter[ArchivalEmptyFilterPrefix.Length..]
            : ArchivalEmptyFilter.TrimStart();

    /// <summary>The <c>AND</c> lead-in <see cref="ArchivalEmptyFilter"/> opens with, stripped to derive <see cref="ArchivalEmptyWindowPredicate"/>.</summary>
    private const string ArchivalEmptyFilterPrefix = "\r\nAND   ";

    /// <summary>
    /// The failback (A to B to A) lookback horizon in days (#4487). After a target flips back to an epoch it already stored rows
    /// under, <c>instance_id &gt; @last_instance_id</c> alone would re-collect the returning epoch's rows above the lower watermark,
    /// possibly the whole retained history. The <c>run_datetime</c> bound caps that to this many days. A job step that runs longer
    /// than this when it completes is missed, because <c>sysjobhistory</c> stamps START time but writes the row at END. Days, not
    /// hours, because a failback can leave the target on the returning epoch for a while before the next cycle sees it.
    /// </summary>
    public const int FailbackLookbackDays = 7;

    /// <summary>
    /// Caps the failback bound (#4487 review). A target whose clock was ever wrong can have stored a FUTURE <c>run_datetime</c>, which
    /// would push <c>@min_run_datetime</c> into the future and starve the steady arm of every real row (the silent zero rows #3885 ended).
    /// Clamped in the collector's own SQL on the target's local clock, like <see cref="ArchivalEmptyFilter"/>. T-SQL has no LEAST
    /// before 2022, hence the CASE. Built from <see cref="FailbackLookbackDays"/>.
    /// </summary>
    private static readonly string MinRunDateTimeCapExpression = string.Format(
        CultureInfo.InvariantCulture,
        "CASE WHEN @min_run_datetime > DATEADD(DAY, -{0}, GETDATE()) THEN DATEADD(DAY, -{0}, GETDATE()) ELSE @min_run_datetime END",
        FailbackLookbackDays);

    /// <summary>
    /// The failback bound as a boolean expression (#4487): unrestricted when the host has no timestamp watermark yet, otherwise the
    /// sargable run_date pre-filter plus exact decoded-run_datetime bound of <see cref="ArchivalEmptyFilter"/>, anchored on
    /// <see cref="MinRunDateTimeCapExpression"/> instead of <c>GETDATE()</c>. <c>OPTION(RECOMPILE)</c> on the template lets the
    /// optimizer fold the <c>IS NULL</c> branch away.
    /// </summary>
    private static readonly string MinRunDateTimeBoundPredicate = string.Format(
        CultureInfo.InvariantCulture,
        @"
(
    @min_run_datetime IS NULL
    OR
    (
        jh.run_date >= CONVERT(integer, CONVERT(varchar(8), {0}, 112))
        AND   DATEADD
              (
                  SECOND,
                  (jh.run_time / 10000) * 3600 +
                  ((jh.run_time / 100) % 100) * 60 +
                  (jh.run_time % 100),
                  CONVERT(datetime, CONVERT(varchar(8), jh.run_date))
              ) >= {0}
    )
)",
        MinRunDateTimeCapExpression);

    /// <summary>
    /// The target's own current high-water mark, read in the same round trip as the rows (a one-row backward top on the clustered
    /// <c>instance_id</c> key). <c>ISNULL(..., -1)</c> because a freshly purged <c>sysjobhistory</c> returns NULL, and a NULL in the
    /// comparison makes both guard arms unknown, which is the silent-zero-rows failure (#3885).
    /// </summary>
    private const string TargetMaxInstanceIdScalar =
        "ISNULL((SELECT MAX(h2.instance_id) FROM msdb.dbo.sysjobhistory AS h2), -1)";

    /// <summary>
    /// The steady-state filter, self-guarding against an identity regression in one statement (#3885).
    ///
    /// <para><c>instance_id</c> is an IDENTITY that does not survive a reseed, an <c>msdb</c> restore, an AG failover to a replica
    /// with a lower identity, or a registration re-pointed at another instance. After one, <c>jh.instance_id &gt; @last_instance_id</c>
    /// matches nothing forever while the run records SUCCESS with zero rows, so no failure arm fires (#3754's shape).</para>
    ///
    /// <para>The guard compares the target's own max against the host watermark inside the filter, so the decision is made against
    /// the instance the connection actually reaches when the rows are read. A host-side probe would add a round trip and a window
    /// in which a failover could change the answer.</para>
    ///
    /// <para>The regressed arm collects the bounded <see cref="ArchivalEmptyFallbackHours"/>-hour window
    /// (<see cref="ArchivalEmptyWindowPredicate"/>), not everything. On Lite it also keeps the run from re-inserting rows already in
    /// parquet that <c>v_job_history</c> would double-count.</para>
    ///
    /// <para>Self-healing needs the host's watermark read to be the max of the newest collected batch, not an all-time max, which
    /// would keep returning the old epoch's higher number and keep this arm firing every cycle (#4487). Darling's
    /// <c>GetLastCollectedInstanceIdAsync</c> and Lite's equivalent do that. Darling's in-memory <c>ServerWatermarkCache</c> entry is
    /// invalidated by a regressed batch, because the "keep the greater" rule would otherwise pin it at the pre-reseed number.
    /// <c>JobHistoryIdentityEpochTests</c> pins two consecutive BuildQuery calls.</para>
    ///
    /// <para>An epoch that returns (failover and failback, or a reverted restore): the newest-batch watermark sits at the lower
    /// epoch's max, so the unbounded incremental read would re-read every stored row of the higher epoch. The honest arm therefore
    /// also requires <c>run_datetime &gt;= @min_run_datetime</c> whenever the host supplies a watermark
    /// (<see cref="MinRunDateTimeBoundPredicate"/>, the host's newest stored <c>run_datetime</c> minus
    /// <see cref="FailbackLookbackDays"/> days). The lookback stays wide for steps that finish long after they started and for
    /// failback clock skew. The re-read is kept from becoming duplicates by <see cref="INaturalKeyDedupedCollector{TRow}"/>: each
    /// host's write path (Darling's <c>DarlingCollectorRunner.WriteBatchAsync</c>, Lite's
    /// <c>RemoteCollectorService.DefinitionRunner.WriteBatch</c>) reads the batch's <see cref="NaturalKeyColumns"/> back from the store
    /// and calls <see cref="DropAlreadyStored"/>. No bound applies when the host has no watermark yet, since there is nothing to fail back from.</para>
    /// </summary>
    private static readonly string IdentityGuardedWatermarkFilter = string.Format(
        CultureInfo.InvariantCulture,
        @"
AND   (
          (
              {0} >= @last_instance_id
              AND jh.instance_id > @last_instance_id
              AND {2}
          )
          OR
          (
              {0} < @last_instance_id
              AND {1}
          )
      )",
        TargetMaxInstanceIdScalar,
        ArchivalEmptyWindowPredicate,
        MinRunDateTimeBoundPredicate);

    /// <summary>
    /// Count of job-history identity regressions this run observed (0 or 1) — the store-side marker for a
    /// reseed, on the run's <c>collection_log</c> note (#3161's measurement seam). A count, never a verdict.
    /// </summary>
    public const string IdentityRegressionsMeasurement = "job_history_identity_regressions";

    /// <summary>The store watermark the regressed target fell below, on the run that detected it.</summary>
    public const string IdentityWatermarkMeasurement = "job_history_identity_store_watermark";

    /// <summary>The first target <c>instance_id</c> read on the run that detected the regression — the new epoch's floor.</summary>
    public const string IdentityTargetRowMeasurement = "job_history_identity_target_row";

    public override string Name => "job_history";

    public override string TargetTable => "job_history";

    /// <summary>Lite names this table's prefix id "job_history_id"; Darling mirrors it.</summary>
    public override string PrefixIdColumnName => "job_history_id";

    /// <summary>
    /// Dedup is primarily on the numeric <c>instance_id</c> watermark (<see cref="NumericWatermarkColumn"/>). <c>run_datetime</c> is
    /// declared too so the host sets <see cref="CollectorContext.HasCollectedBefore"/> when the numeric watermark is null,
    /// telling a true first run (collect all) from a Lite hot store emptied by archival (bounded window, see the class remarks).
    /// </summary>
    public override string? WatermarkColumn => "run_datetime";

    /// <summary>
    /// Dedup key: <c>sysjobhistory.instance_id</c>, a monotonic IDENTITY that survives history purges. The host reads
    /// MAX(instance_id) already collected for the server and this filters newer rows only.
    /// </summary>
    public override string? NumericWatermarkColumn => "instance_id";

    /// <summary>#4197 part b: lets the host cache this collector's server-scoped watermark in memory.</summary>
    public override Func<Row, DateTime?>? WatermarkValueAccessor => static row => row.RunDateTime;

    /// <summary>#4197 part b: the numeric twin, for the same reason.</summary>
    public override Func<Row, long?>? NumericWatermarkValueAccessor => static row => row.InstanceId;

    /// <summary>
    /// Collects everywhere SQL Agent exists: SQL Server, Azure SQL Managed Instance and AWS RDS. Not Azure SQL Database (edition 5),
    /// which has no <c>msdb.dbo.sysjobhistory</c>. A login without msdb access is not gated (#2559): the denial lands as PERMISSIONS and
    /// bands NO_PERMISSIONS (<see cref="CollectorTargetInfo.HasMsdbAccess"/>). Not gated on AWS RDS, unlike
    /// <see cref="RunningJobsCollector"/>, because it never touches <c>syssessions</c>. Gated here so Lite and Darling skip identically.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => !target.IsAzureSqlDb;

    /// <summary>
    /// Whether this collector runs on a monitored server known only by what the store (or Lite's connection status) holds about it
    /// (#5703): the Job History tab offers exactly these servers. A disabled server is not collected, a PostgreSQL target fails the
    /// engine half of the dispatch gate, and an Azure SQL Database fails <see cref="AppliesTo"/>. Amazon RDS and Azure SQL Managed
    /// Instance stay. An unknown engine edition or kind claims nothing, so a server that has not connected yet is offered. Both hosts
    /// answer through <see cref="CollectorEngineCapability"/>, so this cannot drift from what the collector does.
    /// </summary>
    public static bool CollectsOn(bool isEnabled, string? engineKind, int engineEdition) =>
        isEnabled
        && CollectorEngineCapability.IsCollectedOnEngineKind(Instance, engineKind)
        && CollectorEngineCapability.IsCollectedOnEngineEdition(Instance, engineEdition);

    /// <summary>The sp_executesql tail that hands the incremental filter's two parameters down to the inner batch (#6889).</summary>
    private const string IncrementalExecParameters =
        ", N'@last_instance_id bigint, @min_run_datetime datetime2', @last_instance_id = @last_instance_id, @min_run_datetime = @min_run_datetime";

    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        /* Incremental filter selection (the numeric high-water mark, with the Lite archival-emptied fallback):
             - numeric watermark present             -> steady state, collect instance_id newer than it,
                                                        UNLESS the target's own MAX(instance_id) is BELOW
                                                        that watermark, in which case the identity regressed
                                                        (a purge-and-reseed cleanup window, an msdb restore,
                                                        an AG failover to a lower-identity replica, a
                                                        re-pointed registration) and the same statement
                                                        collapses to the bounded window instead of matching
                                                        nothing forever - see
                                                        IdentityGuardedWatermarkFilter (#3885).
             - watermark null, never succeeded        -> TRUE first run, collect ALL of sysjobhistory.
             - watermark null, HAS succeeded (Lite)   -> hot store emptied by archival, use a BOUNDED recent
                                                         run_datetime window so we never re-scan rows already
                                                         in the parquet archive (which v_job_history would
                                                         double-count). */
        string filter;
        IReadOnlyList<CollectorParameter> parameters;
        var execParameters = string.Empty;

        if (context.NumericWatermark.HasValue)
        {
            filter = IdentityGuardedWatermarkFilter;
            /* #4487: the failback bound. context.Watermark is ALREADY the host's newest STORED run_datetime
               for this server (job_history declares run_datetime as its WatermarkColumn precisely so a Lite
               archival-emptied store can be told from a true first run — see the class remarks) — exactly
               the anchor the honest arm's run_datetime bound needs, with no second host read. Null when
               nothing has been stored yet, which MinRunDateTimeBoundPredicate treats as no restriction. */
            var minRunDateTime = context.Watermark is { } newestStored
                ? newestStored - TimeSpan.FromDays(FailbackLookbackDays)
                : (DateTime?)null;
            parameters = new[]
            {
                new CollectorParameter("@last_instance_id", context.NumericWatermark.Value, CollectorParameterType.BigInt),
                new CollectorParameter("@min_run_datetime", minRunDateTime, CollectorParameterType.DateTime2),
            };
            execParameters = IncrementalExecParameters;
        }
        else if (context.HasCollectedBefore)
        {
            filter = ArchivalEmptyFilter;
            parameters = Array.Empty<CollectorParameter>();
        }
        else
        {
            filter = string.Empty;
            parameters = Array.Empty<CollectorParameter>();
        }

        var text = string.Format(CultureInfo.InvariantCulture, QueryTemplateFormat, filter, execParameters);
        return new CollectorQuery(text, parameters);
    }

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("instance_id", CollectorColumnType.BigInt),
        new CollectorColumn("job_id", CollectorColumnType.Varchar),
        new CollectorColumn("job_name", CollectorColumnType.Varchar),
        new CollectorColumn("job_enabled", CollectorColumnType.Boolean),
        new CollectorColumn("category_name", CollectorColumnType.Varchar),
        new CollectorColumn("step_id", CollectorColumnType.Integer),
        new CollectorColumn("step_name", CollectorColumnType.Varchar),
        new CollectorColumn("run_status", CollectorColumnType.Integer),
        new CollectorColumn("run_status_desc", CollectorColumnType.Varchar),
        new CollectorColumn("run_datetime", CollectorColumnType.Timestamp),
        new CollectorColumn("run_duration_seconds", CollectorColumnType.BigInt),
        new CollectorColumn("retries_attempted", CollectorColumnType.Integer),
        new CollectorColumn("message", CollectorColumnType.Varchar),
    };

    /// <summary>
    /// Reads the rows and notices an identity regression (#3885): a row whose <c>instance_id</c> is at or below
    /// <see cref="CollectorContext.NumericWatermark"/> can only come from the guarded filter's bounded-window arm, so the rows
    /// themselves are the detection, with no projected guard column and no extra bytes on ordinary runs.
    ///
    /// <para>Reported once per run: the account is composed on the first low-id row and the flag suppresses the rest. A regressed target
    /// with nothing in the window returns no rows and says nothing, and the next run that finds a row says it.</para>
    ///
    /// <para>The count rides the run's <c>collection_log</c> note (<see cref="IdentityRegressionsMeasurement"/>, #3161) and the sentence
    /// rides the calculator's discontinuity queue, which both hosts drain and log after the run (#3653 A5). It does not go through
    /// <see cref="ServerEpoch.ObserveInstance"/>: that epoch is a (start time, server name) pair whose change means every cumulative
    /// counter restarted and forgets every delta baseline for the server. A job-history reseed says nothing about counters. Carrying a
    /// numeric epoch in <c>ServerEpoch</c> is the named follow-up on #3885.</para>
    ///
    /// <para>No forget call: job_history keeps no delta baselines, and the forget API (<c>ClearGroups</c> / <c>ClearServer</c>) belongs to
    /// the epoch comparator and the host remove paths alone (measurement-contract rule 3).</para>
    /// </summary>
    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();
        var regressionReported = false;
        /* #4348: a job step's message can echo the statement it ran; it goes through the statement filter where it
           first enters a row. */
        var scrub = context.BeginStatementScrub();

        while (await reader.ReadAsync(cancellationToken))
        {
            var instanceId = Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture);

            if (!regressionReported
                && context.NumericWatermark.HasValue
                && instanceId <= context.NumericWatermark.Value)
            {
                regressionReported = true;
                context.Measure(IdentityRegressionsMeasurement, 1);
                /* The two numbers an operator needs, on the same note: the watermark the store remembered and the
                   first id the target now holds. Counts on the measurement seam are the definition's only channel
                   to the run record, and these two are honest as numbers (#3161). */
                context.Measure(IdentityWatermarkMeasurement, context.NumericWatermark.Value);
                context.Measure(IdentityTargetRowMeasurement, instanceId);
                /* The measurement IS the marker: the run's collection_log note renders identity_regressions=1 and
                   the host's cycle line carries it, so the store and the log both say the reseed happened on this
                   run. No ClearGroups/ClearServer: job_history keeps no delta baselines and the forget API is
                   reserved for the epoch comparator and the host remove paths (MeasurementContractCensusTests
                   rule 3) - a note is not a forget. */
            }

            rows.Add(new Row
            {
                InstanceId = instanceId,
                JobId = reader.IsDBNull(1) ? "" : reader.GetString(1),
                JobName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                JobEnabled = !reader.IsDBNull(3) && Convert.ToBoolean(reader.GetValue(3), CultureInfo.InvariantCulture),
                CategoryName = reader.IsDBNull(4) ? null : reader.GetString(4),
                StepId = reader.IsDBNull(5) ? 0 : Convert.ToInt32(reader.GetValue(5), CultureInfo.InvariantCulture),
                StepName = reader.IsDBNull(6) ? null : reader.GetString(6),
                RunStatus = reader.IsDBNull(7) ? 0 : Convert.ToInt32(reader.GetValue(7), CultureInfo.InvariantCulture),
                RunStatusDesc = reader.IsDBNull(8) ? null : reader.GetString(8),
                RunDateTime = reader.IsDBNull(9) ? null : reader.GetDateTime(9),
                RunDurationSeconds = reader.IsDBNull(10) ? 0 : Convert.ToInt64(reader.GetValue(10), CultureInfo.InvariantCulture),
                RetriesAttempted = reader.IsDBNull(11) ? 0 : Convert.ToInt32(reader.GetValue(11), CultureInfo.InvariantCulture),
                Message = reader.IsDBNull(12) ? null : scrub.Text(reader.GetString(12)),
            });
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.InstanceId)          /* instance_id BIGINT (numeric watermark) */
            .Value(row.JobId)               /* job_id VARCHAR */
            .Value(row.JobName)             /* job_name VARCHAR */
            .Value(row.JobEnabled)          /* job_enabled BOOLEAN */
            .Value(row.CategoryName)        /* category_name VARCHAR */
            .Value(row.StepId)              /* step_id INTEGER */
            .Value(row.StepName)            /* step_name VARCHAR */
            .Value(row.RunStatus)           /* run_status INTEGER */
            .Value(row.RunStatusDesc)       /* run_status_desc VARCHAR */
            .Value(row.RunDateTime)         /* run_datetime TIMESTAMP (watermark fallback) */
            .Value(row.RunDurationSeconds)  /* run_duration_seconds BIGINT */
            .Value(row.RetriesAttempted)    /* retries_attempted INTEGER */
            .Value(row.Message);            /* message VARCHAR */
    }
}
