/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json.Nodes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The abuse bounds a composed panel must stay within — the compile-time half of the DoS controls
/// (the DB-side half is the <c>statement_timeout</c> on the viewer/mcp roles). Because the compiler only
/// ever emits aggregated queries (GROUP BY bucket/dims, or a single scalar) — never raw rows — output is
/// bounded by construction; these caps bound the WORK: the window, the bucket resolution, and the number
/// of filter/group-by terms.
/// </summary>
public static class ComposeLimits
{
    /// <summary>The widest window a panel may query (90 days) — a hard ceiling on the scan.</summary>
    public const int MaxWindowHours = 24 * 90;

    /// <summary>The most buckets a time series may resolve to (window ÷ bucket) — bounds a 1-minute
    /// bucket over a long window from fanning out to hundreds of thousands of buckets.</summary>
    public const int MaxBuckets = 5_000;

    /// <summary>
    /// The most Query Store wide-table rows (<c>collect.query_store_interval_wide</c>) one composed panel that reads them ONCE may be
    /// expected to read (#5582), judged from the daily summary's row counts BEFORE the statement runs; over it the panel is refused
    /// with a message that says what to narrow. Measured on a large production store: a cold read of 8,457,483 rows took 55.2 s,
    /// which is 6.53 us per row. The budget is 45 s, 75% of the 60 s <see cref="StatementTimeout"/>, because three cold runs of the
    /// same store differed by 14% (5.71 to 6.53 us per row) while autovacuum was busy on it. 45 s at 6.53 us is 6.89 million rows,
    /// rounded down to 6.8 million. The previous limit, 9.4 million rows, would take 61.4 s cold at that rate, so it was over the
    /// timeout. One constant, so the value is adjusted in one place from a store measurement.
    /// </summary>
    public const long MaxQueryStoreWideRows = 6_800_000;

    /// <summary>
    /// The most wide-table rows a panel that reads them TWICE may be expected to read (#5582): a RankedTimeSeries panel that
    /// still compiles the two-scan text (a <c>query_hash</c> group, a series past <see cref="MaxSingleScanBuckets"/> buckets, or
    /// one whose bucket x member product passes <see cref="MaxSingleScanBaseRows"/>). The same 45 s budget over 8.19 us per row:
    /// 6.53 us for the cold first scan, 0.13 us for the hash aggregate, and 1.54 us for the second scan, which was measured WARM
    /// (the rank-measure text took 19.2 s over 8.37 million rows, and the first scan alone 6.4 s warm). Warm is the right basis for
    /// the second scan because it reads the same pages seconds after the first, through shared buffers (a bitmap heap scan has no
    /// ring buffer), and 5.4 million wide rows is about 6 GB, under that store's 8 GB of shared_buffers. 45 s over 8.19 us is
    /// 5.49 million, rounded down to 5.4 million. Halving the one-scan limit (3.4 million) would refuse the flagship "top 10
    /// queries over time, fleet, one day" panel on any day about 8% busier than the measured one. What is still at risk: a store
    /// whose memory cannot hold the window's pages. There a panel near this limit takes about 71 s and stops at the 60 s
    /// timeout, as it did before #5582. The guard improves the message; <c>statement_timeout</c> and <c>temp_file_limit</c> remain
    /// the safety limits, and neither changes.
    /// </summary>
    public const long MaxQueryStoreWideRowsTwoScans = 5_400_000;

    /// <summary>
    /// The most raw <c>collect.query_stats</c> rows one composed panel read raw for its whole window may be expected to read (#5811),
    /// judged from the collection log before the statement runs. MEASURED in the field (#5811): a 24 h fleet query_stats panel reads
    /// 12.2 M rows (12.2 M to 12.4 M a day over a week) and finishes today in at most 35.9 s, about 2.9 us per row; the 45 s budget over
    /// that is about 15 million. The rule: a false refusal is user-visible breakage, so the limit sits at the worst observed cost per row,
    /// and the refusal is only for windows that would have run to the statement timeout.
    /// </summary>
    public const long MaxRawQueryStatsRows = 15_000_000;

    /// <summary>
    /// The most raw <c>collect.procedure_stats</c> rows one composed panel read raw for its whole window may be expected to read (#5811).
    /// The cap is a calibration against loaded cost. The earlier field measurement (#5811) is a 24 h fleet procedure_stats panel that read
    /// 17.3 M to 20.5 M rows (19.7 M on the last full day) and finished in at most 20.8 s, about 1.1 us per row; at that cost the
    /// 45 s budget would allow about 40 million rows. 15 million is the same budget at 3 us per row instead. The cap uses that
    /// figure because per-row costs measured on large stores under collection load reach it (query_stats, <see cref="MaxRawQueryStatsRows"/>,
    /// measured about 2.9 us per row), and that earlier figure does not. The estimate counts collected rows, so it runs above the rows
    /// the store keeps. A panel past the cap refuses at once with the narrower-window text instead of running past the budget, and
    /// that covers a window the route cannot serve, because its count guard tripped or the source is not yet on the route (#9357).
    /// A false refusal is user-visible breakage, so the cap only refuses windows that would have run past the budget at the loaded cost.
    /// The cap is for an UNFILTERED statement: one with an <c>eq</c> filter keeps <see cref="MaxRawFilteredProcedureStatsRows"/>.
    /// </summary>
    public const long MaxRawProcedureStatsRows = 15_000_000;

    /// <summary>
    /// The limit for a raw <c>procedure_stats</c> statement that carries at least one <c>eq</c> filter (one value or a list), on any
    /// dimension (#9357). The raw estimate counts the whole collector's rows and cannot see filters, so a filtered statement keeps
    /// the limit it had before #9357 and is never refused where it ran before: a one-procedure line over a day was measured far
    /// under the 45 s budget although the estimate for the same window is above <see cref="MaxRawProcedureStatsRows"/>.
    /// <c>query_stats</c> has no such exception.
    /// </summary>
    public const long MaxRawFilteredProcedureStatsRows = 40_000_000;

    /// <summary>
    /// The weight of an hour served from the rollup of the wide table (<c>collect.query_store_compose_stamp</c>), against 1.0
    /// for an hour read from the wide table itself (#5582). An estimate: the closest measurement is a read at the composer's grain
    /// of 7,040,921 rows of 205 bytes, which took 5.493 s warm, 1.556 s of it I/O. That read is 0.02505 blocks per row; at 22,121
    /// blocks per second (the cold wide read's rate) that is 1.13 us of I/O per row, and the CPU is (5.493 - 1.556) s over 7.04
    /// million rows, 0.56 us per row. Scaled for a 240-byte rollup row against 205, that is about 1.89 us per rollup row. A rollup
    /// row stands for 1.17 wide rows, so it is 1.61 us per wide row, and 1.61 / 6.53 is 0.25, rounded up to 0.3. A fleet day with
    /// a 2.5-hour tail on the wide table is 0.88 million wide rows plus 0.3 x 7.57 million, 3.15 million equivalent rows: it passes
    /// both limits (about 21 s cold for one scan, about 33 s for two). Two days is 5.7 million (one scan passes, two scans are
    /// refused) and three days is 8.2 million (refused).
    /// </summary>
    public const double StampRowWeight = 0.3;

    /// <summary>
    /// The weight of one row of the fleet rollup (<c>collect.query_store_compose_fleet</c>, V239, #7146), against 1.0 for a wide row
    /// (#7285). Unlike <see cref="StampRowWeight"/> it is per ROW OF THE FLEET TABLE, not per wide row: the fleet table keeps one row per
    /// stamp time and <c>query_hash</c> however many servers fed it, so the wide-row count of the servers in scope says nothing about
    /// how much of it a read takes. The cost of reading one is the cost of reading one rollup row, the figure the stamp weight is built
    /// on: about 1.89 us against 6.53 us for a cold wide row, 0.29, rounded up to 0.3. A fleet row has the same partial columns as a
    /// stamp row and none of the three dimension columns, so it is no wider, and the figure leans toward refusing. The #7146 prototype's
    /// warm timings of a fleet-wide 24 h panel are consistent with it. The hours the fleet table serves are counted from its own row
    /// count, in <c>QueryStoreWideReadGuard</c>.
    /// </summary>
    public const double FleetRowWeight = 0.3;

    /// <summary>
    /// The weight of a wide row in the raw tail of a panel that reads the fleet rollup (#7353), against 1.0 for a cold wide row. The
    /// tail is the hours after the stamp's newest built hour: the newest data, mostly in shared buffers. On the 210-server load-test
    /// store the guard refused the fleet 24 hour panel for about 34 minutes of each hour, because the tail counted at the cold rate
    /// (6.53 us per row) while the panel ran in 10 to 13 s. The raw-tail arm was then measured cold on that store (cold boot, after an
    /// ANALYZE of today's partition): 2.91 us per row, 15.8 s for 5.44 M rows, which is 0.45 of the guard's 6.53 us per row, and 0.5
    /// keeps a margin over it. The guard applies the weight only when the current day partition of the wide table has fresh statistics,
    /// a last ANALYZE or autoanalyze within <c>QueryStoreIntervalPartitions.FreshStatisticsSeconds</c> (read from the catalogs with
    /// the fleet table's size, #7353). Without statistics the same arm took 13.4 us per row (about 2.05 of the guard's rate and four
    /// times this weight), so a partition that was never analyzed (a role that may not ANALYZE, the time before the first background
    /// pass, a pass that lost a lock or found a vacuum running) counts the tail at 1.0, which is the figure before this weight. The
    /// hourly ANALYZE that <c>QueryStoreIntervalPartitions</c> runs, and a pass a minute after 00:00 UTC, are what keep them fresh. A
    /// panel that does not read the fleet rollup keeps the tail at 1.0.
    /// </summary>
    public const double FleetTailRowWeight = 0.5;

    /// <summary>
    /// The most rows a single-scan RankedTimeSeries base CTE may hold (#5582): buckets x members of the group dimension. The
    /// single-scan text writes about 436 bytes of temp file per base row (measured on a large production store in its worst shape,
    /// a <c>query_hash</c> group: 1,021,784 kB for 2,397,235 base rows), against <see cref="TempFileLimit"/> of 1 GB. At one
    /// million base rows that is about 436 MB, 43% of the limit, and the bound is high because fewer groups spill less per group.
    /// At 24 hour buckets it allows about 41,600 members; at 100 buckets, 10,000.
    /// </summary>
    public const long MaxSingleScanBaseRows = 1_000_000;

    /// <summary>
    /// The most buckets a Query Store RankedTimeSeries panel may span and still read the wide table once (#5582). The
    /// single-scan statement holds one row per (bucket, group) in a CTE, and the field measured that row at 436 bytes of temp file
    /// (the materialized CTE, the sort or hash spill that builds it, and the rank's own re-aggregation; the rig's earlier figure
    /// of 150 to 180 bytes was wrong) against <see cref="TempFileLimit"/> of 1 GB. So 100 buckets x 30 thousand members (the module
    /// names of a large fleet), 3 million rows, would write about 1.3 GB and fail. The rows are at most buckets x members, and
    /// <see cref="MaxSingleScanBaseRows"/> bounds that product; this constant bounds the series length alone. A longer series, or a
    /// <c>query_hash</c> group (one member per statement, as many as the fact rows), compiles the two-scan text instead: its temp
    /// use follows the group count alone.
    /// </summary>
    public const int MaxSingleScanBuckets = 100;

    /// <summary>The ceiling on a ranked panel's <c>topN</c> (mirrors the read surface's row clamp).</summary>
    public const int MaxTopN = 1_000;

    /// <summary>The final safety <c>LIMIT</c> on a time-series query (a grouped series × buckets backstop).</summary>
    public const int HardRowCap = 10_000;

    public const int MaxFilters = 12;
    public const int MaxGroupBy = 4;

    /// <summary>The most render-only reference lines (thresholds) a panel may carry — a handful of guide lines,
    /// never a data series. Render-only: thresholds are validated at write time but never enter the compiler.</summary>
    public const int MaxThresholds = 4;

    /// <summary>The most event-annotation sources a time-series panel may overlay (design D5) — a handful of
    /// marker layers, never a data series. Each is a separate bounded event query alongside the measure query.</summary>
    public const int MaxAnnotations = 4;

    /// <summary>The most annotation events one source returns for a panel (design D5) — the hard <c>LIMIT</c> on
    /// each overlay query, so a dense window draws a capped set of markers rather than fanning out. Bounds OUTPUT;
    /// the viewer role's <see cref="StatementTimeout"/> bounds the WORK.</summary>
    public const int MaxAnnotationEvents = 200;

    /// <summary>
    /// The per-session <c>statement_timeout</c> applied to the <c>viewer</c>/<c>mcp</c> roles (the compose
    /// surface's DB identities) — the hard backstop a composed query can never exceed, whatever the compile-time
    /// window/bucket caps reason around (a <c>LIMIT</c> bounds OUTPUT, a group-by scans+sorts before it). Applied
    /// in the role PROVISIONING DDL (<c>DarlingManagedRoles</c> + <c>tools/provision-roles.sql</c>), NOT a
    /// versioned migration: a role's statement_timeout has no probeable schema footprint, so tying it to
    /// <see cref="!:StorageVersion.SchemaVersion"/> would break the viewer's connect-time version gate. A Postgres
    /// interval literal.
    /// </summary>
    public const string StatementTimeout = "60s";

    /// <summary>
    /// The per-session <c>temp_file_limit</c> applied to the <c>viewer</c>/<c>mcp</c> roles (#4605) — the
    /// backstop on-disk-spill half of the DoS controls, next to <see cref="StatementTimeout"/>'s wall-clock
    /// half. A composed read that would spill past this many bytes of on-disk temp files (a bad join, a sort
    /// that outgrew work_mem) is cancelled by the store itself with SQLSTATE 53400 rather than running to the
    /// statement_timeout while writing gigabytes to the store's own volume and starving the collector's
    /// writes. Rendered by the SAME single renderer as <see cref="StatementTimeout"/>
    /// (<c>DarlingManagedRoles.BuildComposeStatementTimeoutSql</c> + <c>tools/provision-roles.sql</c>),
    /// for the same reason: one renderer for both role settings so provisioning and the control-plane reload
    /// can never disagree about either ceiling. A Postgres size literal; superuser-only
    /// (<c>PGC_SUSET</c>), like <c>log_min_duration_statement</c> and <c>log_parameter_max_length</c> already
    /// are on these same two roles.
    ///
    /// <para><b>1 GB, final.</b> The largest legitimate <c>viewer</c>/<c>mcp</c> spill per call observed in
    /// the field (<c>pg_stat_statements</c>, summed across the leader and its parallel workers, so this
    /// per-process ceiling is at or below the call's real total) was 322 MB, from the rollup coverage probe
    /// — 1 GB leaves that better than 3x headroom. The runaway panel #4605 exists for spilled 1,830 MB per
    /// call. No <c>max_parallel_workers_per_gather</c> cap accompanies this: that lever was considered and
    /// ruled out.</para>
    /// </summary>
    public const string TempFileLimit = "1GB";

    /// <summary>The fixed percentile for <c>percentile_cont</c> (p95) — a hardcoded default per the
    /// defaults-over-speculative-config rule; a per-panel percentile knob is a clean later add.</summary>
    public const double DefaultPercentile = 0.95;
}

/// <summary>A view-level variable: a named, dimension-typed slot a panel filter can reference as
/// <c>"$name"</c>. A variable whose dimension is <see cref="ServerDimension"/> scopes the run's server
/// (the compile+run endpoint resolves it to the serverId); the rest resolve to a bound filter value.</summary>
public sealed record ComposeVariable(string Name, string Dimension, string? Default)
{
    /// <summary>The reserved dimension marking the ambient server scope (resolved to serverId, not a filter).</summary>
    public const string ServerDimension = "server";
}

/// <summary>A parsed, validated <c>range</c> — exactly ONE shape populated: relative (<see cref="Hours"/>),
/// or absolute (<see cref="WindowStart"/>/<see cref="WindowEnd"/>, #2735's per-cell pinned window, naive UTC).
/// Produced only by <see cref="ComposeSpec.ParseRange"/>, so a value in hand is within the window ceiling.</summary>
public sealed record ComposeRange(int? Hours, DateTime? WindowStart, DateTime? WindowEnd)
{
    /// <summary>True for the absolute shape (a pinned window); false for the relative one.</summary>
    public bool IsAbsolute => WindowStart is not null;
}

/// <summary>A panel filter's value — exactly one of a literal set (one value, or many for a multi-select
/// <c>eq</c>/<c>neq</c>) or a reference to a declared <see cref="ComposeVariable"/>. Either way it is
/// resolved to bound parameters at compile time; a value is NEVER interpolated into SQL.</summary>
public sealed record ComposeFilterValue(IReadOnlyList<string>? Literals, string? VariableRef)
{
    public bool IsVariable => VariableRef is not null;
}

/// <summary>One parsed, validated filter: a real dimension for the source, a legal operator, and a value
/// that resolves to bound parameters.</summary>
public sealed record ComposeFilter(ComposeDimension Dimension, ComposeFilterOp Op, ComposeFilterValue Value);

/// <summary>Which shape the compiler emits — chosen by which of timeBucket / topN the panel sets
/// (both together = <see cref="RankedTimeSeries"/>, #2734).</summary>
public enum PanelMode
{
    /// <summary>Bucketed over time: <c>date_trunc</c> + GROUP BY bucket [+ dims], ordered by bucket.</summary>
    TimeSeries,

    /// <summary>Ranked: GROUP BY dims, ordered by the aggregate descending, LIMIT topN.</summary>
    Ranked,

    /// <summary>A single aggregate over the whole window (one row) — the stat tile.</summary>
    Scalar,

    /// <summary>Rank-then-bucket (#2734, <c>timeBucket</c> + <c>topN</c> together): the top-N groupBy
    /// members by the aggregate over the WHOLE window, then the bucketed series for exactly those members
    /// — "the hourly trend of the top N consumers". Window-total ranking is the deliberate semantic
    /// (stable series membership, readable lines); PER-BUCKET re-ranking ("who was hot at 3am") answers a
    /// different question, churns membership bucket to bucket, and is a NON-GOAL rejected on purpose, not
    /// by omission.</summary>
    RankedTimeSeries,
}

/// <summary>
/// A panel's optional SECOND measure (#1606 reporting layer): the y axis of a scatter, or the right-hand
/// axis of a dual-axis line/area. Same-source only — it compiles as a second select expression
/// (<c>AS value2</c>) over the SAME fact rows, the ratio two-operand precedent generalized — so it can
/// never add a join, a parameter, or a second query. Aggregate/unit obey exactly the primary's rules.
/// </summary>
public sealed record ComposeOverlay(ComposeMeasure Measure, ComposeAggregate Aggregate, string Unit);

/// <summary>
/// A fully-parsed, fully-validated panel — everything the compiler needs, with every identifier already
/// resolved to a catalog object (never a raw string). Produced by <see cref="ComposeSpec.TryParsePanel"/>
/// (the write-time authority and the compiler's input alike), so a <see cref="PanelPlan"/> in hand is by
/// construction safe to compile.
/// </summary>
public sealed record PanelPlan
{
    public required ComposeMeasure Measure { get; init; }
    public ComposeAggregate Aggregate { get; init; }
    public required string Unit { get; init; }
    public PanelMode Mode { get; init; }
    public ComposeTimeBucket TimeBucket { get; init; }
    public int TopN { get; init; }

    /// <summary>Whether a <see cref="PanelMode.RankedTimeSeries"/> panel folds the non-top-N remainder
    /// into one residual "(other)" series (#2734; default OFF). ON, the chart's series sum to the window
    /// total at every bucket; OFF, the panel silently under-reports the total by whatever the excluded
    /// members did — the author chooses which honesty they want. Only ever true in RankedTimeSeries mode
    /// (parse rejects it elsewhere, so the compiler never has to ask).</summary>
    public bool IncludeOther { get; init; }
    public required IReadOnlyList<ComposeFilter> Filters { get; init; }
    public required IReadOnlyList<ComposeDimension> GroupBy { get; init; }
    public required string Viz { get; init; }

    /// <summary>Optional render-only reference-line values, in the panel's unit (0-4 finite numbers, design D3).
    /// Validated at parse time but NEVER compiled — the frontend draws them, so they never enter the SQL.</summary>
    public IReadOnlyList<double> Thresholds { get; init; } = Array.Empty<double>();

    /// <summary>Optional event-annotation sources to overlay as markers on a TIME-SERIES panel (design D5):
    /// 0-<see cref="ComposeLimits.MaxAnnotations"/> catalog-resolved sources. Only ever non-empty for a
    /// <see cref="PanelMode.TimeSeries"/> / <see cref="PanelMode.RankedTimeSeries"/> panel (a marker
    /// overlay needs a time axis — parse rejects them otherwise). They do NOT change the measure query: each is compiled to its own bounded event query by
    /// <see cref="ComposeCompiler.CompileAnnotations"/> and returned alongside the panel's rows.</summary>
    public IReadOnlyList<ComposeAnnotationSource> Annotations { get; init; } = Array.Empty<ComposeAnnotationSource>();

    /// <summary>Optional second measure (#1606): scatter's y axis, or a dual-axis line/area's right axis.
    /// Only ever non-null when the viz is scatter (where it is REQUIRED) or an ungrouped line/area —
    /// parse rejects every other combination, so a stored def is never un-renderable.</summary>
    public ComposeOverlay? Overlay { get; init; }

    /// <summary>True when any filter/groupBy dimension is stitched from the #1568 module join, so the
    /// compiler must emit (and window-bound) the module CTE.</summary>
    public bool UsesModuleJoin =>
        Filters.Any(f => f.Dimension.ViaModuleJoin) || GroupBy.Any(d => d.ViaModuleJoin);
}

/// <summary>
/// Parses + validates the Custom Views v2 spec JSON into typed, catalog-resolved plans — the SINGLE
/// authority both the write path (<c>DarlingWebEndpoints.ValidateDefinition</c>) and the run path
/// (<c>/api/compose/run</c>) route through, so a definition that stored can always compile and vice
/// versa. Cross-checks EVERY identifier-bearing field against <see cref="MeasureCatalog"/> and rejects
/// anything off-catalog; the compiler then trusts the plan completely.
/// </summary>
public static class ComposeSpec
{
    /// <summary>Whether a panel object is a v2 (composed) panel — it names a <c>source</c>. A v1 panel
    /// names a <c>read</c> instead; the two coexist in one definition, dispatched per panel.</summary>
    public static bool IsComposedPanel(JsonObject panel) => panel["source"] is not null;

    /// <summary>The v2 composed-panel viz vocabulary (design §4) — distinct from v1 read panels' KnownViz
    /// (table/line/stat/bandlist). The composer's viz picker serves this; every stored composed panel's viz
    /// must be in it AND coherent with the panel's mode (<see cref="ValidateVizMode"/>).</summary>
    public static readonly IReadOnlyList<string> ComposeVizList = new[] { "line", "area", "bar", "stacked", "stacked-bar", "pie", "scatter", "table", "stat" };

    /// <summary>Set form of <see cref="ComposeVizList"/> for O(1) membership.</summary>
    public static readonly IReadOnlySet<string> KnownComposeViz = new HashSet<string>(ComposeVizList, StringComparer.Ordinal);

    /* ─────────────────────────── unknown keys (#2733) ─────────────────────────── */

    /* The write path is STRICT about keys; the parse/run path is not. TryParsePanel positive-reads the keys
       it knows and defaults every optional one on absence, so a typo'd key ("filter", "Filters") used to
       yield a syntactically-valid DIFFERENT panel that validated {valid:true} — a dropped filter silently
       widening a query to the whole fleet (#2733). The write-time validators (ValidateDefinition /
       ValidateNotebookDefinition) now reject any key outside these sets BEFORE parsing, naming the stray and
       suggesting the near-miss. The sets live HERE, beside the parser that reads them, and cannot drift
       silently in either direction: a key listed but not parsed is caught by the every-key acceptance test,
       and a key parsed but not listed can never reach the parser through the write path — the new feature's
       own first write-path test rejects it. TryParsePanel itself stays lenient ON PURPOSE: the run/read path
       must keep rendering definitions that stored before the strictness existed. */

    /// <summary>The composed-panel key universe: exactly the keys <see cref="TryParsePanel"/> reads. The
    /// write path rejects anything else (plus the caller's presentation extras — title/span/hours — which the
    /// frontend owns and the parser never sees).</summary>
    public static readonly IReadOnlySet<string> ComposedPanelKeys = new HashSet<string>(StringComparer.Ordinal)
    {
        "source", "measure", "ratio", "aggregate", "unit", "timeBucket", "topN", "includeOther", "viz",
        "filters", "groupBy", "overlay", "thresholds", "annotations",
    };

    /// <summary>The keys a panel filter object may carry (<see cref="ParseFilters"/>).</summary>
    public static readonly IReadOnlySet<string> ComposedFilterKeys = new HashSet<string>(StringComparer.Ordinal)
    {
        "dimension", "op", "value",
    };

    /// <summary>The keys an overlay object may carry (the #1606 second measure).</summary>
    public static readonly IReadOnlySet<string> ComposedOverlayKeys = new HashSet<string>(StringComparer.Ordinal)
    {
        "measure", "aggregate", "unit",
    };

    /// <summary>The keys a view-level variable object may carry (<see cref="ParseVariables"/>).</summary>
    public static readonly IReadOnlySet<string> VariableKeys = new HashSet<string>(StringComparer.Ordinal)
    {
        "name", "dimension", "default",
    };

    /// <summary>The keys a <c>range</c> object may carry (<see cref="ParseRange"/>): the relative shape's
    /// <c>hours</c>, and the absolute shape's <c>windowStart</c>/<c>windowEnd</c> (#2735 — cell-level only;
    /// the parser itself rejects the absolute shape where it is not allowed, so ONE key set serves both
    /// call sites without letting a root range smuggle a window through the strict-key walk).</summary>
    public static readonly IReadOnlySet<string> RangeKeys = new HashSet<string>(StringComparer.Ordinal)
    {
        "hours", "windowStart", "windowEnd",
    };

    /// <summary>The keys the object form of <c>viz</c> may carry (<see cref="ParseViz"/>).</summary>
    private static readonly IReadOnlySet<string> s_vizObjectKeys = new HashSet<string>(StringComparer.Ordinal)
    {
        "type",
    };

    /// <summary>The one mis-shape worth a targeted message instead of a generic did-you-mean: nesting the
    /// spec under a <c>panel</c> key is <c>run_custom_view_panel</c>'s RUN-SPEC wrapper leaking into a stored
    /// definition — the natural guess, since that tool nests while a stored panel/cell is flat (#2733). ONE
    /// constant, because the same mis-shape is also named by the write path's v1 arm (a nested panel has no
    /// <c>source</c>, so it never reaches the composed strict check) — two independently-worded copies would
    /// drift on the next tweak.</summary>
    internal const string RunSpecNestingHint =
        "a stored panel is flat (the {\"panel\":{...}} wrapper belongs to run_custom_view_panel's spec); put the panel's keys (source, measure, ...) directly on this object.";

    /// <summary>Targeted guidance per stray key — see <see cref="RunSpecNestingHint"/>. The <c>range</c> hint
    /// only ever fires on a DASHBOARD panel: a notebook panel cell's extras allow the key (#2735), so a cell
    /// carrying one never reaches the hint.</summary>
    private static readonly IReadOnlyDictionary<string, string> s_panelKeyHints = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        ["panel"] = RunSpecNestingHint,
        ["range"] = "a per-panel window pin belongs to a notebook panel cell; a dashboard panel follows the view-level range.",
    };

    /// <summary>
    /// The first unknown key in <paramref name="obj"/> as a caller-facing error, or null when every key is in
    /// <paramref name="knownKeys"/> (or <paramref name="extraAllowedKeys"/>). <paramref name="path"/> names the
    /// object in the error ("panel", "overlay", "filter 0", ...). A stray key close to a known one gets a
    /// did-you-mean; a key in <paramref name="keyHints"/> gets its targeted guidance instead. Write-path only
    /// by design — see the strictness note above.
    /// </summary>
    public static string? UnknownKeyError(
        JsonObject obj,
        IReadOnlySet<string> knownKeys,
        string path,
        IReadOnlySet<string>? extraAllowedKeys = null,
        IReadOnlyDictionary<string, string>? keyHints = null)
    {
        foreach (var property in obj)
        {
            var key = property.Key;
            if (knownKeys.Contains(key) || (extraAllowedKeys?.Contains(key) ?? false))
            {
                continue;
            }

            if (keyHints is not null && keyHints.TryGetValue(key, out var hint))
            {
                return $"{path} has unknown key '{key}' — {hint}";
            }

            var candidates = extraAllowedKeys is null ? knownKeys : knownKeys.Concat(extraAllowedKeys);
            return NearestKnownKey(key, candidates) is string suggestion
                ? $"{path} has unknown key '{key}' — did you mean '{suggestion}'?"
                : $"{path} has unknown key '{key}'.";
        }

        return null;
    }

    /// <summary>
    /// The write-time strict-key walk over one COMPOSED panel: the panel object itself (against
    /// <see cref="ComposedPanelKeys"/> + the caller's presentation extras), the object form of <c>viz</c>,
    /// each filter object, and the overlay object. Returns the first stray-key error, or null. Only the
    /// shapes the parser understands are walked — a filters value that is not an array (say) is left for
    /// <see cref="TryParsePanel"/> to reject with its structural message.
    /// </summary>
    public static string? UnknownComposedPanelKeyError(JsonObject panel, IReadOnlySet<string>? extraAllowedKeys = null)
    {
        if (UnknownKeyError(panel, ComposedPanelKeys, "panel", extraAllowedKeys, s_panelKeyHints) is string topError)
        {
            return topError;
        }

        if (panel["viz"] is JsonObject vizObject
            && UnknownKeyError(vizObject, s_vizObjectKeys, "panel.viz") is string vizError)
        {
            return vizError;
        }

        if (panel["filters"] is JsonArray filters)
        {
            for (var i = 0; i < filters.Count; i++)
            {
                if (filters[i] is JsonObject filterObject
                    && UnknownKeyError(filterObject, ComposedFilterKeys, $"filter {i}") is string filterError)
                {
                    return filterError;
                }
            }
        }

        if (panel["overlay"] is JsonObject overlayObject
            && UnknownKeyError(overlayObject, ComposedOverlayKeys, "overlay") is string overlayError)
        {
            return overlayError;
        }

        return null;
    }

    /// <summary>The known key nearest to <paramref name="unknown"/> when it is plausibly a typo — a
    /// case-insensitive match ("Filters"), or within edit distance 2 ("filter", "defalut") — else null.</summary>
    internal static string? NearestKnownKey(string unknown, IEnumerable<string> candidates)
    {
        string? best = null;
        var bestDistance = int.MaxValue;
        foreach (var candidate in candidates)
        {
            if (string.Equals(unknown, candidate, StringComparison.OrdinalIgnoreCase))
            {
                return candidate;
            }

            var distance = EditDistance(unknown, candidate);
            if (distance < bestDistance)
            {
                bestDistance = distance;
                best = candidate;
            }
        }

        return bestDistance <= 2 ? best : null;
    }

    /// <summary>Case-insensitive Levenshtein distance — keys are short, so the O(len²) two-row form is fine.</summary>
    private static int EditDistance(string a, string b)
    {
        if (Math.Abs(a.Length - b.Length) > 2)
        {
            /* Distance is at least the length difference; past the suggestion threshold, skip the work. */
            return int.MaxValue;
        }

        var previous = new int[b.Length + 1];
        var current = new int[b.Length + 1];
        for (var j = 0; j <= b.Length; j++)
        {
            previous[j] = j;
        }

        for (var i = 1; i <= a.Length; i++)
        {
            current[0] = i;
            for (var j = 1; j <= b.Length; j++)
            {
                var substitution = char.ToLowerInvariant(a[i - 1]) == char.ToLowerInvariant(b[j - 1]) ? 0 : 1;
                current[j] = Math.Min(
                    Math.Min(current[j - 1] + 1, previous[j] + 1),
                    previous[j - 1] + substitution);
            }

            (previous, current) = (current, previous);
        }

        return previous[b.Length];
    }

    /* ─────────────────────────── variables ─────────────────────────── */

    /// <summary>The set of dimension names a variable may be typed as: every catalog dimension name plus
    /// the reserved <c>server</c> scope.</summary>
    private static readonly HashSet<string> s_variableDimensionNames = BuildVariableDimensionNames();

    private static HashSet<string> BuildVariableDimensionNames()
    {
        var names = MeasureCatalog.Dimensions.Select(d => d.Name).ToHashSet(StringComparer.Ordinal);
        names.Add(ComposeVariable.ServerDimension);
        return names;
    }

    /// <summary>Parses + validates a definition's <c>variables</c> array (absent = none). Each entry must be
    /// an object with a non-empty <c>name</c> (unique) and a <c>dimension</c> that is a known dimension or
    /// <c>server</c>; <c>default</c> is optional text.</summary>
    public static (IReadOnlyList<ComposeVariable>? Variables, string? Error) ParseVariables(JsonNode? node)
    {
        if (node is null)
        {
            return (Array.Empty<ComposeVariable>(), null);
        }

        if (node is not JsonArray array)
        {
            return (null, "definition.variables must be an array.");
        }

        var variables = new List<ComposeVariable>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < array.Count; i++)
        {
            if (array[i] is not JsonObject obj)
            {
                return (null, $"variable {i} must be an object.");
            }

            var name = Str(obj, "name");
            if (string.IsNullOrWhiteSpace(name))
            {
                return (null, $"variable {i} is missing 'name'.");
            }

            if (!seen.Add(name))
            {
                return (null, $"variable '{name}' is declared more than once.");
            }

            var dimension = Str(obj, "dimension");
            if (string.IsNullOrEmpty(dimension) || !s_variableDimensionNames.Contains(dimension))
            {
                return (null, $"variable '{name}' has an unknown dimension '{dimension}'.");
            }

            variables.Add(new ComposeVariable(name, dimension, Str(obj, "default")));
        }

        return (variables, null);
    }

    /* ─────────────────────────── range ─────────────────────────── */

    /// <summary>
    /// Validates a definition <c>range</c> object into one of its two shapes (absent = the caller's default,
    /// i.e. inherit): RELATIVE <c>{hours}</c> (a positive int within the window ceiling), or — only where
    /// <paramref name="allowAbsolute"/> says so — ABSOLUTE <c>{windowStart, windowEnd}</c> (#2735, the
    /// notebook panel cell's pinned window; ISO-8601 UTC through the SAME <see cref="TryParseUtcInstant"/>
    /// the run path's <c>windowStart</c>/<c>windowEnd</c> go through, so a range that stores is a window that
    /// runs). Exactly one shape may be present — both at once is ambiguous and rejected. The absolute pair
    /// must be start&lt;end within the <see cref="ComposeLimits.MaxWindowHours"/> ceiling; there is
    /// deliberately NO clamp-to-now here (the write path is PURE — no clock; the run path clamps a future
    /// end at run time). The view-level range stays relative-only: an absolute window at the root would
    /// silently fall back to the renderer's 24h default, the exact silently-wrong-window failure this
    /// feature exists to close.
    /// </summary>
    public static (ComposeRange? Range, string? Error) ParseRange(JsonNode? node, bool allowAbsolute = false)
    {
        if (node is null)
        {
            return (null, null);
        }

        if (node is not JsonObject obj)
        {
            return (null, "range must be an object.");
        }

        var hasStart = obj["windowStart"] is not null;
        var hasEnd = obj["windowEnd"] is not null;
        if (hasStart || hasEnd)
        {
            if (!allowAbsolute)
            {
                return (null, "an absolute range (windowStart/windowEnd) is only supported on a notebook panel cell; a view-level range is relative ({\"hours\": n}).");
            }

            if (obj["hours"] is not null)
            {
                return (null, "range must be either relative ({hours}) or absolute ({windowStart, windowEnd}), not both.");
            }

            if (!hasStart || !hasEnd)
            {
                return (null, "range.windowStart and range.windowEnd must be provided together.");
            }

            if (!TryParseUtcInstant(obj["windowStart"], out var start) || !TryParseUtcInstant(obj["windowEnd"], out var end))
            {
                return (null, "range.windowStart/windowEnd must be ISO-8601 timestamps (UTC; a trailing Z and fractional seconds are fine).");
            }

            if (start >= end)
            {
                return (null, "range.windowStart must be earlier than range.windowEnd.");
            }

            if ((end - start) > TimeSpan.FromHours(ComposeLimits.MaxWindowHours))
            {
                return (null, $"range spans more than the {ComposeLimits.MaxWindowHours / 24}-day ceiling; narrow it.");
            }

            return (new ComposeRange(null, start, end), null);
        }

        if (obj["hours"] is not JsonValue hoursValue || !hoursValue.TryGetValue<int>(out var hours))
        {
            return (null, "range.hours must be an integer.");
        }

        if (hours < 1 || hours > ComposeLimits.MaxWindowHours)
        {
            return (null, $"range.hours must be between 1 and {ComposeLimits.MaxWindowHours}.");
        }

        return (new ComposeRange(hours, null, null), null);
    }

    /// <summary>Parses an absolute window bound (#1606 run path, #2735 stored cell range): ISO-8601, treated
    /// as UTC whether or not it carries a Z (JS <c>toISOString()</c> sends ms+Z; the store is naive UTC),
    /// normalized to Kind-Unspecified naive UTC like every other Darling read binding. ONE parser for both
    /// surfaces, so a stored cell window and a run window can never drift on what "a timestamp" means.</summary>
    internal static bool TryParseUtcInstant(JsonNode? node, out DateTime value)
    {
        value = default;
        if (node is not JsonValue jsonValue || !jsonValue.TryGetValue<string>(out var text) || string.IsNullOrWhiteSpace(text))
        {
            return false;
        }

        if (!DateTime.TryParse(
                text,
                System.Globalization.CultureInfo.InvariantCulture,
                System.Globalization.DateTimeStyles.AssumeUniversal | System.Globalization.DateTimeStyles.AdjustToUniversal,
                out var parsed))
        {
            return false;
        }

        value = DateTime.SpecifyKind(parsed, DateTimeKind.Unspecified);
        return true;
    }

    /* ─────────────────────────── panels ─────────────────────────── */

    /// <summary>
    /// Parses + validates one v2 (<c>source</c>) panel against the catalog and the view's declared
    /// <paramref name="declaredVariables"/>, returning a compiler-ready <see cref="PanelPlan"/> or a
    /// caller-facing error. The full identifier cross-check: source ∈ catalog; measure|ratio ∈ catalog and
    /// on that source; aggregate ∈ the measure's ValidAggs ∧ legal-for-archetype; unit ∈ the measure's
    /// family; each filter/groupBy dimension ∈ the measure's AllowedDimensions; LIKE only on a LIKE-able
    /// dimension; each variable-ref ∈ the declared variables; and the per-panel caps.
    /// </summary>
    public static (PanelPlan? Plan, string? Error) TryParsePanel(JsonObject panel, IReadOnlyCollection<string> declaredVariables)
    {
        var source = Str(panel, "source");
        if (string.IsNullOrEmpty(source))
        {
            /* Say "missing", not "unknown source ''" — the misdirecting error #2733 was reported on: a
               mis-shaped object (the panel nested under a 'panel' key, say) has no source at all, and
               quoting an empty string sent the author hunting the catalog instead of the shape. */
            return (null, "panel is missing 'source'.");
        }

        if (!MeasureCatalog.IsKnownSource(source))
        {
            return (null, $"panel references unknown source '{source}'.");
        }

        /* measure XOR ratio. */
        var measureKey = Str(panel, "measure");
        var ratioKey = Str(panel, "ratio");
        if (measureKey is not null && ratioKey is not null)
        {
            return (null, "panel must set exactly one of 'measure' or 'ratio', not both.");
        }

        var key = measureKey ?? ratioKey;
        var measure = MeasureCatalog.Measure(key);
        if (measure is null)
        {
            return (null, $"panel references unknown measure '{key}'.");
        }

        if (!string.Equals(measure.SourceTable, source, StringComparison.Ordinal))
        {
            return (null, $"measure '{measure.Key}' is not on source '{source}' (it is on '{measure.SourceTable}').");
        }

        var isRatio = measure.Kind == MeasureKind.Ratio;
        if (isRatio && measureKey is not null)
        {
            return (null, $"'{measure.Key}' is a ratio; reference it as 'ratio', not 'measure'.");
        }

        if (!isRatio && ratioKey is not null)
        {
            return (null, $"'{measure.Key}' is not a ratio; reference it as 'measure', not 'ratio'.");
        }

        /* aggregate + unit — the shared rules (ValidAggs, the percentile gate, the count-is-unitless
           rule, the unit family), extracted so the overlay (#1606) validates through the SAME authority
           and the two can never drift. */
        var (aggregate, unit, aggUnitError) = ResolveAggregateAndUnit(
            measure, isRatio, Str(panel, "aggregate"), Str(panel, "unit"), "panel");
        if (aggUnitError is not null)
        {
            return (null, aggUnitError);
        }

        /* mode: timeBucket + topN together => rank-then-bucket (#2734); a real timeBucket alone => time
           series; else topN => ranked; else scalar. */
        var bucket = ComposeTimeBucket.None;
        var bucketWire = Str(panel, "timeBucket");
        if (bucketWire is not null && !MeasureCatalog.TryParseTimeBucket(bucketWire, out bucket))
        {
            return (null, $"panel has unknown timeBucket '{bucketWire}'.");
        }

        var hasBucket = bucket != ComposeTimeBucket.None;
        var hasTopN = panel["topN"] is JsonValue;
        var topN = 0;
        if (hasTopN)
        {
            if (panel["topN"] is not JsonValue topNValue || !topNValue.TryGetValue<int>(out topN) || topN < 1)
            {
                return (null, "panel.topN must be a positive integer.");
            }

            topN = Math.Min(topN, ComposeLimits.MaxTopN);
        }

        var mode = hasBucket && hasTopN ? PanelMode.RankedTimeSeries
            : hasBucket ? PanelMode.TimeSeries
            : hasTopN ? PanelMode.Ranked
            : PanelMode.Scalar;

        /* includeOther (#2734): fold the non-top-N remainder into one "(other)" residual series. Only
           meaningful in RankedTimeSeries mode — but a literal false is the same as absence, so it is
           accepted anywhere (the annotations empty-array precedent); only a TRUE on the wrong mode is
           author error worth naming. */
        var includeOther = false;
        if (panel["includeOther"] is JsonNode includeOtherNode)
        {
            if (includeOtherNode is not JsonValue includeOtherValue || !includeOtherValue.TryGetValue<bool>(out includeOther))
            {
                return (null, "panel.includeOther must be a boolean.");
            }

            if (includeOther && mode != PanelMode.RankedTimeSeries)
            {
                return (null, "'includeOther' folds the remainder of a top-N time series into an '(other)' series; it needs both 'timeBucket' and 'topN'.");
            }
        }

        /* viz — the v2 composed-panel vocabulary (distinct from v1 read panels' KnownViz); coherence with the
           panel's mode is checked below once groupBy is known (design §4). */
        var viz = ParseViz(panel["viz"]);
        if (viz is null || !KnownComposeViz.Contains(viz))
        {
            return (null, $"panel has an unknown or missing viz type (one of {string.Join(", ", ComposeVizList)}).");
        }

        /* filters. */
        var (filters, filterError) = ParseFilters(panel["filters"], source, measure, declaredVariables);
        if (filterError is not null)
        {
            return (null, filterError);
        }

        /* groupBy. */
        var (groupBy, groupError) = ParseGroupBy(panel["groupBy"], source, measure);
        if (groupError is not null)
        {
            return (null, groupError);
        }

        /* Rank-then-bucket ranks the groupBy members — without one there is nothing to rank, and the
           panel would just be a time series with a decorative topN. */
        if (mode == PanelMode.RankedTimeSeries && groupBy!.Count == 0)
        {
            return (null, "'timeBucket' with 'topN' ranks a group-by dimension's members over the window; add 'groupBy' (the series to keep).");
        }

        /* viz ↔ mode coherence, so a stored def can never be un-renderable (design §4): line/area/stacked are
           time series, bar/pie are ranked, stat is a single scalar (table works in any mode). */
        var vizModeError = ValidateVizMode(viz, mode, groupBy!.Count);
        if (vizModeError is not null)
        {
            return (null, vizModeError);
        }

        /* overlay — the optional SECOND measure (#1606): scatter's y axis, or a dual-axis line/area's
           right axis. Same-source only, validated by the SAME aggregate/unit authority as the primary.
           Coherence lives HERE (not ValidateVizMode, whose table early-return would leak table+overlay):
           scatter REQUIRES an overlay; everything except scatter and an UNGROUPED line/area rejects one —
           silence would hide author error. */
        ComposeOverlay? overlay = null;
        if (panel["overlay"] is JsonNode overlayNode)
        {
            if (overlayNode is not JsonObject overlayObject)
            {
                return (null, "panel.overlay must be an object: {\"measure\": ..., \"aggregate\": ..., \"unit\": ...}.");
            }

            var overlayKey = Str(overlayObject, "measure");
            var overlayMeasure = MeasureCatalog.Measure(overlayKey);
            if (overlayMeasure is null)
            {
                return (null, $"overlay references unknown measure '{overlayKey}'.");
            }

            if (!string.Equals(overlayMeasure.SourceTable, source, StringComparison.Ordinal))
            {
                return (null, $"overlay measure '{overlayMeasure.Key}' is on source '{overlayMeasure.SourceTable}', not the panel's '{source}' — an overlay must share the panel's source.");
            }

            var overlayIsRatio = overlayMeasure.Kind == MeasureKind.Ratio;
            if (overlayIsRatio && Str(overlayObject, "aggregate") is not null)
            {
                return (null, $"overlay measure '{overlayMeasure.Key}' is a ratio; its aggregation is fixed — omit 'aggregate'.");
            }

            var (overlayAggregate, overlayUnit, overlayError) = ResolveAggregateAndUnit(
                overlayMeasure, overlayIsRatio, Str(overlayObject, "aggregate"), Str(overlayObject, "unit"), "overlay");
            if (overlayError is not null)
            {
                return (null, overlayError);
            }

            var overlayAllowed =
                string.Equals(viz, "scatter", StringComparison.Ordinal)
                || (mode == PanelMode.TimeSeries
                    && (string.Equals(viz, "line", StringComparison.Ordinal) || string.Equals(viz, "area", StringComparison.Ordinal))
                    && groupBy!.Count == 0);
            if (!overlayAllowed)
            {
                /* Name the REAL blocker: a viz that never carries an overlay reports that, and only a
                   line/area whose sole problem is the groupBy gets the dual-axis-grouping message (a
                   RankedTimeSeries panel is grouped by construction, so it always gets that one). */
                var vizCarriesOverlay = string.Equals(viz, "line", StringComparison.Ordinal)
                    || string.Equals(viz, "area", StringComparison.Ordinal);
                return (null, vizCarriesOverlay && mode is PanelMode.TimeSeries or PanelMode.RankedTimeSeries && groupBy!.Count > 0
                    ? "an overlay (dual-axis) time series cannot also group by a dimension — two value axes times many series is unreadable; drop the groupBy or the overlay."
                    : $"a '{viz}' panel cannot carry an overlay; overlays belong to scatter and ungrouped line/area panels.");
            }

            overlay = new ComposeOverlay(overlayMeasure, overlayAggregate, overlayUnit);
        }

        if (string.Equals(viz, "scatter", StringComparison.Ordinal) && overlay is null)
        {
            return (null, "a scatter panel needs an 'overlay' second measure — the primary measure ranks the points (x), the overlay is the y axis.");
        }

        /* thresholds — optional render-only reference lines (design D3). Validated here so a stored def can't
           carry a non-number/NaN/over-long list, but NOT compiled: the frontend draws them, so they never enter
           the compiler/SQL. */
        var (thresholds, thresholdError) = ParseThresholds(panel["thresholds"]);
        if (thresholdError is not null)
        {
            return (null, thresholdError);
        }

        /* annotations — optional event-marker overlays (design D5), each a known annotation-source KEY, capped,
           and only meaningful on a time-series panel (a marker overlay needs a time axis — rejected on a
           ranked/scalar panel so a stored def is never un-renderable). They do NOT change the measure query: the
           compiler emits a separate bounded event query per source. */
        var (annotations, annotationError) = ParseAnnotations(panel["annotations"], mode);
        if (annotationError is not null)
        {
            return (null, annotationError);
        }

        var plan = new PanelPlan
        {
            Measure = measure,
            Aggregate = aggregate,
            Unit = unit,
            Mode = mode,
            TimeBucket = bucket,
            TopN = topN,
            IncludeOther = includeOther,
            Filters = filters!,
            GroupBy = groupBy!,
            Viz = viz,
            Thresholds = thresholds!,
            Annotations = annotations!,
            Overlay = overlay,
        };

        return (plan, null);
    }

    private static (IReadOnlyList<ComposeFilter>? Filters, string? Error) ParseFilters(
        JsonNode? node, string source, ComposeMeasure measure, IReadOnlyCollection<string> declaredVariables)
    {
        if (node is null)
        {
            return (Array.Empty<ComposeFilter>(), null);
        }

        if (node is not JsonArray array)
        {
            return (null, "panel.filters must be an array.");
        }

        if (array.Count > ComposeLimits.MaxFilters)
        {
            return (null, $"panel has {array.Count} filters; the maximum is {ComposeLimits.MaxFilters}.");
        }

        var filters = new List<ComposeFilter>();
        for (var i = 0; i < array.Count; i++)
        {
            if (array[i] is not JsonObject obj)
            {
                return (null, $"filter {i} must be an object.");
            }

            var dimName = Str(obj, "dimension");
            var dimension = dimName is null ? null : MeasureCatalog.Dimension(source, dimName);
            if (dimension is null || !IsDimensionAllowed(dimName!, measure))
            {
                return (null, $"filter {i} references dimension '{dimName}', which is not allowed for measure '{measure.Key}'.");
            }

            var opWire = Str(obj, "op");
            if (opWire is null || !MeasureCatalog.TryParseFilterOp(opWire, out var op))
            {
                return (null, $"filter {i} has unknown op '{opWire}'.");
            }

            if ((op is ComposeFilterOp.Like or ComposeFilterOp.NotLike) && !dimension.Likeable)
            {
                return (null, $"filter {i}: op '{opWire}' is not allowed on dimension '{dimName}'.");
            }

            var (value, valueError) = ParseFilterValue(obj["value"], op, i, declaredVariables);
            if (valueError is not null)
            {
                return (null, valueError);
            }

            filters.Add(new ComposeFilter(dimension, op, value!));
        }

        return (filters, null);
    }

    private static bool EndsWithUnpairedBackslash(string text)
    {
        var trailing = 0;
        for (var i = text.Length - 1; i >= 0 && text[i] == '\\'; i--)
        {
            trailing++;
        }

        return false && trailing % 2 == 1;
    }

    private static (ComposeFilterValue? Value, string? Error) ParseFilterValue(
        JsonNode? node, ComposeFilterOp op, int index, IReadOnlyCollection<string> declaredVariables)
    {
        if (node is null)
        {
            return (null, $"filter {index} is missing 'value'.");
        }

        var allowsMany = op is ComposeFilterOp.Eq or ComposeFilterOp.Neq;

        if (node is JsonValue value)
        {
            if (!value.TryGetValue<string>(out var text) || text is null)
            {
                /* A numeric/boolean literal is coerced to its text form (the columns are text). */
                text = value.ToString();
            }

            if (text.StartsWith('$'))
            {
                var varName = text.Substring(1);
                if (varName.Length == 0 || !declaredVariables.Contains(varName))
                {
                    return (null, $"filter {index} references undeclared variable '{text}'.");
                }

                return (new ComposeFilterValue(null, varName), null);
            }

            /* #10165: PostgreSQL reads a backslash as the LIKE escape, so a pattern that ends in an unpaired one is refused when
               the query runs ("LIKE pattern must not end with escape character") and the saved view or rule never evaluates.
               A pair (two backslashes) is a literal backslash and passes. */
            if (op is ComposeFilterOp.Like or ComposeFilterOp.NotLike && EndsWithUnpairedBackslash(text))
            {
                return (null, $"filter {index}: a '{MeasureCatalog.WireName(op)}' pattern cannot end in a single backslash, which is the LIKE escape character. Write two backslashes for a literal one.");
            }

            return (new ComposeFilterValue(new[] { text }, null), null);
        }

        if (node is JsonArray array)
        {
            if (!allowsMany)
            {
                return (null, $"filter {index}: op '{MeasureCatalog.WireName(op)}' takes a single value, not a list.");
            }

            if (array.Count == 0)
            {
                return (null, $"filter {index} has an empty value list.");
            }

            var literals = new List<string>(array.Count);
            foreach (var item in array)
            {
                if (item is not JsonValue itemValue)
                {
                    return (null, $"filter {index} value list must contain only strings.");
                }

                literals.Add(itemValue.TryGetValue<string>(out var s) && s is not null ? s : itemValue.ToString());
            }

            return (new ComposeFilterValue(literals, null), null);
        }

        return (null, $"filter {index} has an invalid 'value'.");
    }

    private static (IReadOnlyList<ComposeDimension>? GroupBy, string? Error) ParseGroupBy(
        JsonNode? node, string source, ComposeMeasure measure)
    {
        if (node is null)
        {
            return (Array.Empty<ComposeDimension>(), null);
        }

        if (node is not JsonArray array)
        {
            return (null, "panel.groupBy must be an array.");
        }

        if (array.Count > ComposeLimits.MaxGroupBy)
        {
            return (null, $"panel has {array.Count} groupBy dimensions; the maximum is {ComposeLimits.MaxGroupBy}.");
        }

        var dims = new List<ComposeDimension>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < array.Count; i++)
        {
            var name = (array[i] as JsonValue)?.GetValue<string>();
            var dimension = name is null ? null : MeasureCatalog.Dimension(source, name);
            if (dimension is null || !IsDimensionAllowed(name!, measure))
            {
                return (null, $"groupBy references dimension '{name}', which is not allowed for measure '{measure.Key}'.");
            }

            if (!seen.Add(name!))
            {
                return (null, $"groupBy lists dimension '{name}' more than once.");
            }

            dims.Add(dimension);
        }

        return (dims, null);
    }

    /// <summary>Parses + validates a panel's optional <c>thresholds</c> array (design D3): 0-4 finite numbers,
    /// in the panel's chosen unit, for render-only reference lines. Rejects a non-array, a non-number,
    /// NaN/Infinity, or an over-long list. The values are validated but never compiled — the frontend draws
    /// them — so a stored definition can never carry an un-renderable threshold.</summary>
    private static (IReadOnlyList<double>? Thresholds, string? Error) ParseThresholds(JsonNode? node)
    {
        if (node is null)
        {
            return (Array.Empty<double>(), null);
        }

        if (node is not JsonArray array)
        {
            return (null, "panel.thresholds must be an array.");
        }

        if (array.Count > ComposeLimits.MaxThresholds)
        {
            return (null, $"panel has {array.Count} thresholds; the maximum is {ComposeLimits.MaxThresholds}.");
        }

        var values = new List<double>(array.Count);
        for (var i = 0; i < array.Count; i++)
        {
            if (array[i] is not JsonValue value || !value.TryGetValue<double>(out var number) || !double.IsFinite(number))
            {
                return (null, $"threshold {i} must be a finite number.");
            }

            values.Add(number);
        }

        return (values, null);
    }

    /// <summary>Parses + validates a panel's optional <c>annotations</c> array (design D5): 0-<see
    /// cref="ComposeLimits.MaxAnnotations"/> known annotation-source KEYS (deduped) to overlay as event markers.
    /// Rejects a non-array, a non-string/unknown key, a duplicate, or an over-long list — and rejects ANY
    /// annotation on a non-time-series panel (a marker overlay needs a time axis, so a stored def is never
    /// un-renderable). Returns the catalog-resolved sources, which the compiler emits schema-qualified; the
    /// caller supplies only a key, never a table/column.</summary>
    private static (IReadOnlyList<ComposeAnnotationSource>? Annotations, string? Error) ParseAnnotations(JsonNode? node, PanelMode mode)
    {
        if (node is null)
        {
            return (Array.Empty<ComposeAnnotationSource>(), null);
        }

        if (node is not JsonArray array)
        {
            return (null, "panel.annotations must be an array.");
        }

        if (array.Count == 0)
        {
            return (Array.Empty<ComposeAnnotationSource>(), null);
        }

        if (mode is not (PanelMode.TimeSeries or PanelMode.RankedTimeSeries))
        {
            /* RankedTimeSeries qualifies: it has the time axis the markers need. */
            return (null, "annotations are only valid on a time-series panel (add a timeBucket).");
        }

        if (array.Count > ComposeLimits.MaxAnnotations)
        {
            return (null, $"panel has {array.Count} annotations; the maximum is {ComposeLimits.MaxAnnotations}.");
        }

        var sources = new List<ComposeAnnotationSource>(array.Count);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < array.Count; i++)
        {
            var key = array[i] is JsonValue value && value.TryGetValue<string>(out var s) ? s : null;
            var source = MeasureCatalog.AnnotationSource(key);
            if (source is null)
            {
                return (null, $"annotation {i} references unknown source '{key}'.");
            }

            if (!seen.Add(key!))
            {
                return (null, $"annotation source '{key}' is listed more than once.");
            }

            sources.Add(source);
        }

        return (sources, null);
    }

    private static string? ParseViz(JsonNode? node) => node switch
    {
        JsonValue value when value.TryGetValue<string>(out var s) => s,
        JsonObject obj => Str(obj, "type"),
        _ => null,
    };

    /// <summary>The universal <c>server</c> axis (fleet / multi-server) is usable by EVERY measure; any other
    /// dimension must be in the measure's <see cref="ComposeMeasure.AllowedDimensions"/>.</summary>
    private static bool IsDimensionAllowed(string dimensionName, ComposeMeasure measure) =>
        string.Equals(dimensionName, MeasureCatalog.ServerDimensionName, StringComparison.Ordinal)
        || measure.AllowedDimensions.Contains(dimensionName);

    /// <summary>Rejects a viz that cannot render the panel's shape (design §4 shape-steering, enforced so a
    /// stored def is never un-renderable): line/area/stacked/stacked-bar are time series (plain or the
    /// #2734 rank-then-bucket, whose rows are the same bucket+dims+value shape); bar/pie are ranked
    /// (topN) with a categorical group; stat is a single scalar; table renders any shape. A stacked (or
    /// stacked-bar) chart also needs a group-by (the parts that stack), and a single-value panel cannot group.</summary>
    private static string? ValidateVizMode(string viz, PanelMode mode, int groupByCount)
    {
        if (string.Equals(viz, "table", StringComparison.Ordinal))
        {
            return null;
        }

        switch (mode)
        {
            case PanelMode.TimeSeries:
            case PanelMode.RankedTimeSeries:
                if (viz is not ("line" or "area" or "stacked" or "stacked-bar"))
                {
                    return $"a '{viz}' chart is not a time series; use line/area/stacked/stacked-bar (or drop the timeBucket).";
                }

                if (viz is ("stacked" or "stacked-bar") && groupByCount == 0)
                {
                    return "a stacked chart needs a group-by dimension (the parts that stack).";
                }

                return null;

            case PanelMode.Ranked:
                if (viz is not ("bar" or "pie" or "scatter"))
                {
                    return $"a '{viz}' chart cannot render a ranked (topN) panel; use bar, pie, or scatter.";
                }

                if (groupByCount == 0)
                {
                    return $"a '{viz}' chart needs a group-by dimension (the categories to rank).";
                }

                return null;

            case PanelMode.Scalar:
                if (groupByCount > 0)
                {
                    return "a single-value panel cannot group by a dimension; add a timeBucket (time series) or a topN (ranked).";
                }

                return string.Equals(viz, "stat", StringComparison.Ordinal)
                    ? null
                    : $"a '{viz}' chart needs a group or time bucket; a single value uses stat (or table).";

            default:
                return null;
        }
    }

    /// <summary>
    /// The ONE aggregate/unit rulebook (#1606): ValidAggs membership, the percentile-only-on-per-event
    /// defense, the count-is-unitless rule, and the unit-family check — shared verbatim by the primary
    /// measure and the overlay so the two validations can never drift. A ratio's aggregation is fixed
    /// (<see cref="ComposeMeasure.DefaultTimeAgg"/>); a non-ratio requires an explicit aggregate.
    /// <paramref name="owner"/> names the failing field in errors ("panel" or "overlay").
    /// </summary>
    private static (ComposeAggregate Aggregate, string Unit, string? Error) ResolveAggregateAndUnit(
        ComposeMeasure measure, bool isRatio, string? aggWire, string? unitWire, string owner)
    {
        var aggregate = measure.DefaultTimeAgg;
        if (!isRatio)
        {
            if (aggWire is null)
            {
                return (default, string.Empty, $"{owner} is missing 'aggregate' (one of {string.Join(", ", MeasureCatalog.AggregateWireNames)}).");
            }

            if (!MeasureCatalog.TryParseAggregate(aggWire, out aggregate))
            {
                return (default, string.Empty, $"{owner} has unknown aggregate '{aggWire}'.");
            }

            if (!measure.ValidAggs.Contains(aggregate))
            {
                return (default, string.Empty, $"aggregate '{aggWire}' is not valid for measure '{measure.Key}'.");
            }

            /* Defense in depth over ValidAggs: percentile_cont is legal ONLY on a per-event measure. */
            if (aggregate == ComposeAggregate.PercentileCont && measure.Archetype != MeasureArchetype.PerEvent)
            {
                return (default, string.Empty, "percentile_cont is only valid on per-event measures.");
            }
        }

        /* unit ∈ the measure's family — except COUNT, which is a plain row count (unitless) regardless
           of the measure's family, so its only legal unit is 'count'. */
        string unit;
        if (!isRatio && aggregate == ComposeAggregate.Count)
        {
            unit = unitWire ?? MeasureCatalog.FamilyCount;
            if (!string.Equals(unit, MeasureCatalog.FamilyCount, StringComparison.Ordinal))
            {
                return (default, string.Empty, "a count aggregate is unitless; its unit must be 'count'.");
            }
        }
        else
        {
            unit = unitWire ?? measure.DefaultUnit;
            var family = MeasureCatalog.Family(measure.UnitFamily);
            if (family is null || !family.Has(unit))
            {
                return (default, string.Empty, $"unit '{unit}' is not valid for measure '{measure.Key}' (family '{measure.UnitFamily}').");
            }
        }

        return (aggregate, unit, null);
    }

    private static string? Str(JsonObject obj, string key) =>
        obj[key] is JsonValue value && value.TryGetValue<string>(out var s) ? s : null;
}
