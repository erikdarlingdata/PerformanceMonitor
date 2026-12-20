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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// How a measure's underlying column behaves over time — the single fact that decides which
/// aggregations are legal and which physical column the compiler aggregates. The collector schema
/// (<see cref="PerformanceMonitor.Collectors.CollectorColumn"/>) carries ONLY {name, type,
/// precision, scale}; the archetype (and unit, dimension roles) are this HAND-AUTHORED layer on top,
/// pinned to the collector's real columns by <c>DarlingComposeTests</c>.
/// </summary>
public enum MeasureArchetype
{
    /// <summary>An ever-increasing counter (e.g. <c>wait_time_ms</c>) that ships with a paired
    /// <c>delta_*</c> column. Aggregation operates on the DELTA (summing a raw counter is meaningless);
    /// SUM(delta) over a bucket is throughput, AVG/MIN/MAX(delta) the per-sample spread.</summary>
    Cumulative,

    /// <summary>A column that is ALREADY a per-interval delta (e.g. <c>delta_wait_time_ms</c> read as a
    /// first-class measure). Aggregation operates on the column itself.</summary>
    Delta,

    /// <summary>A point-in-time reading (e.g. <c>sqlserver_cpu_utilization</c> percent). AVG/MIN/MAX only —
    /// summing a gauge over time is a category error (the grain-trap the cpu measure exists to prove).</summary>
    Gauge,

    /// <summary>One row per event (e.g. <c>long_query_completions</c>). COUNT(*) for the event rate, plus
    /// AVG/MIN/MAX and <c>percentile_cont</c> over an event column. The only archetype percentile is legal on.</summary>
    PerEvent,
}

/// <summary>Whether a measure is a single column-backed metric or a numerator/denominator ratio.</summary>
public enum MeasureKind
{
    /// <summary>A single column (or its delta) aggregated by one function.</summary>
    Scalar,

    /// <summary>A ratio of two scalar measures on the SAME source — compiled as
    /// <c>SUM(num)::float / NULLIF(SUM(den), 0)</c>.</summary>
    Ratio,
}

/// <summary>How a <see cref="MeasureKind.Ratio"/> combines its operands over the window.</summary>
public enum MeasureRatioMode
{
    /// <summary><c>SUM(num) / NULLIF(SUM(den), 0)</c> — the cumulative/delta form (operands have a non-null
    /// <see cref="ComposeMeasure.AggregationColumn"/>): a throughput or execution-weighted ratio.</summary>
    Sum,

    /// <summary><c>AVG(num) / NULLIF(AVG(den), 0)</c> — the gauge form: a ratio of two point-in-time readings
    /// (both operands must be <see cref="MeasureArchetype.Gauge"/>, whose AggregationColumn is null).</summary>
    Avg,

    /// <summary><c>SUM(value * weight) / NULLIF(SUM(weight), 0)</c> — the execution-WEIGHTED average of a
    /// column that is ITSELF a pre-aggregated per-interval average (e.g. Query Store <c>avg_duration_us</c>,
    /// weighted by <c>execution_count</c>). This is the correct weighted mean across pre-aggregated intervals,
    /// NOT a plain avg-of-avgs (which over-weights sparse intervals — design §2). Its two operands are RAW
    /// source columns — <see cref="ComposeMeasure.WeightedValueColumn"/> (the per-interval average) and
    /// <see cref="ComposeMeasure.WeightColumn"/> (the interval's execution weight) — not numerator/denominator
    /// measures, because the pre-aggregated averages are deliberately NOT exposed as summable scalar measures.</summary>
    Weighted,

    /// <summary><c>SUM(value * weight)</c> — <see cref="Weighted"/>'s numerator with NO denominator: the window
    /// TOTAL of a pre-aggregated per-interval average times its weight (e.g. Query Store total CPU =
    /// SUM(<c>avg_cpu_time_us</c> * <c>execution_count</c>), each interval's total consumption). Rides the Ratio
    /// kind — not a Scalar — because its aggregation is part of the definition, exactly like a ratio's
    /// (<see cref="ComposeMeasure.ValidAggs"/> is empty), and because its operands are the same RAW
    /// <see cref="ComposeMeasure.WeightedValueColumn"/> / <see cref="ComposeMeasure.WeightColumn"/> pair,
    /// not numerator/denominator measures (#2732).</summary>
    WeightedSum,
}

/// <summary>The fixed aggregation vocabulary. <c>percentile_cont</c> is legal ONLY on
/// <see cref="MeasureArchetype.PerEvent"/> measures (the compiler enforces it regardless of the
/// measure's declared <see cref="ComposeMeasure.ValidAggs"/>).</summary>
public enum ComposeAggregate
{
    Sum,
    Avg,
    Min,
    Max,
    Count,
    PercentileCont,
}

/// <summary>The fixed time-bucket vocabulary. <see cref="None"/> is the ranked / scalar mode (no
/// bucketing); the rest map 1:1 to a Postgres <c>date_trunc</c> unit.</summary>
public enum ComposeTimeBucket
{
    None,
    Minute,
    Hour,
    Day,

    /// <summary>Adaptive: the compiler resolves this to a concrete grain (minute/hour/day) from the panel's
    /// window and server scope at compile time (see <see cref="MeasureCatalog.ResolveBucket(ComposeTimeBucket, double, bool)"/>),
    /// so any range renders a readable, bounded point count. Never reaches <c>date_trunc</c> as-is.</summary>
    Auto,
}

/// <summary>The fixed filter-operator vocabulary — each maps to a compile-time SQL operator string
/// (never a user string), and the value is ALWAYS a bound parameter.</summary>
public enum ComposeFilterOp
{
    /// <summary><c>col = ANY($n)</c> — value is one literal or a list (multi-select).</summary>
    Eq,

    /// <summary><c>col &lt;&gt; ALL($n)</c>.</summary>
    Neq,

    /// <summary><c>col LIKE $n</c> — only on a <see cref="ComposeDimension.Likeable"/> dimension.</summary>
    Like,

    /// <summary>The exact negation of <see cref="Like"/> (#10165): <c>col NOT LIKE $n</c>, one pattern, only on a
    /// <see cref="ComposeDimension.Likeable"/> dimension. Like <see cref="Neq"/> (<c>&lt;&gt; ALL</c>), a row whose
    /// dimension value is NULL is dropped, because <c>NULL NOT LIKE x</c> is NULL.</summary>
    NotLike,

    Gt,
    Gte,
    Lt,
    Lte,
}

/// <summary>One unit inside a <see cref="ComposeUnitFamily"/>. <see cref="BaseFactor"/> is how many of
/// the family's smallest unit this unit equals, so converting a value from unit A to unit B is
/// <c>value * A.BaseFactor / B.BaseFactor</c> (both in the same family).</summary>
public sealed record ComposeUnit(string Name, double BaseFactor);

/// <summary>A convertible unit family — the compiler validates a spec's <c>unit</c> is one of these and
/// scales the aggregate by the from→to factor; the catalog serves the list so the composer's unit
/// picker matches.</summary>
public sealed record ComposeUnitFamily(string Name, IReadOnlyList<ComposeUnit> Units)
{
    public ComposeUnit? Unit(string name) =>
        Units.FirstOrDefault(u => string.Equals(u.Name, name, StringComparison.Ordinal));

    public bool Has(string name) => Unit(name) is not null;
}

/// <summary>
/// One dimension a source can be filtered or grouped by. <see cref="Column"/> is the physical column
/// (usually == <see cref="Name"/>); <see cref="Likeable"/> gates the <c>LIKE</c> operator;
/// <see cref="ViaModuleJoin"/> marks the query_stats dimensions stitched read-time from
/// <c>procedure_stats</c> via the #1568 sql_handle join (window-bounded by the compiler).
///
/// <para>A module-join dimension's misses are NULL (every ad-hoc statement), so the compiler never emits
/// the bare joined column (#2737): it folds NULL into <see cref="FallbackColumn"/> when one is declared
/// (<c>COALESCE(m.col, f.fallback)</c> — the <c>statement</c> dimension, which keeps ad-hoc statements
/// distinct by query_hash), else into the <see cref="MeasureCatalog.AdHocLabel"/> sentinel — so the
/// dimension's VALUE is never NULL, groups are always labeled, and every filter operator (eq/neq/like/…)
/// acts on that value with ordinary text semantics. <see cref="FallbackColumn"/> must be a real payload
/// column of <see cref="SourceTable"/> (pinned by test); it is only meaningful with
/// <see cref="ViaModuleJoin"/>.</para>
///
/// <para><see cref="TrailingSpaceHistory"/> marks the SQL Server wait-name dimensions. SQL Server reports a few
/// wait names with a trailing space, which the collector stores trimmed from #4884 on, so history from before
/// the upgrade holds the same wait under a second spelling. The compiler groups such a dimension on
/// <c>rtrim(column)</c> and widens each <c>eq</c>/<c>neq</c>/<c>like</c>/<c>not_like</c> value to also match the value plus one
/// space, keeping the column itself bare in every filter.</para>
/// </summary>
public sealed record ComposeDimension(string SourceTable, string Name, string Column, bool Likeable, bool ViaModuleJoin = false, string? FallbackColumn = null, bool TrailingSpaceHistory = false);

/// <summary>The clock an event table's own time column is recorded in. Declared per annotation source
/// because the store has no single answer: an XE-sourced column carries the UTC <c>@timestamp</c>, while the
/// Default Trace ships <c>fn_trace_gettable</c>'s <c>StartTime</c>, which is the monitored server's local wall
/// clock. <c>ServerLocalReadFrameDisciplineTests</c> checks each declaration against the owning collector's
/// own query text rather than trusting this enum.</summary>
public enum AnnotationClockFrame
{
    /// <summary>Naive UTC as stored — the XE <c>@timestamp</c> columns. Needs no conversion.</summary>
    Utc = 0,

    /// <summary>The monitored server's local wall clock as stored. The compiler converts it to UTC with the
    /// server's clock (the offset in force at the row's own local time, see <c>ServerClock</c>) before
    /// windowing or returning it.</summary>
    ServerLocal = 1,
}

/// <summary>
/// One event-annotation SOURCE (design D5): a collector event table whose rows can be overlaid as point
/// markers on a time-series panel. <see cref="TimeColumn"/> is the event's OWN time column (when the event
/// happened — e.g. <c>deadlock_time</c>, not the collector's <c>collection_time</c>) and
/// <see cref="LabelColumn"/> a short text column for the marker tooltip. Both — like a measure's columns —
/// are pinned to the owning collector's <c>PayloadColumns</c> by <c>DarlingComposeTests</c>, so the annotation
/// compiler emits them schema-qualified (<c>collect.&lt;table&gt;</c>) and never touches a caller string.
///
/// <para><see cref="Frame"/> is what makes the overlay comparable to the measure it decorates. A panel's
/// x-axis is naive UTC — the measure query buckets on the collector's <c>PrefixTimeColumnName</c>, which is
/// <c>collection_time</c> — and an annotation whose <see cref="TimeColumn"/> is server-local would be both
/// windowed against the wrong slice and plotted at the wrong x-position, silently and by the server's
/// offset. With several sources overlaid at once the frames would differ WITHIN one chart, which is worse
/// than a uniform error because no single correction recovers it. Declaring the frame here lets
/// <c>ComposeCompiler.CompileAnnotation</c> de-skew exactly the sources that need it.</para>
/// </summary>
public sealed record ComposeAnnotationSource(
    string Key,
    string DisplayName,
    string Category,
    string SourceTable,
    string TimeColumn,
    string LabelColumn,
    AnnotationClockFrame Frame = AnnotationClockFrame.Utc);

/// <summary>
/// One measure — a named, composable metric. Everything identifier-bearing (<see cref="SourceTable"/>,
/// <see cref="Column"/>, <see cref="DeltaColumn"/>, <see cref="AllowedDimensions"/>) is validated against
/// the collector catalog by test, so the compiler can trust every field is a real column and emit it
/// schema-qualified without ever touching a user string.
/// </summary>
public sealed record ComposeMeasure
{
    public required string Key { get; init; }
    public required string DisplayName { get; init; }
    public required string Category { get; init; }
    public required string SourceTable { get; init; }
    public MeasureKind Kind { get; init; } = MeasureKind.Scalar;

    /// <summary>Scalar only — decides the summable column + legal aggregations.</summary>
    public MeasureArchetype Archetype { get; init; }

    /// <summary>Scalar base column (the raw counter / gauge / delta / event column). Null for a ratio.</summary>
    public string? Column { get; init; }

    /// <summary>For a <see cref="MeasureArchetype.Cumulative"/> measure, its paired <c>delta_*</c> column —
    /// the column aggregation actually operates on. Null otherwise.</summary>
    public string? DeltaColumn { get; init; }

    /// <summary>Ratio numerator/denominator — both must be Scalar measures on the SAME source.</summary>
    public string? NumeratorKey { get; init; }
    public string? DenominatorKey { get; init; }

    /// <summary>How a ratio combines its operands (<see cref="MeasureKind.Ratio"/> only): the default
    /// <see cref="MeasureRatioMode.Sum"/> for cumulative/delta operands, <see cref="MeasureRatioMode.Avg"/>
    /// for gauge operands, or <see cref="MeasureRatioMode.Weighted"/> for the execution-weighted average of a
    /// pre-aggregated per-interval average.</summary>
    public MeasureRatioMode RatioMode { get; init; } = MeasureRatioMode.Sum;

    /// <summary>For a <see cref="MeasureRatioMode.Weighted"/> or <see cref="MeasureRatioMode.WeightedSum"/>
    /// ratio: the raw source column that is itself a pre-aggregated per-interval AVERAGE (e.g. Query Store
    /// <c>avg_duration_us</c>), whose execution-weighted mean is computed as <c>SUM(value * weight) /
    /// SUM(weight)</c> (Weighted) or whose window total as <c>SUM(value * weight)</c> (WeightedSum). A real
    /// payload column of the source (pinned by test); null for every other kind/mode.</summary>
    public string? WeightedValueColumn { get; init; }

    /// <summary>For a <see cref="MeasureRatioMode.Weighted"/> or <see cref="MeasureRatioMode.WeightedSum"/>
    /// ratio: the raw source column each interval's <see cref="WeightedValueColumn"/> is weighted by (the
    /// interval's execution count, e.g. <c>execution_count</c>). A real payload column of the source (pinned
    /// by test); null otherwise.</summary>
    public string? WeightColumn { get; init; }

    /// <summary>A reading hint served beside the measure (<c>note</c> in the catalog), for a measure whose name alone
    /// invites the wrong pick (#7565: <c>perfmon_value</c> is a running total for a <c>/sec</c> counter, not a rate).
    /// Null for every measure that needs none.</summary>
    public string? Note { get; init; }

    /// <summary>Scalar gauge only: the column is one row per entity (one per database) and a capture's figure is the
    /// SUM across those rows. The compiler's fact relation sums <see cref="Column"/> within each (server, collection_time)
    /// first, so every aggregate (avg, min, max) runs over the per-capture sums and never across captures (#8573).</summary>
    public bool SumPerCapture { get; init; }

    public required string NativeUnit { get; init; }
    public required string DefaultUnit { get; init; }
    public required string UnitFamily { get; init; }

    public ComposeAggregate DefaultTimeAgg { get; init; }
    public required IReadOnlyList<ComposeAggregate> ValidAggs { get; init; }
    public required IReadOnlyList<string> AllowedDimensions { get; init; }

    /// <summary>
    /// The column a SUM/AVG/MIN/MAX operates on for a scalar measure: the delta for a Cumulative counter,
    /// the column itself for a Delta/PerEvent measure, and null for a Gauge (never summable — the
    /// grain-trap) or a Ratio (handled through its numerator/denominator).
    /// </summary>
    public string? AggregationColumn => Archetype switch
    {
        MeasureArchetype.Cumulative => DeltaColumn,
        MeasureArchetype.Delta => Column,
        MeasureArchetype.PerEvent => Column,
        _ => null,
    };
}

/// <summary>
/// The hand-authored catalog of named measures + dimensions + unit families that Custom Views v2 composes
/// from — the v2 twin of <c>DarlingWebEndpoints.CatalogDescriptors</c> (the v1 read allowlist). It is the
/// SOLE source of identifiers the compiler will emit: a measure names a real collector table + column, so
/// the compiler never accepts a table/column from the caller. <c>DarlingComposeTests</c> pins every
/// (table, column) against the owning collector's <c>PayloadColumns</c>, every measure's time column ==
/// the collector's <c>PrefixTimeColumnName</c>, gauges as non-summable, and ratios as referencing real
/// same-source scalars — so the catalog can never drift from the collectors it reads.
///
/// <para>B1 authors a vertical SLICE (six tables) proving every archetype end-to-end; B3 fills the
/// remaining ~30 collector tables against this same model.</para>
/// </summary>
public static class MeasureCatalog
{
    /* ─────────────────────────── unit families ─────────────────────────── */

    public const string FamilyDuration = "duration";
    public const string FamilyBytes = "bytes";
    public const string FamilyPercent = "percent";
    public const string FamilyCount = "count";
    public const string FamilyFraction = "fraction";

    /// <summary>The convertible unit families. Duration base = microsecond, bytes base = byte, fraction
    /// base = percent (so ratio = 100 percent). percent/count are single-unit (no conversion).</summary>
    public static readonly IReadOnlyList<ComposeUnitFamily> UnitFamilies = new[]
    {
        new ComposeUnitFamily(FamilyDuration, new[]
        {
            new ComposeUnit("us", 1),
            new ComposeUnit("ms", 1_000),
            new ComposeUnit("s", 1_000_000),
            new ComposeUnit("min", 60_000_000),
        }),
        new ComposeUnitFamily(FamilyBytes, new[]
        {
            new ComposeUnit("bytes", 1),
            new ComposeUnit("kb", 1024),
            new ComposeUnit("mb", 1024L * 1024),
            new ComposeUnit("gb", 1024L * 1024 * 1024),
            /* 8-KB data pages, for page-count columns (none in the B1 slice; here for B3). */
            new ComposeUnit("pages", 8192),
        }),
        new ComposeUnitFamily(FamilyPercent, new[] { new ComposeUnit("percent", 1) }),
        new ComposeUnitFamily(FamilyCount, new[] { new ComposeUnit("count", 1) }),
        new ComposeUnitFamily(FamilyFraction, new[]
        {
            new ComposeUnit("percent", 1),
            new ComposeUnit("ratio", 100),
        }),
    };

    private static readonly Dictionary<string, ComposeUnitFamily> s_familyByName =
        UnitFamilies.ToDictionary(f => f.Name, StringComparer.Ordinal);

    public static ComposeUnitFamily? Family(string name) =>
        s_familyByName.TryGetValue(name, out var f) ? f : null;

    /* ─────────────────────────── dimensions ─────────────────────────── */

    /// <summary>The label the compiler folds a module-join NULL into (#2737): the value of
    /// <c>object_name</c> for every ad-hoc statement, so the group is visibly "(ad hoc)" instead of a
    /// null-named row, and <c>eq</c>/<c>neq</c> on this literal filter to/away-from the ad-hoc population.
    /// Parenthesized so it cannot be an UNQUOTED identifier (a bracketed <c>[(ad hoc)]</c> module is
    /// technically creatable and would merge with the bucket — accepted as vanishingly unlikely). It is
    /// deliberately NOT the viewer's display literal (<c>ad hoc</c>) or query_store_stats' stored
    /// <c>Adhoc</c>: those are a computed grid column and a collected value; this one is a filterable
    /// sentinel where non-collision matters most. A compile-time constant emitted as a SQL literal —
    /// never a caller string.</summary>
    public const string AdHocLabel = "(ad hoc)";

    /// <summary>Every dimension a slice source can be filtered / grouped by. Keyed by (source, name).
    /// <c>object_name</c> and <c>statement</c> on query_stats are the only
    /// <see cref="ComposeDimension.ViaModuleJoin"/> entries — neither is a query_stats column; the
    /// compiler stitches them from procedure_stats (#1568) and folds the join's NULL misses per the
    /// <see cref="ComposeDimension"/> doc (#2737).</summary>
    public static readonly IReadOnlyList<ComposeDimension> Dimensions = new[]
    {
        new ComposeDimension("wait_stats", "wait_type", "wait_type", Likeable: true, TrailingSpaceHistory: true),

        new ComposeDimension("procedure_stats", "database_name", "database_name", Likeable: true),
        new ComposeDimension("procedure_stats", "schema_name", "schema_name", Likeable: true),
        new ComposeDimension("procedure_stats", "object_name", "object_name", Likeable: true),

        new ComposeDimension("query_stats", "database_name", "database_name", Likeable: true),
        new ComposeDimension("query_stats", "query_hash", "query_hash", Likeable: false),
        /* #1568: not a query_stats column — stitched from procedure_stats.object_name via sql_handle.
           NULL misses (ad-hoc statements) fold into ONE AdHocLabel group per (database, bucket) — honest
           and filterable, but still a blob; 'statement' below is the per-statement identity. */
        new ComposeDimension("query_stats", "object_name", "object_name", Likeable: true, ViaModuleJoin: true),
        /* #2737: the fallback-identity twin of object_name — procedures keep their module name, ad-hoc
           statements stay DISTINCT by query_hash instead of collapsing into the AdHocLabel bucket. This is
           the "top statements" grouping; hash labels are ugly but resolvable (query_hash is itself a
           dimension, and the stored query text keys on it). */
        new ComposeDimension("query_stats", "statement", "object_name", Likeable: true, ViaModuleJoin: true, FallbackColumn: "query_hash"),

        new ComposeDimension("file_io_stats", "database_name", "database_name", Likeable: true),
        new ComposeDimension("file_io_stats", "file_name", "file_name", Likeable: true),

        new ComposeDimension("long_query_completions", "database_name", "database_name", Likeable: true),
        new ComposeDimension("long_query_completions", "object_name", "object_name", Likeable: true),
        new ComposeDimension("long_query_completions", "result", "result", Likeable: false),

        /* ── B3 dimensions (every column pinned to the collector's PayloadColumns by test) ── */
        new ComposeDimension("latch_stats", "latch_class", "latch_class", Likeable: true),
        new ComposeDimension("spinlock_stats", "spinlock_name", "spinlock_name", Likeable: true),
        new ComposeDimension("memory_clerks", "clerk_type", "clerk_type", Likeable: true),
        new ComposeDimension("plan_cache_stats", "cacheobjtype", "cacheobjtype", Likeable: true),
        new ComposeDimension("plan_cache_stats", "objtype", "objtype", Likeable: true),

        new ComposeDimension("database_size_stats", "database_name", "database_name", Likeable: true),
        new ComposeDimension("database_size_stats", "file_name", "file_name", Likeable: true),
        new ComposeDimension("database_size_stats", "file_type_desc", "file_type_desc", Likeable: true),
        new ComposeDimension("database_size_stats", "recovery_model_desc", "recovery_model_desc", Likeable: true),

        new ComposeDimension("pvs_stats", "database_name", "database_name", Likeable: true),

        new ComposeDimension("plan_correction", "database_name", "database_name", Likeable: true),
        new ComposeDimension("plan_correction", "recommendation_state", "recommendation_state", Likeable: true),

        new ComposeDimension("index_object_stats", "database_name", "database_name", Likeable: true),
        new ComposeDimension("index_object_stats", "schema_name", "schema_name", Likeable: true),
        new ComposeDimension("index_object_stats", "table_name", "table_name", Likeable: true),
        new ComposeDimension("index_object_stats", "index_name", "index_name", Likeable: true),
        new ComposeDimension("index_object_stats", "index_type_desc", "index_type_desc", Likeable: true),

        new ComposeDimension("session_stats", "program_name", "program_name", Likeable: true),

        new ComposeDimension("waiting_tasks", "wait_type", "wait_type", Likeable: true, TrailingSpaceHistory: true),
        new ComposeDimension("waiting_tasks", "database_name", "database_name", Likeable: true),

        new ComposeDimension("query_snapshots", "database_name", "database_name", Likeable: true),
        new ComposeDimension("query_snapshots", "status", "status", Likeable: true),
        new ComposeDimension("query_snapshots", "wait_type", "wait_type", Likeable: true, TrailingSpaceHistory: true),
        new ComposeDimension("query_snapshots", "program_name", "program_name", Likeable: true),
        new ComposeDimension("query_snapshots", "login_name", "login_name", Likeable: true),
        new ComposeDimension("query_snapshots", "host_name", "host_name", Likeable: true),

        new ComposeDimension("blocked_process_reports", "database_name", "database_name", Likeable: true),
        new ComposeDimension("blocked_process_reports", "contentious_object", "contentious_object", Likeable: true),
        new ComposeDimension("blocked_process_reports", "lock_mode", "lock_mode", Likeable: true),

        new ComposeDimension("dmv_blocking_snapshots", "database_name", "database_name", Likeable: true),
        new ComposeDimension("dmv_blocking_snapshots", "contentious_object", "contentious_object", Likeable: true),
        new ComposeDimension("dmv_blocking_snapshots", "lock_mode", "lock_mode", Likeable: true),
        new ComposeDimension("dmv_blocking_snapshots", "blocking_status", "blocking_status", Likeable: true),

        new ComposeDimension("deadlocks", "database_name", "database_name", Likeable: true),

        new ComposeDimension("system_health_events", "event_type", "event_type", Likeable: true),

        new ComposeDimension("default_trace_events", "event_name", "event_name", Likeable: true),
        new ComposeDimension("default_trace_events", "database_name", "database_name", Likeable: true),
        new ComposeDimension("default_trace_events", "object_name", "object_name", Likeable: true),
        new ComposeDimension("default_trace_events", "login_name", "login_name", Likeable: true),

        new ComposeDimension("running_jobs", "job_name", "job_name", Likeable: true),

        new ComposeDimension("job_history", "job_name", "job_name", Likeable: true),
        new ComposeDimension("job_history", "step_name", "step_name", Likeable: true),
        new ComposeDimension("job_history", "run_status_desc", "run_status_desc", Likeable: true),
        new ComposeDimension("job_history", "category_name", "category_name", Likeable: true),

        new ComposeDimension("perfmon_stats", "object_name", "object_name", Likeable: true),
        new ComposeDimension("perfmon_stats", "counter_name", "counter_name", Likeable: true),
        new ComposeDimension("perfmon_stats", "instance_name", "instance_name", Likeable: true),

        new ComposeDimension("query_store_stats", "database_name", "database_name", Likeable: true),
        new ComposeDimension("query_store_stats", "module_name", "module_name", Likeable: true),
        new ComposeDimension("query_store_stats", "query_hash", "query_hash", Likeable: false),

        /* #991 AG health. Only the database grain carries measures — the replica-grain table is all
           state strings with nothing numeric to aggregate — so only its dimensions appear here.
           synchronization_state_desc / suspend_reason_desc are here for a specific reason, not for
           completeness: secondary_lag_seconds reads 0 (not NULL) while data movement is SUSPENDED, so
           without a way to filter on suspension a lag panel cannot tell a healthy zero from a suspended
           one — the exact misread the measure's own comment warns about. These two are the text columns
           that make that filterable (is_suspended cannot be a dimension: the compiler binds filter values
           as text, which would not match a boolean column). */
        new ComposeDimension("ag_database_replica_states", "ag_name", "ag_name", Likeable: true),
        new ComposeDimension("ag_database_replica_states", "database_name", "database_name", Likeable: true),
        new ComposeDimension("ag_database_replica_states", "replica_server_name", "replica_server_name", Likeable: true),
        new ComposeDimension("ag_database_replica_states", "synchronization_state_desc", "synchronization_state_desc", Likeable: true),
        new ComposeDimension("ag_database_replica_states", "suspend_reason_desc", "suspend_reason_desc", Likeable: true),

        /* ── PostgreSQL dimensions (#3285). Every column is a real VARCHAR payload column of its collector,
           pinned by EveryDimensionColumn_IsARealPayloadColumn. ── */
        new ComposeDimension("pg_wait_stats", "wait_event", "wait_event", Likeable: true),
        new ComposeDimension("pg_wait_stats", "wait_type", "wait_type", Likeable: true),

        new ComposeDimension("pg_io_stats", "backend_type", "backend_type", Likeable: true),
        new ComposeDimension("pg_io_stats", "object_type", "object_type", Likeable: true),
        new ComposeDimension("pg_io_stats", "context", "context", Likeable: true),

        new ComposeDimension("pg_database_stats", "database_name", "database_name", Likeable: true),

        new ComposeDimension("pg_table_bloat_stats", "database_name", "database_name", Likeable: true),
        new ComposeDimension("pg_table_bloat_stats", "schema_name", "schema_name", Likeable: true),
        new ComposeDimension("pg_table_bloat_stats", "table_name", "table_name", Likeable: true),

        new ComposeDimension("pg_index_bloat", "database_name", "database_name", Likeable: true),
        new ComposeDimension("pg_index_bloat", "schema_name", "schema_name", Likeable: true),
        new ComposeDimension("pg_index_bloat", "table_name", "table_name", Likeable: true),
        new ComposeDimension("pg_index_bloat", "index_name", "index_name", Likeable: true),

        new ComposeDimension("pg_index_usage_stats", "database_name", "database_name", Likeable: true),
        new ComposeDimension("pg_index_usage_stats", "schema_name", "schema_name", Likeable: true),
        new ComposeDimension("pg_index_usage_stats", "table_name", "table_name", Likeable: true),
        new ComposeDimension("pg_index_usage_stats", "index_name", "index_name", Likeable: true),
        new ComposeDimension("pg_index_usage_stats", "index_method", "index_method", Likeable: true),

        new ComposeDimension("pg_replication_stats", "application_name", "application_name", Likeable: true),
        new ComposeDimension("pg_replication_stats", "client_addr", "client_addr", Likeable: true),
        new ComposeDimension("pg_replication_stats", "state", "state", Likeable: true),
        new ComposeDimension("pg_replication_stats", "sync_state", "sync_state", Likeable: true),

        new ComposeDimension("pg_replication_slot_stats", "slot_name", "slot_name", Likeable: true),
        new ComposeDimension("pg_replication_slot_stats", "slot_type", "slot_type", Likeable: true),
        new ComposeDimension("pg_replication_slot_stats", "database_name", "database_name", Likeable: true),
        new ComposeDimension("pg_replication_slot_stats", "wal_status", "wal_status", Likeable: true),

        new ComposeDimension("pg_autovacuum_stats", "database_name", "database_name", Likeable: true),
        new ComposeDimension("pg_autovacuum_stats", "schema_name", "schema_name", Likeable: true),
        new ComposeDimension("pg_autovacuum_stats", "table_name", "table_name", Likeable: true),

        new ComposeDimension("pg_wraparound_stats", "database_name", "database_name", Likeable: true),

        new ComposeDimension("pg_xmin_horizon", "source", "source", Likeable: true),

        new ComposeDimension("pg_session_states", "database_name", "database_name", Likeable: true),
        new ComposeDimension("pg_session_states", "username", "username", Likeable: true),
        new ComposeDimension("pg_session_states", "application_name", "application_name", Likeable: true),
        new ComposeDimension("pg_session_states", "state", "state", Likeable: true),
        new ComposeDimension("pg_session_states", "wait_event_type", "wait_event_type", Likeable: true),
        new ComposeDimension("pg_session_states", "wait_event", "wait_event", Likeable: true),
        new ComposeDimension("pg_session_states", "backend_type", "backend_type", Likeable: true),

        new ComposeDimension("pg_lock_stats", "database_name", "database_name", Likeable: true),
        new ComposeDimension("pg_lock_stats", "lock_type", "lock_type", Likeable: true),
        new ComposeDimension("pg_lock_stats", "mode", "mode", Likeable: true),
        new ComposeDimension("pg_lock_stats", "relation_name", "relation_name", Likeable: true),

        new ComposeDimension("pg_buffer_usage", "database_name", "database_name", Likeable: true),
        new ComposeDimension("pg_buffer_usage", "relation_name", "relation_name", Likeable: true),
        new ComposeDimension("pg_buffer_usage", "relation_kind", "relation_kind", Likeable: true),

        new ComposeDimension("pg_kernel_stats", "database_name", "database_name", Likeable: true),

        new ComposeDimension("pg_predicate_stats", "database_name", "database_name", Likeable: true),
        new ComposeDimension("pg_predicate_stats", "schema_name", "schema_name", Likeable: true),
        new ComposeDimension("pg_predicate_stats", "table_name", "table_name", Likeable: true),
        new ComposeDimension("pg_predicate_stats", "column_name", "column_name", Likeable: true),
        new ComposeDimension("pg_predicate_stats", "operator", "operator", Likeable: true),

        new ComposeDimension("pg_wait_sampling", "event_type", "event_type", Likeable: true),
        new ComposeDimension("pg_wait_sampling", "event", "event", Likeable: true),
    };

    private static readonly Dictionary<(string Source, string Name), ComposeDimension> s_dimByKey =
        Dimensions.ToDictionary(d => (d.SourceTable, d.Name));

    /// <summary>
    /// The universal <c>server</c> dimension name. <c>server_name</c> is a prefix column on EVERY collector
    /// table, so server is filterable + group-by-able on every measure (the fleet / multi-server axis, Erik's
    /// Decision 1 + acceptance Flow B). It is a virtual dimension — allowed for every measure without appearing
    /// in each one's <see cref="ComposeMeasure.AllowedDimensions"/> — resolved by <see cref="Dimension"/> for
    /// any source and validated as always-allowed by <see cref="ComposeSpec"/>.
    /// </summary>
    public const string ServerDimensionName = "server";

    /// <summary>The virtual <c>server</c> dimension for a source (server_name; exact-match only, not LIKE-able).</summary>
    public static ComposeDimension ServerDimension(string source) =>
        new(source, ServerDimensionName, "server_name", Likeable: false);

    /// <summary>The dimension for (<paramref name="source"/>, <paramref name="name"/>), or null. The universal
    /// <c>server</c> dimension resolves for any known source.</summary>
    public static ComposeDimension? Dimension(string source, string name)
    {
        if (string.Equals(name, ServerDimensionName, StringComparison.Ordinal))
        {
            return IsKnownSource(source) ? ServerDimension(source) : null;
        }

        return s_dimByKey.TryGetValue((source, name), out var d) ? d : null;
    }

    /* ─────────────────────────── measures ─────────────────────────── */

    private static readonly ComposeAggregate[] CumulativeAggs = { ComposeAggregate.Sum, ComposeAggregate.Avg, ComposeAggregate.Min, ComposeAggregate.Max };
    private static readonly ComposeAggregate[] GaugeAggs = { ComposeAggregate.Avg, ComposeAggregate.Min, ComposeAggregate.Max };
    private static readonly ComposeAggregate[] PerEventAggs = { ComposeAggregate.Count, ComposeAggregate.Sum, ComposeAggregate.Avg, ComposeAggregate.Min, ComposeAggregate.Max, ComposeAggregate.PercentileCont };
    private static readonly ComposeAggregate[] NoAggs = Array.Empty<ComposeAggregate>();
    /* Pure event-count tables (deadlocks, system_health) carry no numeric per-event column worth aggregating —
       only COUNT(*) is meaningful. Their measure names a real (non-numeric) column to satisfy the schema pin;
       the compiler's COUNT path never reads it. */
    private static readonly ComposeAggregate[] CountOnlyAggs = { ComposeAggregate.Count };

    private const string CatWaits = "Waits";
    private const string CatCpu = "CPU";
    private const string CatProcedures = "Procedures";
    private const string CatQueries = "Queries";
    private const string CatFileIo = "File I/O";
    private const string CatLongQueries = "Long Queries";
    /* ── B3 categories ── */
    private const string CatLatch = "Latches & Spinlocks";
    private const string CatScheduler = "CPU Scheduler";
    private const string CatPlanCache = "Plan Cache";
    private const string CatMemory = "Memory";
    private const string CatTempdb = "TempDB";
    private const string CatDatabaseSize = "Database Size";
    private const string CatIndexes = "Indexes & Objects";
    private const string CatSessions = "Sessions";
    private const string CatBlocking = "Blocking & Deadlocks";
    private const string CatSystemHealth = "System Health";
    private const string CatDefaultTrace = "Default Trace";
    private const string CatJobs = "Agent Jobs";
    private const string CatPerfmon = "Perfmon Counters";
    private const string CatQueryStore = "Query Store";
    private const string CatAvailabilityGroups = "Availability Groups";
    /* ── PostgreSQL categories (#3285). PG-prefixed so the composer groups them apart from the SQL Server
       categories above; every measure below names a real PostgreSQL collector table + payload column
       (pinned by DarlingComposeTests), and its appliesTo rides the owning collector's PostgreSQL engine
       gate. ── */
    private const string CatPgWaits = "PostgreSQL Waits";
    private const string CatPgCpu = "PostgreSQL CPU";
    private const string CatPgStatements = "PostgreSQL Statements";
    private const string CatPgIo = "PostgreSQL I/O";
    private const string CatPgCheckpoints = "PostgreSQL Checkpoints & WAL";
    private const string CatPgDatabases = "PostgreSQL Databases";
    private const string CatPgBloat = "PostgreSQL Bloat";
    private const string CatPgIndexes = "PostgreSQL Indexes";
    private const string CatPgReplication = "PostgreSQL Replication";
    private const string CatPgVacuum = "PostgreSQL Autovacuum";
    private const string CatPgWraparound = "PostgreSQL Wraparound & XID";
    private const string CatPgSessions = "PostgreSQL Sessions";
    private const string CatPgLocks = "PostgreSQL Locks";
    private const string CatPgBuffers = "PostgreSQL Buffer Cache";

    private static readonly string[] WaitDims = { "wait_type" };
    private static readonly string[] ProcDims = { "database_name", "schema_name", "object_name" };
    private static readonly string[] QueryDims = { "database_name", "query_hash", "object_name", "statement" };
    private static readonly string[] FileIoDims = { "database_name", "file_name" };
    private static readonly string[] LqcDims = { "database_name", "object_name", "result" };
    private static readonly string[] NoDims = Array.Empty<string>();
    /* ── B3 per-table dimension allow-lists (server is universal, added separately) ── */
    private static readonly string[] LatchDims = { "latch_class" };
    private static readonly string[] SpinlockDims = { "spinlock_name" };
    private static readonly string[] ClerkDims = { "clerk_type" };
    private static readonly string[] PlanCacheDims = { "cacheobjtype", "objtype" };
    private static readonly string[] DbSizeDims = { "database_name", "file_name", "file_type_desc", "recovery_model_desc" };

    /* pvs_stats is per DATABASE, not per file, so it carries only the database dimension. */
    private static readonly string[] PvsDims = { "database_name" };
    private static readonly string[] IndexDims = { "database_name", "schema_name", "table_name", "index_name", "index_type_desc" };
    private static readonly string[] SessionStatsDims = { "program_name" };
    private static readonly string[] WaitingTaskDims = { "wait_type", "database_name" };
    private static readonly string[] QuerySnapshotDims = { "database_name", "status", "wait_type", "program_name", "login_name", "host_name" };
    private static readonly string[] BlockingDims = { "database_name", "contentious_object", "lock_mode" };
    private static readonly string[] DmvBlockingDims = { "database_name", "contentious_object", "lock_mode", "blocking_status" };
    private static readonly string[] DeadlockDims = { "database_name" };
    private static readonly string[] PlanCorrectionDims = { "database_name", "recommendation_state" };
    private static readonly string[] SysHealthDims = { "event_type" };
    private static readonly string[] DefaultTraceDims = { "event_name", "database_name", "object_name", "login_name" };
    private static readonly string[] RunningJobDims = { "job_name" };
    private static readonly string[] JobHistoryDims = { "job_name", "step_name", "run_status_desc", "category_name" };
    /// <summary>The note on <c>perfmon_value</c> (#7565); the validator's warning names the same measure.</summary>
    internal const string PerfmonValueNote =
        "SQL Server's own number. For a /sec counter (such as Transactions/sec) it is the running total since startup and only climbs: " +
        "chart those with the ratio perfmon_value_per_second (one counter, one instance and one server per series). Fine for a point-in-time counter such as Total Server Memory (KB).";

    private static readonly string[] PerfmonDims = { "object_name", "counter_name", "instance_name" };
    private static readonly string[] QueryStoreDims = { "database_name", "module_name", "query_hash" };
    private static readonly string[] AgDatabaseDims = { "ag_name", "database_name", "replica_server_name", "synchronization_state_desc", "suspend_reason_desc" };

    /* ── PostgreSQL per-table dimension allow-lists (#3285). Every entry is a real VARCHAR payload column of
       the source (pinned by test); numeric/boolean columns are deliberately omitted because the compiler
       binds filter values as text, which would not match them - the same reason is_suspended is not an AG
       dimension. server is universal and added separately. ── */
    private static readonly string[] PgWaitDims = { "wait_event", "wait_type" };
    private static readonly string[] PgIoDims = { "backend_type", "object_type", "context" };
    private static readonly string[] PgDatabaseDims = { "database_name" };
    private static readonly string[] PgTableDims = { "database_name", "schema_name", "table_name" };
    private static readonly string[] PgIndexBloatDims = { "database_name", "schema_name", "table_name", "index_name" };
    private static readonly string[] PgIndexUsageDims = { "database_name", "schema_name", "table_name", "index_name", "index_method" };
    private static readonly string[] PgReplicationDims = { "application_name", "client_addr", "state", "sync_state" };
    private static readonly string[] PgSlotDims = { "slot_name", "slot_type", "database_name", "wal_status" };
    private static readonly string[] PgWraparoundDims = { "database_name" };
    private static readonly string[] PgXminDims = { "source" };
    private static readonly string[] PgSessionDims = { "database_name", "username", "application_name", "state", "wait_event_type", "wait_event", "backend_type" };
    private static readonly string[] PgLockDims = { "database_name", "lock_type", "mode", "relation_name" };
    private static readonly string[] PgBufferDims = { "database_name", "relation_name", "relation_kind" };
    private static readonly string[] PgKernelDims = { "database_name" };
    private static readonly string[] PgPredicateDims = { "database_name", "schema_name", "table_name", "column_name", "operator" };
    private static readonly string[] PgWaitSamplingDims = { "event_type", "event" };

    /// <summary>The catalog. Every measure's SourceTable is a real collector; every Column/DeltaColumn is a
    /// real payload column of that collector (pinned by test).</summary>
    public static readonly IReadOnlyList<ComposeMeasure> Measures = new[]
    {
        /* ── wait_stats (server-grain; dimension wait_type) — Cumulative + Delta + Ratio ── */
        new ComposeMeasure
        {
            Key = "wait_time_ms", DisplayName = "Wait time", Category = CatWaits, SourceTable = "wait_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "wait_time_ms", DeltaColumn = "delta_wait_time_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = WaitDims,
        },
        new ComposeMeasure
        {
            Key = "wait_time_delta_ms", DisplayName = "Wait time (per-sample delta)", Category = CatWaits, SourceTable = "wait_stats",
            Archetype = MeasureArchetype.Delta, Column = "delta_wait_time_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = WaitDims,
        },
        new ComposeMeasure
        {
            Key = "signal_wait_time_ms", DisplayName = "Signal wait time", Category = CatWaits, SourceTable = "wait_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "signal_wait_time_ms", DeltaColumn = "delta_signal_wait_time_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = WaitDims,
        },
        new ComposeMeasure
        {
            Key = "waiting_tasks", DisplayName = "Waiting tasks", Category = CatWaits, SourceTable = "wait_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "waiting_tasks_count", DeltaColumn = "delta_waiting_tasks",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = WaitDims,
        },
        new ComposeMeasure
        {
            Key = "signal_wait_pct", DisplayName = "Signal wait %", Category = CatWaits, SourceTable = "wait_stats",
            Kind = MeasureKind.Ratio, NumeratorKey = "signal_wait_time_ms", DenominatorKey = "wait_time_ms",
            NativeUnit = "ratio", DefaultUnit = "percent", UnitFamily = FamilyFraction,
            ValidAggs = NoAggs, AllowedDimensions = WaitDims,
        },

        /* ── cpu_utilization_stats (server-grain; NO dimensions) — Gauge (the grain-trap) ── */
        new ComposeMeasure
        {
            Key = "sqlserver_cpu_utilization", DisplayName = "SQL Server CPU %", Category = CatCpu, SourceTable = "cpu_utilization_stats",
            Archetype = MeasureArchetype.Gauge, Column = "sqlserver_cpu_utilization",
            NativeUnit = "percent", DefaultUnit = "percent", UnitFamily = FamilyPercent,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "other_process_cpu_utilization", DisplayName = "Other-process CPU %", Category = CatCpu, SourceTable = "cpu_utilization_stats",
            Archetype = MeasureArchetype.Gauge, Column = "other_process_cpu_utilization",
            NativeUnit = "percent", DefaultUnit = "percent", UnitFamily = FamilyPercent,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },

        /* ── procedure_stats (database + object grain) — Cumulative (µs) ── */
        new ComposeMeasure
        {
            Key = "proc_elapsed_us", DisplayName = "Procedure elapsed time", Category = CatProcedures, SourceTable = "procedure_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "total_elapsed_time", DeltaColumn = "delta_elapsed_time",
            NativeUnit = "us", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = ProcDims,
        },
        new ComposeMeasure
        {
            Key = "proc_worker_us", DisplayName = "Procedure CPU (worker) time", Category = CatProcedures, SourceTable = "procedure_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "total_worker_time", DeltaColumn = "delta_worker_time",
            NativeUnit = "us", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = ProcDims,
        },
        new ComposeMeasure
        {
            Key = "proc_executions", DisplayName = "Procedure executions", Category = CatProcedures, SourceTable = "procedure_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "execution_count", DeltaColumn = "delta_execution_count",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = ProcDims,
        },

        /* ── query_stats (database + query_hash grain; object_name via #1568 join) — Cumulative (µs) ── */
        new ComposeMeasure
        {
            Key = "query_elapsed_us", DisplayName = "Query elapsed time", Category = CatQueries, SourceTable = "query_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "total_elapsed_time", DeltaColumn = "delta_elapsed_time",
            NativeUnit = "us", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = QueryDims,
        },
        new ComposeMeasure
        {
            Key = "query_worker_us", DisplayName = "Query CPU (worker) time", Category = CatQueries, SourceTable = "query_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "total_worker_time", DeltaColumn = "delta_worker_time",
            NativeUnit = "us", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = QueryDims,
        },

        /* ── file_io_stats (database + file grain) — Cumulative (bytes + ms) ── */
        new ComposeMeasure
        {
            Key = "file_read_bytes", DisplayName = "File bytes read", Category = CatFileIo, SourceTable = "file_io_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "read_bytes", DeltaColumn = "delta_read_bytes",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = FileIoDims,
        },
        new ComposeMeasure
        {
            Key = "file_write_bytes", DisplayName = "File bytes written", Category = CatFileIo, SourceTable = "file_io_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "write_bytes", DeltaColumn = "delta_write_bytes",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = FileIoDims,
        },
        new ComposeMeasure
        {
            Key = "file_io_stall_read_ms", DisplayName = "File read stall", Category = CatFileIo, SourceTable = "file_io_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "io_stall_read_ms", DeltaColumn = "delta_stall_read_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = FileIoDims,
        },
        new ComposeMeasure
        {
            Key = "file_io_stall_write_ms", DisplayName = "File write stall", Category = CatFileIo, SourceTable = "file_io_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "io_stall_write_ms", DeltaColumn = "delta_stall_write_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = FileIoDims,
        },

        /* ── long_query_completions (per-event) — PerEvent (proves count + percentile_cont) ── */
        new ComposeMeasure
        {
            Key = "lqc_duration_us", DisplayName = "Completion duration", Category = CatLongQueries, SourceTable = "long_query_completions",
            Archetype = MeasureArchetype.PerEvent, Column = "duration_microseconds",
            NativeUnit = "us", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = PerEventAggs, AllowedDimensions = LqcDims,
        },
        new ComposeMeasure
        {
            Key = "lqc_cpu_time_us", DisplayName = "Completion CPU time", Category = CatLongQueries, SourceTable = "long_query_completions",
            Archetype = MeasureArchetype.PerEvent, Column = "cpu_time_microseconds",
            NativeUnit = "us", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = PerEventAggs, AllowedDimensions = LqcDims,
        },

        /* ═══════════════════ B3 full catalog fill (remaining collector tables) ═══════════════════ */

        /* ── latch_stats (Cumulative + delta; dim latch_class) ── */
        new ComposeMeasure
        {
            Key = "latch_wait_time_ms", DisplayName = "Latch wait time", Category = CatLatch, SourceTable = "latch_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "wait_time_ms", DeltaColumn = "delta_wait_time_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = LatchDims,
        },
        new ComposeMeasure
        {
            Key = "latch_waiting_requests", DisplayName = "Latch waiting requests", Category = CatLatch, SourceTable = "latch_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "waiting_requests_count", DeltaColumn = "delta_waiting_requests_count",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = LatchDims,
        },

        /* ── spinlock_stats (Cumulative + delta; dim spinlock_name) ── */
        new ComposeMeasure
        {
            Key = "spinlock_collisions", DisplayName = "Spinlock collisions", Category = CatLatch, SourceTable = "spinlock_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "collisions", DeltaColumn = "delta_collisions",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = SpinlockDims,
        },
        new ComposeMeasure
        {
            Key = "spinlock_spins", DisplayName = "Spinlock spins", Category = CatLatch, SourceTable = "spinlock_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "spins", DeltaColumn = "delta_spins",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = SpinlockDims,
        },
        new ComposeMeasure
        {
            Key = "spinlock_backoffs", DisplayName = "Spinlock backoffs", Category = CatLatch, SourceTable = "spinlock_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "backoffs", DeltaColumn = "delta_backoffs",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = SpinlockDims,
        },

        /* ── cpu_scheduler_stats (Gauge, server-grain) ── */
        /* #5710: a collection stored before the collector fix is split across rows that share a collection_time, each covering some of the
           schedulers. ComposeCompiler.BuildFactRelation reads this source as ONE combined row per (server, collection_time) (the shared
           CpuSchedulerCollectionSql rules), so both measures' time aggregates run over collections, not rows. */
        new ComposeMeasure
        {
            Key = "scheduler_runnable_pct", DisplayName = "Runnable-tasks %", Category = CatScheduler, SourceTable = "cpu_scheduler_stats",
            Archetype = MeasureArchetype.Gauge, Column = "runnable_percent",
            NativeUnit = "percent", DefaultUnit = "percent", UnitFamily = FamilyPercent,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "scheduler_runnable_tasks", DisplayName = "Runnable tasks", Category = CatScheduler, SourceTable = "cpu_scheduler_stats",
            Archetype = MeasureArchetype.Gauge, Column = "total_runnable_tasks_count",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },

        /* ── plan_cache_stats (Gauge; dims cacheobjtype, objtype) ── */
        new ComposeMeasure
        {
            Key = "plan_cache_total_plans", DisplayName = "Cached plans", Category = CatPlanCache, SourceTable = "plan_cache_stats",
            Archetype = MeasureArchetype.Gauge, Column = "total_plans",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = PlanCacheDims,
        },
        new ComposeMeasure
        {
            Key = "plan_cache_single_use_plans", DisplayName = "Single-use plans", Category = CatPlanCache, SourceTable = "plan_cache_stats",
            Archetype = MeasureArchetype.Gauge, Column = "single_use_plans",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = PlanCacheDims,
        },
        new ComposeMeasure
        {
            Key = "plan_cache_size_mb", DisplayName = "Plan-cache size", Category = CatPlanCache, SourceTable = "plan_cache_stats",
            Archetype = MeasureArchetype.Gauge, Column = "total_size_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = PlanCacheDims,
        },

        /* ── memory_stats (Gauge MB, server-grain) ── */
        new ComposeMeasure
        {
            Key = "mem_total_server_mb", DisplayName = "Total server memory", Category = CatMemory, SourceTable = "memory_stats",
            Archetype = MeasureArchetype.Gauge, Column = "total_server_memory_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "mem_target_server_mb", DisplayName = "Target server memory", Category = CatMemory, SourceTable = "memory_stats",
            Archetype = MeasureArchetype.Gauge, Column = "target_server_memory_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "mem_buffer_pool_mb", DisplayName = "Buffer pool", Category = CatMemory, SourceTable = "memory_stats",
            Archetype = MeasureArchetype.Gauge, Column = "buffer_pool_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "mem_available_physical_mb", DisplayName = "Available physical memory", Category = CatMemory, SourceTable = "memory_stats",
            Archetype = MeasureArchetype.Gauge, Column = "available_physical_memory_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },

        /* ── memory_clerks (Gauge; dim clerk_type) ── */
        new ComposeMeasure
        {
            Key = "clerk_memory_mb", DisplayName = "Memory-clerk allocation", Category = CatMemory, SourceTable = "memory_clerks",
            Archetype = MeasureArchetype.Gauge, Column = "memory_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = ClerkDims,
        },

        /* ── memory_grant_stats (Gauge MB + cumulative counts, server-grain) ── */
        new ComposeMeasure
        {
            Key = "grant_granted_mb", DisplayName = "Granted query memory", Category = CatMemory, SourceTable = "memory_grant_stats",
            Archetype = MeasureArchetype.Gauge, Column = "granted_memory_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "grant_used_mb", DisplayName = "Used query memory", Category = CatMemory, SourceTable = "memory_grant_stats",
            Archetype = MeasureArchetype.Gauge, Column = "used_memory_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "grant_waiters", DisplayName = "Memory-grant waiters", Category = CatMemory, SourceTable = "memory_grant_stats",
            Archetype = MeasureArchetype.Gauge, Column = "waiter_count",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "grant_timeouts", DisplayName = "Memory-grant timeouts", Category = CatMemory, SourceTable = "memory_grant_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "timeout_error_count", DeltaColumn = "timeout_error_count_delta",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = NoDims,
        },

        /* ── tempdb_stats (Gauge MB, server-grain) ── */
        new ComposeMeasure
        {
            Key = "tempdb_total_reserved_mb", DisplayName = "TempDB reserved", Category = CatTempdb, SourceTable = "tempdb_stats",
            Archetype = MeasureArchetype.Gauge, Column = "total_reserved_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "tempdb_version_store_mb", DisplayName = "TempDB version store", Category = CatTempdb, SourceTable = "tempdb_stats",
            Archetype = MeasureArchetype.Gauge, Column = "version_store_reserved_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "tempdb_user_object_mb", DisplayName = "TempDB user objects", Category = CatTempdb, SourceTable = "tempdb_stats",
            Archetype = MeasureArchetype.Gauge, Column = "user_object_reserved_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },

        /* ── database_size_stats (Gauge MB; per database/file) ── */
        new ComposeMeasure
        {
            Key = "dbsize_total_mb", DisplayName = "Database file size", Category = CatDatabaseSize, SourceTable = "database_size_stats",
            Archetype = MeasureArchetype.Gauge, Column = "total_size_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = DbSizeDims,
        },
        new ComposeMeasure
        {
            Key = "dbsize_used_mb", DisplayName = "Database space used", Category = CatDatabaseSize, SourceTable = "database_size_stats",
            Archetype = MeasureArchetype.Gauge, Column = "used_size_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = DbSizeDims,
        },
        new ComposeMeasure
        {
            Key = "dbsize_volume_free_mb", DisplayName = "Volume free space", Category = CatDatabaseSize, SourceTable = "database_size_stats",
            Archetype = MeasureArchetype.Gauge, Column = "volume_free_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Min, ValidAggs = GaugeAggs, AllowedDimensions = DbSizeDims,
        },
        new ComposeMeasure
        {
            Key = "dbsize_vlf_count", DisplayName = "VLF count", Category = CatDatabaseSize, SourceTable = "database_size_stats",
            Archetype = MeasureArchetype.Gauge, Column = "vlf_count",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = DbSizeDims,
        },

        /* ── pvs_stats (#1951 ADR persistent version store; Gauge, per database). Sizes are OFF-ROW
             versions only — MS documents persistent_version_store_size_kb as excluding in-row versions —
             so the display names say so rather than promising total version space. Max is the default time
             aggregate for the sizes, matching database_size_stats: a pressure peak inside the bucket is the
             thing worth seeing, and averaging it away is how a spike disappears at coarse grain. ── */
        new ComposeMeasure
        {
            Key = "pvs_size_mb", DisplayName = "PVS off-row size", Category = CatDatabaseSize, SourceTable = "pvs_stats",
            Archetype = MeasureArchetype.Gauge, Column = "persistent_version_store_size_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PvsDims,
        },
        new ComposeMeasure
        {
            Key = "pvs_online_index_size_mb", DisplayName = "PVS online-index version store", Category = CatDatabaseSize, SourceTable = "pvs_stats",
            Archetype = MeasureArchetype.Gauge, Column = "online_index_version_store_size_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PvsDims,
        },
        new ComposeMeasure
        {
            Key = "pvs_aborted_transaction_count", DisplayName = "PVS aborted transactions", Category = CatDatabaseSize, SourceTable = "pvs_stats",
            Archetype = MeasureArchetype.Gauge, Column = "current_aborted_transaction_count",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PvsDims,
        },

        /* ── index_object_stats (daily; sizes + usage as a current-snapshot value — no delta column exists,
             so the cumulative usage counters are exposed as gauges over the daily snapshots) ── */
        new ComposeMeasure
        {
            Key = "index_reserved_mb", DisplayName = "Index reserved size", Category = CatIndexes, SourceTable = "index_object_stats",
            Archetype = MeasureArchetype.Gauge, Column = "reserved_mb",
            NativeUnit = "mb", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = IndexDims,
        },
        new ComposeMeasure
        {
            Key = "index_total_rows", DisplayName = "Index/table rows", Category = CatIndexes, SourceTable = "index_object_stats",
            Archetype = MeasureArchetype.Gauge, Column = "total_rows",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = IndexDims,
        },
        new ComposeMeasure
        {
            Key = "index_user_seeks", DisplayName = "Index seeks (cumulative)", Category = CatIndexes, SourceTable = "index_object_stats",
            Archetype = MeasureArchetype.Gauge, Column = "user_seeks",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = IndexDims,
        },
        new ComposeMeasure
        {
            Key = "index_user_updates", DisplayName = "Index updates (cumulative)", Category = CatIndexes, SourceTable = "index_object_stats",
            Archetype = MeasureArchetype.Gauge, Column = "user_updates",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = IndexDims,
        },

        /* ── session_stats (per application; point-in-time connection counts) ── */
        new ComposeMeasure
        {
            Key = "session_connection_count", DisplayName = "Connections", Category = CatSessions, SourceTable = "session_stats",
            Archetype = MeasureArchetype.Gauge, Column = "connection_count",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = SessionStatsDims,
        },
        new ComposeMeasure
        {
            Key = "session_running_count", DisplayName = "Running sessions", Category = CatSessions, SourceTable = "session_stats",
            Archetype = MeasureArchetype.Gauge, Column = "running_count",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = SessionStatsDims,
        },

        /* ── session_summary_stats (server-wide session gauges) ── */
        new ComposeMeasure
        {
            Key = "sessum_total_sessions", DisplayName = "Total sessions", Category = CatSessions, SourceTable = "session_summary_stats",
            Archetype = MeasureArchetype.Gauge, Column = "total_sessions",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "sessum_idle_over_30min", DisplayName = "Idle sessions (>30 min)", Category = CatSessions, SourceTable = "session_summary_stats",
            Archetype = MeasureArchetype.Gauge, Column = "idle_sessions_over_30min",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },

        /* ── waiting_tasks (point-in-time current waits) ── */
        new ComposeMeasure
        {
            Key = "waiting_task_duration_ms", DisplayName = "Current wait duration", Category = CatWaits, SourceTable = "waiting_tasks",
            Archetype = MeasureArchetype.Gauge, Column = "wait_duration_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = WaitingTaskDims,
        },

        /* ── query_snapshots (point-in-time running requests) ── */
        new ComposeMeasure
        {
            Key = "snapshot_cpu_time_ms", DisplayName = "Active query CPU time", Category = CatQueries, SourceTable = "query_snapshots",
            Archetype = MeasureArchetype.Gauge, Column = "cpu_time_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = QuerySnapshotDims,
        },
        new ComposeMeasure
        {
            Key = "snapshot_elapsed_ms", DisplayName = "Active query elapsed time", Category = CatQueries, SourceTable = "query_snapshots",
            Archetype = MeasureArchetype.Gauge, Column = "total_elapsed_time_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = QuerySnapshotDims,
        },
        new ComposeMeasure
        {
            Key = "snapshot_granted_memory_gb", DisplayName = "Active query granted memory", Category = CatQueries, SourceTable = "query_snapshots",
            Archetype = MeasureArchetype.Gauge, Column = "granted_query_memory_gb",
            NativeUnit = "gb", DefaultUnit = "gb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = QuerySnapshotDims,
        },

        /* ── blocked_process_reports (per-event; wait_time_ms is the per-event value) ── */
        new ComposeMeasure
        {
            Key = "bpr_wait_time_ms", DisplayName = "Blocked-process report", Category = CatBlocking, SourceTable = "blocked_process_reports",
            Archetype = MeasureArchetype.PerEvent, Column = "wait_time_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Count, ValidAggs = PerEventAggs, AllowedDimensions = BlockingDims,
        },

        /* ── dmv_blocking_snapshots (per-event; wait_time_ms) ── */
        new ComposeMeasure
        {
            Key = "dmvblock_wait_time_ms", DisplayName = "DMV blocking snapshot", Category = CatBlocking, SourceTable = "dmv_blocking_snapshots",
            Archetype = MeasureArchetype.PerEvent, Column = "wait_time_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Count, ValidAggs = PerEventAggs, AllowedDimensions = DmvBlockingDims,
        },

        /* ── deadlocks (per-event, count-only — no numeric per-event column) ── */
        new ComposeMeasure
        {
            Key = "deadlock_count", DisplayName = "Deadlocks", Category = CatBlocking, SourceTable = "deadlocks",
            Archetype = MeasureArchetype.PerEvent, Column = "deadlock_time",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Count, ValidAggs = CountOnlyAggs, AllowedDimensions = DeadlockDims,
        },

        /* ── plan_correction (#2028, per-event, count-only — no numeric per-event column worth charting).
           HONESTY NOTE: the collector snapshots sys.dm_db_tuning_recommendations on a schedule, so a
           long-lived recommendation lands one row PER CAPTURE — this counts captures (APC activity
           observed), not distinct recommendations, and the recommendation_state dimension is what makes
           it useful (Active vs Success vs Reverted over time). Enablement-only rows (a database with
           nothing to recommend) are included; they carry a NULL recommendation_state and group apart. */
        new ComposeMeasure
        {
            Key = "plan_correction_captures", DisplayName = "APC recommendation captures", Category = CatQueries, SourceTable = "plan_correction",
            Archetype = MeasureArchetype.PerEvent, Column = "recommendation_state",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Count, ValidAggs = CountOnlyAggs, AllowedDimensions = PlanCorrectionDims,
        },

        /* ── system_health_events (per-event, count-only) ── */
        new ComposeMeasure
        {
            Key = "syshealth_event_count", DisplayName = "system_health events", Category = CatSystemHealth, SourceTable = "system_health_events",
            Archetype = MeasureArchetype.PerEvent, Column = "event_time",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Count, ValidAggs = CountOnlyAggs, AllowedDimensions = SysHealthDims,
        },

        /* ── default_trace_events (per-event; duration_us is the per-event value) ── */
        new ComposeMeasure
        {
            Key = "deftrace_duration_us", DisplayName = "Default-trace event", Category = CatDefaultTrace, SourceTable = "default_trace_events",
            Archetype = MeasureArchetype.PerEvent, Column = "duration_us",
            NativeUnit = "us", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Count, ValidAggs = PerEventAggs, AllowedDimensions = DefaultTraceDims,
        },

        /* ── running_jobs (point-in-time current run duration; dim job_name) ── */
        new ComposeMeasure
        {
            Key = "runningjob_current_duration_s", DisplayName = "Running-job duration", Category = CatJobs, SourceTable = "running_jobs",
            Archetype = MeasureArchetype.Gauge, Column = "current_duration_seconds",
            NativeUnit = "s", DefaultUnit = "s", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = RunningJobDims,
        },

        /* ── job_history (per job-run; run_duration_seconds is the per-event value) ── */
        new ComposeMeasure
        {
            Key = "jobhistory_run_duration_s", DisplayName = "Job run", Category = CatJobs, SourceTable = "job_history",
            Archetype = MeasureArchetype.PerEvent, Column = "run_duration_seconds",
            NativeUnit = "s", DefaultUnit = "s", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Count, ValidAggs = PerEventAggs, AllowedDimensions = JobHistoryDims,
        },

        /* ── perfmon_stats (EAV: the counter value; the unit VARIES per counter, so it is tagged 'count' as an
             honest placeholder, and the user picks the counter via counter_name). Two measures on the stored values (#7565 adds the per-second ratio below), one per stored
             number, and the row's stored cntr_type (V132, #3653 A7) decides which is meaningful for the counter
             picked: a GAUGE (Total Server Memory (KB)) is perfmon_value — since V132 the collector writes no
             delta for it, so perfmon_value_delta over a gauge aggregates only NULLs and comes back empty rather
             than inventing activity; a RATE (Batch Requests/sec) is perfmon_value_delta — its perfmon_value is
             the cumulative count, as it always was. No cntr_type row guard is compiled here, on purpose: for
             rows written since the rung the write path already makes it redundant (the gauge's delta IS NULL),
             and for rows written before it the type is NULL on gauge and rate alike, so no row-level predicate
             on the column can separate them — a guard would be dead text under both populations. The
             MeasuredDeltaFilter on the delta measure (#3695) is unaffected: a gauge row's NULL interval passes
             IS DISTINCT FROM 0 and its NULL delta adds nothing. ── */
        new ComposeMeasure
        {
            Key = "perfmon_value", DisplayName = "Perfmon counter value (running total)", Category = CatPerfmon, SourceTable = "perfmon_stats",
            Archetype = MeasureArchetype.Gauge, Column = "cntr_value",
            Note = PerfmonValueNote,
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = PerfmonDims,
        },
        new ComposeMeasure
        {
            Key = "perfmon_value_delta", DisplayName = "Perfmon counter (count per sample interval, not a rate)", Category = CatPerfmon, SourceTable = "perfmon_stats",
            Archetype = MeasureArchetype.Delta, Column = "delta_cntr_value",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = PerfmonDims,
        },
        /* #7565: the per-second rate of a cumulative counter. perfmon_stats stores, beside each row's delta, the
           seconds that delta was measured over (sample_interval_seconds, 0 on a row the collector could not
           difference), so SUM(delta) / SUM(interval) is the rate across the window, exact for any bucket width and
           indifferent to a restart marker row (0 / 0 adds nothing). It is a ratio, so it takes no aggregate. */
        new ComposeMeasure
        {
            Key = "perfmon_interval_s", DisplayName = "Perfmon sample interval (seconds)", Category = CatPerfmon, SourceTable = "perfmon_stats",
            Archetype = MeasureArchetype.Delta, Column = "sample_interval_seconds",
            NativeUnit = "s", DefaultUnit = "s", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = PerfmonDims,
        },
        new ComposeMeasure
        {
            Key = "perfmon_value_per_second", DisplayName = "Perfmon counter (per second)", Category = CatPerfmon, SourceTable = "perfmon_stats",
            Kind = MeasureKind.Ratio, NumeratorKey = "perfmon_value_delta", DenominatorKey = "perfmon_interval_s",
            Note = "Rate of a /sec counter: the change in the counter over the seconds between collections. Exact only for one counter, one instance and one server per series: filter or group by counter_name, instance_name and server, or the validator refuses the panel. Empty for a point-in-time counter.",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            ValidAggs = NoAggs, AllowedDimensions = PerfmonDims,
        },

        /* ── query_store_stats. execution_count is a per-interval count (SUM over the window = total executions);
             max_duration/max_cpu are per-interval maxima (MAX over the window = the window peak). The
             pre-aggregated AVG columns (avg_duration_us / avg_cpu_time_us) are NOT summable — a plain avg-of-avgs
             over-weights sparse intervals (design §2) — but their correct execution-WEIGHTED average across
             intervals now ships as a Weighted ratio (SUM(avg * execution_count) / SUM(execution_count)), the
             product-sum form MeasureRatioMode.Weighted was added for. ── */
        new ComposeMeasure
        {
            Key = "qs_executions", DisplayName = "Query Store executions", Category = CatQueryStore, SourceTable = "query_store_stats",
            Archetype = MeasureArchetype.Delta, Column = "execution_count",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = QueryStoreDims,
        },
        new ComposeMeasure
        {
            Key = "qs_max_duration_us", DisplayName = "Query Store peak duration", Category = CatQueryStore, SourceTable = "query_store_stats",
            Archetype = MeasureArchetype.Gauge, Column = "max_duration_us",
            NativeUnit = "us", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = QueryStoreDims,
        },
        new ComposeMeasure
        {
            Key = "qs_max_cpu_us", DisplayName = "Query Store peak CPU time", Category = CatQueryStore, SourceTable = "query_store_stats",
            Archetype = MeasureArchetype.Gauge, Column = "max_cpu_time_us",
            NativeUnit = "us", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = QueryStoreDims,
        },
        /* The execution-weighted averages of the pre-aggregated per-interval averages (see the Weighted note
           above): SUM(avg_duration_us * execution_count) / SUM(execution_count), the correct mean per execution
           across the window — not an avg-of-avgs. Ratio measures, so ValidAggs is empty (a ratio's aggregation
           is fixed). */
        new ComposeMeasure
        {
            Key = "qs_avg_duration_us", DisplayName = "Query Store avg duration / execution", Category = CatQueryStore, SourceTable = "query_store_stats",
            Kind = MeasureKind.Ratio, RatioMode = MeasureRatioMode.Weighted,
            WeightedValueColumn = "avg_duration_us", WeightColumn = "execution_count",
            NativeUnit = "us", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            ValidAggs = NoAggs, AllowedDimensions = QueryStoreDims,
        },
        new ComposeMeasure
        {
            Key = "qs_avg_cpu_us", DisplayName = "Query Store avg CPU / execution", Category = CatQueryStore, SourceTable = "query_store_stats",
            Kind = MeasureKind.Ratio, RatioMode = MeasureRatioMode.Weighted,
            WeightedValueColumn = "avg_cpu_time_us", WeightColumn = "execution_count",
            NativeUnit = "us", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            ValidAggs = NoAggs, AllowedDimensions = QueryStoreDims,
        },
        /* TOTAL consumption over the window (#2732): SUM(avg * execution_count) — the Weighted ratios'
           numerator with no denominator (MeasureRatioMode.WeightedSum), since avg * execution_count IS the
           interval's total. This is what "what consumed the most CPU" ranks by — a per-execution average
           would rank a query that ran once at 30s over one that burned an hour at 200ms a call. Default
           unit 's' rather than 'ms': a window total across a whole store runs to seconds-to-hours. */
        new ComposeMeasure
        {
            Key = "qs_total_duration_us", DisplayName = "Query Store total duration", Category = CatQueryStore, SourceTable = "query_store_stats",
            Kind = MeasureKind.Ratio, RatioMode = MeasureRatioMode.WeightedSum,
            WeightedValueColumn = "avg_duration_us", WeightColumn = "execution_count",
            NativeUnit = "us", DefaultUnit = "s", UnitFamily = FamilyDuration,
            ValidAggs = NoAggs, AllowedDimensions = QueryStoreDims,
        },
        new ComposeMeasure
        {
            Key = "qs_total_cpu_us", DisplayName = "Query Store total CPU time", Category = CatQueryStore, SourceTable = "query_store_stats",
            Kind = MeasureKind.Ratio, RatioMode = MeasureRatioMode.WeightedSum,
            WeightedValueColumn = "avg_cpu_time_us", WeightColumn = "execution_count",
            NativeUnit = "us", DefaultUnit = "s", UnitFamily = FamilyDuration,
            ValidAggs = NoAggs, AllowedDimensions = QueryStoreDims,
        },

        /* ── ag_database_replica_states (#991). Every one is a Gauge: the DMV recomputes queue depth, rate
             and lag from the CURRENT backlog each read, so none is a counter with a delta — SUM over a
             window would be a category error, exactly the trap the cpu_utilization gauge documents. The
             queues default to Max (the worst backlog in the bucket is the signal), the rates to Avg
             (sustained throughput), and lag to Max (the worst lag is what an RPO conversation is about).

             The two rates are KB/SECOND but the catalog has no per-second family, so they ride the bytes
             family — correct under conversion, since kb/s → mb/s scales by the same factor — with the
             per-second nature stated in the display name rather than implied by a unit the picker would
             render as a plain size.

             SUSPENSION is the trap under all of these, and it does NOT hit them the same way. Measured on a
             live 2022 AG: secondary_lag_seconds ACCRUES while suspended (the docs claim it reads 0 — either
             way a lag panel is safe, it can only over-report), but every other measure here goes STALE.
             log_send_queue_size reads NULL, redo_queue_size FREEZES at its last value, and — the sharp one —
             ag_est_redo_drain_min is queue ÷ rate with both frozen, so it holds a small, static, reassuring
             number (0.0144 min, flat across a 45 s suspension) when the true answer is "never, movement is
             stopped". So a suspended replica can make a drain or queue panel look HEALTHIER than reality,
             never worse. That is why the two state columns are dimensions rather than just documented:
             filter to synchronization_state_desc <> 'NOT SYNCHRONIZING', or group by suspend_reason_desc,
             before trusting any panel on this source to say something has recovered. ── */
        new ComposeMeasure
        {
            Key = "ag_log_send_queue", DisplayName = "AG log send queue", Category = CatAvailabilityGroups, SourceTable = "ag_database_replica_states",
            Archetype = MeasureArchetype.Gauge, Column = "log_send_queue_size",
            NativeUnit = "kb", DefaultUnit = "kb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = AgDatabaseDims,
        },
        new ComposeMeasure
        {
            Key = "ag_redo_queue", DisplayName = "AG redo queue", Category = CatAvailabilityGroups, SourceTable = "ag_database_replica_states",
            Archetype = MeasureArchetype.Gauge, Column = "redo_queue_size",
            NativeUnit = "kb", DefaultUnit = "kb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = AgDatabaseDims,
        },
        new ComposeMeasure
        {
            Key = "ag_log_send_rate", DisplayName = "AG log send rate (per second)", Category = CatAvailabilityGroups, SourceTable = "ag_database_replica_states",
            Archetype = MeasureArchetype.Gauge, Column = "log_send_rate",
            NativeUnit = "kb", DefaultUnit = "kb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = AgDatabaseDims,
        },
        new ComposeMeasure
        {
            Key = "ag_redo_rate", DisplayName = "AG redo rate (per second)", Category = CatAvailabilityGroups, SourceTable = "ag_database_replica_states",
            Archetype = MeasureArchetype.Gauge, Column = "redo_rate",
            NativeUnit = "kb", DefaultUnit = "kb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = AgDatabaseDims,
        },
        new ComposeMeasure
        {
            Key = "ag_secondary_lag", DisplayName = "AG secondary lag", Category = CatAvailabilityGroups, SourceTable = "ag_database_replica_states",
            Archetype = MeasureArchetype.Gauge, Column = "secondary_lag_seconds",
            NativeUnit = "s", DefaultUnit = "s", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = AgDatabaseDims,
        },

        /* The two drain-time ESTIMATES (#991 addendum). Computed server-side per row, at the sample's own
           instant, rather than composed here as a queue/rate ratio — and that is the whole point: a ratio
           of two window AGGREGATES (avg queue ÷ avg rate) is not the average of the per-sample ratios, and
           the two diverge badly exactly when rates swing, which is when anyone is looking. Storing the
           per-row ratio and averaging THAT is the honest read. NULL where no rate exists (idle, suspended,
           caught up); NULL is never coerced to 0, which would read as "drains instantly". */
        new ComposeMeasure
        {
            Key = "ag_est_redo_drain_min", DisplayName = "AG estimated redo drain time", Category = CatAvailabilityGroups, SourceTable = "ag_database_replica_states",
            Archetype = MeasureArchetype.Gauge, Column = "est_redo_completion_time_min",
            NativeUnit = "min", DefaultUnit = "min", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = AgDatabaseDims,
        },
        new ComposeMeasure
        {
            Key = "ag_est_send_drain_min", DisplayName = "AG estimated send drain time", Category = CatAvailabilityGroups, SourceTable = "ag_database_replica_states",
            Archetype = MeasureArchetype.Gauge, Column = "est_send_drain_time_min",
            NativeUnit = "min", DefaultUnit = "min", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = AgDatabaseDims,
        },

        /* ═══════════ Same-source ratios (design §2c) — the bread-and-butter derived metrics ═══════════ */
        /* Supporting execution-count scalars the "average per execution" ratios divide by (query_stats had no
           executions measure; procedure_stats already exposes proc_executions). */
        new ComposeMeasure
        {
            Key = "query_executions", DisplayName = "Query executions", Category = CatQueries, SourceTable = "query_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "execution_count", DeltaColumn = "delta_execution_count",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = QueryDims,
        },
        new ComposeMeasure
        {
            Key = "file_reads", DisplayName = "File reads", Category = CatFileIo, SourceTable = "file_io_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "num_of_reads", DeltaColumn = "delta_reads",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = FileIoDims,
        },

        /* Average duration PER EXECUTION — the classic query/proc metric, and the correct (execution-weighted)
           form of "avg elapsed": SUM(delta_elapsed) / SUM(delta_executions), NOT an avg-of-per-sample-avgs. */
        new ComposeMeasure
        {
            Key = "query_avg_elapsed_us", DisplayName = "Query avg duration / execution", Category = CatQueries, SourceTable = "query_stats",
            Kind = MeasureKind.Ratio, NumeratorKey = "query_elapsed_us", DenominatorKey = "query_executions",
            NativeUnit = "us", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            ValidAggs = NoAggs, AllowedDimensions = QueryDims,
        },
        new ComposeMeasure
        {
            Key = "query_avg_cpu_us", DisplayName = "Query avg CPU / execution", Category = CatQueries, SourceTable = "query_stats",
            Kind = MeasureKind.Ratio, NumeratorKey = "query_worker_us", DenominatorKey = "query_executions",
            NativeUnit = "us", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            ValidAggs = NoAggs, AllowedDimensions = QueryDims,
        },
        new ComposeMeasure
        {
            Key = "proc_avg_elapsed_us", DisplayName = "Procedure avg duration / execution", Category = CatProcedures, SourceTable = "procedure_stats",
            Kind = MeasureKind.Ratio, NumeratorKey = "proc_elapsed_us", DenominatorKey = "proc_executions",
            NativeUnit = "us", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            ValidAggs = NoAggs, AllowedDimensions = ProcDims,
        },
        new ComposeMeasure
        {
            Key = "proc_avg_cpu_us", DisplayName = "Procedure avg CPU / execution", Category = CatProcedures, SourceTable = "procedure_stats",
            Kind = MeasureKind.Ratio, NumeratorKey = "proc_worker_us", DenominatorKey = "proc_executions",
            NativeUnit = "us", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            ValidAggs = NoAggs, AllowedDimensions = ProcDims,
        },

        /* Latch average wait per waiting request (ms/request) and file average read latency (ms/read). */
        new ComposeMeasure
        {
            Key = "latch_avg_wait_ms", DisplayName = "Latch avg wait / request", Category = CatLatch, SourceTable = "latch_stats",
            Kind = MeasureKind.Ratio, NumeratorKey = "latch_wait_time_ms", DenominatorKey = "latch_waiting_requests",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            ValidAggs = NoAggs, AllowedDimensions = LatchDims,
        },
        new ComposeMeasure
        {
            Key = "file_avg_read_latency_ms", DisplayName = "File avg read latency", Category = CatFileIo, SourceTable = "file_io_stats",
            Kind = MeasureKind.Ratio, NumeratorKey = "file_io_stall_read_ms", DenominatorKey = "file_reads",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            ValidAggs = NoAggs, AllowedDimensions = FileIoDims,
        },

        /* ══════════ Gauge-operand ratios (AVG/NULLIF(AVG)) — a ratio of two point-in-time readings, shown as a
             percent (native 'ratio' × 100). Both operands are gauges on the same source (RatioMode = Avg). ══════════ */
        new ComposeMeasure
        {
            Key = "grant_used_pct", DisplayName = "Query-memory grant used %", Category = CatMemory, SourceTable = "memory_grant_stats",
            Kind = MeasureKind.Ratio, RatioMode = MeasureRatioMode.Avg, NumeratorKey = "grant_used_mb", DenominatorKey = "grant_granted_mb",
            NativeUnit = "ratio", DefaultUnit = "percent", UnitFamily = FamilyFraction,
            ValidAggs = NoAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "single_use_plan_pct", DisplayName = "Single-use plans %", Category = CatPlanCache, SourceTable = "plan_cache_stats",
            Kind = MeasureKind.Ratio, RatioMode = MeasureRatioMode.Avg, NumeratorKey = "plan_cache_single_use_plans", DenominatorKey = "plan_cache_total_plans",
            NativeUnit = "ratio", DefaultUnit = "percent", UnitFamily = FamilyFraction,
            ValidAggs = NoAggs, AllowedDimensions = PlanCacheDims,
        },

        /* ═══════════════════ PostgreSQL measures (#3285 custom alerting / notebooks) ═══════════════════

           These name PostgreSQL collector tables, so their appliesTo rides the owning collector's PostgreSQL
           engine gate (CollectorCatalog.AppliesTo, which EngineMatches to PostgreSQL and never SQL Server) and
           they surface only for PostgreSQL/Aurora targets. Two facts about the PG collectors shape the archetypes:

             - Only pg_wait_stats and pg_statement_stats store paired delta_* columns, so those are the only
               PostgreSQL Cumulative measures. Every other PG counter is stored raw (no per-interval delta), and
               PG sources have no CAGG rollup (ComposeSourceRouter is SQL-only), so the raw route is all there is.

             - A raw cumulative counter with no delta column is exposed as a Gauge with DefaultTimeAgg = Max and
               a "(cumulative)" display name - the exact pattern index_object_stats' user_seeks/user_updates
               already use above. Never SUM (Gauges_AreNeverSummable), so the grain-trap cannot fire; MAX over a
               bucket reads the latest cumulative value. Genuine point-in-time readings (lag, queue depth, sizes,
               bloat estimates, session counts, xid ages, saturation percentages) are ordinary Gauges. */

        /* ── pg_wait_stats (Aurora; aurora_stat_system_waits) - Cumulative, delta-backed ── */
        new ComposeMeasure
        {
            Key = "pg_wait_time_us", DisplayName = "Wait time", Category = CatPgWaits, SourceTable = "pg_wait_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "wait_time_us", DeltaColumn = "delta_wait_time_us",
            NativeUnit = "us", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = PgWaitDims,
        },
        new ComposeMeasure
        {
            Key = "pg_waits", DisplayName = "Waits", Category = CatPgWaits, SourceTable = "pg_wait_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "waits", DeltaColumn = "delta_waits",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = PgWaitDims,
        },

        /* ── pg_statement_stats (pg_stat_statements / aurora_stat_statements) - Cumulative, delta-backed.
             Server-grain: the natural per-statement grain is queryid, a bigint, and the compiler binds filter
             values as text, so no dimension is offered rather than one that cannot match. ── */
        new ComposeMeasure
        {
            Key = "pg_stmt_exec_time_ms", DisplayName = "Statement execution time", Category = CatPgStatements, SourceTable = "pg_statement_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "total_exec_time_ms", DeltaColumn = "delta_total_exec_time_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "pg_stmt_calls", DisplayName = "Statement calls", Category = CatPgStatements, SourceTable = "pg_statement_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "calls", DeltaColumn = "delta_calls",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "pg_stmt_rows", DisplayName = "Statement rows", Category = CatPgStatements, SourceTable = "pg_statement_stats",
            Archetype = MeasureArchetype.Cumulative, Column = "rows_returned", DeltaColumn = "delta_rows",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Sum, ValidAggs = CumulativeAggs, AllowedDimensions = NoDims,
        },

        /* ── pg_cpu_utilization (Aurora; RDS Performance Insights) - Gauge, server-grain. acu_utilization_percent
             is the honest saturation measure (100% = the configured ACU ceiling is reached); cpu_percent is
             percent of currently-allocated capacity and is attribution-only. Both are legitimately NULL on
             non-serverless/self-hosted PG. ── */
        new ComposeMeasure
        {
            Key = "pg_acu_utilization_pct", DisplayName = "ACU utilization %", Category = CatPgCpu, SourceTable = "pg_cpu_utilization",
            Archetype = MeasureArchetype.Gauge, Column = "acu_utilization_percent",
            NativeUnit = "percent", DefaultUnit = "percent", UnitFamily = FamilyPercent,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "pg_cpu_pct", DisplayName = "CPU % of allocated capacity (attribution only)", Category = CatPgCpu, SourceTable = "pg_cpu_utilization",
            Archetype = MeasureArchetype.Gauge, Column = "cpu_percent",
            NativeUnit = "percent", DefaultUnit = "percent", UnitFamily = FamilyPercent,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "pg_serverless_capacity_acu", DisplayName = "Serverless capacity (ACU)", Category = CatPgCpu, SourceTable = "pg_cpu_utilization",
            Archetype = MeasureArchetype.Gauge, Column = "serverless_capacity_acu",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "pg_max_configured_acu", DisplayName = "Max configured capacity (ACU)", Category = CatPgCpu, SourceTable = "pg_cpu_utilization",
            Archetype = MeasureArchetype.Gauge, Column = "max_configured_acu",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },

        /* ── pg_io_stats (pg_stat_io, PG16+) - raw cumulative counters exposed as Max/(cumulative) gauges ── */
        new ComposeMeasure
        {
            Key = "pg_io_reads", DisplayName = "I/O reads (cumulative)", Category = CatPgIo, SourceTable = "pg_io_stats",
            Archetype = MeasureArchetype.Gauge, Column = "reads",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgIoDims,
        },
        new ComposeMeasure
        {
            Key = "pg_io_writes", DisplayName = "I/O writes (cumulative)", Category = CatPgIo, SourceTable = "pg_io_stats",
            Archetype = MeasureArchetype.Gauge, Column = "writes",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgIoDims,
        },
        new ComposeMeasure
        {
            Key = "pg_io_read_bytes", DisplayName = "I/O bytes read (cumulative)", Category = CatPgIo, SourceTable = "pg_io_stats",
            Archetype = MeasureArchetype.Gauge, Column = "read_bytes",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgIoDims,
        },
        new ComposeMeasure
        {
            Key = "pg_io_write_bytes", DisplayName = "I/O bytes written (cumulative)", Category = CatPgIo, SourceTable = "pg_io_stats",
            Archetype = MeasureArchetype.Gauge, Column = "write_bytes",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgIoDims,
        },
        new ComposeMeasure
        {
            Key = "pg_io_hits", DisplayName = "Buffer hits (cumulative)", Category = CatPgIo, SourceTable = "pg_io_stats",
            Archetype = MeasureArchetype.Gauge, Column = "hits",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgIoDims,
        },
        new ComposeMeasure
        {
            Key = "pg_io_evictions", DisplayName = "Buffer evictions (cumulative)", Category = CatPgIo, SourceTable = "pg_io_stats",
            Archetype = MeasureArchetype.Gauge, Column = "evictions",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgIoDims,
        },

        /* ── pg_write_stats (pg_stat_checkpointer / pg_stat_bgwriter, PG14+) - server-grain cumulative counters ── */
        new ComposeMeasure
        {
            Key = "pg_checkpoints_timed", DisplayName = "Timed checkpoints (cumulative)", Category = CatPgCheckpoints, SourceTable = "pg_write_stats",
            Archetype = MeasureArchetype.Gauge, Column = "num_timed",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "pg_checkpoints_requested", DisplayName = "Requested checkpoints (cumulative)", Category = CatPgCheckpoints, SourceTable = "pg_write_stats",
            Archetype = MeasureArchetype.Gauge, Column = "num_requested",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "pg_checkpoint_buffers_written", DisplayName = "Checkpoint buffers written (cumulative)", Category = CatPgCheckpoints, SourceTable = "pg_write_stats",
            Archetype = MeasureArchetype.Gauge, Column = "buffers_written_checkpoint",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "pg_bgwriter_buffers_clean", DisplayName = "Background-writer buffers cleaned (cumulative)", Category = CatPgCheckpoints, SourceTable = "pg_write_stats",
            Archetype = MeasureArchetype.Gauge, Column = "buffers_clean",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },
        new ComposeMeasure
        {
            Key = "pg_buffers_alloc", DisplayName = "Buffers allocated (cumulative)", Category = CatPgCheckpoints, SourceTable = "pg_write_stats",
            Archetype = MeasureArchetype.Gauge, Column = "buffers_alloc",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },

        /* ── pg_database_stats (pg_stat_database) - per-database cumulative counters ── */
        new ComposeMeasure
        {
            Key = "pg_db_commits", DisplayName = "Transactions committed (cumulative)", Category = CatPgDatabases, SourceTable = "pg_database_stats",
            Archetype = MeasureArchetype.Gauge, Column = "xact_commit",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgDatabaseDims,
        },
        new ComposeMeasure
        {
            Key = "pg_db_rollbacks", DisplayName = "Transactions rolled back (cumulative)", Category = CatPgDatabases, SourceTable = "pg_database_stats",
            Archetype = MeasureArchetype.Gauge, Column = "xact_rollback",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgDatabaseDims,
        },
        new ComposeMeasure
        {
            Key = "pg_db_blocks_read", DisplayName = "Blocks read from disk (cumulative)", Category = CatPgDatabases, SourceTable = "pg_database_stats",
            Archetype = MeasureArchetype.Gauge, Column = "blks_read",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgDatabaseDims,
        },
        new ComposeMeasure
        {
            Key = "pg_db_blocks_hit", DisplayName = "Blocks found in cache (cumulative)", Category = CatPgDatabases, SourceTable = "pg_database_stats",
            Archetype = MeasureArchetype.Gauge, Column = "blks_hit",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgDatabaseDims,
        },
        new ComposeMeasure
        {
            Key = "pg_db_temp_bytes", DisplayName = "Temp-file bytes (cumulative)", Category = CatPgDatabases, SourceTable = "pg_database_stats",
            Archetype = MeasureArchetype.Gauge, Column = "temp_bytes",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgDatabaseDims,
        },
        new ComposeMeasure
        {
            Key = "pg_db_deadlocks", DisplayName = "Deadlocks (cumulative)", Category = CatPgDatabases, SourceTable = "pg_database_stats",
            Archetype = MeasureArchetype.Gauge, Column = "deadlocks",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgDatabaseDims,
        },
        new ComposeMeasure
        {
            Key = "pg_db_connected_backends", DisplayName = "Connected backends", Category = CatPgDatabases, SourceTable = "pg_database_stats",
            Archetype = MeasureArchetype.Gauge, Column = "numbackends", SumPerCapture = true,
            Note = "Counts every connected backend across all databases, sampled each capture: the per-database counts are added within one capture, then the aggregate runs over the captures. Present on every capture, unlike the session total, which needs a stored session row. Has no database dimension, since it is the sum across them.",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = NoDims,
        },

        /* ── pg_table_bloat_stats (statistics-based estimate; !in-recovery) - point-in-time gauges ── */
        new ComposeMeasure
        {
            Key = "pg_tbl_heap_bytes", DisplayName = "Table heap size", Category = CatPgBloat, SourceTable = "pg_table_bloat_stats",
            Archetype = MeasureArchetype.Gauge, Column = "heap_bytes",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgTableDims,
        },
        new ComposeMeasure
        {
            Key = "pg_tbl_index_bytes", DisplayName = "Table index size", Category = CatPgBloat, SourceTable = "pg_table_bloat_stats",
            Archetype = MeasureArchetype.Gauge, Column = "index_bytes",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgTableDims,
        },
        new ComposeMeasure
        {
            Key = "pg_tbl_dead_tuples", DisplayName = "Dead tuples", Category = CatPgBloat, SourceTable = "pg_table_bloat_stats",
            Archetype = MeasureArchetype.Gauge, Column = "dead_tuples",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgTableDims,
        },
        new ComposeMeasure
        {
            Key = "pg_tbl_live_tuples", DisplayName = "Live tuples", Category = CatPgBloat, SourceTable = "pg_table_bloat_stats",
            Archetype = MeasureArchetype.Gauge, Column = "live_tuples",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgTableDims,
        },
        new ComposeMeasure
        {
            Key = "pg_tbl_bloat_bytes", DisplayName = "Estimated table bloat", Category = CatPgBloat, SourceTable = "pg_table_bloat_stats",
            Archetype = MeasureArchetype.Gauge, Column = "bloat_bytes_estimate",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgTableDims,
        },
        new ComposeMeasure
        {
            Key = "pg_tbl_bloat_pct", DisplayName = "Estimated table bloat %", Category = CatPgBloat, SourceTable = "pg_table_bloat_stats",
            Archetype = MeasureArchetype.Gauge, Column = "bloat_pct_estimate",
            NativeUnit = "percent", DefaultUnit = "percent", UnitFamily = FamilyPercent,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgTableDims,
        },
        new ComposeMeasure
        {
            Key = "pg_tbl_mods_since_analyze", DisplayName = "Modifications since analyze", Category = CatPgBloat, SourceTable = "pg_table_bloat_stats",
            Archetype = MeasureArchetype.Gauge, Column = "mods_since_analyze",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgTableDims,
        },

        /* ── pg_index_bloat (pgstattuple measured; !in-recovery) - point-in-time gauges ── */
        new ComposeMeasure
        {
            Key = "pg_idx_bloat_bytes", DisplayName = "Index size", Category = CatPgBloat, SourceTable = "pg_index_bloat",
            Archetype = MeasureArchetype.Gauge, Column = "index_bytes",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgIndexBloatDims,
        },
        new ComposeMeasure
        {
            Key = "pg_idx_leaf_density", DisplayName = "Index leaf density", Category = CatPgBloat, SourceTable = "pg_index_bloat",
            Archetype = MeasureArchetype.Gauge, Column = "avg_leaf_density",
            NativeUnit = "percent", DefaultUnit = "percent", UnitFamily = FamilyPercent,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = PgIndexBloatDims,
        },
        new ComposeMeasure
        {
            Key = "pg_idx_leaf_fragmentation", DisplayName = "Index leaf fragmentation", Category = CatPgBloat, SourceTable = "pg_index_bloat",
            Archetype = MeasureArchetype.Gauge, Column = "leaf_fragmentation",
            NativeUnit = "percent", DefaultUnit = "percent", UnitFamily = FamilyPercent,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgIndexBloatDims,
        },
        new ComposeMeasure
        {
            Key = "pg_idx_est_bloat_pct", DisplayName = "Estimated index bloat %", Category = CatPgBloat, SourceTable = "pg_index_bloat",
            Archetype = MeasureArchetype.Gauge, Column = "est_bloat_pct",
            NativeUnit = "percent", DefaultUnit = "percent", UnitFamily = FamilyPercent,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgIndexBloatDims,
        },
        new ComposeMeasure
        {
            Key = "pg_idx_reclaimable_bytes", DisplayName = "Estimated reclaimable index bytes", Category = CatPgBloat, SourceTable = "pg_index_bloat",
            Archetype = MeasureArchetype.Gauge, Column = "est_reclaimable_bytes",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgIndexBloatDims,
        },

        /* ── pg_index_usage_stats (pg_stat_user_indexes; !in-recovery) - cumulative scan counters + sizes ── */
        new ComposeMeasure
        {
            Key = "pg_idxusage_scans", DisplayName = "Index scans (cumulative)", Category = CatPgIndexes, SourceTable = "pg_index_usage_stats",
            Archetype = MeasureArchetype.Gauge, Column = "index_scans",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgIndexUsageDims,
        },
        new ComposeMeasure
        {
            Key = "pg_idxusage_tuples_read", DisplayName = "Index tuples read (cumulative)", Category = CatPgIndexes, SourceTable = "pg_index_usage_stats",
            Archetype = MeasureArchetype.Gauge, Column = "tuples_read",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgIndexUsageDims,
        },
        new ComposeMeasure
        {
            Key = "pg_idxusage_index_bytes", DisplayName = "Index size", Category = CatPgIndexes, SourceTable = "pg_index_usage_stats",
            Archetype = MeasureArchetype.Gauge, Column = "index_bytes",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgIndexUsageDims,
        },
        new ComposeMeasure
        {
            Key = "pg_idxusage_table_bytes", DisplayName = "Table size", Category = CatPgIndexes, SourceTable = "pg_index_usage_stats",
            Archetype = MeasureArchetype.Gauge, Column = "table_bytes",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgIndexUsageDims,
        },

        /* ── pg_replication_stats (pg_stat_replication) - point-in-time lag gauges. Max: the worst lag in the
             bucket is the RPO signal, exactly like the AG secondary-lag gauge above. ── */
        new ComposeMeasure
        {
            Key = "pg_repl_replay_bytes_behind", DisplayName = "Replica replay bytes behind", Category = CatPgReplication, SourceTable = "pg_replication_stats",
            Archetype = MeasureArchetype.Gauge, Column = "replay_bytes_behind",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgReplicationDims,
        },
        new ComposeMeasure
        {
            Key = "pg_repl_sent_bytes_behind", DisplayName = "Replica sent bytes behind", Category = CatPgReplication, SourceTable = "pg_replication_stats",
            Archetype = MeasureArchetype.Gauge, Column = "sent_bytes_behind",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgReplicationDims,
        },
        new ComposeMeasure
        {
            Key = "pg_repl_write_lag_ms", DisplayName = "Replica write lag", Category = CatPgReplication, SourceTable = "pg_replication_stats",
            Archetype = MeasureArchetype.Gauge, Column = "write_lag_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgReplicationDims,
        },
        new ComposeMeasure
        {
            Key = "pg_repl_flush_lag_ms", DisplayName = "Replica flush lag", Category = CatPgReplication, SourceTable = "pg_replication_stats",
            Archetype = MeasureArchetype.Gauge, Column = "flush_lag_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgReplicationDims,
        },
        new ComposeMeasure
        {
            Key = "pg_repl_replay_lag_ms", DisplayName = "Replica replay lag", Category = CatPgReplication, SourceTable = "pg_replication_stats",
            Archetype = MeasureArchetype.Gauge, Column = "replay_lag_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgReplicationDims,
        },

        /* ── pg_replication_slot_stats (pg_replication_slots) - WAL-retention gauges. safe_wal_size defaults to
             Min because the least remaining headroom before the slot is lost is the signal, like volume_free_mb. ── */
        new ComposeMeasure
        {
            Key = "pg_slot_retained_wal_bytes", DisplayName = "Slot retained WAL", Category = CatPgReplication, SourceTable = "pg_replication_slot_stats",
            Archetype = MeasureArchetype.Gauge, Column = "retained_wal_bytes",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgSlotDims,
        },
        new ComposeMeasure
        {
            Key = "pg_slot_safe_wal_size_bytes", DisplayName = "Slot safe WAL headroom", Category = CatPgReplication, SourceTable = "pg_replication_slot_stats",
            Archetype = MeasureArchetype.Gauge, Column = "safe_wal_size_bytes",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Min, ValidAggs = GaugeAggs, AllowedDimensions = PgSlotDims,
        },
        new ComposeMeasure
        {
            Key = "pg_slot_xmin_age", DisplayName = "Slot xmin age", Category = CatPgReplication, SourceTable = "pg_replication_slot_stats",
            Archetype = MeasureArchetype.Gauge, Column = "xmin_age",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgSlotDims,
        },
        new ComposeMeasure
        {
            Key = "pg_slot_catalog_xmin_age", DisplayName = "Slot catalog xmin age", Category = CatPgReplication, SourceTable = "pg_replication_slot_stats",
            Archetype = MeasureArchetype.Gauge, Column = "catalog_xmin_age",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgSlotDims,
        },

        /* ── pg_autovacuum_stats (pg_stat_user_tables; !in-recovery) - vacuum backlog gauges ── */
        new ComposeMeasure
        {
            Key = "pg_av_dead_tuples", DisplayName = "Dead tuples", Category = CatPgVacuum, SourceTable = "pg_autovacuum_stats",
            Archetype = MeasureArchetype.Gauge, Column = "dead_tuples",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgTableDims,
        },
        new ComposeMeasure
        {
            Key = "pg_av_live_tuples", DisplayName = "Live tuples", Category = CatPgVacuum, SourceTable = "pg_autovacuum_stats",
            Archetype = MeasureArchetype.Gauge, Column = "live_tuples",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgTableDims,
        },
        new ComposeMeasure
        {
            Key = "pg_av_mods_since_analyze", DisplayName = "Modifications since analyze", Category = CatPgVacuum, SourceTable = "pg_autovacuum_stats",
            Archetype = MeasureArchetype.Gauge, Column = "mods_since_analyze",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgTableDims,
        },
        new ComposeMeasure
        {
            Key = "pg_av_inserts_since_vacuum", DisplayName = "Inserts since vacuum", Category = CatPgVacuum, SourceTable = "pg_autovacuum_stats",
            Archetype = MeasureArchetype.Gauge, Column = "inserts_since_vacuum",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgTableDims,
        },
        new ComposeMeasure
        {
            Key = "pg_av_total_bytes", DisplayName = "Table total size", Category = CatPgVacuum, SourceTable = "pg_autovacuum_stats",
            Archetype = MeasureArchetype.Gauge, Column = "total_bytes",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgTableDims,
        },
        new ComposeMeasure
        {
            Key = "pg_av_autovacuum_count", DisplayName = "Autovacuum runs (cumulative)", Category = CatPgVacuum, SourceTable = "pg_autovacuum_stats",
            Archetype = MeasureArchetype.Gauge, Column = "autovacuum_count",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgTableDims,
        },

        /* ── pg_wraparound_stats (pg_database freeze headroom) - LEVEL gauges (the collector stores no delta:
             an age is a distance from a wall, not a counter). xids_remaining defaults to Min - the least
             runway to a write outage is the signal. ── */
        new ComposeMeasure
        {
            Key = "pg_frozen_xid_age", DisplayName = "Frozen XID age", Category = CatPgWraparound, SourceTable = "pg_wraparound_stats",
            Archetype = MeasureArchetype.Gauge, Column = "frozen_xid_age",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgWraparoundDims,
        },
        new ComposeMeasure
        {
            Key = "pg_min_multixid_age", DisplayName = "Min MultiXact ID age", Category = CatPgWraparound, SourceTable = "pg_wraparound_stats",
            Archetype = MeasureArchetype.Gauge, Column = "min_multixid_age",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgWraparoundDims,
        },
        new ComposeMeasure
        {
            Key = "pg_pct_toward_wraparound", DisplayName = "% toward XID wraparound", Category = CatPgWraparound, SourceTable = "pg_wraparound_stats",
            Archetype = MeasureArchetype.Gauge, Column = "pct_toward_wraparound",
            NativeUnit = "percent", DefaultUnit = "percent", UnitFamily = FamilyPercent,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgWraparoundDims,
        },
        new ComposeMeasure
        {
            Key = "pg_pct_toward_emergency_vacuum", DisplayName = "% toward emergency vacuum", Category = CatPgWraparound, SourceTable = "pg_wraparound_stats",
            Archetype = MeasureArchetype.Gauge, Column = "pct_toward_emergency_vacuum",
            NativeUnit = "percent", DefaultUnit = "percent", UnitFamily = FamilyPercent,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgWraparoundDims,
        },
        new ComposeMeasure
        {
            Key = "pg_pct_toward_multixact_wraparound", DisplayName = "% toward MultiXact wraparound", Category = CatPgWraparound, SourceTable = "pg_wraparound_stats",
            Archetype = MeasureArchetype.Gauge, Column = "pct_toward_multixact_wraparound",
            NativeUnit = "percent", DefaultUnit = "percent", UnitFamily = FamilyPercent,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgWraparoundDims,
        },
        new ComposeMeasure
        {
            Key = "pg_xids_remaining", DisplayName = "XIDs remaining to write outage", Category = CatPgWraparound, SourceTable = "pg_wraparound_stats",
            Archetype = MeasureArchetype.Gauge, Column = "xids_remaining",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Min, ValidAggs = GaugeAggs, AllowedDimensions = PgWraparoundDims,
        },
        new ComposeMeasure
        {
            Key = "pg_multixids_remaining", DisplayName = "MultiXact IDs remaining to write outage", Category = CatPgWraparound, SourceTable = "pg_wraparound_stats",
            Archetype = MeasureArchetype.Gauge, Column = "multixids_remaining",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Min, ValidAggs = GaugeAggs, AllowedDimensions = PgWraparoundDims,
        },

        /* ── pg_xmin_horizon (what pins the xmin horizon; dim source) - LEVEL gauge (an age, like wraparound) ── */
        new ComposeMeasure
        {
            Key = "pg_xmin_age", DisplayName = "Xmin horizon age", Category = CatPgWraparound, SourceTable = "pg_xmin_horizon",
            Archetype = MeasureArchetype.Gauge, Column = "xmin_age",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgXminDims,
        },

        /* ── pg_session_states (pg_stat_activity) - point-in-time session gauges. total/active/idle-in-transaction
             session counts are server-wide values repeated on every row; Max reads the snapshot value. ── */
        new ComposeMeasure
        {
            Key = "pg_sess_state_duration_ms", DisplayName = "Session state duration", Category = CatPgSessions, SourceTable = "pg_session_states",
            Archetype = MeasureArchetype.Gauge, Column = "state_duration_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgSessionDims,
        },
        new ComposeMeasure
        {
            Key = "pg_sess_xact_duration_ms", DisplayName = "Session transaction duration", Category = CatPgSessions, SourceTable = "pg_session_states",
            Archetype = MeasureArchetype.Gauge, Column = "xact_duration_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgSessionDims,
        },
        new ComposeMeasure
        {
            Key = "pg_sess_query_duration_ms", DisplayName = "Session query duration", Category = CatPgSessions, SourceTable = "pg_session_states",
            Archetype = MeasureArchetype.Gauge, Column = "query_duration_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgSessionDims,
        },
        new ComposeMeasure
        {
            Key = "pg_sess_total_sessions", DisplayName = "Total sessions", Category = CatPgSessions, SourceTable = "pg_session_states",
            Archetype = MeasureArchetype.Gauge, Column = "total_sessions",
            Note = "Exists only on captures that stored a session row, which the collector writes only while a session holds a transaction old enough to capture. It is not a connection count: for that, use Connected backends (pg_db_connected_backends).",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgSessionDims,
        },
        new ComposeMeasure
        {
            Key = "pg_sess_active_sessions", DisplayName = "Active sessions", Category = CatPgSessions, SourceTable = "pg_session_states",
            Archetype = MeasureArchetype.Gauge, Column = "active_sessions",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgSessionDims,
        },
        new ComposeMeasure
        {
            Key = "pg_sess_idle_in_transaction_sessions", DisplayName = "Idle-in-transaction sessions", Category = CatPgSessions, SourceTable = "pg_session_states",
            Archetype = MeasureArchetype.Gauge, Column = "idle_in_transaction_sessions",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgSessionDims,
        },
        new ComposeMeasure
        {
            Key = "pg_sess_xmin_age", DisplayName = "Session xmin age", Category = CatPgSessions, SourceTable = "pg_session_states",
            Archetype = MeasureArchetype.Gauge, Column = "xmin_age",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgSessionDims,
        },

        /* ── pg_lock_stats (sampled pg_locks) - point-in-time lock gauges ── */
        new ComposeMeasure
        {
            Key = "pg_lock_backend_count", DisplayName = "Backends holding/waiting on lock", Category = CatPgLocks, SourceTable = "pg_lock_stats",
            Archetype = MeasureArchetype.Gauge, Column = "backend_count",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgLockDims,
        },
        new ComposeMeasure
        {
            Key = "pg_lock_oldest_wait_ms", DisplayName = "Oldest lock wait", Category = CatPgLocks, SourceTable = "pg_lock_stats",
            Archetype = MeasureArchetype.Gauge, Column = "oldest_wait_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgLockDims,
        },

        /* ── pg_buffer_usage (pg_buffercache) - point-in-time buffer-pool gauges ── */
        new ComposeMeasure
        {
            Key = "pg_buf_buffers", DisplayName = "Buffers held by relation", Category = CatPgBuffers, SourceTable = "pg_buffer_usage",
            Archetype = MeasureArchetype.Gauge, Column = "buffers",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgBufferDims,
        },
        new ComposeMeasure
        {
            Key = "pg_buf_dirty_buffers", DisplayName = "Dirty buffers", Category = CatPgBuffers, SourceTable = "pg_buffer_usage",
            Archetype = MeasureArchetype.Gauge, Column = "dirty_buffers",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgBufferDims,
            Note = "A run over the pool-size cap (2,097,152 buffers, 16 GB on an 8 kB build) skips the per-relation scan and stores one pool-wide totals row, so from then on this figure is the whole pool's, not one relation's.",
        },
        new ComposeMeasure
        {
            Key = "pg_buf_pool_used", DisplayName = "Buffer pool used", Category = CatPgBuffers, SourceTable = "pg_buffer_usage",
            Archetype = MeasureArchetype.Gauge, Column = "pool_buffers_used",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgBufferDims,
        },
        new ComposeMeasure
        {
            Key = "pg_buf_avg_usage_count", DisplayName = "Average buffer usage count", Category = CatPgBuffers, SourceTable = "pg_buffer_usage",
            Archetype = MeasureArchetype.Gauge, Column = "avg_usage_count",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Avg, ValidAggs = GaugeAggs, AllowedDimensions = PgBufferDims,
            Note = "A run over the pool-size cap (2,097,152 buffers, 16 GB on an 8 kB build) skips the per-relation scan and stores one pool-wide totals row, so from then on this figure is the whole pool's, not one relation's.",
        },

        /* ── pg_kernel_stats (pg_stat_kcache; per-query OS CPU + device I/O) - cumulative per-query counters ── */
        new ComposeMeasure
        {
            Key = "pg_kernel_user_time_ms", DisplayName = "Kernel user CPU time (cumulative)", Category = CatPgCpu, SourceTable = "pg_kernel_stats",
            Archetype = MeasureArchetype.Gauge, Column = "exec_user_time_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgKernelDims,
        },
        new ComposeMeasure
        {
            Key = "pg_kernel_system_time_ms", DisplayName = "Kernel system CPU time (cumulative)", Category = CatPgCpu, SourceTable = "pg_kernel_stats",
            Archetype = MeasureArchetype.Gauge, Column = "exec_system_time_ms",
            NativeUnit = "ms", DefaultUnit = "ms", UnitFamily = FamilyDuration,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgKernelDims,
        },
        new ComposeMeasure
        {
            Key = "pg_kernel_read_bytes", DisplayName = "Kernel device reads (cumulative)", Category = CatPgCpu, SourceTable = "pg_kernel_stats",
            Archetype = MeasureArchetype.Gauge, Column = "exec_read_bytes",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgKernelDims,
        },
        new ComposeMeasure
        {
            Key = "pg_kernel_write_bytes", DisplayName = "Kernel device writes (cumulative)", Category = CatPgCpu, SourceTable = "pg_kernel_stats",
            Archetype = MeasureArchetype.Gauge, Column = "exec_write_bytes",
            NativeUnit = "bytes", DefaultUnit = "mb", UnitFamily = FamilyBytes,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgKernelDims,
        },

        /* ── pg_predicate_stats (pg_qualstats sampled predicate selectivity) ── */
        new ComposeMeasure
        {
            Key = "pg_pred_worst_estimate_error", DisplayName = "Worst estimate error ratio", Category = CatPgStatements, SourceTable = "pg_predicate_stats",
            Archetype = MeasureArchetype.Gauge, Column = "worst_estimate_error_ratio",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgPredicateDims,
        },
        new ComposeMeasure
        {
            Key = "pg_pred_sample_count", DisplayName = "Predicate samples (cumulative)", Category = CatPgStatements, SourceTable = "pg_predicate_stats",
            Archetype = MeasureArchetype.Gauge, Column = "sample_count",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgPredicateDims,
        },

        /* ── pg_wait_sampling (pg_wait_sampling extension; stock-PostgreSQL wait profile) ── */
        new ComposeMeasure
        {
            Key = "pg_waitsample_count", DisplayName = "Wait samples (cumulative; sampler: a point when moved, all hourly)", Category = CatPgWaits, SourceTable = "pg_wait_sampling",
            Archetype = MeasureArchetype.Gauge, Column = "sample_count",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgWaitSamplingDims,
        },
        new ComposeMeasure
        {
            Key = "pg_waitsample_backend_count", DisplayName = "Backends seen waiting (extension: since profile start; sampler: last window, 0 if unmoved)", Category = CatPgWaits, SourceTable = "pg_wait_sampling",
            Archetype = MeasureArchetype.Gauge, Column = "backend_count",
            NativeUnit = "count", DefaultUnit = "count", UnitFamily = FamilyCount,
            DefaultTimeAgg = ComposeAggregate.Max, ValidAggs = GaugeAggs, AllowedDimensions = PgWaitSamplingDims,
        },
    };

    private static readonly Dictionary<string, ComposeMeasure> s_measureByKey =
        Measures.ToDictionary(m => m.Key, StringComparer.Ordinal);

    /// <summary>The measure with this key, or null.</summary>
    public static ComposeMeasure? Measure(string? key) =>
        key is not null && s_measureByKey.TryGetValue(key, out var m) ? m : null;

    /// <summary>Whether <paramref name="source"/> is a real measure source (a collector table the catalog serves).</summary>
    public static bool IsKnownSource(string? source) =>
        source is not null && Measures.Any(m => string.Equals(m.SourceTable, source, StringComparison.Ordinal));

    /// <summary>
    /// #10193: the sources whose collector stores a row only while the thing the row describes is in flight or held, so a window
    /// with no rows says nothing is happening, not that collection stopped. A custom alert rule on one of these counts an empty
    /// window as a clear sample (and never flags it as producing no data), where on every other source an empty window freezes the
    /// streak. Audited against each collector's query:
    /// <list type="bullet">
    /// <item><c>running_jobs</c>: SQL Agent jobs with a start and no stop, so none is stored while no job runs.</item>
    /// <item><c>waiting_tasks</c>: user tasks currently in a wait, none stored on an idle server.</item>
    /// <item><c>query_snapshots</c>: requests running now (the collector's own session left out), none stored when idle.</item>
    /// <item><c>dmv_blocking_snapshots</c>: sessions waiting on a lock holder, none stored while nothing is blocked.</item>
    /// <item><c>pg_lock_stats</c>: the locks backends hold or wait on (the service's own connections left out), none stored while none is held.</item>
    /// <item><c>pg_xmin_horizon</c>: one row per holder pinning the xmin horizon, none stored when nothing pins it.</item>
    /// </list>
    /// Left out on purpose: the event captures (deadlocks, blocked_process_reports, long_query_completions, system_health_events,
    /// default_trace_events, job_history, plan_correction), whose rows are past events that stay in the window, so an empty window is
    /// not a condition that ended, and a count over one is 0, not no data. <c>pg_replication_stats</c> and <c>pg_replication_slot_stats</c>:
    /// a replica or slot that vanished is the fault, not a recovery. Every other source is read as collected each run, so an empty window there is a gap.
    /// </summary>
    private static readonly HashSet<string> s_rowsOnlyWhileActive = new(StringComparer.Ordinal)
    {
        "running_jobs",
        "waiting_tasks",
        "query_snapshots",
        "dmv_blocking_snapshots",
        "pg_lock_stats",
        "pg_xmin_horizon",
    };

    /// <summary>Whether a window with no rows on <paramref name="source"/> means nothing is happening (#10193), so a custom alert rule
    /// counts it as a clear sample instead of freezing the streak. False for every always-collected source and for null.</summary>
    public static bool RowsExistOnlyWhileActive(string? source) =>
        source is not null && s_rowsOnlyWhileActive.Contains(source);

    /// <summary>The <c>collection_log.collector_name</c> values of the collectors that write <paramref name="source"/> (#10193): an empty
    /// window on a <see cref="RowsExistOnlyWhileActive"/> source is a clear only when one of these logged a successful run in it. Read
    /// from the collector catalog because a name is not always the table's (<c>dmv_blocking_snapshots</c> is written by <c>dmv_blocking_snapshot</c>).</summary>
    public static IReadOnlyList<string> CollectorNamesFor(string source) =>
        PerformanceMonitor.Collectors.CollectorCatalog.All
            .Where(c => string.Equals(c.TargetTable, source, StringComparison.Ordinal))
            .Select(c => c.Name)
            .ToArray();

    /* ─────────────────────────── annotation sources (design D5) ─────────────────────────── */

    /// <summary>The event sources a composed time-series panel may overlay as annotation markers (design D5).
    /// Each names a real collector event table plus its event-time and label columns — every (table, timeColumn,
    /// labelColumn) pinned to the owning collector's <c>PayloadColumns</c> by <c>DarlingComposeTests</c>, exactly
    /// like a measure's columns. These are the SOLE identifiers the annotation compiler emits; a caller supplies
    /// only a KEY from this list, never a table/column.</summary>
    public static readonly IReadOnlyList<ComposeAnnotationSource> AnnotationSources = new[]
    {
        new ComposeAnnotationSource("deadlocks", "Deadlocks", CatBlocking, "deadlocks", "deadlock_time", "database_name"),
        new ComposeAnnotationSource("blocked_process_reports", "Blocked-process reports", CatBlocking, "blocked_process_reports", "event_time", "contentious_object"),
        new ComposeAnnotationSource("long_query_completions", "Long-query completions", CatLongQueries, "long_query_completions", "event_time", "object_name"),
        /* The one server-local source: fn_trace_gettable's StartTime, not an XE @timestamp. */
        new ComposeAnnotationSource("default_trace_events", "Default-trace events", CatDefaultTrace, "default_trace_events", "event_time", "event_name", AnnotationClockFrame.ServerLocal),
        new ComposeAnnotationSource("system_health_events", "system_health events", CatSystemHealth, "system_health_events", "event_time", "event_type"),
    };

    private static readonly Dictionary<string, ComposeAnnotationSource> s_annotationByKey =
        AnnotationSources.ToDictionary(a => a.Key, StringComparer.Ordinal);

    /// <summary>The annotation source with this key, or null.</summary>
    public static ComposeAnnotationSource? AnnotationSource(string? key) =>
        key is not null && s_annotationByKey.TryGetValue(key, out var a) ? a : null;

    /* ─────────────────────────── wire-name maps for the enums ─────────────────────────── */

    private static readonly (ComposeAggregate Value, string Wire)[] s_aggWire =
    {
        (ComposeAggregate.Sum, "sum"), (ComposeAggregate.Avg, "avg"), (ComposeAggregate.Min, "min"),
        (ComposeAggregate.Max, "max"), (ComposeAggregate.Count, "count"), (ComposeAggregate.PercentileCont, "percentile_cont"),
    };

    private static readonly (ComposeTimeBucket Value, string Wire, int Seconds)[] s_bucketWire =
    {
        (ComposeTimeBucket.None, "none", 0), (ComposeTimeBucket.Minute, "minute", 60),
        (ComposeTimeBucket.Hour, "hour", 3600), (ComposeTimeBucket.Day, "day", 86_400),
        (ComposeTimeBucket.Auto, "auto", 0),
    };

    private static readonly (ComposeFilterOp Value, string Wire)[] s_opWire =
    {
        (ComposeFilterOp.Eq, "eq"), (ComposeFilterOp.Neq, "neq"), (ComposeFilterOp.Like, "like"), (ComposeFilterOp.NotLike, "not_like"),
        (ComposeFilterOp.Gt, "gt"), (ComposeFilterOp.Gte, "gte"), (ComposeFilterOp.Lt, "lt"), (ComposeFilterOp.Lte, "lte"),
    };

    public static IReadOnlyList<string> AggregateWireNames { get; } = s_aggWire.Select(x => x.Wire).ToArray();
    public static IReadOnlyList<string> TimeBucketWireNames { get; } = s_bucketWire.Select(x => x.Wire).ToArray();
    public static IReadOnlyList<string> FilterOpWireNames { get; } = s_opWire.Select(x => x.Wire).ToArray();

    public static bool TryParseAggregate(string? wire, out ComposeAggregate value)
    {
        foreach (var (v, w) in s_aggWire)
        {
            if (string.Equals(w, wire, StringComparison.Ordinal)) { value = v; return true; }
        }
        value = default;
        return false;
    }

    /// <summary>
    /// The picker label suffix for a measure (#4653): " (ratio)" only for a measure that really divides — a
    /// <see cref="MeasureKind.Ratio"/> in <see cref="MeasureRatioMode.Sum"/>, <see cref="MeasureRatioMode.Avg"/> or
    /// <see cref="MeasureRatioMode.Weighted"/> mode. A <see cref="MeasureRatioMode.WeightedSum"/> measure is a window
    /// TOTAL that rides the Ratio kind only because its aggregation is part of its definition (#2732), and a scalar is
    /// no ratio at all: both get no suffix.
    /// </summary>
    public static string LabelSuffix(ComposeMeasure measure) =>
        measure.Kind == MeasureKind.Ratio && measure.RatioMode != MeasureRatioMode.WeightedSum ? " (ratio)" : "";

    public static string WireName(ComposeAggregate value) => s_aggWire.First(x => x.Value == value).Wire;

    public static bool TryParseTimeBucket(string? wire, out ComposeTimeBucket value)
    {
        foreach (var (v, w, _) in s_bucketWire)
        {
            if (string.Equals(w, wire, StringComparison.Ordinal)) { value = v; return true; }
        }
        value = default;
        return false;
    }

    public static string WireName(ComposeTimeBucket value) => s_bucketWire.First(x => x.Value == value).Wire;

    /// <summary>Seconds per bucket (0 for <see cref="ComposeTimeBucket.None"/>) — drives the window×resolution ceiling.</summary>
    public static int BucketSeconds(ComposeTimeBucket value) => s_bucketWire.First(x => x.Value == value).Seconds;

    /// <summary>Resolve <see cref="ComposeTimeBucket.Auto"/> to a concrete grain for a window of
    /// <paramref name="windowSeconds"/>, for a caller that has no server scope: minute up to 2 days, hour up to 60 days,
    /// day beyond, so any range yields a readable, bounded point count (at most about 2880, well under
    /// <see cref="ComposeLimits.MaxBuckets"/>). Any non-Auto bucket is returned unchanged, so a panel with an explicit
    /// bucket compiles byte-for-byte the same. A caller that knows the run's scope and source uses
    /// <see cref="ResolveBucket(ComposeTimeBucket, double, bool)"/>.</summary>
    public static ComposeTimeBucket ResolveBucket(ComposeTimeBucket value, double windowSeconds) =>
        ResolveBucket(value, windowSeconds, fleetHourlySource: false);

    /// <summary>Resolve <see cref="ComposeTimeBucket.Auto"/> from the window and the run's scope (#9883). The rule, in order:
    /// a window over 60 days is day, a window over 2 days is hour, a window of
    /// <see cref="ComposeSourceRouter.HourlyRawEdgesMinWindow"/> (12 hours) or more is hour when
    /// <paramref name="fleetHourlySource"/> is true, and anything else is minute. <paramref name="fleetHourlySource"/> is
    /// <see cref="ComposeSourceRouter.IsFleetHourlySource"/>: the run has no server scope (the whole fleet) and reads a source
    /// the hourly rollup can serve. A minute series cannot come from an hourly rollup, so a fleet series left on Auto at the
    /// default 24 hours would read every server's raw rows, and an hour series is the one the hourly-raw-edges route serves.
    /// The grain depends on the scope, the source and the window only, never on whether the rollup is present, current or
    /// passes its count guard: a run the route cannot serve reads raw at the same hour grain, so the picture is the same
    /// either way. Any non-Auto bucket is returned unchanged.</summary>
    public static ComposeTimeBucket ResolveBucket(ComposeTimeBucket value, double windowSeconds, bool fleetHourlySource)
    {
        if (value != ComposeTimeBucket.Auto)
        {
            return value;
        }

        if (windowSeconds <= 2d * 86_400d)
        {
            return fleetHourlySource && windowSeconds >= ComposeSourceRouter.HourlyRawEdgesMinWindow.TotalSeconds
                ? ComposeTimeBucket.Hour
                : ComposeTimeBucket.Minute;
        }

        return windowSeconds <= 60d * 86_400d ? ComposeTimeBucket.Hour : ComposeTimeBucket.Day;
    }

    /// <summary>The Postgres <c>date_trunc</c> field for a real bucket (a compile-time constant, never a user string).</summary>
    public static string DateTruncField(ComposeTimeBucket value) => value switch
    {
        ComposeTimeBucket.Minute => "minute",
        ComposeTimeBucket.Hour => "hour",
        ComposeTimeBucket.Day => "day",
        _ => throw new ArgumentOutOfRangeException(nameof(value), value, "None has no date_trunc field"),
    };

    public static bool TryParseFilterOp(string? wire, out ComposeFilterOp value)
    {
        foreach (var (v, w) in s_opWire)
        {
            if (string.Equals(w, wire, StringComparison.Ordinal)) { value = v; return true; }
        }
        value = default;
        return false;
    }

    public static string WireName(ComposeFilterOp value) => s_opWire.First(x => x.Value == value).Wire;
}
