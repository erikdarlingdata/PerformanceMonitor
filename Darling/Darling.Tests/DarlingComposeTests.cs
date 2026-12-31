/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The ungated (no-live-store) contract for the Custom Views v2 backend (#1563): the hand-authored measure
/// catalog pinned to the real collector columns (drift = Erik's #1 pain), the compose spec validator (the
/// write-time + compile authority), the SQL compiler's safety invariants (catalog-only identifiers,
/// schema-qualified collect.*, every value bound, archetype-gated aggs, window-bounded #1568 join, DoS ceiling),
/// the ValidateDefinition v1/v2 dispatch, the /api/catalog v2 body, and the statement_timeout provisioning +
/// loopback-comment scrub. The live compile-and-run round-trip is exercised against a real store elsewhere; this
/// pins the pure, no-DB contract.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class DarlingComposeTests
{
    /* ─────────────────────────── catalog pins (drift-proofing) ─────────────────────────── */

    private static Dictionary<string, HashSet<string>> PayloadColumnsByTable() =>
        CollectorCatalog.All.ToDictionary(
            c => c.TargetTable,
            c => c.PayloadColumns.Select(p => p.Name).ToHashSet(StringComparer.Ordinal),
            StringComparer.Ordinal);

    [Fact]
    public void EveryMeasureSource_IsARealCollectorTable()
    {
        var tables = CollectorCatalog.All.Select(c => c.TargetTable).ToHashSet(StringComparer.Ordinal);
        foreach (var measure in MeasureCatalog.Measures)
        {
            Assert.True(tables.Contains(measure.SourceTable),
                $"measure '{measure.Key}' names source '{measure.SourceTable}', which is not a collector table.");
        }
    }

    [Fact]
    public void NoMeasureSource_IsAConfigTable()
    {
        /* The structural config-exclusion guarantee (design §3): a composed query can only ever name a collect
           collector table, so it can never read a config control-plane table (hostnames, SMTP recipients, …).
           Every collector TargetTable is a collect-schema table; none begins with the config_ prefix. */
        foreach (var measure in MeasureCatalog.Measures)
        {
            Assert.False(measure.SourceTable.StartsWith("config", StringComparison.Ordinal),
                $"measure '{measure.Key}' resolves to a config table '{measure.SourceTable}'.");
        }
    }

    [Fact]
    public void EveryScalarMeasureColumn_IsARealPayloadColumn()
    {
        var payload = PayloadColumnsByTable();
        foreach (var measure in MeasureCatalog.Measures.Where(m => m.Kind == MeasureKind.Scalar))
        {
            var columns = payload[measure.SourceTable];
            Assert.True(measure.Column is not null && columns.Contains(measure.Column),
                $"measure '{measure.Key}' column '{measure.Column}' is not a payload column of '{measure.SourceTable}'.");

            /* A cumulative counter's delta column (what the aggregate actually operates on) must be real too. */
            if (measure.Archetype == MeasureArchetype.Cumulative)
            {
                Assert.True(measure.DeltaColumn is not null && columns.Contains(measure.DeltaColumn),
                    $"cumulative measure '{measure.Key}' delta column '{measure.DeltaColumn}' is not a payload column of '{measure.SourceTable}'.");
            }
        }
    }

    [Fact]
    public void EveryRatioMeasure_ReferencesRealSameSourceScalars()
    {
        /* Sum/Avg ratios divide two scalar measures; Weighted/WeightedSum ratios instead reference RAW source
           columns (WeightedValueColumn + WeightColumn), pinned separately by WeightedRatio_Columns_AreRealPayloadColumns. */
        foreach (var ratio in MeasureCatalog.Measures.Where(m => m.Kind == MeasureKind.Ratio && m.RatioMode is MeasureRatioMode.Sum or MeasureRatioMode.Avg))
        {
            var numerator = MeasureCatalog.Measure(ratio.NumeratorKey);
            var denominator = MeasureCatalog.Measure(ratio.DenominatorKey);
            Assert.True(numerator is not null, $"ratio '{ratio.Key}' numerator '{ratio.NumeratorKey}' is not a measure.");
            Assert.True(denominator is not null, $"ratio '{ratio.Key}' denominator '{ratio.DenominatorKey}' is not a measure.");
            Assert.Equal(MeasureKind.Scalar, numerator!.Kind);
            Assert.Equal(MeasureKind.Scalar, denominator!.Kind);
            Assert.Equal(ratio.SourceTable, numerator.SourceTable);
            Assert.Equal(ratio.SourceTable, denominator.SourceTable);
        }
    }

    [Fact]
    public void WeightedRatio_Columns_AreRealPayloadColumns()
    {
        var payload = PayloadColumnsByTable();
        var weighted = MeasureCatalog.Measures
            .Where(m => m.Kind == MeasureKind.Ratio && m.RatioMode is MeasureRatioMode.Weighted or MeasureRatioMode.WeightedSum).ToList();
        Assert.NotEmpty(weighted);
        foreach (var ratio in weighted)
        {
            var columns = payload[ratio.SourceTable];
            /* A Weighted/WeightedSum ratio's two operands are raw columns of its own source (the pre-aggregated
               average and its execution weight), so both must be real payload columns — the compiler emits them
               directly. */
            Assert.True(ratio.WeightedValueColumn is not null && columns.Contains(ratio.WeightedValueColumn),
                $"weighted ratio '{ratio.Key}' value column '{ratio.WeightedValueColumn}' is not a payload column of '{ratio.SourceTable}'.");
            Assert.True(ratio.WeightColumn is not null && columns.Contains(ratio.WeightColumn),
                $"weighted ratio '{ratio.Key}' weight column '{ratio.WeightColumn}' is not a payload column of '{ratio.SourceTable}'.");
            /* Weighted ratios do NOT use the numerator/denominator measure operands. */
            Assert.Null(ratio.NumeratorKey);
            Assert.Null(ratio.DenominatorKey);
        }
    }

    [Fact]
    public void EveryDimensionColumn_IsARealPayloadColumn_ExceptTheModuleJoin()
    {
        var payload = PayloadColumnsByTable();
        foreach (var dimension in MeasureCatalog.Dimensions)
        {
            /* The #1568 object_name is stitched from procedure_stats, not a column of the fact source. */
            var table = dimension.ViaModuleJoin ? "procedure_stats" : dimension.SourceTable;
            Assert.True(payload[table].Contains(dimension.Column),
                $"dimension '{dimension.SourceTable}.{dimension.Name}' column '{dimension.Column}' is not a payload column of '{table}'.");
        }
    }

    [Fact]
    public void ModuleFallbackColumns_AreRealSourceColumns_AndOnlyOnModuleJoinDimensions()
    {
        var payload = PayloadColumnsByTable();
        var withFallback = MeasureCatalog.Dimensions.Where(d => d.FallbackColumn is not null).ToList();
        /* The statement dimension (#2737) exists — this pin must not pass vacuously. */
        Assert.NotEmpty(withFallback);
        foreach (var dimension in MeasureCatalog.Dimensions)
        {
            if (dimension.FallbackColumn is null)
            {
                continue;
            }

            /* The fallback is emitted as f.<column> against the FACT source (not the module side), so it
               must be a real payload column of the dimension's own table — and a fallback only means
               anything on a module-join dimension, whose join can miss. */
            Assert.True(dimension.ViaModuleJoin,
                $"dimension '{dimension.SourceTable}.{dimension.Name}' declares a FallbackColumn without ViaModuleJoin — the compiler would never use it.");
            Assert.True(payload[dimension.SourceTable].Contains(dimension.FallbackColumn),
                $"dimension '{dimension.SourceTable}.{dimension.Name}' fallback column '{dimension.FallbackColumn}' is not a payload column of '{dimension.SourceTable}'.");
        }
    }

    [Fact]
    public void EveryMeasureAllowedDimension_IsADeclaredDimensionOfItsSource()
    {
        foreach (var measure in MeasureCatalog.Measures)
        {
            foreach (var dimensionName in measure.AllowedDimensions)
            {
                Assert.True(MeasureCatalog.Dimension(measure.SourceTable, dimensionName) is not null,
                    $"measure '{measure.Key}' allows dimension '{dimensionName}', which is not declared for source '{measure.SourceTable}'.");
            }
        }
    }

    [Fact]
    public void Gauges_AreNeverSummable()
    {
        /* The grain-trap guard: a gauge has no aggregation delta column and never offers SUM. */
        foreach (var gauge in MeasureCatalog.Measures.Where(m => m.Archetype == MeasureArchetype.Gauge))
        {
            Assert.Null(gauge.AggregationColumn);
            Assert.DoesNotContain(ComposeAggregate.Sum, gauge.ValidAggs);
        }
    }

    [Fact]
    public void PercentileCont_IsOfferedOnlyByPerEventMeasures()
    {
        foreach (var measure in MeasureCatalog.Measures)
        {
            if (measure.ValidAggs.Contains(ComposeAggregate.PercentileCont))
            {
                Assert.Equal(MeasureArchetype.PerEvent, measure.Archetype);
            }
        }
    }

    [Fact]
    public void TheSlice_ProvesEveryArchetype()
    {
        var archetypes = MeasureCatalog.Measures.Where(m => m.Kind == MeasureKind.Scalar).Select(m => m.Archetype).ToHashSet();
        Assert.Contains(MeasureArchetype.Cumulative, archetypes);
        Assert.Contains(MeasureArchetype.Delta, archetypes);
        Assert.Contains(MeasureArchetype.Gauge, archetypes);
        Assert.Contains(MeasureArchetype.PerEvent, archetypes);
        Assert.Contains(MeasureCatalog.Measures, m => m.Kind == MeasureKind.Ratio);
    }

    /* ─────────────────── PostgreSQL measure pins (#3285) ─────────────────── */

    /// <summary>Every measure whose source is a PostgreSQL collector table (the #3285 additions).</summary>
    private static IReadOnlyList<ComposeMeasure> PostgresMeasures() =>
        MeasureCatalog.Measures.Where(m => m.SourceTable.StartsWith("pg_", StringComparison.Ordinal)).ToList();

    [Fact]
    public void PostgresMeasures_ArePresent_AcrossTheKeyCollectors()
    {
        /* Non-vacuous: the PG pins below must have something to pin. A representative spread proves the
           slice actually covers the collectors the feature targets rather than one token table. */
        var pg = PostgresMeasures();
        Assert.NotEmpty(pg);
        var sources = pg.Select(m => m.SourceTable).ToHashSet(StringComparer.Ordinal);
        Assert.Contains("pg_wait_stats", sources);
        Assert.Contains("pg_statement_stats", sources);
        Assert.Contains("pg_cpu_utilization", sources);
        Assert.Contains("pg_wraparound_stats", sources);
        Assert.Contains("pg_replication_stats", sources);
        Assert.Contains("pg_session_states", sources);
    }

    [Fact]
    public void EveryPostgresMeasure_IsPinnedToItsCollectorSchema()
    {
        var payload = PayloadColumnsByTable();
        var pg = PostgresMeasures();
        Assert.NotEmpty(pg);
        foreach (var measure in pg)
        {
            Assert.True(payload.ContainsKey(measure.SourceTable),
                $"pg measure '{measure.Key}' names source '{measure.SourceTable}', which is not a collector table.");
            var columns = payload[measure.SourceTable];

            /* Every PG measure is a column-backed scalar. No Delta/PerEvent/Ratio was authored for PostgreSQL:
               PG sources have no CAGG rollup (ComposeSourceRouter is SQL-only) and only two of them store a
               delta column, so the honest archetypes are Cumulative (delta-backed) and Gauge. */
            Assert.Equal(MeasureKind.Scalar, measure.Kind);
            Assert.True(measure.Archetype is MeasureArchetype.Gauge or MeasureArchetype.Cumulative,
                $"pg measure '{measure.Key}' has unexpected archetype {measure.Archetype}.");
            Assert.True(measure.Column is not null && columns.Contains(measure.Column),
                $"pg measure '{measure.Key}' column '{measure.Column}' is not a payload column of '{measure.SourceTable}'.");

            if (measure.Archetype == MeasureArchetype.Cumulative)
            {
                Assert.True(measure.DeltaColumn is not null && columns.Contains(measure.DeltaColumn),
                    $"cumulative pg measure '{measure.Key}' delta column '{measure.DeltaColumn}' is not a payload column of '{measure.SourceTable}'.");
                /* Only pg_wait_stats and pg_statement_stats ship paired delta_* columns; a Cumulative measure
                   on any other PG source would be aggregating a column the collector does not store. */
                Assert.True(measure.SourceTable is "pg_wait_stats" or "pg_statement_stats",
                    $"pg measure '{measure.Key}' is Cumulative on '{measure.SourceTable}', which stores no delta column.");
            }
            else
            {
                /* The grain-trap guard, reinforced for the PG set: a gauge (including a raw cumulative counter
                   exposed as one) has no aggregation column and never offers SUM. */
                Assert.Null(measure.AggregationColumn);
                Assert.DoesNotContain(ComposeAggregate.Sum, measure.ValidAggs);
            }
        }
    }

    [Fact]
    public void EveryPostgresMeasure_SurfacesOnlyForPostgresTargets()
    {
        /* The appliesTo requirement, pinned at the GATE the catalog node reads (design D4): a PG measure's
           owning collector must be excluded from every SQL Server target by the engine half of the dispatch
           gate, and must apply on a PostgreSQL/Aurora target. Asserted through CollectorCatalog.AppliesTo -
           the full dispatch gate, which EngineMatches PostgreSQL and never SQL Server - rather than through
           the collector's raw AppliesTo override, because a PG collector gated `=> true` returns true for a
           SQL Server target when the engine half is skipped. */
        var collectorByTable = CollectorCatalog.All.ToDictionary(c => c.TargetTable, StringComparer.Ordinal);

        var sqlServer = new CollectorTargetInfo
        {
            Engine = CollectorTargetEngine.SqlServer, SqlMajorVersion = 16, HasMsdbAccess = true,
        };
        /* A modern Aurora writer clears every PG gate at once: IsAurora (pg_wait_stats/pg_cpu_utilization),
           the PG16/PG14 version floors (pg_io_stats/pg_write_stats), and the !in-recovery gates
           (pg_autovacuum_stats/pg_index_*_stats/pg_table_bloat_stats). */
        var auroraWriter = new CollectorTargetInfo
        {
            Engine = CollectorTargetEngine.PostgreSql, IsAurora = true,
            PostgresMajorVersion = 17, PostgresVersionNum = 170_005, IsInRecovery = false,
        };

        var selfHostedWriter = new CollectorTargetInfo
        {
            Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = 17, PostgresVersionNum = 170_005, IsInRecovery = false,
        };

        /* #12055: pg_wait_sampling applies on Aurora again (the sampler arm), so every PostgreSQL measure clears the Aurora writer. */

        var pg = PostgresMeasures();
        Assert.NotEmpty(pg);
        foreach (var measure in pg)
        {
            Assert.True(collectorByTable.TryGetValue(measure.SourceTable, out var collector),
                $"pg measure '{measure.Key}' source '{measure.SourceTable}' is not a collector table.");

            Assert.False(CollectorCatalog.EngineMatches(collector!, sqlServer),
                $"pg measure '{measure.Key}' source '{measure.SourceTable}' engine gate must exclude SQL Server.");
            Assert.False(CollectorCatalog.AppliesTo(collector!, sqlServer),
                $"pg measure '{measure.Key}' source '{measure.SourceTable}' must not apply to a SQL Server target.");

            /* #12551: a collector reading an extension no managed service offers applies to a self-hosted writer only. */
            var writer = ManagedPostgresExtensions.HasNoSourceOn(collector!, MonitoredEngineKind.AuroraPostgres, false) ? selfHostedWriter : auroraWriter;
            Assert.True(CollectorCatalog.AppliesTo(collector!, writer),
                $"pg measure '{measure.Key}' source '{measure.SourceTable}' must apply to a modern Aurora writer, or a self-hosted one.");
        }
    }

    [Fact]
    public void PgCpuUtilization_ExposesAcuSaturationAndAttributionMeasures()
    {
        /* #3283/#3285: acu_utilization_percent is the honest saturation gauge (100% = the configured ACU
           ceiling is reached), cpu_percent is percent of currently-allocated capacity and attribution-only.
           Both are Gauges on the pg_cpu_utilization collector. */
        var acu = MeasureCatalog.Measure("pg_acu_utilization_pct");
        var cpu = MeasureCatalog.Measure("pg_cpu_pct");
        Assert.NotNull(acu);
        Assert.NotNull(cpu);
        Assert.Equal("pg_cpu_utilization", acu!.SourceTable);
        Assert.Equal("pg_cpu_utilization", cpu!.SourceTable);
        Assert.Equal("acu_utilization_percent", acu.Column);
        Assert.Equal("cpu_percent", cpu.Column);
        Assert.Equal(MeasureArchetype.Gauge, acu.Archetype);
        Assert.Equal(MeasureArchetype.Gauge, cpu.Archetype);
    }

    /* ─────────────────────────── the compose spec validator ─────────────────────────── */

    private static JsonObject PanelJson(string json) => (JsonObject)JsonNode.Parse(json)!;

    private static PanelPlan ValidPlan(string json, params string[] declaredVariables)
    {
        var (plan, error) = ComposeSpec.TryParsePanel(PanelJson(json), declaredVariables);
        Assert.True(error is null, error);
        Assert.NotNull(plan);
        return plan!;
    }

    private static string RejectReason(string json, params string[] declaredVariables)
    {
        var (plan, error) = ComposeSpec.TryParsePanel(PanelJson(json), declaredVariables);
        Assert.Null(plan);
        Assert.NotNull(error);
        return error!;
    }

    [Fact]
    public void TryParsePanel_AcceptsAWellFormedScalarTimeSeries()
    {
        var plan = ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"minute\",\"viz\":\"line\",\"groupBy\":[\"wait_type\"]}");
        Assert.Equal(PanelMode.TimeSeries, plan.Mode);
        Assert.Equal(ComposeAggregate.Sum, plan.Aggregate);
        Assert.Single(plan.GroupBy);
    }

    [Fact]
    public void TryParsePanel_AcceptsARankedBar()
    {
        var plan = ValidPlan("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"table\"}");
        Assert.Equal(PanelMode.Ranked, plan.Mode);
        Assert.Equal(10, plan.TopN);
    }

    /* ─────────────── #2734: timeBucket + topN = rank-then-bucket (window-total top-N series) ─────────────── */

    [Fact]
    public void TryParsePanel_AcceptsTopNWithTimeBucket_AsRankedTimeSeries()
    {
        /* The old XOR rejection flipped to acceptance (#2734): "the hourly trend of the top N" is a real
           shape now. Ranking is by the WINDOW TOTAL (option 1, decided); includeOther defaults OFF. */
        var plan = ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":5,\"groupBy\":[\"wait_type\"],\"viz\":\"line\"}");
        Assert.Equal(PanelMode.RankedTimeSeries, plan.Mode);
        Assert.Equal(5, plan.TopN);
        Assert.Equal(ComposeTimeBucket.Hour, plan.TimeBucket);
        Assert.False(plan.IncludeOther);
    }

    [Fact]
    public void TryParsePanel_RankedTimeSeries_ReadsIncludeOther()
    {
        var plan = ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":5,\"groupBy\":[\"wait_type\"],\"includeOther\":true,\"viz\":\"stacked\"}");
        Assert.Equal(PanelMode.RankedTimeSeries, plan.Mode);
        Assert.True(plan.IncludeOther);
    }

    [Theory]
    /* includeOther:true is only meaningful when both timeBucket and topN are set — naming that beats a
       silently ignored knob. A literal false is the same as absence and stays accepted anywhere (the
       annotations empty-array precedent, tested below). */
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"groupBy\":[\"wait_type\"],\"includeOther\":true,\"viz\":\"line\"}", "needs both 'timeBucket' and 'topN'")]
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"includeOther\":true,\"viz\":\"bar\"}", "needs both 'timeBucket' and 'topN'")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":5,\"groupBy\":[\"wait_type\"],\"includeOther\":\"yes\",\"viz\":\"line\"}", "must be a boolean")]
    /* A rank-then-bucket panel is still a time series to the viz gate: bar/pie stay ranked-only. */
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":5,\"groupBy\":[\"wait_type\"],\"viz\":\"bar\"}", "not a time series")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":5,\"groupBy\":[\"wait_type\"],\"viz\":\"pie\"}", "not a time series")]
    /* A grouped time series never carries a dual-axis overlay, ranked or not. */
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":5,\"groupBy\":[\"database_name\"],\"viz\":\"line\",\"overlay\":{\"measure\":\"query_elapsed_us\",\"aggregate\":\"sum\"}}", "cannot also group")]
    public void TryParsePanel_RankedTimeSeries_RejectsIncoherence_NamingTheReason(string json, string expectedFragment)
    {
        Assert.Contains(expectedFragment, RejectReason(json), StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    /* Every time-series viz renders the new mode (its rows are the same bucket+dims+value shape), table
       renders anything, and annotations ride it — it has the time axis the markers need. */
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":5,\"groupBy\":[\"wait_type\"],\"viz\":\"area\"}")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":5,\"groupBy\":[\"wait_type\"],\"viz\":\"stacked-bar\"}")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":5,\"groupBy\":[\"wait_type\"],\"viz\":\"table\"}")]
    [InlineData("{\"source\":\"deadlocks\",\"measure\":\"deadlock_count\",\"aggregate\":\"count\",\"timeBucket\":\"hour\",\"topN\":5,\"groupBy\":[\"database_name\"],\"viz\":\"line\",\"annotations\":[\"deadlocks\"]}")]
    /* includeOther:false is a no-op and legal anywhere, exactly like an empty annotations array. */
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"includeOther\":false,\"viz\":\"bar\"}")]
    public void TryParsePanel_RankedTimeSeries_AcceptsCoherentShapes(string json)
    {
        var (plan, error) = ComposeSpec.TryParsePanel(PanelJson(json), Array.Empty<string>());
        Assert.True(error is null, error);
        Assert.NotNull(plan);
    }

    [Fact]
    public void TryParsePanel_AcceptsARatio()
    {
        var plan = ValidPlan("{\"source\":\"wait_stats\",\"ratio\":\"signal_wait_pct\",\"timeBucket\":\"minute\",\"viz\":\"line\"}");
        Assert.Equal(MeasureKind.Ratio, plan.Measure.Kind);
        Assert.Equal("percent", plan.Unit);
    }

    [Fact]
    public void TryParsePanel_AcceptsAModuleNameLikeFilter_OnAVariable()
    {
        var plan = ValidPlan(
            "{\"source\":\"procedure_stats\",\"measure\":\"proc_elapsed_us\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\"," +
            "\"filters\":[{\"dimension\":\"object_name\",\"op\":\"like\",\"value\":\"dbo.usp_Payment%\"},{\"dimension\":\"database_name\",\"op\":\"eq\",\"value\":\"$db\"}]}",
            "db");
        Assert.Equal(2, plan.Filters.Count);
        Assert.True(plan.Filters[1].Value.IsVariable);
    }

    [Theory]
    [InlineData("{\"source\":\"nope\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"viz\":\"table\"}", "unknown source")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"nope\",\"aggregate\":\"sum\",\"viz\":\"table\"}", "unknown measure")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"viz\":\"table\"}", "is not on source")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"signal_wait_pct\",\"aggregate\":\"sum\",\"viz\":\"table\"}", "reference it as 'ratio'")]
    [InlineData("{\"source\":\"wait_stats\",\"ratio\":\"wait_time_ms\",\"viz\":\"table\"}", "reference it as 'measure'")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"viz\":\"table\"}", "missing 'aggregate'")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"nope\",\"viz\":\"table\"}", "unknown aggregate")]
    /* SUM on a gauge — the grain-trap the archetype gate blocks. */
    [InlineData("{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"sum\",\"viz\":\"table\"}", "not valid for measure")]
    /* Same trap on an AG backlog gauge (#991): summing queue depth over a window is meaningless. */
    [InlineData("{\"source\":\"ag_database_replica_states\",\"measure\":\"ag_redo_queue\",\"aggregate\":\"sum\",\"viz\":\"table\"}", "not valid for measure")]
    /* percentile on a non-per-event measure. */
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"percentile_cont\",\"viz\":\"table\"}", "not valid for measure")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"unit\":\"gb\",\"viz\":\"table\"}", "not valid for measure")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"viz\":\"nope\"}", "unknown or missing viz")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"nope\",\"viz\":\"line\"}", "unknown timeBucket")]
    /* #2734: timeBucket + topN is a real mode now, but it ranks the groupBy members — without one there
       is nothing to rank. */
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"minute\",\"topN\":5,\"viz\":\"line\"}", "add 'groupBy'")]
    /* like on a non-likeable dimension (query_hash). */
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"viz\":\"table\",\"filters\":[{\"dimension\":\"query_hash\",\"op\":\"like\",\"value\":\"x\"}]}", "op 'like' is not allowed on dimension")]
    /* #10165: not_like is gated the same way, and the refusal names it. */
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"viz\":\"table\",\"filters\":[{\"dimension\":\"query_hash\",\"op\":\"not_like\",\"value\":\"x\"}]}", "op 'not_like' is not allowed on dimension")]
    /* a dimension the measure does not allow. */
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"viz\":\"table\",\"groupBy\":[\"database_name\"]}", "not allowed for measure")]
    public void TryParsePanel_RejectsOffCatalog_NamingTheReason(string json, string expectedFragment)
    {
        var reason = RejectReason(json);
        Assert.Contains(expectedFragment, reason, StringComparison.OrdinalIgnoreCase);
    }

    /* #10165: PostgreSQL reads a trailing single backslash as a LIKE escape with nothing to escape and fails the run, so a
       pattern that ends in one is refused when the definition is parsed. Two backslashes are a literal backslash and pass. */
    [Theory]
    [InlineData("like", "abc\\\\")]
    [InlineData("not_like", "abc\\\\")]
    [InlineData("like", "abc\\\\\\\\\\\\")]
    public void TryParsePanel_RefusesALikePatternEndingInASingleBackslash(string op, string jsonEscapedPattern)
    {
        /* The InlineData string is JSON text: "abc\\" decodes to abc then ONE backslash, "abc\\\\\\" to three. */
        var json = "{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"viz\":\"table\",\"filters\":[{\"dimension\":\"wait_type\",\"op\":\"" + op + "\",\"value\":\"" + jsonEscapedPattern + "\"}]}";
        var reason = RejectReason(json);
        Assert.Contains("backslash", reason, StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [InlineData("like", "abc\\\\\\\\")]
    [InlineData("not_like", "abc\\\\\\\\")]
    [InlineData("not_like", "abc%")]
    public void TryParsePanel_AcceptsALikePatternWithPairedOrNoTrailingBackslash(string op, string jsonEscapedPattern)
    {
        var json = "{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"viz\":\"table\",\"filters\":[{\"dimension\":\"wait_type\",\"op\":\"" + op + "\",\"value\":\"" + jsonEscapedPattern + "\"}]}";
        var plan = ValidPlan(json);
        Assert.Single(plan.Filters);
    }

    [Fact]
    public void TryParsePanel_RejectsAnUndeclaredVariable()
    {
        var reason = RejectReason(
            "{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"viz\":\"table\",\"filters\":[{\"dimension\":\"wait_type\",\"op\":\"eq\",\"value\":\"$undeclared\"}]}");
        Assert.Contains("undeclared variable", reason, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void TryParsePanel_RejectsTooManyFilters()
    {
        var filters = string.Join(",", Enumerable.Repeat("{\"dimension\":\"wait_type\",\"op\":\"eq\",\"value\":\"x\"}", ComposeLimits.MaxFilters + 1));
        var reason = RejectReason("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"viz\":\"table\",\"filters\":[" + filters + "]}");
        Assert.Contains("maximum", reason, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ParseVariables_RejectsUnknownDimension_AndDuplicates()
    {
        Assert.NotNull(ComposeSpec.ParseVariables(JsonNode.Parse("[{\"name\":\"x\",\"dimension\":\"nope\"}]")).Error);
        Assert.NotNull(ComposeSpec.ParseVariables(JsonNode.Parse("[{\"name\":\"x\",\"dimension\":\"server\"},{\"name\":\"x\",\"dimension\":\"database_name\"}]")).Error);
        Assert.Null(ComposeSpec.ParseVariables(JsonNode.Parse("[{\"name\":\"srv\",\"dimension\":\"server\"}]")).Error);
    }

    [Theory]
    [InlineData("{\"hours\":24}", true)]
    [InlineData("{\"hours\":0}", false)]
    [InlineData("{\"hours\":100000}", false)]
    public void ParseRange_BoundsHours(string json, bool valid)
    {
        var (_, error) = ComposeSpec.ParseRange(JsonNode.Parse(json));
        Assert.Equal(valid, error is null);
    }

    /* ─────────────────────────── the SQL compiler (safety invariants) ─────────────────────────── */

    private static readonly DateTime WindowStart = new(2026, 7, 18, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime WindowEnd = new(2026, 7, 18, 6, 0, 0, DateTimeKind.Utc);

    private static string Compile(PanelPlan plan, IReadOnlyList<string>? servers = null, IReadOnlyDictionary<string, string?>? variables = null)
    {
        var (compiled, error) = ComposeCompiler.Compile(
            plan, new ComposeRunContext(servers, WindowStart, WindowEnd, variables ?? ComposeRunContext.NoVariables, RollupAvailability.All, WindowEnd, RollupCoverage.Unknown));
        Assert.True(error is null, error);
        Assert.NotNull(compiled);
        return compiled!.Sql;
    }

    [Fact]
    public void Compile_QualifiesCollect_AndNeverConfig()
    {
        var sql = Compile(ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}"));
        Assert.Contains("collect.wait_stats", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("config.", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_BindsTheWindowAndServerScope_NoRawValues()
    {
        var sql = Compile(ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}"), new[] { "PROD-01" });
        Assert.Contains("$1", sql, StringComparison.Ordinal);   /* window start */
        Assert.Contains("$2", sql, StringComparison.Ordinal);   /* window end */
        Assert.Contains("server_name = ANY($3)", sql, StringComparison.Ordinal);
        /* The server name is a bound parameter, never interpolated. */
        Assert.DoesNotContain("PROD-01", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_BindsFilterValues_NeverInterpolatesThem()
    {
        var sql = Compile(ValidPlan(
            "{\"source\":\"procedure_stats\",\"measure\":\"proc_elapsed_us\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\"," +
            "\"filters\":[{\"dimension\":\"object_name\",\"op\":\"like\",\"value\":\"dbo.usp_Payment%\"}]}"));
        Assert.Contains("LIKE $", sql, StringComparison.Ordinal);
        /* The LIKE pattern is a bound parameter, never in the SQL text. */
        Assert.DoesNotContain("usp_Payment", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_EqFilter_IsABoundArray()
    {
        var sql = Compile(ValidPlan(
            "{\"source\":\"file_io_stats\",\"measure\":\"file_read_bytes\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"," +
            "\"filters\":[{\"dimension\":\"database_name\",\"op\":\"eq\",\"value\":[\"Sales\",\"HR\"]}]}"));
        Assert.Contains("= ANY($", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("Sales", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_Ratio_IsSumOverNullifSum()
    {
        var sql = Compile(ValidPlan("{\"source\":\"wait_stats\",\"ratio\":\"signal_wait_pct\",\"timeBucket\":\"hour\",\"viz\":\"line\"}"));
        Assert.Contains("NULLIF(SUM(", sql, StringComparison.Ordinal);
        Assert.Contains("delta_signal_wait_time_ms", sql, StringComparison.Ordinal);
        Assert.Contains("delta_wait_time_ms", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_Percentile_OnlyRendersForPerEvent()
    {
        var sql = Compile(ValidPlan("{\"source\":\"long_query_completions\",\"measure\":\"lqc_duration_us\",\"aggregate\":\"percentile_cont\",\"timeBucket\":\"hour\",\"viz\":\"line\"}"));
        Assert.Contains("percentile_cont(0.95)", sql, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(ComposeTimeBucket.None)]
    [InlineData(ComposeTimeBucket.Minute)]
    [InlineData(ComposeTimeBucket.Hour)]
    [InlineData(ComposeTimeBucket.Day)]
    public void ResolveBucket_LeavesNonAutoUnchanged(ComposeTimeBucket bucket)
    {
        Assert.Equal(bucket, MeasureCatalog.ResolveBucket(bucket, 3600d));
    }

    [Fact]
    public void ResolveBucket_Auto_PicksGrainFromWindow()
    {
        Assert.Equal(ComposeTimeBucket.Minute, MeasureCatalog.ResolveBucket(ComposeTimeBucket.Auto, 2d * 86_400d));       // 2 days -> minute
        Assert.Equal(ComposeTimeBucket.Hour, MeasureCatalog.ResolveBucket(ComposeTimeBucket.Auto, 2d * 86_400d + 1d));   // just over 2 days -> hour
        Assert.Equal(ComposeTimeBucket.Hour, MeasureCatalog.ResolveBucket(ComposeTimeBucket.Auto, 60d * 86_400d));       // 60 days -> hour
        Assert.Equal(ComposeTimeBucket.Day, MeasureCatalog.ResolveBucket(ComposeTimeBucket.Auto, 60d * 86_400d + 1d));   // over 60 days -> day
    }

    [Theory]
    [InlineData(6, "date_trunc('minute'")]      // 6h window -> minute grain
    [InlineData(24 * 10, "date_trunc('hour'")]  // 10 days -> hour grain
    [InlineData(24 * 90, "date_trunc('day'")]   // 90 days -> day grain
    public void Compile_AutoBucket_ResolvesGrainFromWindow(int windowHours, string expectedTrunc)
    {
        var plan = ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"auto\",\"viz\":\"line\"}");
        var end = WindowEnd;
        var start = end.AddHours(-windowHours);
        var (compiled, error) = ComposeCompiler.Compile(plan, new ComposeRunContext(null, start, end, ComposeRunContext.NoVariables, RollupAvailability.All, end, RollupCoverage.Unknown));
        Assert.True(error is null, error);
        Assert.Contains(expectedTrunc, compiled!.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_UnitConversion_ScalesMicrosecondsToMilliseconds()
    {
        /* proc_elapsed_us: native µs, default ms — the aggregate is divided by the 1000 family factor. */
        var sql = Compile(ValidPlan("{\"source\":\"procedure_stats\",\"measure\":\"proc_elapsed_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}"));
        Assert.Contains("/ 1000.0", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_ModuleJoin_IsEmittedAndWindowBounded_ForTheDerivedObject()
    {
        var sql = Compile(ValidPlan(
            "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"object_name\"],\"viz\":\"bar\"}"), new[] { "PROD-01" });
        Assert.Contains("procedure_stats", sql, StringComparison.Ordinal);
        /* #5811: with no map watermark the module CTE is the window ranking, as before #5811 (ComposeRawModuleCteTests pins the
           map-first shape a fresh watermark compiles). */
        Assert.Contains("ROW_NUMBER()", sql, StringComparison.Ordinal);
        /* Per-server attribution — a handle reused across servers attributes per server, not globally. */
        Assert.Contains("PARTITION BY server_name, sql_handle", sql, StringComparison.Ordinal);
        /* The #1568 stitch is bounded by the SAME window ($1/$2) and scoped to the same server set ($3). */
        Assert.Contains("collection_time >= $1", sql, StringComparison.Ordinal);
        Assert.Contains("collection_time <= $2", sql, StringComparison.Ordinal);
        Assert.Contains("server_name = ANY($3)", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_NoModuleJoin_WhenNoDerivedObjectUsed()
    {
        var sql = Compile(ValidPlan("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"table\"}"));
        Assert.DoesNotContain("ROW_NUMBER()", sql, StringComparison.Ordinal);
    }

    /* ─────────────── #2737: the module join's NULL misses (the ad-hoc population) ─────────────── */

    [Fact]
    public void Compile_ObjectNameGroupBy_LabelsTheAdHocBucket()
    {
        /* The module LEFT JOIN misses every ad-hoc statement; a bare m.object_name folded them all into ONE
           null-named row per (database, bucket) — usually the row that wins the ranking, labeled nothing. The
           dimension compiles COALESCEd to the sentinel so the bucket is visibly "(ad hoc)". */
        var sql = Compile(ValidPlan(
            "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"object_name\"],\"viz\":\"bar\"}"));
        Assert.Contains("COALESCE(m.object_name, '(ad hoc)') AS object_name", sql, StringComparison.Ordinal);
        var groupBy = sql.Substring(sql.IndexOf("GROUP BY", StringComparison.Ordinal));
        Assert.Contains("COALESCE(m.object_name, '(ad hoc)')", groupBy, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_ObjectNameNeq_IsNullSafe_SoAdHocRowsSurviveTheFilter()
    {
        /* The DECISION (#2737): neq 'X' INCLUDES ad-hoc rows. NULL fails "<> ALL", so the bare column made
           "everything except this procedure" silently mean "every OTHER procedure" — the ad-hoc population
           vanished from the result with nothing on screen saying so. Compiling the filter against the folded
           expression means the compared value is never NULL: "not X" is the rest of the workload, and the old
           procedures-only read is still available EXPLICITLY as neq '(ad hoc)' + neq 'X'. */
        var sql = Compile(ValidPlan(
            "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"table\"," +
            "\"filters\":[{\"dimension\":\"object_name\",\"op\":\"neq\",\"value\":\"dbo.usp_Payment\"}]}"));
        Assert.Contains("COALESCE(m.object_name, '(ad hoc)') <> ALL(", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("m.object_name <> ALL(", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_ObjectNameEqTheAdHocSentinel_SelectsTheBucket_AsABoundParameter()
    {
        /* Filtering TO the ad-hoc population is eq '(ad hoc)' — no new operator: the sentinel IS the
           dimension's value for ad-hoc rows. The label rides as a bound parameter VALUE like any other
           filter literal; only the compiler's own catalog constant is ever emitted as a SQL literal. */
        var plan = ValidPlan(
            "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"table\"," +
            "\"filters\":[{\"dimension\":\"object_name\",\"op\":\"eq\",\"value\":\"(ad hoc)\"}]}");
        var (compiled, error) = ComposeCompiler.Compile(
            plan, new ComposeRunContext(null, WindowStart, WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.All, WindowEnd, RollupCoverage.Unknown));
        Assert.True(error is null, error);
        Assert.Contains("COALESCE(m.object_name, '(ad hoc)') = ANY(", compiled!.Sql, StringComparison.Ordinal);
        Assert.Contains(compiled.Parameters, p => p.Value is string[] values && values.Contains(MeasureCatalog.AdHocLabel));
    }

    [Fact]
    public void Compile_StatementGroupBy_KeepsAdHocDistinctByQueryHash()
    {
        /* The fallback-identity dimension (#2737): the real "top statements" panel. Procedures keep their
           module name; the join's misses fall back to the fact row's OWN query_hash instead of one shared
           label, so ad-hoc statements rank individually. Uses the same #1568 module CTE on the raw route. */
        var sql = Compile(ValidPlan(
            "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"statement\"],\"viz\":\"bar\"}"));
        Assert.Contains("COALESCE(m.object_name, f.query_hash) AS statement", sql, StringComparison.Ordinal);
        Assert.Contains("ROW_NUMBER()", sql, StringComparison.Ordinal);
        Assert.Contains("procedure_stats", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_RankedShape_OrdersByValueDescWithBoundLimit()
    {
        var sql = Compile(ValidPlan("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"table\"}"));
        /* NULLS LAST pins the #2743 review fix: DESC's default NULLS FIRST ranked a NULL-aggregate group
           at the top, and under the LIMIT it evicted a legitimate member. The bare form must stay gone. */
        Assert.Contains("ORDER BY value DESC NULLS LAST", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("ORDER BY value DESC\n", sql, StringComparison.Ordinal);
        Assert.Contains("LIMIT $", sql, StringComparison.Ordinal);
    }

    /* ─────────────── #2734: the rank-then-bucket SQL shape ─────────────── */

    [Fact]
    public void Compile_RankedTimeSeries_RanksByWindowTotal_ThenBucketsOnlyThoseMembers()
    {
        var sql = Compile(ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":5,\"groupBy\":[\"wait_type\"],\"viz\":\"line\"}"));

        /* The rank pass: the Ranked query minus the time column, as a CTE — window-total ordering with the
           bound topN LIMIT ($3 here: window $1/$2, then topN; no scope, no filters). */
        Assert.StartsWith("WITH topn AS (", sql, StringComparison.Ordinal);
        /* NULLS LAST, because DESC's Postgres default is NULLS FIRST and this ordering decides series
           MEMBERSHIP — a NULL-aggregate group must never evict a real winner (#2743 review). */
        Assert.Contains("ORDER BY value DESC NULLS LAST", sql, StringComparison.Ordinal);
        Assert.Contains("LIMIT $3", sql, StringComparison.Ordinal);

        /* The series pass buckets ONLY the winners: membership is IS NOT DISTINCT FROM (a NULL group key
           that wins a slot must not be knocked out of its own series by '='). */
        Assert.Contains("AND EXISTS (SELECT 1 FROM topn AS t WHERE t.wait_type IS NOT DISTINCT FROM rtrim(f.wait_type))", sql, StringComparison.Ordinal);
        Assert.Contains("date_trunc('hour', f.collection_time)", sql, StringComparison.Ordinal);

        /* Default is NO residual series — the label appears only under includeOther. */
        Assert.DoesNotContain(ComposeCompiler.OtherSeriesLabel, sql, StringComparison.Ordinal);

        /* Still a time series to the #1687 row cap: newest buckets kept, re-sorted ascending — and the
           wrapper opens AFTER the rank CTE, so the WITH stays top-level. */
        Assert.Contains("SELECT * FROM (", sql, StringComparison.Ordinal);
        Assert.True(
            sql.IndexOf("topn AS (", StringComparison.Ordinal) < sql.IndexOf("SELECT * FROM (", StringComparison.Ordinal),
            "the row-cap wrapper must open after the rank CTE, not swallow it");
        Assert.EndsWith("ORDER BY bucket", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_RankedTimeSeries_IncludeOther_FoldsTheRemainderIntoOneSeries()
    {
        var sql = Compile(ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":5,\"groupBy\":[\"wait_type\"],\"includeOther\":true,\"viz\":\"stacked\"}"));

        /* The residual fold: non-members keep contributing, relabeled — so every bucket still sums to the
           window total. The CASE replaces the WHERE semi-filter (a row filtered out cannot be folded). */
        var fold = $"CASE WHEN EXISTS (SELECT 1 FROM topn AS t WHERE t.wait_type IS NOT DISTINCT FROM rtrim(f.wait_type)) THEN rtrim(f.wait_type) ELSE '{ComposeCompiler.OtherSeriesLabel}' END";
        Assert.Contains(fold + " AS wait_type", sql, StringComparison.Ordinal);
        Assert.Contains("GROUP BY date_trunc('hour', f.collection_time), " + fold, sql, StringComparison.Ordinal);
        Assert.DoesNotContain("  AND EXISTS", sql, StringComparison.Ordinal);
    }

    /// <summary>#5525: the server scope as the compiler spells it for names bound at $3 - an id list resolved from the registry
    /// inside the SQL, never <c>server_name = ANY</c> on the fact (that reads every compressed chunk in full).</summary>
    private const string ServerIdScope3 = "server_id = ANY(ARRAY(SELECT reg.server_id FROM collect.servers AS reg WHERE reg.server_name = ANY($3)))";

    [Fact]
    public void Compile_RankedTimeSeries_BindsEachValueOnce_SharedByBothPasses()
    {
        /* Both passes aggregate the same fact rows, so the filter/scope predicates appear TWICE in the
           text but each value is bound ONCE — the clause text (same $n) is reused, never re-bound.
           Params: $1/$2 window, $3 scope, $4 filter array, $5 topN. */
        var plan = ValidPlan(
            "{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":5,\"groupBy\":[\"wait_type\"],\"viz\":\"line\"," +
            "\"filters\":[{\"dimension\":\"wait_type\",\"op\":\"neq\",\"value\":[\"SLEEP_TASK\",\"BROKER_TASK_STOP\"]}]}");
        var (compiled, error) = ComposeCompiler.Compile(
            plan, new ComposeRunContext(new[] { "PROD-01" }, WindowStart, WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.All, WindowEnd, RollupCoverage.Unknown));
        Assert.True(error is null, error);

        var sql = compiled!.Sql;
        Assert.Equal(5, compiled.Parameters.Count);
        Assert.Equal(2, CountOccurrences(sql, "f." + ServerIdScope3));
        Assert.Equal(2, CountOccurrences(sql, "<> ALL($4)"));
        Assert.Contains("LIMIT $5", sql, StringComparison.Ordinal);
        /* Values stay bound, never interpolated — in either pass. */
        Assert.DoesNotContain("PROD-01", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("SLEEP_TASK", sql, StringComparison.Ordinal);
    }

    /* ─────────────── #4884: a wait name stored under two spellings ─────────────── */

    /* SQL Server reports a few wait names with a trailing space, which the collector stores trimmed from #4884 on,
       so history from before the upgrade holds the same wait under a second spelling. The SQL Server wait-name
       dimensions group on the trimmed name, and every filter keeps the column bare and widens the value instead. */
    [Fact]
    public void Catalog_TrailingSpaceHistory_IsExactlyTheSqlServerWaitNameDimensions()
    {
        var flagged = MeasureCatalog.Dimensions
            .Where(d => d.TrailingSpaceHistory)
            .Select(d => d.SourceTable + "." + d.Name)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToArray();

        /* pg_wait_stats.wait_type is a PostgreSQL wait event, never stored with a trailing space. */
        Assert.Equal(new[] { "query_snapshots.wait_type", "wait_stats.wait_type", "waiting_tasks.wait_type" }, flagged);
    }

    [Theory]
    [InlineData("wait_stats", "wait_time_delta_ms", "sum")]
    [InlineData("waiting_tasks", "waiting_task_duration_ms", "max")]
    [InlineData("query_snapshots", "snapshot_cpu_time_ms", "max")]
    public void Compile_WaitNameDimension_GroupsOnTheTrimmedName_AndFiltersOnTheBareColumn(string source, string measure, string aggregate)
    {
        var compiled = CompileWithParameters(
            $"{{\"source\":\"{source}\",\"measure\":\"{measure}\",\"aggregate\":\"{aggregate}\",\"topN\":10,\"groupBy\":[\"wait_type\"],\"viz\":\"bar\"," +
            "\"filters\":[{\"dimension\":\"wait_type\",\"op\":\"eq\",\"value\":\"EDC_DOPP_LOCK\"}]}");

        Assert.Contains("rtrim(f.wait_type) AS wait_type", compiled.Sql, StringComparison.Ordinal);
        Assert.Contains("GROUP BY rtrim(f.wait_type)", compiled.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("rtrim(f.wait_type) =", compiled.Sql, StringComparison.Ordinal);
        Assert.Equal(new[] { "EDC_DOPP_LOCK", "EDC_DOPP_LOCK " }, BoundArray(compiled, @"f\.wait_type = ANY\(\$(\d+)\)"));
    }

    [Theory]
    [InlineData("neq", @"f\.wait_type <> ALL\(\$\d+\)")]
    [InlineData("like", @"\(f\.wait_type LIKE (\$\d+) OR f\.wait_type LIKE \1 \|\| ' '\)")]
    [InlineData("not_like", @"NOT \(f\.wait_type LIKE (\$\d+) OR f\.wait_type LIKE \1 \|\| ' '\)")]
    [InlineData("gt", @"\(f\.wait_type > (\$\d+) AND f\.wait_type <> \1 \|\| ' '\)")]
    [InlineData("gte", @"f\.wait_type >= \$\d+")]
    [InlineData("lt", @"f\.wait_type < \$\d+")]
    [InlineData("lte", @"\(f\.wait_type <= (\$\d+) OR f\.wait_type = \1 \|\| ' '\)")]
    public void Compile_WaitNameFilter_EveryOperatorKeepsTheColumnBare(string op, string predicate)
    {
        var compiled = CompileWithParameters(
            "{\"source\":\"wait_stats\",\"measure\":\"wait_time_delta_ms\",\"aggregate\":\"sum\",\"viz\":\"stat\"," +
            $"\"filters\":[{{\"dimension\":\"wait_type\",\"op\":\"{op}\",\"value\":\"EDC_DOPP_LOCK\"}}]}}");

        Assert.Matches(predicate, compiled.Sql);
        Assert.DoesNotContain("rtrim(", compiled.Sql, StringComparison.Ordinal);
        if (op == "neq")
        {
            Assert.Equal(new[] { "EDC_DOPP_LOCK", "EDC_DOPP_LOCK " }, BoundArray(compiled, @"f\.wait_type <> ALL\(\$(\d+)\)"));
        }
    }

    [Fact]
    public void Compile_PgWaitStatsWaitType_IsLeftAsStored()
    {
        var compiled = CompileWithParameters(
            "{\"source\":\"pg_wait_stats\",\"measure\":\"pg_wait_time_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"wait_type\"],\"viz\":\"bar\"," +
            "\"filters\":[{\"dimension\":\"wait_type\",\"op\":\"eq\",\"value\":\"Lock\"}]}");

        Assert.DoesNotContain("rtrim(", compiled.Sql, StringComparison.Ordinal);
        Assert.Equal(new[] { "Lock" }, BoundArray(compiled, @"f\.wait_type = ANY\(\$(\d+)\)"));
    }

    private static ComposeCompiled CompileWithParameters(string json)
    {
        var (compiled, error) = ComposeCompiler.Compile(
            ValidPlan(json), new ComposeRunContext(null, WindowStart, WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.All, WindowEnd, RollupCoverage.Unknown));
        Assert.True(error is null, error);
        return compiled!;
    }

    /// <summary>The text array bound to the one placeholder <paramref name="pattern"/> captures.</summary>
    private static string[] BoundArray(ComposeCompiled compiled, string pattern)
    {
        var match = Assert.Single(Regex.Matches(compiled.Sql, pattern));
        var ordinal = int.Parse(match.Groups[1].Value, CultureInfo.InvariantCulture);
        return Assert.IsType<string[]>(compiled.Parameters[ordinal - 1].Value);
    }

    [Fact]
    public void Compile_RankedTimeSeries_ModuleJoinDim_JoinsInBothPasses_WithTheWithTopLevel()
    {
        /* object_name is the #1568 stitched dimension: the module CTE (m) comes first, the rank CTE joins
           it (rank one population), and the series pass joins it again (chart the same population). Both
           passes go through the SAME ColumnRef, so the #2737 ad-hoc fold rides along: the '(ad hoc)'
           bucket ranks and charts as an ordinary member, never a NULL that membership would drop. */
        var sql = Compile(ValidPlan("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":10,\"groupBy\":[\"object_name\"],\"viz\":\"line\"}"));

        Assert.StartsWith("WITH m AS (", sql, StringComparison.Ordinal);
        Assert.Contains(", topn AS (", sql, StringComparison.Ordinal);
        Assert.Equal(2, CountOccurrences(sql, "LEFT JOIN m ON m.sql_handle = f.sql_handle"));
        Assert.Contains(
            $"t.object_name IS NOT DISTINCT FROM COALESCE(m.object_name, '{MeasureCatalog.AdHocLabel}')",
            sql, StringComparison.Ordinal);
        Assert.True(
            sql.IndexOf(", topn AS (", StringComparison.Ordinal) < sql.IndexOf("SELECT * FROM (", StringComparison.Ordinal),
            "both CTEs must precede the row-cap wrapper");
    }

    private static int CountOccurrences(string haystack, string needle)
    {
        var count = 0;
        for (var i = haystack.IndexOf(needle, StringComparison.Ordinal); i >= 0; i = haystack.IndexOf(needle, i + needle.Length, StringComparison.Ordinal))
        {
            count++;
        }

        return count;
    }

    [Fact]
    public void Compile_RejectsTooFineABucketOverTooWideAWindow()
    {
        var plan = ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"minute\",\"viz\":\"line\"}");
        var start = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var end = start.AddDays(60); /* 60 days of minutes >> MaxBuckets */
        var (compiled, error) = ComposeCompiler.Compile(plan, new ComposeRunContext(null, start, end, ComposeRunContext.NoVariables, RollupAvailability.All, end, RollupCoverage.Unknown));
        Assert.Null(compiled);
        Assert.Contains("points", error!, StringComparison.OrdinalIgnoreCase);
    }

    /* ─────────────── CAGG read-routing (age-based source selection) ─────────────── */

    private static (ComposeCompiled? Compiled, string? Error) CompileAged(string planJson, int daysOld, string[]? servers = null)
    {
        var plan = ValidPlan(planJson);
        var end = WindowEnd;                 /* EndUtc serves as "now" in the compiler */
        var start = end.AddDays(-daysOld);
        /* NowUtc = end here on purpose: these pins predate #1606 and reason about age relative to the window end. */
        return ComposeCompiler.Compile(plan, new ComposeRunContext(servers, start, end, ComposeRunContext.NoVariables, RollupAvailability.All, end, RollupCoverage.Unknown));
    }

    [Fact]
    public void Compile_OldWindow_RoutesQueryStatsToHourlyCagg_RemappingColumns()
    {
        var (compiled, error) = CompileAged(
            "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}", daysOld: 10);
        Assert.True(error is null, error);
        var sql = compiled!.Sql;
        Assert.Contains("FROM collect.query_stats_hourly AS f", sql, StringComparison.Ordinal);
        Assert.Contains("CAST(SUM(f.worker_time_sum) AS double precision)", sql, StringComparison.Ordinal);
        Assert.Contains("date_trunc('hour', f.bucket)", sql, StringComparison.Ordinal);  /* the CAGG time column */
        Assert.DoesNotContain("delta_worker_time", sql, StringComparison.Ordinal);       /* not the raw column */
    }

    [Fact]
    public void Compile_VeryOldWindow_RoutesToDailyCagg_AndCoarsensDisplayGrainToDay()
    {
        /* hour requested, but 120 days old -> daily CAGG, and the grain clamps up to day (can't render finer). */
        var (compiled, error) = CompileAged(
            "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}", daysOld: 120);
        Assert.True(error is null, error);
        Assert.Contains("FROM collect.query_stats_daily AS f", compiled!.Sql, StringComparison.Ordinal);
        Assert.Contains("date_trunc('day', f.bucket)", compiled.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_OldWindow_AvgRemapsToSumOverSampleCount()
    {
        var (compiled, error) = CompileAged(
            "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\"}", daysOld: 10);
        Assert.True(error is null, error);
        Assert.Contains("CAST(SUM(f.worker_time_sum)::numeric / NULLIF(SUM(f.sample_count), 0) AS double precision)", compiled!.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_OldWindow_SumRatio_RemapsBothOperands()
    {
        var (compiled, error) = CompileAged(
            "{\"source\":\"query_stats\",\"ratio\":\"query_avg_elapsed_us\",\"timeBucket\":\"hour\",\"viz\":\"line\"}", daysOld: 10);
        Assert.True(error is null, error);
        Assert.Contains("SUM(f.elapsed_time_sum) AS double precision) / NULLIF(SUM(f.execution_count_sum), 0)", compiled!.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_OldWindow_QueryStore_WeightedRatio_RoutesToCagg_RemapsWeightedMean()
    {
        /* A 10-day window routes QS to the hourly CAGG; the weighted mean remaps to the reshaped weighted-sum over
           execution_count_sum (exact, not an avg-of-avgs). Since #1849 that is the CORRECTED hourly — same
           column names, so the compiled expression is byte-identical and only the relation changed. A >21d
           window would route to the corrected daily. */
        var (compiled, error) = CompileAged(
            "{\"source\":\"query_store_stats\",\"ratio\":\"qs_avg_duration_us\",\"timeBucket\":\"hour\",\"viz\":\"line\"}", daysOld: 10);
        Assert.True(error is null, error);
        Assert.Contains("FROM collect.query_store_stats_corrected_hourly AS f", compiled!.Sql, StringComparison.Ordinal);
        Assert.Contains("SUM(f.duration_us_weighted_sum) AS double precision) / NULLIF(SUM(f.execution_count_sum), 0)", compiled.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_OldWindow_QueryStore_WeightedSum_RoutesToCagg_ReadsTheWeightedSumColumnAlone()
    {
        /* #2732: the total remaps to the reshaped CAGG's pre-multiplied product-sum DIRECTLY — the corrected
           rollups materialize SUM(avg * execution_count) as cpu_us_weighted_sum, so the total re-aggregates
           additively with no denominator and no NULLIF. */
        var (compiled, error) = CompileAged(
            "{\"source\":\"query_store_stats\",\"ratio\":\"qs_total_cpu_us\",\"timeBucket\":\"hour\",\"viz\":\"line\"}", daysOld: 10);
        Assert.True(error is null, error);
        Assert.Contains("FROM collect.query_store_stats_corrected_hourly AS f", compiled!.Sql, StringComparison.Ordinal);
        Assert.Contains("CAST(SUM(f.cpu_us_weighted_sum) AS double precision)", compiled.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("NULLIF", compiled.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("avg_cpu_time_us", compiled.Sql, StringComparison.Ordinal); /* not the raw column */
    }

    [Fact]
    public void Compile_VeryOldWindow_QueryStore_RoutesToDailyCagg()
    {
        /* A 120-day QS window routes to the corrected daily (same weighted-sum columns as the hourly). This
           helper measures no coverage, and #1869's day-grain daily wins only on positive evidence that it
           holds the window — so with none, the corrected daily keeps it. */
        var (compiled, error) = CompileAged(
            "{\"source\":\"query_store_stats\",\"ratio\":\"qs_avg_duration_us\",\"timeBucket\":\"day\",\"viz\":\"line\"}", daysOld: 120);
        Assert.True(error is null, error);
        Assert.Contains("FROM collect.query_store_stats_corrected_daily AS f", compiled!.Sql, StringComparison.Ordinal);
        Assert.Contains("SUM(f.duration_us_weighted_sum) AS double precision) / NULLIF(SUM(f.execution_count_sum), 0)", compiled.Sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// #1869 end to end through the COMPILER, not just the router: once the day-grain daily has measurably
    /// materialized the window, the compiled SQL names it — and names nothing else differently. The projection
    /// is asserted byte-for-byte against the corrected daily's, because the whole design rests on the two
    /// carrying identical column names so ComposeCaggValueMapper and every composed panel are untouched.
    /// </summary>
    [Fact]
    public void Compile_VeryOldWindow_QueryStore_DayGrainDailyCovered_RoutesThereWithTheSameProjection()
    {
        var plan = ValidPlan("{\"source\":\"query_store_stats\",\"ratio\":\"qs_avg_duration_us\",\"timeBucket\":\"day\",\"viz\":\"line\"}");
        var end = WindowEnd;
        var start = end.AddDays(-40);

        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                [TimescaleSupport.QueryStoreStatsCorrectedDailyView] = end.AddDays(-60),
                [TimescaleSupport.QueryStoreStatsDayGrainDailyView] = end.AddDays(-60),
            },
            new Dictionary<string, DateTime>(StringComparer.Ordinal));

        var (compiled, error) = ComposeCompiler.Compile(
            plan, new ComposeRunContext(null, start, end, ComposeRunContext.NoVariables, RollupAvailability.All, end, coverage));

        Assert.True(error is null, error);
        Assert.Contains("FROM collect.query_store_stats_daygrain_daily AS f", compiled!.Sql, StringComparison.Ordinal);
        Assert.Contains("SUM(f.duration_us_weighted_sum) AS double precision) / NULLIF(SUM(f.execution_count_sum), 0)", compiled.Sql, StringComparison.Ordinal);
        Assert.Contains("date_trunc('day', f.bucket)", compiled.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_OldWindow_NonCaggTable_StaysRaw()
    {
        var (compiled, _) = CompileAged(
            "{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}", daysOld: 40);
        Assert.Contains("FROM collect.wait_stats AS f", compiled!.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("_hourly", compiled.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("_daily", compiled.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_OldWindow_ObjectName_RoutesToCagg_JoinsModuleMap()
    {
        /* object_name on query_stats now routes to the CAGG (120d -> daily) and joins the retained module_map for
           attribution, instead of the window-bounded procedure_stats #1568 CTE. */
        var (compiled, error) = CompileAged(
            "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"object_name\"],\"viz\":\"bar\"}",
            daysOld: 120, servers: new[] { "PROD-01" });
        Assert.True(error is null, error);
        Assert.Contains("FROM collect.query_stats_daily AS f", compiled!.Sql, StringComparison.Ordinal);
        Assert.Contains("LEFT JOIN collect.module_map AS m ON m.sql_handle = f.sql_handle AND m.server_name = f.server_name", compiled.Sql, StringComparison.Ordinal);
        Assert.Contains("m.object_name", compiled.Sql, StringComparison.Ordinal);        /* attribution from the map */
        Assert.DoesNotContain("ROW_NUMBER()", compiled.Sql, StringComparison.Ordinal);   /* not the raw #1568 CTE */
        /* #2737: the module_map join's misses are NULL exactly like the CTE's — the fold applies on BOTH routes. */
        Assert.Contains("COALESCE(m.object_name, '(ad hoc)') AS object_name", compiled.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_OldWindow_Statement_RoutesToCagg_WithTheHashFallback()
    {
        /* statement is CAGG-coverable for the same reason object_name is (#2737): the query_stats CAGG carries
           sql_handle for the module_map join AND query_hash for the fallback identity. Without the router
           coverage entry every statement panel would silently pin to raw (4d retention) and read empty on
           older windows. */
        var (compiled, error) = CompileAged(
            "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"statement\"],\"viz\":\"bar\"}",
            daysOld: 120, servers: new[] { "PROD-01" });
        Assert.True(error is null, error);
        Assert.Contains("FROM collect.query_stats_daily AS f", compiled!.Sql, StringComparison.Ordinal);
        Assert.Contains("LEFT JOIN collect.module_map AS m", compiled.Sql, StringComparison.Ordinal);
        Assert.Contains("COALESCE(m.object_name, f.query_hash) AS statement", compiled.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_RecentWindow_QueryStats_StaysRaw()
    {
        /* The 6-hour helper window is well inside the raw horizon -> raw columns, byte-for-byte as before. */
        var sql = Compile(ValidPlan("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}"));
        Assert.Contains("FROM collect.query_stats AS f", sql, StringComparison.Ordinal);
        Assert.Contains("delta_worker_time", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("worker_time_sum", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_ResolvesAVariableToABoundValue()
    {
        var plan = ValidPlan(
            "{\"source\":\"file_io_stats\",\"measure\":\"file_read_bytes\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"," +
            "\"filters\":[{\"dimension\":\"database_name\",\"op\":\"eq\",\"value\":\"$db\"}]}",
            "db");
        var sql = Compile(plan, variables: new Dictionary<string, string?>(StringComparer.Ordinal) { ["db"] = "Sales" });
        Assert.Contains("= ANY($", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("Sales", sql, StringComparison.Ordinal);
    }

    /* ─────────────────────────── ValidateDefinition: v1/v2 dispatch ─────────────────────────── */

    [Fact]
    public void ValidateDefinition_AcceptsAComposedPanel()
    {
        var ok = DarlingWebEndpoints.ValidateDefinition(
            "{\"panels\":[{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}]}");
        Assert.True(ok.IsValid, ok.Error);
    }

    [Fact]
    public void ValidateDefinition_AcceptsAMixedV1AndV2Definition()
    {
        var ok = DarlingWebEndpoints.ValidateDefinition(
            "{\"variables\":[{\"name\":\"db\",\"dimension\":\"database_name\"}]," +
            "\"panels\":[{\"read\":\"get_wait_stats\",\"viz\":\"table\"}," +
            "{\"source\":\"procedure_stats\",\"measure\":\"proc_elapsed_us\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\"," +
            "\"filters\":[{\"dimension\":\"database_name\",\"op\":\"eq\",\"value\":\"$db\"}]}]}");
        Assert.True(ok.IsValid, ok.Error);
    }

    [Fact]
    public void ValidateDefinition_RejectsABadComposedPanel_NamingThePanel()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"panels\":[{\"source\":\"wait_stats\",\"measure\":\"nope\",\"aggregate\":\"sum\",\"viz\":\"table\"}]}");
        Assert.False(result.IsValid);
        Assert.Contains("panel 0", result.Error!, StringComparison.Ordinal);
        Assert.Contains("unknown measure", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateDefinition_RejectsAComposedPanelWithAnUndeclaredVariable()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"panels\":[{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"viz\":\"table\"," +
            "\"filters\":[{\"dimension\":\"wait_type\",\"op\":\"eq\",\"value\":\"$nope\"}]}]}");
        Assert.False(result.IsValid);
        Assert.Contains("undeclared variable", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateDefinition_RejectsBadViewVariables()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"variables\":[{\"name\":\"x\",\"dimension\":\"nope\"}],\"panels\":[{\"read\":\"get_wait_stats\",\"viz\":\"table\"}]}");
        Assert.False(result.IsValid);
        Assert.Contains("dimension", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    /* ─────────────────────────── /api/catalog v2 ─────────────────────────── */

    [Fact]
    public void Catalog_CarriesTheComposeSection()
    {
        var catalog = DarlingWebEndpoints.BuildCatalogNode();

        /* v1 keys stay intact. */
        Assert.NotNull(catalog["reads"]);
        Assert.NotNull(catalog["viz"]);

        var compose = Assert.IsType<JsonObject>(catalog["compose"]);
        var measures = Assert.IsType<JsonArray>(compose["measures"]);
        Assert.Equal(MeasureCatalog.Measures.Count, measures.Count);
        Assert.NotNull(compose["dimensions"]);
        Assert.NotNull(compose["unitFamilies"]);
        Assert.NotNull(compose["aggregates"]);
        Assert.NotNull(compose["timeBuckets"]);
        Assert.NotNull(compose["filterOps"]);

        /* #4198: describe_custom_view_catalog's MCP default is now COMPACT (measures grouped by source, most
           fields dropped) to fit the tool's 32 KB response budget, but /api/catalog routes here — straight to
           BuildComposeCatalogNode(), never through the MCP tool method or its new compact/source-filter logic —
           so the web Custom Views editor must still see every measure at full per-field detail, unfiltered and
           ungrouped. A regression that wired /api/catalog through the compact builder would drop these fields. */
        var firstMeasure = Assert.IsType<JsonObject>(measures[0]);
        Assert.NotNull(firstMeasure["appliesTo"]);
        Assert.NotNull(firstMeasure["allowedDimensions"]);
        Assert.NotNull(firstMeasure["category"]);
        Assert.Null(compose["compact"]);
    }

    [Fact]
    public void CatalogNode_LabelSuffix_MatchesTheHelper_AndSkipsWindowTotalsAndScalars()
    {
        var compose = Assert.IsType<JsonObject>(DarlingWebEndpoints.BuildCatalogNode()["compose"]);
        var nodes = Assert.IsType<JsonArray>(compose["measures"]).Select(n => Assert.IsType<JsonObject>(n))
            .ToDictionary(n => n["key"]!.GetValue<string>(), StringComparer.Ordinal);

        foreach (var m in MeasureCatalog.Measures)
        {
            if (m.Kind != MeasureKind.Ratio || m.RatioMode == MeasureRatioMode.WeightedSum)
                Assert.False(nodes[m.Key].ContainsKey("labelSuffix"));
            else
                Assert.Equal(" (ratio)", nodes[m.Key]["labelSuffix"]!.GetValue<string>());
        }

        Assert.Contains(MeasureCatalog.Measures, m => m.RatioMode == MeasureRatioMode.WeightedSum && m.Kind == MeasureKind.Ratio);
        Assert.False(nodes["qs_total_duration_us"].ContainsKey("labelSuffix"));
        Assert.False(nodes["qs_total_cpu_us"].ContainsKey("labelSuffix"));
    }

    /* ─────────────────────────── DoS backstop + loopback scrub (provisioning) ─────────────────────────── */

    [Fact]
    public void Provisioning_SetsStatementTimeout_OnViewerAndMcp_NotAdmin()
    {
        var sql = DarlingManagedRoles.BuildProvisioningSql(ProvisioningTestSecrets.Admin, ProvisioningTestSecrets.Viewer, ProvisioningTestSecrets.Mcp);
        Assert.Contains($"ALTER ROLE viewer SET statement_timeout = '{ComposeLimits.StatementTimeout}';", sql, StringComparison.Ordinal);
        Assert.Contains($"ALTER ROLE mcp    SET statement_timeout = '{ComposeLimits.StatementTimeout}';", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("ALTER ROLE admin  SET statement_timeout", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Provisioning_HasNoStaleLoopbackComment()
    {
        var sql = DarlingManagedRoles.BuildProvisioningSql(ProvisioningTestSecrets.Admin, ProvisioningTestSecrets.Viewer, ProvisioningTestSecrets.Mcp);
        Assert.DoesNotContain("LOOPBACK-ONLY", sql, StringComparison.Ordinal);
    }

    /* ─────────────────────────── fleet / multi-server (§2b + Flow B) ─────────────────────────── */

    [Fact]
    public void Compile_Fleet_HasNoServerPredicate_WhenNoServerScope()
    {
        var sql = Compile(ValidPlan("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"bar\"}"));
        Assert.DoesNotContain("server_name = ANY", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_MultiServer_BindsServerNameArray_NeverInterpolated()
    {
        var sql = Compile(
            ValidPlan("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"bar\"}"),
            new[] { "PROD-01", "PROD-02" });
        Assert.Contains("server_name = ANY($", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("PROD-01", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("PROD-02", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_GroupByServer_SelectsServerName_OnAServerGrainMeasure()
    {
        /* Flow B's grain-trap alternative: "top servers by CPU" — group a server-grain gauge by the universal
           server dimension across the fleet. */
        var sql = Compile(ValidPlan("{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"topN\":5,\"groupBy\":[\"server\"],\"viz\":\"bar\"}"));
        Assert.Contains("server_name AS server", sql, StringComparison.Ordinal);
        Assert.Contains("GROUP BY", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void TryParsePanel_AllowsServer_AsFilterAndGroupBy_OnEveryMeasure()
    {
        /* server is universal even on a measure with NO declared dimensions (cpu is server-grain). */
        var plan = ValidPlan(
            "{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"topN\":5,\"groupBy\":[\"server\"],\"viz\":\"bar\"," +
            "\"filters\":[{\"dimension\":\"server\",\"op\":\"eq\",\"value\":[\"A\",\"B\"]}]}");
        Assert.Single(plan.GroupBy);
        Assert.Single(plan.Filters);
    }

    /* ─────────────────────────── viz ↔ mode coherence (§4) ─────────────────────────── */

    [Theory]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"pie\"}", "not a time series")]
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"line\"}", "ranked")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"stacked\"}", "needs a group-by")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"viz\":\"line\"}", "single value")]
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"viz\":\"bar\"}", "needs a group-by")]
    /* D2: stacked-bar behaves exactly like stacked — a time-series viz that needs a group-by, rejected for ranked/scalar. */
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"stacked-bar\"}", "needs a group-by")]
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"stacked-bar\"}", "ranked")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"viz\":\"stacked-bar\"}", "single value")]
    public void TryParsePanel_RejectsIncoherentVizForMode(string json, string expectedFragment)
    {
        Assert.Contains(expectedFragment, RejectReason(json), StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"area\"}")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"groupBy\":[\"wait_type\"],\"viz\":\"stacked\"}")]
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"pie\"}")]
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"viz\":\"stat\"}")]
    /* D2: stacked-bar accepted for a grouped time series, exactly like stacked. */
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"groupBy\":[\"wait_type\"],\"viz\":\"stacked-bar\"}")]
    public void TryParsePanel_AcceptsCoherentVizForMode(string json)
    {
        var (plan, error) = ComposeSpec.TryParsePanel(PanelJson(json), Array.Empty<string>());
        Assert.True(error is null, error);
        Assert.NotNull(plan);
    }

    /* ─────────────────────────── acceptance flows compile end-to-end ─────────────────────────── */

    [Fact]
    public void FlowA_AvgProcedureElapsed_LikePattern_OnServer_ValidatesAndCompiles()
    {
        /* Acceptance Flow A: "avg procedure elapsed LIKE 'dbo.usp_Payment%' on $server, 24h → line." The panel
           validates against the catalog + declared $server, then compiles to a schema-qualified, fully-bound,
           time-bucketed, server-scoped query. */
        var panel =
            "{\"source\":\"procedure_stats\",\"measure\":\"proc_elapsed_us\",\"aggregate\":\"avg\"," +
            "\"timeBucket\":\"hour\",\"viz\":\"line\"," +
            "\"filters\":[{\"dimension\":\"object_name\",\"op\":\"like\",\"value\":\"dbo.usp_Payment%\"}]}";

        var (plan, error) = ComposeSpec.TryParsePanel(PanelJson(panel), new[] { "srv" });
        Assert.True(error is null, error);

        var sql = Compile(plan!, new[] { "PROD-01" }); /* $server resolved to one server */
        Assert.Contains("collect.procedure_stats", sql, StringComparison.Ordinal);
        Assert.Contains("date_trunc('hour'", sql, StringComparison.Ordinal);
        Assert.Contains("LIKE $", sql, StringComparison.Ordinal);
        Assert.Contains("server_name = ANY($", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("usp_Payment", sql, StringComparison.Ordinal); /* the pattern is bound, not interpolated */
        Assert.DoesNotContain("config.", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void FlowB_TopDatabasesByCpu_AcrossTheFleet_ValidatesAndCompiles()
    {
        /* Acceptance Flow B: "top-10 databases by CPU across the fleet → bar." No server scope = whole fleet
           (no server predicate), grouped by database, ranked, bounded by a LIMIT. */
        var panel =
            "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\"," +
            "\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"bar\"}";

        var plan = ValidPlan(panel);
        var sql = Compile(plan); /* no server scope => whole fleet */
        Assert.Contains("collect.query_stats", sql, StringComparison.Ordinal);
        Assert.Contains("f.database_name", sql, StringComparison.Ordinal);
        Assert.Contains("GROUP BY", sql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY value DESC", sql, StringComparison.Ordinal);
        Assert.Contains("LIMIT $", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("server_name = ANY", sql, StringComparison.Ordinal); /* fleet-wide, no server filter */
        Assert.DoesNotContain("config.", sql, StringComparison.Ordinal);
    }

    /* ─────────────────────────── B3 full catalog fill ─────────────────────────── */

    [Fact]
    public void B3_Catalog_CoversTheExpectedSources()
    {
        /* The B3 fill: every remaining collector table with composable measures is in the catalog (config
           snapshots + query_store are deliberately excluded — see the source comments). */
        var sources = MeasureCatalog.Measures.Select(m => m.SourceTable).ToHashSet(StringComparer.Ordinal);
        foreach (var expected in new[]
        {
            "latch_stats", "spinlock_stats", "cpu_scheduler_stats", "plan_cache_stats", "memory_stats",
            "memory_clerks", "memory_grant_stats", "tempdb_stats", "database_size_stats", "index_object_stats",
            "session_stats", "session_summary_stats", "waiting_tasks", "query_snapshots",
            "blocked_process_reports", "dmv_blocking_snapshots", "deadlocks", "system_health_events",
            "default_trace_events", "running_jobs", "job_history", "perfmon_stats", "query_store_stats",
            "ag_database_replica_states",
        })
        {
            Assert.True(sources.Contains(expected), $"catalog is missing a measure for '{expected}'.");
        }
    }

    [Fact]
    public void B3_CountOnlyEventMeasure_CompilesToCountStar()
    {
        var sql = Compile(ValidPlan("{\"source\":\"deadlocks\",\"measure\":\"deadlock_count\",\"aggregate\":\"count\",\"timeBucket\":\"hour\",\"viz\":\"line\"}"));
        Assert.Contains("collect.deadlocks", sql, StringComparison.Ordinal);
        Assert.Contains("COUNT(*)", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("config.", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void B3_ServerGrainGauge_CompilesAndGroupsByServer()
    {
        /* A server-grain gauge (memory) grouped by the universal server dimension = "top servers by memory". */
        var sql = Compile(ValidPlan("{\"source\":\"memory_stats\",\"measure\":\"mem_total_server_mb\",\"aggregate\":\"avg\",\"topN\":5,\"groupBy\":[\"server\"],\"viz\":\"bar\"}"));
        Assert.Contains("collect.memory_stats", sql, StringComparison.Ordinal);
        Assert.Contains("AVG(", sql, StringComparison.Ordinal);
        Assert.Contains("server_name AS server", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void B3_PerEventMeasure_SupportsCountAndPercentile()
    {
        /* blocked_process_reports: COUNT of reports, and a true p95 block duration (per-event rows exist). */
        var count = Compile(ValidPlan("{\"source\":\"blocked_process_reports\",\"measure\":\"bpr_wait_time_ms\",\"aggregate\":\"count\",\"timeBucket\":\"hour\",\"viz\":\"line\"}"));
        Assert.Contains("COUNT(*)", count, StringComparison.Ordinal);

        var p95 = Compile(ValidPlan("{\"source\":\"blocked_process_reports\",\"measure\":\"bpr_wait_time_ms\",\"aggregate\":\"percentile_cont\",\"timeBucket\":\"hour\",\"viz\":\"line\"}"));
        Assert.Contains("percentile_cont(0.95)", p95, StringComparison.Ordinal);
    }

    [Fact]
    public void B3_AvgPerExecutionRatio_CompilesToWeightedSumOverSum()
    {
        /* "avg procedure duration per execution" — the execution-WEIGHTED ratio SUM(elapsed)/SUM(execs), NOT an
           avg-of-avgs. Proves the bread-and-butter same-source ratio (design §2c). */
        var sql = Compile(ValidPlan("{\"source\":\"procedure_stats\",\"ratio\":\"proc_avg_elapsed_us\",\"timeBucket\":\"hour\",\"viz\":\"line\"}"));
        Assert.Contains("collect.procedure_stats", sql, StringComparison.Ordinal);
        Assert.Contains("NULLIF(SUM(", sql, StringComparison.Ordinal);
        Assert.Contains("delta_elapsed_time", sql, StringComparison.Ordinal);
        Assert.Contains("delta_execution_count", sql, StringComparison.Ordinal);
    }

    /* ─────────────────────── #1687: the row cap keeps the NEWEST slice, and says so ─────────────────────── */

    [Fact]
    public void TimeSeries_RowCap_KeepsTheNewestBuckets_ViaADescLimitedSubquery()
    {
        /* The bug: "ORDER BY bucket LIMIT 10000" returns the EARLIEST 10,000 rows, so a grouped
           minute-grain 24h panel rendered its first ~87 minutes as if that were the window. The cap now
           applies DESC inside a subquery, and the survivors are re-sorted ascending for the renderer. */
        var sql = Compile(ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"minute\",\"groupBy\":[\"wait_type\"],\"viz\":\"stacked\"}"));

        Assert.Contains("SELECT * FROM (", sql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY bucket DESC\nLIMIT " + ComposeLimits.HardRowCap + "\n) AS capped\nORDER BY bucket", sql, StringComparison.Ordinal);

        /* The inner ORDER BY must be the DESC one — an ascending inner sort would re-introduce the bug
           while still looking wrapped. */
        Assert.DoesNotContain("ORDER BY bucket\nLIMIT", sql, StringComparison.Ordinal);

        /* The cap survives as the LAST thing applied inside the subquery, and the outer sort is what the
           renderer consumes. */
        Assert.EndsWith("ORDER BY bucket", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void TimeSeries_RowCap_WrapperOpensAfterTheCte_SoTheWithStaysTopLevel()
    {
        /* A module-join panel emits "WITH m AS (...)" first. The wrapper must open AFTER it: swallowing
           the CTE into the subquery would be a different (and in some engines invalid) statement, and
           the join would lose its source. */
        var sql = Compile(ValidPlan("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"groupBy\":[\"object_name\"],\"viz\":\"line\"}"));

        Assert.StartsWith("WITH ", sql, StringComparison.Ordinal);
        Assert.True(
            sql.IndexOf("WITH ", StringComparison.Ordinal) < sql.IndexOf("SELECT * FROM (", StringComparison.Ordinal),
            "the row-cap wrapper must open after the CTE, not before it");
    }

    [Fact]
    public void RankedAndScalar_AreUntouchedByTheRowCapWrapper()
    {
        /* Ranked's LIMIT is the caller's own topN — reaching it is the request being honored, not
           truncation — and Scalar is one row. Neither gets the wrapper. */
        var ranked = Compile(ValidPlan("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"bar\"}"));
        Assert.DoesNotContain("SELECT * FROM (", ranked, StringComparison.Ordinal);
        Assert.DoesNotContain(") AS capped", ranked, StringComparison.Ordinal);
        Assert.Contains("ORDER BY value DESC", ranked, StringComparison.Ordinal);

        var scalar = Compile(ValidPlan("{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"viz\":\"stat\"}"));
        Assert.DoesNotContain("SELECT * FROM (", scalar, StringComparison.Ordinal);
        Assert.EndsWith("LIMIT 1", scalar, StringComparison.Ordinal);
    }

    [Fact]
    public void RowCapNotice_FiresAtExactlyTheCap_AndNotBelowIt()
    {
        /* Exactly-at-cap is the only detectable signal: the compiler cannot know buckets x groups ahead
           of time, because group cardinality is a property of the DATA, not the spec. */
        Assert.Null(ComposeStoreAvailability.BuildRowCapNotice(PanelMode.TimeSeries, ComposeLimits.HardRowCap - 1));
        Assert.Null(ComposeStoreAvailability.BuildRowCapNotice(PanelMode.TimeSeries, 0));

        var notice = ComposeStoreAvailability.BuildRowCapNotice(PanelMode.TimeSeries, ComposeLimits.HardRowCap);
        Assert.NotNull(notice);
        /* #7729: a sentence starts with a capital, has no dash, and names where the capped data starts when the rows say so. */
        Assert.StartsWith("Row cap reached.", notice, StringComparison.Ordinal);
        Assert.DoesNotContain("—", notice, StringComparison.Ordinal);
        Assert.Contains("most recent", notice, StringComparison.Ordinal);
        var rows = new System.Text.Json.Nodes.JsonArray(
            new System.Text.Json.Nodes.JsonObject { ["bucket"] = "2026-11-03T08:00:00", ["value"] = 1 },
            new System.Text.Json.Nodes.JsonObject { ["bucket"] = "2026-11-02T20:30:00", ["value"] = 2 });
        var first = ComposePanelRunner.EarliestBucket(rows);
        Assert.Equal(new DateTime(2026, 11, 2, 20, 30, 0, DateTimeKind.Utc), first);
        Assert.Contains("buckets of the window, from 2026-11-02 20:30 UTC, not the whole of it", ComposeStoreAvailability.BuildRowCapNotice(PanelMode.TimeSeries, ComposeLimits.HardRowCap, first), StringComparison.Ordinal);
        Assert.Null(ComposePanelRunner.EarliestBucket(new System.Text.Json.Nodes.JsonArray()));

        /* Names both escape hatches, because "it was truncated" without "here is what to do" is only
           half the fix. */
        Assert.Contains("Coarsen the time bucket", notice, StringComparison.Ordinal);
        Assert.Contains("narrow the group-by", notice, StringComparison.Ordinal);
    }

    [Fact]
    public void CombineNotices_ShowsEveryNoticeThatApplies_NotJustTheFirst()
    {
        /* Retention truncates the OLD end of a window and the row cap now truncates the old end too (by
           keeping the newest buckets) — a long grouped panel on a retention-active store hits both. The
           panel in the most trouble is exactly the one that must not have half its explanation dropped. */
        Assert.Null(ComposeStoreAvailability.CombineNotices(null, null));
        Assert.Equal("only one", ComposeStoreAvailability.CombineNotices(null, "only one"));
        Assert.Equal("only one", ComposeStoreAvailability.CombineNotices("only one", null));
        Assert.Equal("first second", ComposeStoreAvailability.CombineNotices("first", "second"));

        /* An empty or whitespace notice is not a notice — it must not produce a stray separator or an
           empty strip on the page. */
        Assert.Null(ComposeStoreAvailability.CombineNotices("", "   "));
        Assert.Equal("real", ComposeStoreAvailability.CombineNotices("", "real"));
    }

    [Fact]
    public void RowCapNotice_IsTimeSeriesOnly()
    {
        /* A Ranked panel returning exactly topN rows is the request being satisfied. Warning there would
           be a false alarm on the most ordinary result there is. */
        Assert.Null(ComposeStoreAvailability.BuildRowCapNotice(PanelMode.Ranked, ComposeLimits.HardRowCap));
        Assert.Null(ComposeStoreAvailability.BuildRowCapNotice(PanelMode.Scalar, ComposeLimits.HardRowCap));

        /* Rank-then-bucket (#2734) is a time series to the cap: its row count is series x buckets (the
           bound topN LIMIT lives in the rank CTE, not on the output rows), so exactly-at-cap means the
           newest-bucket truncation happened and must be said. */
        Assert.NotNull(ComposeStoreAvailability.BuildRowCapNotice(PanelMode.RankedTimeSeries, ComposeLimits.HardRowCap));
        Assert.Null(ComposeStoreAvailability.BuildRowCapNotice(PanelMode.RankedTimeSeries, ComposeLimits.HardRowCap - 1));
    }

    /* ─────────────────────────── #991 Availability Group measures ─────────────────────────── */

    [Fact]
    public void Ag_Measures_AreAllGaugesOnTheDatabaseGrainTable()
    {
        /* The queues, rates and lag are recomputed from the CURRENT backlog on every read, so every one is
           a Gauge — non-summable, avg/min/max only. A Cumulative or Delta archetype here would let the
           composer SUM a backlog over a window and report a number that means nothing. */
        var agMeasures = MeasureCatalog.Measures
            .Where(m => string.Equals(m.SourceTable, "ag_database_replica_states", StringComparison.Ordinal))
            .ToList();

        Assert.Equal(7, agMeasures.Count);

        foreach (var measure in agMeasures)
        {
            Assert.Equal(MeasureKind.Scalar, measure.Kind);
            Assert.Equal(MeasureArchetype.Gauge, measure.Archetype);
            Assert.Null(measure.AggregationColumn);
            Assert.Null(measure.DeltaColumn);
            Assert.Equal(new[] { ComposeAggregate.Avg, ComposeAggregate.Min, ComposeAggregate.Max }, measure.ValidAggs);
            Assert.DoesNotContain(ComposeAggregate.Sum, measure.ValidAggs);
            Assert.Equal("Availability Groups", measure.Category);
        }

        Assert.Equal(
            new[] { "ag_est_redo_drain_min", "ag_est_send_drain_min", "ag_log_send_queue", "ag_log_send_rate", "ag_redo_queue", "ag_redo_rate", "ag_secondary_lag" },
            agMeasures.Select(m => m.Key).OrderBy(k => k, StringComparer.Ordinal).ToArray());
    }

    [Fact]
    public void Ag_Measures_CarryTheDmvsNativeUnits()
    {
        /* Straight from the DMV: the queues are KB, the rates KB/second, the lag seconds. Getting a unit
           wrong here silently mis-scales every chart built on it. The two rates ride the bytes family
           because the catalog has no per-second family — the display name carries the "per second". */
        foreach (var key in new[] { "ag_log_send_queue", "ag_redo_queue", "ag_log_send_rate", "ag_redo_rate" })
        {
            var measure = MeasureCatalog.Measure(key)!;
            Assert.Equal("kb", measure.NativeUnit);
            Assert.Equal(MeasureCatalog.FamilyBytes, measure.UnitFamily);
        }

        Assert.Contains("per second", MeasureCatalog.Measure("ag_log_send_rate")!.DisplayName, StringComparison.Ordinal);
        Assert.Contains("per second", MeasureCatalog.Measure("ag_redo_rate")!.DisplayName, StringComparison.Ordinal);

        var lag = MeasureCatalog.Measure("ag_secondary_lag")!;
        Assert.Equal("s", lag.NativeUnit);
        Assert.Equal(MeasureCatalog.FamilyDuration, lag.UnitFamily);

        /* Backlog and lag default to the worst reading in the bucket; the rates to the sustained average. */
        Assert.Equal(ComposeAggregate.Max, MeasureCatalog.Measure("ag_log_send_queue")!.DefaultTimeAgg);
        Assert.Equal(ComposeAggregate.Max, MeasureCatalog.Measure("ag_redo_queue")!.DefaultTimeAgg);
        Assert.Equal(ComposeAggregate.Max, lag.DefaultTimeAgg);
        Assert.Equal(ComposeAggregate.Avg, MeasureCatalog.Measure("ag_log_send_rate")!.DefaultTimeAgg);
        Assert.Equal(ComposeAggregate.Avg, MeasureCatalog.Measure("ag_redo_rate")!.DefaultTimeAgg);
    }

    [Fact]
    public void Ag_Dimensions_AreTheGrainColumnsPlusTheSuspensionState()
    {
        foreach (var name in new[] { "ag_name", "database_name", "replica_server_name", "synchronization_state_desc", "suspend_reason_desc" })
        {
            var dimension = MeasureCatalog.Dimension("ag_database_replica_states", name);
            Assert.NotNull(dimension);
            Assert.Equal(name, dimension!.Column);
            Assert.True(dimension.Likeable);
        }

        /* Every AG measure allows all five, so any of them can slice or group a panel. */
        foreach (var measure in MeasureCatalog.Measures.Where(m => m.SourceTable == "ag_database_replica_states"))
        {
            Assert.Equal(
                new[] { "ag_name", "database_name", "replica_server_name", "synchronization_state_desc", "suspend_reason_desc" },
                measure.AllowedDimensions);
        }

        /* The universal server dimension resolves for this source too (fleet-wide AG views). */
        Assert.NotNull(MeasureCatalog.Dimension("ag_database_replica_states", MeasureCatalog.ServerDimensionName));

        /* The replica-grain table is all state strings — no numeric column worth aggregating — so it
           deliberately contributes no measures and therefore no dimensions. */
        Assert.False(MeasureCatalog.IsKnownSource("ag_replica_states"));
    }

    [Fact]
    public void Ag_LagPanel_CanExcludeSuspendedReplicas()
    {
        /* The reason synchronization_state_desc is a dimension at all: secondary_lag_seconds reads 0 while
           data movement is suspended, so an unfiltered lag panel shows a suspended replica as perfectly
           healthy. Filtering it out has to actually compile, or the trap is documented but unavoidable. */
        var sql = Compile(ValidPlan("{\"source\":\"ag_database_replica_states\",\"measure\":\"ag_secondary_lag\",\"aggregate\":\"max\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"filters\":[{\"dimension\":\"synchronization_state_desc\",\"op\":\"neq\",\"value\":\"NOT SYNCHRONIZING\"}]}"));

        Assert.Contains("collect.ag_database_replica_states", sql, StringComparison.Ordinal);
        Assert.Contains("synchronization_state_desc", sql, StringComparison.Ordinal);

        /* The filter value is a bound parameter, never inlined. */
        Assert.DoesNotContain("NOT SYNCHRONIZING", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Ag_LagMeasure_CompilesAndGroupsByReplica()
    {
        /* The headline AG panel: worst secondary lag per replica over time. */
        var sql = Compile(ValidPlan("{\"source\":\"ag_database_replica_states\",\"measure\":\"ag_secondary_lag\",\"aggregate\":\"max\",\"timeBucket\":\"hour\",\"groupBy\":[\"replica_server_name\"],\"viz\":\"line\"}"));

        Assert.Contains("collect.ag_database_replica_states", sql, StringComparison.Ordinal);
        Assert.Contains("MAX(", sql, StringComparison.Ordinal);
        Assert.Contains("replica_server_name", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("config.", sql, StringComparison.Ordinal);
    }

    /* ─────────────────────────── D1: gauge-operand (Avg) ratios (#1563 follow-ups) ─────────────────────────── */

    [Fact]
    public void AvgRatio_Operands_AreBothGaugesOnTheSameSource()
    {
        var avgRatios = MeasureCatalog.Measures
            .Where(m => m.Kind == MeasureKind.Ratio && m.RatioMode == MeasureRatioMode.Avg).ToList();
        Assert.NotEmpty(avgRatios);
        foreach (var ratio in avgRatios)
        {
            var numerator = MeasureCatalog.Measure(ratio.NumeratorKey)!;
            var denominator = MeasureCatalog.Measure(ratio.DenominatorKey)!;
            /* an Avg ratio divides two point-in-time gauges (their AggregationColumn is null — never summable). */
            Assert.Equal(MeasureArchetype.Gauge, numerator.Archetype);
            Assert.Equal(MeasureArchetype.Gauge, denominator.Archetype);
            Assert.Equal(ratio.SourceTable, numerator.SourceTable);
            Assert.Equal(ratio.SourceTable, denominator.SourceTable);
        }
    }

    [Fact]
    public void SumRatio_Operands_HaveANonNullAggregationColumn()
    {
        var sumRatios = MeasureCatalog.Measures
            .Where(m => m.Kind == MeasureKind.Ratio && m.RatioMode == MeasureRatioMode.Sum).ToList();
        Assert.NotEmpty(sumRatios);
        foreach (var ratio in sumRatios)
        {
            var numerator = MeasureCatalog.Measure(ratio.NumeratorKey)!;
            var denominator = MeasureCatalog.Measure(ratio.DenominatorKey)!;
            /* a Sum ratio sums a cumulative/delta column — both operands must have a summable column. */
            Assert.NotNull(numerator.AggregationColumn);
            Assert.NotNull(denominator.AggregationColumn);
        }
    }

    [Theory]
    [InlineData("{\"source\":\"memory_grant_stats\",\"ratio\":\"grant_used_pct\",\"timeBucket\":\"hour\",\"viz\":\"line\"}", "used_memory_mb", "granted_memory_mb")]
    [InlineData("{\"source\":\"plan_cache_stats\",\"ratio\":\"single_use_plan_pct\",\"timeBucket\":\"hour\",\"viz\":\"line\"}", "single_use_plans", "total_plans")]
    public void Compile_GaugeRatio_IsAvgOverNullifAvg_ScaledToPercent(string json, string numeratorColumn, string denominatorColumn)
    {
        var sql = Compile(ValidPlan(json));
        Assert.Contains($"AVG(f.{numeratorColumn})", sql, StringComparison.Ordinal);
        Assert.Contains($"NULLIF(AVG(f.{denominatorColumn}), 0)", sql, StringComparison.Ordinal);
        /* fraction family: native 'ratio' displayed as 'percent' => × 100. */
        Assert.Contains("* 100.0", sql, StringComparison.Ordinal);
        /* a gauge ratio never uses the Sum form (gauges are never summable). */
        Assert.DoesNotContain("SUM(", sql, StringComparison.Ordinal);
    }

    /* ─────────────── L1: Query Store execution-weighted average ratios (Weighted mode) ─────────────── */

    [Theory]
    [InlineData("qs_avg_duration_us", "avg_duration_us")]
    [InlineData("qs_avg_cpu_us", "avg_cpu_time_us")]
    public void Compile_WeightedRatio_IsProductSumOverNullifSumOfWeight(string ratioKey, string valueColumn)
    {
        /* The execution-weighted average of a pre-aggregated per-interval average:
           SUM(value * execution_count) / NULLIF(SUM(execution_count), 0) — not an avg-of-avgs (design §2). */
        var sql = Compile(ValidPlan($"{{\"source\":\"query_store_stats\",\"ratio\":\"{ratioKey}\",\"timeBucket\":\"hour\",\"viz\":\"line\"}}"));
        Assert.Contains($"SUM(f.{valueColumn} * f.execution_count)", sql, StringComparison.Ordinal);
        Assert.Contains("NULLIF(SUM(f.execution_count), 0)", sql, StringComparison.Ordinal);
        Assert.Contains("collect.query_store_stats", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("config.", sql, StringComparison.Ordinal);
        /* native µs displayed as the default ms — the same /1000 family conversion the other duration ratios use. */
        Assert.Contains("/ 1000.0", sql, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("qs_total_duration_us", "avg_duration_us")]
    [InlineData("qs_total_cpu_us", "avg_cpu_time_us")]
    public void Compile_WeightedSum_IsProductSum_WithNoDenominator(string measureKey, string valueColumn)
    {
        /* #2732: the window TOTAL — the Weighted ratios' numerator alone, SUM(avg * execution_count), since
           avg * execution_count is each interval's total consumption. No NULLIF anywhere: there is no division. */
        var sql = Compile(ValidPlan($"{{\"source\":\"query_store_stats\",\"ratio\":\"{measureKey}\",\"timeBucket\":\"hour\",\"viz\":\"line\"}}"));
        Assert.Contains($"CAST(SUM(f.{valueColumn} * f.execution_count) AS double precision)", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("NULLIF", sql, StringComparison.Ordinal);
        Assert.Contains("collect.query_store_stats", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("config.", sql, StringComparison.Ordinal);
        /* native µs displayed as the default s — a window total across a store runs to seconds-to-hours. */
        Assert.Contains("/ 1000000.0", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_QueryStoreRawRoute_DedupsPerIntervalBeforeAggregating()
    {
        /* #1841. query_store_stats rows are CUMULATIVE per-interval snapshots re-collected every cycle,
           so the raw route must aggregate the LATEST snapshot per interval, not every stored row. Tier 2
           made runtime_stats_interval_id the real interval identity, with first_execution_time kept
           beside it as the tier-1 proxy for rows collected before it existed; server_id is in the
           partition because a composed panel spans the fleet. */
        /* Scoped to specific servers on purpose — that is what puts server_name in the outer WHERE, which
           is the whole reason it has to be in the partition too. */
        var sql = Compile(
            ValidPlan("{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}"),
            servers: ["srv-a", "srv-b"]);

        /* The execution_count tie-break is the #1907 residual and is pinned as part of the ORDER BY rather
           than left to a looser Contains: collection_time alone was not a total order on rows collected
           before that fix, where Query Store's flushed and in-memory slices of one interval were stored as
           two rows sharing this whole partition AND collection_time. It cannot fire on rows collected since
           — the collector combines the slices — so it exists for what is already stored (#1912). */
        Assert.Contains(
            "PARTITION BY server_id, server_name, database_name, query_id, plan_id, runtime_stats_interval_id, "
            + "first_execution_time, execution_type_desc, replica_role ORDER BY collection_time DESC, execution_count DESC",
            sql, StringComparison.Ordinal);
        Assert.Contains("AS qs_rn", sql, StringComparison.Ordinal);
        Assert.Contains("WHERE qs_rn = 1", sql, StringComparison.Ordinal);

        /* server_name must be IN the partition, not only in the outer WHERE: Postgres pushes a qual through
           a window-function subquery only when the qual's columns appear in every PARTITION BY, so without
           it a fleet store would rank every server's rows before narrowing to the panel's scope. */
        var partition = sql.IndexOf("PARTITION BY", StringComparison.Ordinal);
        var scope = sql.IndexOf("f.server_id = ANY(", StringComparison.Ordinal);
        Assert.True(scope > partition, "the server scope stays in the outer WHERE, so the partition must carry server_name");

        /* The dedup window is pushed INSIDE the derived table, so "latest" means latest within the
           panel's window rather than latest overall — and it prunes chunks before the window function. */
        var relation = sql.IndexOf("collect.query_store_stats ", StringComparison.Ordinal);
        var innerWindow = sql.IndexOf("WHERE collection_time >= $1 AND collection_time <= $2", StringComparison.Ordinal);
        Assert.True(relation >= 0 && innerWindow > relation,
            "the dedup subquery must carry the window predicate itself");

        /* Still only catalog identifiers and the two already-bound window parameters. */
        Assert.DoesNotContain("config.", sql, StringComparison.Ordinal);
    }

    /* ─────────────── #4605: the query_store_interval_wide (V145) route ─────────────── */

    private static string CompileQueryStoreWideEligible(string planJson, string[]? servers = null)
    {
        var plan = ValidPlan(planJson);
        var context = new ComposeRunContext(
            servers, WindowStart, WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.All, WindowEnd, RollupCoverage.Unknown,
            QueryStoreWideEligible: true);
        var (compiled, error) = ComposeCompiler.Compile(plan, context);
        Assert.True(error is null, error);
        Assert.NotNull(compiled);
        return compiled!.Sql;
    }

    [Fact]
    public void Compile_QueryStoreWideEligible_ReadsTheTableWithTheServerNameJoin()
    {
        /* #4605 part 2: an eligible run reads collect.query_store_interval_wide directly (the table already
           holds the latest snapshot per interval, every outcome — the raw dedup's own answer) joined to
           collect.servers to restore server_name, which the table itself does not carry. */
        var sql = CompileQueryStoreWideEligible(
            "{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}");

        Assert.Contains(
            "(SELECT w.*, s.server_name FROM collect.query_store_interval_wide AS w "
            + "JOIN collect.servers AS s ON s.server_id = w.server_id "
            + "WHERE w.collection_time >= $1 AND w.collection_time <= $2)",
            sql, StringComparison.Ordinal);

        /* No ROW_NUMBER dedup — the table already holds one row per interval identity. */
        Assert.DoesNotContain("qs_rn", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("ROW_NUMBER", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("config.", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_QueryStoreWideStart_BindsTheLaterOfWindowStartAndWideStart_InTheCollectionTimeColumn()
    {
        /* #4689: query_store_stats' prefix time column is collection_time, the column the window predicate
           already uses. A wide start after the window start binds as its own parameter on the table read. */
        var plan = ValidPlan("{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}");
        var wideStart = WindowStart.AddHours(12);
        var context = new ComposeRunContext(
            null, WindowStart, WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.All, WindowEnd, RollupCoverage.Unknown,
            QueryStoreWideEligible: true, QueryStoreWideStart: wideStart);
        var (compiled, error) = ComposeCompiler.Compile(plan, context);
        Assert.True(error is null, error);

        Assert.Contains("WHERE w.collection_time >= $3 AND w.collection_time <= $2)", compiled!.Sql, StringComparison.Ordinal);
        Assert.Contains(compiled.Parameters, prm => prm.Value is DateTime d && d == wideStart);
    }

    [Fact]
    public void Compile_QueryStoreWideStart_NullOrEarlierThanTheWindow_LeavesTheWindowBind()
    {
        var plan = ValidPlan("{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}");
        foreach (DateTime? wideStart in new DateTime?[] { null, WindowStart.AddHours(-3) })
        {
            var context = new ComposeRunContext(
                null, WindowStart, WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.All, WindowEnd, RollupCoverage.Unknown,
                QueryStoreWideEligible: true, QueryStoreWideStart: wideStart);
            var (compiled, error) = ComposeCompiler.Compile(plan, context);
            Assert.True(error is null, error);
            Assert.Contains("WHERE w.collection_time >= $1 AND w.collection_time <= $2)", compiled!.Sql, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void Compile_QueryStoreWideEligible_CarriesNoFirstExecutionTimeFloor()
    {
        /* #4605: the Custom Views route, for all servers or some, deliberately carries no first_execution_time floor:
           with a collection_time index and random_page_cost 1.1 the floor made the planner fetch window + 26 h of rows
           through the first_exec index. */
        const string panel = "{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}";
        var plan = ValidPlan(panel);

        var wideContext = new ComposeRunContext(
            null, WindowStart, WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.All, WindowEnd, RollupCoverage.Unknown,
            QueryStoreWideEligible: true);
        var (wide, wideError) = ComposeCompiler.Compile(plan, wideContext);
        Assert.True(wideError is null, wideError);
        Assert.DoesNotContain("first_execution_time >=", wide!.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain(QueryStoreIntervalWide.PurgeEdgeMarginSql, wide.Sql, StringComparison.Ordinal);

        /* The raw route stays byte-for-byte what it was: the dedupe over the raw table, no floor, no margin. */
        var rawContext = wideContext with { QueryStoreWideEligible = false };
        var (raw, rawError) = ComposeCompiler.Compile(plan, rawContext);
        Assert.True(rawError is null, rawError);
        Assert.Contains(
            "(SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY server_id, server_name, database_name, "
            + "query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role "
            + "ORDER BY collection_time DESC, execution_count DESC) AS qs_rn "
            + "FROM collect.query_store_stats WHERE collection_time >= $1 AND collection_time <= $2) AS qs_ranked WHERE qs_rn = 1)",
            raw!.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain(QueryStoreIntervalWide.PurgeEdgeMarginSql, raw.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("first_execution_time >=", raw.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void QueryStoreHistoryNote_NamesTheStartAndTheReason()
    {
        var start = new DateTime(2026, 8, 3, 12, 0, 0, DateTimeKind.Utc);
        var filled = ComposePanelRunner.QueryStoreHistoryNote(start, QueryStoreIntervalWide.WideStartBound.FilledSince);
        var purge = ComposePanelRunner.QueryStoreHistoryNote(start, QueryStoreIntervalWide.WideStartBound.TablePurgeEdge);
        Assert.Contains(start.ToString("o"), filled, StringComparison.Ordinal);
        Assert.Contains("began keeping complete history", filled, StringComparison.Ordinal);
        Assert.Contains("keeps 10 days", purge, StringComparison.Ordinal);
    }

    [Fact]
    public void QueryStoreHistoryNote_NamesTheSettingServer()
    {
        var start = new DateTime(2026, 8, 3, 12, 0, 0, DateTimeKind.Utc);
        var named = ComposePanelRunner.QueryStoreHistoryNote(start, QueryStoreIntervalWide.WideStartBound.FilledSince, "alpha");
        Assert.Contains("complete history for alpha at ", named, StringComparison.Ordinal);
        Assert.DoesNotContain("these servers", named, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_QueryStoreWideEligible_ModuleNameFilterCompilesAgainstTheFactAlias()
    {
        /* module_name is a real column on query_store_stats AND on the wide table, so a LIKE filter on it
           compiles the same way against the fact alias either way — no join, no CTE, unlike query_stats'
           object_name (#1568). */
        var sql = CompileQueryStoreWideEligible(
            "{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\","
            + "\"filters\":[{\"dimension\":\"module_name\",\"op\":\"like\",\"value\":\"usp_%\"}]}");

        Assert.Contains("f.module_name LIKE", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_QueryStoreWideNotEligible_ReadsTodaysRawDedupUnchanged()
    {
        /* The default context (QueryStoreWideEligible: false, the parameter's default) must compile to
           EXACTLY today's raw ROW_NUMBER dedup — every non-eligible case (the flag false, a pre-V145
           schema, or a failed eligibility clause all resolve to this same false before Compile ever runs). */
        var sql = Compile(
            ValidPlan("{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}"));

        Assert.Contains("AS qs_rn", sql, StringComparison.Ordinal);
        Assert.Contains("WHERE qs_rn = 1", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("query_store_interval_wide", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_QueryStoreCaggRoute_IsNotWrappedInTheRawDedup()
    {
        /* The read-time dedup belongs to the RAW route only: a CAGG cannot contain a window function at all.
           Since #1849 the rollup is not un-deduped either — the dedup moved INTO the rollup chain, where
           query_store_stats_interval_hourly collapses each interval with last(x, collection_time) before the
           composer-grain view sums it. So this route is correct without the wrapper, not merely un-wrapped. */
        var (compiled, error) = CompileAged(
            "{\"source\":\"query_store_stats\",\"ratio\":\"qs_avg_duration_us\",\"timeBucket\":\"hour\",\"viz\":\"line\"}", daysOld: 10);
        Assert.True(error is null, error);

        Assert.Contains("FROM collect.query_store_stats_corrected_hourly AS f", compiled!.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("qs_rn", compiled.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_NonQueryStoreRawRoute_ReadsTheTableDirectly()
    {
        /* The #1841 wrapper is scoped to query_store_stats — every other source keeps its bare
           "FROM collect.<table> AS f", so this stays a one-table exception rather than a compiler-wide
           behavior change. */
        var sql = Compile(ValidPlan(
            "{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}"));

        Assert.Contains("FROM collect.wait_stats AS f", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("qs_rn", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void WeightedQsRatios_ValidateAsRatios_AndRejectMeasureReference()
    {
        foreach (var key in new[] { "qs_avg_duration_us", "qs_avg_cpu_us" })
        {
            var plan = ValidPlan($"{{\"source\":\"query_store_stats\",\"ratio\":\"{key}\",\"timeBucket\":\"hour\",\"viz\":\"line\"}}");
            Assert.Equal(MeasureKind.Ratio, plan.Measure.Kind);
            Assert.Equal(MeasureRatioMode.Weighted, plan.Measure.RatioMode);
            Assert.Equal("ms", plan.Unit);

            /* A ratio referenced via 'measure' (with an aggregate) is rejected — it must be referenced as 'ratio'. */
            var reason = RejectReason($"{{\"source\":\"query_store_stats\",\"measure\":\"{key}\",\"aggregate\":\"sum\",\"viz\":\"table\"}}");
            Assert.Contains("reference it as 'ratio'", reason, StringComparison.OrdinalIgnoreCase);
        }
    }

    [Fact]
    public void WeightedSumQsTotals_ValidateAsRatios_AndRejectMeasureReference()
    {
        /* #2732: the totals ride the Ratio kind (their aggregation is the definition, like a ratio's), so the
           spec/wire seam needs no new special case — referenced as 'ratio', aggregate fixed, default unit 's'. */
        foreach (var key in new[] { "qs_total_duration_us", "qs_total_cpu_us" })
        {
            var plan = ValidPlan($"{{\"source\":\"query_store_stats\",\"ratio\":\"{key}\",\"timeBucket\":\"hour\",\"viz\":\"line\"}}");
            Assert.Equal(MeasureKind.Ratio, plan.Measure.Kind);
            Assert.Equal(MeasureRatioMode.WeightedSum, plan.Measure.RatioMode);
            Assert.Equal("s", plan.Unit);

            var reason = RejectReason($"{{\"source\":\"query_store_stats\",\"measure\":\"{key}\",\"aggregate\":\"sum\",\"viz\":\"table\"}}");
            Assert.Contains("reference it as 'ratio'", reason, StringComparison.OrdinalIgnoreCase);
        }
    }

    [Fact]
    public void WeightedSumQsTotals_SupportRankedMode_TopQueryHashByTotalCpu()
    {
        /* The panel the issue exists for: "top query_hash by total CPU" — ranked mode, ORDER BY value DESC.
           A per-execution average would rank a one-shot 30s query over one that burned an hour at 200ms/call. */
        var sql = Compile(ValidPlan(
            "{\"source\":\"query_store_stats\",\"ratio\":\"qs_total_cpu_us\",\"topN\":10,\"groupBy\":[\"query_hash\"],\"viz\":\"table\"}"));
        Assert.Contains("CAST(SUM(f.avg_cpu_time_us * f.execution_count) AS double precision)", sql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY value DESC", sql, StringComparison.Ordinal);
        Assert.Contains("LIMIT $", sql, StringComparison.Ordinal);
    }

    /* ─────────────────────────── D3: per-panel thresholds (render-only) ─────────────────────────── */

    [Fact]
    public void TryParsePanel_AcceptsThresholds_AndCarriesThemOnThePlan()
    {
        var plan = ValidPlan("{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"thresholds\":[80,90]}");
        Assert.Equal(new[] { 80.0, 90.0 }, plan.Thresholds);
    }

    [Fact]
    public void TryParsePanel_DefaultsThresholdsToEmpty_WhenAbsent()
    {
        var plan = ValidPlan("{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\"}");
        Assert.Empty(plan.Thresholds);
    }

    [Theory]
    [InlineData("{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"thresholds\":[1,2,3,4,5]}", "maximum")]
    [InlineData("{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"thresholds\":[\"abc\"]}", "finite number")]
    [InlineData("{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"thresholds\":42}", "must be an array")]
    public void TryParsePanel_RejectsBadThresholds(string json, string expectedFragment)
    {
        Assert.Contains(expectedFragment, RejectReason(json), StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void TryParsePanel_RejectsNonFiniteThreshold()
    {
        /* NaN/Infinity can't appear in JSON text, so build the node directly to prove the finite guard. */
        var panel = PanelJson("{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\"}");
        panel["thresholds"] = new JsonArray(JsonValue.Create(80.0), JsonValue.Create(double.NaN));
        var (plan, error) = ComposeSpec.TryParsePanel(panel, Array.Empty<string>());
        Assert.Null(plan);
        Assert.Contains("finite number", error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void Compile_NeverEmitsThresholds_TheyAreRenderOnly()
    {
        var sql = Compile(ValidPlan("{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"thresholds\":[80,90]}"));
        Assert.Equal(Compile(ValidPlan("{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\"}")), sql);
    }

    [Fact]
    public void ValidateDefinition_AcceptsAComposedPanelWithThresholds()
    {
        var ok = DarlingWebEndpoints.ValidateDefinition(
            "{\"panels\":[{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"thresholds\":[80,90]}]}");
        Assert.True(ok.IsValid, ok.Error);
    }

    /* ─────────────────────────── D4: per-measure availability (appliesTo) ─────────────────────────── */

    [Fact]
    public void Catalog_Measures_CarryAppliesTo_ReflectingTheCollectorGate()
    {
        var compose = Assert.IsType<JsonObject>(DarlingWebEndpoints.BuildCatalogNode()["compose"]);
        var measures = Assert.IsType<JsonArray>(compose["measures"]);

        JsonObject AppliesToFor(string measureKey)
        {
            var measure = measures.Cast<JsonObject>().Single(m => m!["key"]!.GetValue<string>() == measureKey);
            return Assert.IsType<JsonObject>(measure["appliesTo"]);
        }

        /* An all-targets collector (wait_stats) is universally available and needs no msdb. */
        var wait = AppliesToFor("wait_time_ms");
        Assert.True(wait["onPrem"]!.GetValue<bool>());
        Assert.True(wait["azureSqlDb"]!.GetValue<bool>());
        Assert.True(wait["azureMi"]!.GetValue<bool>());
        Assert.True(wait["awsRds"]!.GetValue<bool>());
        Assert.False(wait["needsMsdb"]!.GetValue<bool>());

        /* A SQL-Agent collector (running_jobs) needs msdb and is gated off Azure SQL DB + AWS RDS.

           needsMsdb is still TRUE here after #2559, and that is the point: the dispatch gate stopped reading
           msdb access, but the DATA still comes from msdb.dbo.sysjobs, so a composer building a job panel
           still has to know. What changed is the consequence of not having the grant - a PERMISSIONS row
           instead of no dispatch - so the flag is now sourced from the named SQL-Agent set rather than
           inferred by probing the gate against an msdb-less target, which no longer discriminates. */
        var job = AppliesToFor("runningjob_current_duration_s");
        Assert.True(job["onPrem"]!.GetValue<bool>());
        Assert.False(job["azureSqlDb"]!.GetValue<bool>());
        Assert.True(job["azureMi"]!.GetValue<bool>());
        Assert.False(job["awsRds"]!.GetValue<bool>());
        Assert.True(job["needsMsdb"]!.GetValue<bool>());
    }

    [Fact]
    public void Catalog_AppliesTo_DistinguishesPostgresFromSqlServer()
    {
        /* The end-to-end regression for the #3285 appliesTo bug (#3301): BuildAppliesToNode must gate each flag
           through the FULL dispatch gate (CollectorCatalog.AppliesTo = EngineMatches && AppliesTo), not the raw
           collector override. EveryPostgresMeasure_SurfacesOnlyForPostgresTargets pins that the HELPER is right;
           this pins that BuildAppliesToNode actually CALLS it, by asserting the node's output keys - which the
           wrong-helper bug got backwards for PostgreSQL (a PG collector gated `=> true` read available on every
           SQL Server target). */
        var compose = Assert.IsType<JsonObject>(DarlingWebEndpoints.BuildCatalogNode()["compose"]);
        var measures = Assert.IsType<JsonArray>(compose["measures"]);

        JsonObject AppliesToFor(string measureKey)
        {
            var measure = measures.Cast<JsonObject>().Single(m => m!["key"]!.GetValue<string>() == measureKey);
            return Assert.IsType<JsonObject>(measure["appliesTo"]);
        }

        void AssertKeys(JsonObject a, bool onPrem, bool azureSqlDb, bool azureMi, bool awsRds, bool postgres, bool aurora)
        {
            Assert.Equal(onPrem, a["onPrem"]!.GetValue<bool>());
            Assert.Equal(azureSqlDb, a["azureSqlDb"]!.GetValue<bool>());
            Assert.Equal(azureMi, a["azureMi"]!.GetValue<bool>());
            Assert.Equal(awsRds, a["awsRds"]!.GetValue<bool>());
            Assert.Equal(postgres, a["postgres"]!.GetValue<bool>());
            Assert.Equal(aurora, a["aurora"]!.GetValue<bool>());
        }

        /* A SQL Server measure (wait_stats applies on every SQL edition): all four SQL keys true, and NOT on
           PostgreSQL/Aurora. */
        AssertKeys(AppliesToFor("wait_time_ms"),
            onPrem: true, azureSqlDb: true, azureMi: true, awsRds: true, postgres: false, aurora: false);

        /* A core-PostgreSQL measure (pg_wraparound_stats gates `=> true`): PostgreSQL and Aurora, none of the
           SQL keys - the exact case the bug got backwards. */
        AssertKeys(AppliesToFor("pg_frozen_xid_age"),
            onPrem: false, azureSqlDb: false, azureMi: false, awsRds: false, postgres: true, aurora: true);

        /* An Aurora-only PostgreSQL measure (pg_wait_stats reads aurora_stat_system_waits): Aurora yes, stock
           PostgreSQL no, and none of the SQL keys. */
        AssertKeys(AppliesToFor("pg_wait_time_us"),
            onPrem: false, azureSqlDb: false, azureMi: false, awsRds: false, postgres: false, aurora: true);
    }

    /// <summary>
    /// The named SQL-Agent set behind <c>needsMsdb</c> is exactly the collectors that read msdb, asserted
    /// against each one's actual query text rather than against a second copy of the list.
    ///
    /// <para>Before #2559 the flag was derived by probing the gate, so it could not drift. It is a named set
    /// now, which can — so this holds both halves it is able to hold: every collector claiming the flag
    /// really does reference msdb, and no other measure claims it. What it cannot catch is a NEW collector
    /// that reads msdb and never gets added, and saying so here is better than implying coverage that is
    /// not there.</para>
    /// </summary>
    [Fact]
    public void NeedsMsdb_IsClaimedByExactlyTheCollectorsWhoseQueriesReadMsdb()
    {
        var compose = Assert.IsType<JsonObject>(DarlingWebEndpoints.BuildCatalogNode()["compose"]);
        var measures = Assert.IsType<JsonArray>(compose["measures"]);

        var msdbBacked = new[] { "agent_status", "job_history", "running_jobs" };

        var claiming = measures.Cast<JsonObject>()
            .Where(m => m!["appliesTo"]?["needsMsdb"]?.GetValue<bool>() == true)
            .Select(m => m!["source"]!.GetValue<string>())
            .Distinct(StringComparer.Ordinal)
            .OrderBy(t => t, StringComparer.Ordinal)
            .ToArray();

        /* Compared against the msdb tables that actually HAVE a measure, not against the raw set. The first
           draft asserted the raw set and went red on agent_status, which exposes a real fact rather than a
           typo: agent_status is a collector nothing in the compose catalog builds a measure from, so it can
           never appear here. Asserting the raw set would have forced a fake expectation to make it pass. */
        var sources = measures.Cast<JsonObject>()
            .Select(m => m!["source"]!.GetValue<string>())
            .ToHashSet(StringComparer.Ordinal);
        var expected = msdbBacked.Where(sources.Contains).OrderBy(t => t, StringComparer.Ordinal).ToArray();

        Assert.NotEmpty(expected);
        Assert.Equal(expected, claiming);

        /* And each one genuinely reads msdb — so a collector rewritten off it stops matching, rather than
           the badge quietly outliving the dependency it describes. */
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "s",
            CollectionTime = new DateTime(2026, 8, 25, 0, 0, 0, DateTimeKind.Utc),
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
        };
        Assert.Contains("msdb", RunningJobsCollector.Instance.BuildQuery(context).Text, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("msdb", JobHistoryCollector.Instance.BuildQuery(context).Text, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("msdb", AgentStatusCollector.Instance.BuildQuery(context).Text, StringComparison.OrdinalIgnoreCase);
    }

    /* ─────────────────────────── D5: event annotations (catalog pins) ─────────────────────────── */

    [Fact]
    public void EveryAnnotationSource_IsARealCollectorTable()
    {
        var tables = CollectorCatalog.All.Select(c => c.TargetTable).ToHashSet(StringComparer.Ordinal);
        foreach (var source in MeasureCatalog.AnnotationSources)
        {
            Assert.True(tables.Contains(source.SourceTable),
                $"annotation source '{source.Key}' names table '{source.SourceTable}', which is not a collector table.");
        }
    }

    [Fact]
    public void EveryAnnotationSourceColumns_AreRealPayloadColumns()
    {
        /* Same drift-proofing as the measure column pins: an annotation's event-time + label columns must be
           real payload columns of its collector, so the compiler emits only real, schema-qualified identifiers. */
        var payload = PayloadColumnsByTable();
        foreach (var source in MeasureCatalog.AnnotationSources)
        {
            var columns = payload[source.SourceTable];
            Assert.True(columns.Contains(source.TimeColumn),
                $"annotation source '{source.Key}' time column '{source.TimeColumn}' is not a payload column of '{source.SourceTable}'.");
            Assert.True(columns.Contains(source.LabelColumn),
                $"annotation source '{source.Key}' label column '{source.LabelColumn}' is not a payload column of '{source.SourceTable}'.");
        }
    }

    [Fact]
    public void NoAnnotationSource_IsAConfigTable()
    {
        /* The same structural config-exclusion guarantee the measures carry: an annotation query can only ever
           name a collect collector table, never a config control-plane table. */
        foreach (var source in MeasureCatalog.AnnotationSources)
        {
            Assert.False(source.SourceTable.StartsWith("config", StringComparison.Ordinal),
                $"annotation source '{source.Key}' resolves to a config table '{source.SourceTable}'.");
        }
    }

    /* ─────────────────────────── D5: the spec validator ─────────────────────────── */

    [Fact]
    public void TryParsePanel_AcceptsAnnotations_OnATimeSeries_AndCarriesThemOnThePlan()
    {
        var plan = ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"annotations\":[\"deadlocks\",\"blocked_process_reports\"]}");
        Assert.Equal(new[] { "deadlocks", "blocked_process_reports" }, plan.Annotations.Select(a => a.Key));
    }

    [Fact]
    public void TryParsePanel_DefaultsAnnotationsToEmpty_WhenAbsent()
    {
        var plan = ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}");
        Assert.Empty(plan.Annotations);
    }

    [Theory]
    /* an unknown annotation-source key. */
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"annotations\":[\"nope\"]}", "unknown source")]
    /* annotations on a ranked panel — a marker overlay needs a time axis. */
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"bar\",\"annotations\":[\"deadlocks\"]}", "time-series")]
    /* annotations on a scalar panel — likewise no time axis. */
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"viz\":\"stat\",\"annotations\":[\"deadlocks\"]}", "time-series")]
    /* the same source listed twice. */
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"annotations\":[\"deadlocks\",\"deadlocks\"]}", "more than once")]
    /* not an array. */
    [InlineData("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"annotations\":\"deadlocks\"}", "must be an array")]
    public void TryParsePanel_RejectsBadAnnotations_NamingTheReason(string json, string expectedFragment)
    {
        Assert.Contains(expectedFragment, RejectReason(json), StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void TryParsePanel_RejectsTooManyAnnotations()
    {
        /* All five distinct sources exceeds the cap of four. */
        var reason = RejectReason("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"," +
            "\"annotations\":[\"deadlocks\",\"blocked_process_reports\",\"long_query_completions\",\"default_trace_events\",\"system_health_events\"]}");
        Assert.Contains("maximum", reason, StringComparison.OrdinalIgnoreCase);
    }

    /* ─────────────────────────── D5: the annotation compiler (safety invariants) ─────────────────────────── */

    private static IReadOnlyList<(string Source, ComposeCompiled Compiled)> CompileAnnotations(
        PanelPlan plan, IReadOnlyList<string>? servers = null) =>
        ComposeCompiler.CompileAnnotations(plan, new ComposeRunContext(servers, WindowStart, WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.All, WindowEnd, RollupCoverage.Unknown), ComposeCompiler.NoServerClocks);

    [Fact]
    public void CompileAnnotations_ReturnsEmpty_WhenNoneRequested()
    {
        var plan = ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}");
        Assert.Empty(CompileAnnotations(plan));
    }

    [Fact]
    public void CompileAnnotations_EmitsSchemaQualifiedCollect_WindowAndServerBound_Capped()
    {
        var plan = ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"annotations\":[\"deadlocks\"]}");
        var (source, one) = Assert.Single(CompileAnnotations(plan, new[] { "PROD-01" }));
        Assert.Equal("deadlocks", source);

        var sql = one.Sql;
        Assert.Contains("collect.deadlocks", sql, StringComparison.Ordinal);
        Assert.Contains("f.deadlock_time AS ts", sql, StringComparison.Ordinal);
        Assert.Contains("f.database_name AS label", sql, StringComparison.Ordinal);
        /* window + server scope are the SAME bound parameters the measure query uses ($1/$2 window, $3 server[]). */
        Assert.Contains("f.deadlock_time >= $1", sql, StringComparison.Ordinal);
        Assert.Contains("f.deadlock_time <= $2", sql, StringComparison.Ordinal);
        Assert.Contains("server_name = ANY($3)", sql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY ts", sql, StringComparison.Ordinal);
        Assert.Contains($"LIMIT {ComposeLimits.MaxAnnotationEvents}", sql, StringComparison.Ordinal);
        /* catalog-only: never a config table, and the server name is bound, never interpolated. */
        Assert.DoesNotContain("config.", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("PROD-01", sql, StringComparison.Ordinal);
        Assert.Equal(3, one.Parameters.Count); /* every value bound: $1 start, $2 end, $3 server[] */
    }

    [Fact]
    public void CompileAnnotations_HasNoServerPredicate_ForTheWholeFleet()
    {
        var plan = ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"annotations\":[\"deadlocks\"]}");
        var (_, one) = Assert.Single(CompileAnnotations(plan));
        Assert.DoesNotContain("server_name = ANY", one.Sql, StringComparison.Ordinal);
        Assert.Equal(2, one.Parameters.Count); /* $1 start, $2 end — no server predicate on the fleet */
    }

    [Fact]
    public void CompileAnnotations_CompilesOneQueryPerSource_InOrder()
    {
        var plan = ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"annotations\":[\"deadlocks\",\"system_health_events\"]}");
        Assert.Equal(new[] { "deadlocks", "system_health_events" }, CompileAnnotations(plan).Select(c => c.Source));
    }

    [Theory]
    [InlineData("deadlocks", "collect.deadlocks", "f.deadlock_time AS ts", "f.database_name AS label")]
    [InlineData("blocked_process_reports", "collect.blocked_process_reports", "f.event_time AS ts", "f.contentious_object AS label")]
    [InlineData("long_query_completions", "collect.long_query_completions", "f.event_time AS ts", "f.object_name AS label")]
    /* #3198: default_trace_events is the one server-local annotation source, so its ts is the DE-SKEWED
       expression — the panel's x-axis is naive UTC (the measure query buckets on collection_time), and a
       local marker would be both selected from the wrong slice and drawn at the wrong x-position, next to
       four XE sources that are UTC on the same chart. ServerLocalReadFrameDisciplineTests derives which
       sources are server-local from the collectors' own SQL rather than from this list. */
    [InlineData("default_trace_events", "collect.default_trace_events", "f.event_time - make_interval(mins => COALESCE(o.utc_offset_minutes, 0)) AS ts", "f.event_name AS label")]
    [InlineData("system_health_events", "collect.system_health_events", "f.event_time AS ts", "f.event_type AS label")]
    public void CompileAnnotations_EachSource_SelectsItsCatalogTimeAndLabelColumns(string key, string table, string tsExpr, string labelExpr)
    {
        var plan = ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"annotations\":[\"" + key + "\"]}");
        var (_, one) = Assert.Single(CompileAnnotations(plan));
        Assert.Contains(table, one.Sql, StringComparison.Ordinal);
        Assert.Contains(tsExpr, one.Sql, StringComparison.Ordinal);
        Assert.Contains(labelExpr, one.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("config.", one.Sql, StringComparison.Ordinal);
    }

    /* ─────────────────────────── D5: /api/catalog + ValidateDefinition ─────────────────────────── */

    [Fact]
    public void Catalog_CarriesAnnotationSources()
    {
        var compose = Assert.IsType<JsonObject>(DarlingWebEndpoints.BuildCatalogNode()["compose"]);
        var sources = Assert.IsType<JsonArray>(compose["annotationSources"]);
        Assert.Equal(MeasureCatalog.AnnotationSources.Count, sources.Count);

        var deadlocks = sources.Cast<JsonObject>().Single(s => s!["key"]!.GetValue<string>() == "deadlocks");
        Assert.False(string.IsNullOrEmpty(deadlocks["displayName"]!.GetValue<string>()));
        Assert.False(string.IsNullOrEmpty(deadlocks["category"]!.GetValue<string>()));
        /* appliesTo parity with measures (D4) so the composer can grey a source a target can't collect. */
        Assert.NotNull(Assert.IsType<JsonObject>(deadlocks["appliesTo"])["onPrem"]);
    }

    [Fact]
    public void ValidateDefinition_AcceptsAComposedPanelWithAnnotations()
    {
        var ok = DarlingWebEndpoints.ValidateDefinition(
            "{\"panels\":[{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"annotations\":[\"deadlocks\",\"system_health_events\"]}]}");
        Assert.True(ok.IsValid, ok.Error);
    }

    [Fact]
    public void ValidateDefinition_RejectsAComposedPanelWithABadAnnotation()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"panels\":[{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"annotations\":[\"nope\"]}]}");
        Assert.False(result.IsValid);
        Assert.Contains("unknown source", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    /* ─────────────────────────── D7: notebook mode (kind dispatch) ─────────────────────────── */

    [Fact]
    public void ValidateDefinition_AcceptsANotebook_WithMarkdownAndPanelCells()
    {
        var ok = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\",\"cells\":[" +
            "{\"type\":\"markdown\",\"text\":\"# Wait analysis\\nSome prose about the panel below.\"}," +
            "{\"type\":\"panel\",\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}]}");
        Assert.True(ok.IsValid, ok.Error);
    }

    [Fact]
    public void ValidateDefinition_AcceptsAMarkdownOnlyNotebook()
    {
        var ok = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\",\"cells\":[{\"type\":\"markdown\",\"text\":\"just prose, no panels\"}]}");
        Assert.True(ok.IsValid, ok.Error);
    }

    /* ─────────────────────────── D7: notebook 'read' cell (#4222) ─────────────────────────── */

    [Fact]
    public void ValidateDefinition_AcceptsANotebook_WithAValidReadCell()
    {
        var ok = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\",\"cells\":[" +
            "{\"type\":\"read\",\"read\":\"get_blocking\",\"params\":{\"server\":\"S1\",\"hours\":24},\"viz\":\"table\",\"title\":\"Blocking\"}]}");
        Assert.True(ok.IsValid, ok.Error);
    }

    [Fact]
    public void ValidateDefinition_RejectsANotebookReadCell_WithAnUnknownRead_NamingTheCell()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\",\"cells\":[" +
            "{\"type\":\"read\",\"read\":\"get_totally_not_a_read\",\"viz\":\"table\"}]}");
        Assert.False(result.IsValid);
        Assert.Contains("cell 0", result.Error!, StringComparison.Ordinal);
        Assert.Contains("unknown read", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateDefinition_RejectsANotebookReadCell_WithAnUndeclaredParam_NamingTheCell()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\",\"cells\":[" +
            "{\"type\":\"read\",\"read\":\"get_blocking\",\"params\":{\"not_a_real_param\":1},\"viz\":\"table\"}]}");
        Assert.False(result.IsValid);
        Assert.Contains("cell 0", result.Error!, StringComparison.Ordinal);
        Assert.Contains("unknown parameter", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateDefinition_RejectsANotebookReadCell_MissingARequiredParam_NamingTheCell()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\",\"cells\":[" +
            "{\"type\":\"read\",\"read\":\"get_wait_trend\",\"viz\":\"line\"}]}");
        Assert.False(result.IsValid);
        Assert.Contains("cell 0", result.Error!, StringComparison.Ordinal);
        Assert.Contains("missing the required parameter", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateDefinition_RejectsANotebookReadCell_MissingViz_NamingTheCell()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\",\"cells\":[{\"type\":\"read\",\"read\":\"get_blocking\"}]}");
        Assert.False(result.IsValid);
        Assert.Contains("cell 0", result.Error!, StringComparison.Ordinal);
        Assert.Contains("missing 'viz'", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateDefinition_AcceptsANotebook_WithVariablesRange_AndAVariableFilterPanelCell()
    {
        /* A notebook's view-level variables + range validate through the SAME authorities a dashboard uses, and a
           panel cell's $var filter resolves against those declared variables. */
        var ok = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\"," +
            "\"variables\":[{\"name\":\"db\",\"dimension\":\"database_name\"}]," +
            "\"range\":{\"hours\":24}," +
            "\"cells\":[" +
            "{\"type\":\"markdown\",\"text\":\"scoped to $db\"}," +
            "{\"type\":\"panel\",\"source\":\"procedure_stats\",\"measure\":\"proc_elapsed_us\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\"," +
            "\"filters\":[{\"dimension\":\"database_name\",\"op\":\"eq\",\"value\":\"$db\"}]}]}");
        Assert.True(ok.IsValid, ok.Error);
    }

    [Theory]
    /* cells missing entirely / not an array. */
    [InlineData("{\"kind\":\"notebook\"}", "must be an array")]
    [InlineData("{\"kind\":\"notebook\",\"cells\":\"nope\"}", "must be an array")]
    /* an empty cells array. */
    [InlineData("{\"kind\":\"notebook\",\"cells\":[]}", "at least one")]
    /* a cell that is not an object. */
    [InlineData("{\"kind\":\"notebook\",\"cells\":[\"nope\"]}", "must be an object")]
    /* an unknown cell type. */
    [InlineData("{\"kind\":\"notebook\",\"cells\":[{\"type\":\"chart\",\"text\":\"x\"}]}", "unknown type")]
    /* a cell with no type at all. */
    [InlineData("{\"kind\":\"notebook\",\"cells\":[{\"text\":\"x\"}]}", "unknown type")]
    /* a markdown cell missing 'text'. */
    [InlineData("{\"kind\":\"notebook\",\"cells\":[{\"type\":\"markdown\"}]}", "string 'text'")]
    /* a markdown cell whose 'text' is present but not a string. */
    [InlineData("{\"kind\":\"notebook\",\"cells\":[{\"type\":\"markdown\",\"text\":42}]}", "string 'text'")]
    public void ValidateDefinition_RejectsBadNotebook_NamingTheReason(string json, string expectedFragment)
    {
        var result = DarlingWebEndpoints.ValidateDefinition(json);
        Assert.False(result.IsValid);
        Assert.Contains(expectedFragment, result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateDefinition_RejectsANotebook_WithAnInvalidPanelCell_NamingTheCell()
    {
        /* A panel cell routes through the EXACT ComposeSpec.TryParsePanel authority a dashboard's composed panel
           uses, so an off-catalog measure is caught and the offending cell is named by index. */
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\",\"cells\":[" +
            "{\"type\":\"markdown\",\"text\":\"intro\"}," +
            "{\"type\":\"panel\",\"source\":\"wait_stats\",\"measure\":\"nope\",\"aggregate\":\"sum\",\"viz\":\"table\"}]}");
        Assert.False(result.IsValid);
        Assert.Contains("cell 1", result.Error!, StringComparison.Ordinal);
        Assert.Contains("unknown measure", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateDefinition_RejectsANotebookPanelCell_WithAnUndeclaredVariable()
    {
        /* The panel cell's $var must reference a variable the notebook declared — the same allowlist a dashboard
           composed panel enforces. */
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\",\"cells\":[" +
            "{\"type\":\"panel\",\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"viz\":\"table\"," +
            "\"filters\":[{\"dimension\":\"wait_type\",\"op\":\"eq\",\"value\":\"$nope\"}]}]}");
        Assert.False(result.IsValid);
        Assert.Contains("undeclared variable", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateDefinition_RejectsANotebook_WithBadViewVariables()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\",\"variables\":[{\"name\":\"x\",\"dimension\":\"nope\"}]," +
            "\"cells\":[{\"type\":\"markdown\",\"text\":\"x\"}]}");
        Assert.False(result.IsValid);
        Assert.Contains("dimension", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateDefinition_RejectsANotebook_WithBadRange()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\",\"range\":{\"hours\":0}," +
            "\"cells\":[{\"type\":\"markdown\",\"text\":\"x\"}]}");
        Assert.False(result.IsValid);
        Assert.Contains("range.hours", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateDefinition_RejectsANotebook_WithOversizeMarkdownText()
    {
        /* One markdown cell over the per-cell byte cap, while the whole doc stays under the 128 KB definition cap
           — so this pins the per-cell bound specifically, not the doc bound. */
        var bigText = new string('a', DarlingWebEndpoints.MaxMarkdownCellBytes + 1);
        var notebook = new JsonObject
        {
            ["kind"] = "notebook",
            ["cells"] = new JsonArray(new JsonObject { ["type"] = "markdown", ["text"] = bigText }),
        };
        var result = DarlingWebEndpoints.ValidateDefinition(notebook.ToJsonString());
        Assert.False(result.IsValid);
        Assert.Contains("maximum size", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateDefinition_RejectsANotebook_WithTooManyCells()
    {
        var cells = new JsonArray();
        for (var i = 0; i < DarlingWebEndpoints.MaxNotebookCells + 1; i++)
        {
            cells.Add(new JsonObject { ["type"] = "markdown", ["text"] = "x" });
        }

        var notebook = new JsonObject { ["kind"] = "notebook", ["cells"] = cells };
        var result = DarlingWebEndpoints.ValidateDefinition(notebook.ToJsonString());
        Assert.False(result.IsValid);
        Assert.Contains("maximum", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateDefinition_StillAcceptsADashboard_AfterTheKindDispatch()
    {
        /* Regression: the D7 kind dispatch leaves the dashboard path untouched — a plain {panels} dashboard (no
           kind) and an explicit "kind":"dashboard" both validate through the same unchanged panels path. */
        var noKind = DarlingWebEndpoints.ValidateDefinition(
            "{\"panels\":[{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}]}");
        Assert.True(noKind.IsValid, noKind.Error);

        var explicitDashboard = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"dashboard\",\"panels\":[{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}]}");
        Assert.True(explicitDashboard.IsValid, explicitDashboard.Error);
    }

    [Fact]
    public void ValidateDefinition_RejectsACellsDoc_SentWithoutTheNotebookKind()
    {
        /* Without "kind":"notebook", a cells-only doc dispatches down the dashboard arm — still rejected (a
           notebook can never be silently stored as an empty dashboard), and since #2733 the strict root-key
           check names the actual mis-shape (add the kind) instead of "panels must be an array". */
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"cells\":[{\"type\":\"markdown\",\"text\":\"x\"}]}");
        Assert.False(result.IsValid);
        Assert.Contains("'cells'", result.Error!, StringComparison.Ordinal);
        Assert.Contains("\"kind\":\"notebook\"", result.Error!, StringComparison.Ordinal);
    }

    /* ─────────────────────────── #2733: unknown keys are write-path errors ─────────────────────────── */

    /* The footgun class: TryParsePanel positive-reads known keys and defaults every optional one on absence,
       so before #2733 each of these validated {valid:true} and stored a syntactically-valid DIFFERENT panel —
       a typo'd 'filter' silently dropping the filter and widening the query to the whole fleet. Every case
       here was proven red against the pre-fix validator (they all validated clean, or failed with the
       misdirecting "unknown source ''"). */
    [Theory]
    /* panel level: the reported footgun — a typo'd/mis-cased optional key that silently defaults. */
    [InlineData(
        "{\"panels\":[{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"filter\":[{\"dimension\":\"wait_type\",\"op\":\"eq\",\"value\":\"CXPACKET\"}]}]}",
        "panel 0: panel has unknown key 'filter' — did you mean 'filters'?")]
    [InlineData(
        "{\"panels\":[{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"Filters\":[{\"dimension\":\"wait_type\",\"op\":\"eq\",\"value\":\"x\"}]}]}",
        "panel 0: panel has unknown key 'Filters' — did you mean 'filters'?")]
    [InlineData(
        "{\"panels\":[{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"threshold\":[90]}]}",
        "did you mean 'thresholds'?")]
    /* filter level. */
    [InlineData(
        "{\"panels\":[{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"filters\":[{\"dimension\":\"wait_type\",\"op\":\"eq\",\"value\":\"x\",\"values\":\"y\"}]}]}",
        "filter 0 has unknown key 'values' — did you mean 'value'?")]
    /* overlay level. */
    [InlineData(
        "{\"panels\":[{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"overlay\":{\"measure\":\"query_avg_elapsed_us\",\"unt\":\"us\"}}]}",
        "overlay has unknown key 'unt' — did you mean 'unit'?")]
    /* view root, variables, range. */
    [InlineData(
        "{\"variabels\":[{\"name\":\"db\",\"dimension\":\"database_name\"}],\"panels\":[{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}]}",
        "definition has unknown key 'variabels' — did you mean 'variables'?")]
    [InlineData(
        "{\"variables\":[{\"name\":\"db\",\"dimension\":\"database_name\",\"defalut\":\"x\"}],\"panels\":[{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}]}",
        "variable 0 has unknown key 'defalut' — did you mean 'default'?")]
    [InlineData(
        "{\"range\":{\"hours\":24,\"days\":3},\"panels\":[{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}]}",
        "range has unknown key 'days'.")]
    /* notebook root + cells. */
    [InlineData(
        "{\"kind\":\"notebook\",\"panels\":[],\"cells\":[{\"type\":\"markdown\",\"text\":\"x\"}]}",
        "notebook has unknown key 'panels' — a notebook carries 'cells', not 'panels'.")]
    [InlineData(
        "{\"kind\":\"notebook\",\"cells\":[{\"type\":\"markdown\",\"text\":\"x\",\"texte\":\"y\"}]}",
        "cell 0 (markdown) has unknown key 'texte' — did you mean 'text'?")]
    [InlineData(
        "{\"kind\":\"notebook\",\"cells\":[{\"type\":\"panel\",\"titel\":\"t\",\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}]}",
        "cell 0: panel has unknown key 'titel' — did you mean 'title'?")]
    public void ValidateDefinition_RejectsUnknownKeys_NamingKeyPathAndNearMiss(string json, string expectedError)
    {
        var result = DarlingWebEndpoints.ValidateDefinition(json);
        Assert.False(result.IsValid, "a stray key must not validate {valid:true} — that is the #2733 footgun");
        Assert.Contains(expectedError, result.Error!, StringComparison.Ordinal);
    }

    [Fact]
    public void ValidateDefinition_NamesTheRunSpecNesting_OnAPanelCell()
    {
        /* The reported repro verbatim: run_custom_view_panel's spec nests under 'panel' while a notebook
           panel cell is FLAT, so nesting is the natural guess — and it used to fail with the misdirecting
           "unknown source ''". The strict check now names the wrapper and says what to do. */
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\",\"cells\":[{\"type\":\"panel\",\"panel\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}}]}");
        Assert.False(result.IsValid);
        Assert.Contains("cell 0: panel has unknown key 'panel'", result.Error!, StringComparison.Ordinal);
        Assert.Contains("run_custom_view_panel", result.Error!, StringComparison.Ordinal);
        Assert.DoesNotContain("unknown source", result.Error!, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ValidateDefinition_NamesTheRunSpecNesting_OnADashboardPanel()
    {
        /* The same mis-shape on the dashboard arm: {"panel":{...}} names neither 'read' nor 'source', so it
           lands in the v1 arm — which now recognizes the wrapper instead of shrugging "missing 'read' or
           'source'". */
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"panels\":[{\"panel\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"viz\":\"table\"}}]}");
        Assert.False(result.IsValid);
        Assert.Contains("nests its spec under 'panel'", result.Error!, StringComparison.Ordinal);
        Assert.Contains("run_custom_view_panel", result.Error!, StringComparison.Ordinal);
    }

    [Fact]
    public void ValidateDefinition_SuggestsTheModeKey_OnANearMissTypo()
    {
        /* 'sorce' names neither mode key, so the panel lands in the v1 arm; the near-miss scan points at the
           typo instead of leaving the author to diff their JSON against the docs. */
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"panels\":[{\"sorce\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"viz\":\"table\"}]}");
        Assert.False(result.IsValid);
        Assert.Contains("did you mean 'source' (found 'sorce')?", result.Error!, StringComparison.Ordinal);
    }

    [Fact]
    public void ValidateDefinition_AcceptsEveryDeclaredComposedKey_AtOnce()
    {
        /* The sync guard for the key universe: one panel carrying EVERY key in ComposeSpec.ComposedPanelKeys
           plus every presentation extra (title/span/hours) validates clean, so a key declared in the set but
           not actually read by the parser cannot hide. The converse cannot drift silently either: the strict
           check runs BEFORE TryParsePanel on the write path, so a future key the parser learns but the set
           does not is rejected here — the new feature's own first write-path test goes red. */
        var ok = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"dashboard\",\"range\":{\"hours\":24},\"variables\":[{\"name\":\"w\",\"dimension\":\"wait_type\",\"default\":\"CXPACKET\"}]," +
            "\"panels\":[" +
            "{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"unit\":\"ms\",\"timeBucket\":\"hour\",\"viz\":\"line\"," +
            "\"filters\":[{\"dimension\":\"wait_type\",\"op\":\"eq\",\"value\":\"$w\"}],\"groupBy\":[],\"thresholds\":[100],\"annotations\":[\"deadlocks\"]," +
            "\"title\":\"T\",\"span\":2,\"hours\":48}," +
            "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":25,\"groupBy\":[\"query_hash\"],\"viz\":\"scatter\"," +
            "\"overlay\":{\"measure\":\"query_executions\",\"aggregate\":\"sum\",\"unit\":\"count\"},\"title\":\"S\",\"span\":1}," +
            "{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":5,\"groupBy\":[\"wait_type\"],\"includeOther\":true,\"viz\":\"line\",\"title\":\"TopN\"}," +
            "{\"source\":\"wait_stats\",\"ratio\":\"signal_wait_pct\",\"timeBucket\":\"hour\",\"viz\":{\"type\":\"line\"}}]}");
        Assert.True(ok.IsValid, ok.Error);
    }

    [Fact]
    public void ValidateDefinition_LeavesTheV1ReadVocabularyOpen()
    {
        /* v1 read panels deliberately keep their open presentation vocabulary (rowsKey/xKey/format/emptyText/
           columns/... — the renderer's contract, spread from the editor's vizcfg verbatim); enumerating it
           server-side would be a second copy that decays. The v1 keys with semantic weight are each validated
           individually, and raw 'path' stays rejected. */
        var ok = DarlingWebEndpoints.ValidateDefinition(
            "{\"panels\":[{\"title\":\"CPU\",\"read\":\"get_cpu_utilization\",\"params\":{\"hours\":24},\"viz\":\"line\",\"span\":2," +
            "\"rowsKey\":\"samples\",\"xKey\":\"sample_time\",\"format\":\"pct\",\"unit\":\"%\",\"emptyText\":\"none\"," +
            "\"series\":[{\"key\":\"total_cpu\",\"label\":\"Total %\"}]}]}");
        Assert.True(ok.IsValid, ok.Error);
    }

    [Fact]
    public void TryParsePanel_StaysLenient_ForTheRunAndReadPaths()
    {
        /* The write/read split (#2733): strictness lives in ValidateDefinition (validate/create/update), NOT
           in the parser — a definition stored before the strictness existed must keep loading, rendering, and
           running. This pin keeps a future "tidy-up" from moving the key check into TryParsePanel and
           breaking every stored view carrying a legacy stray. */
        var (plan, error) = ComposeSpec.TryParsePanel(
            PanelJson("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"legacyStray\":1}"),
            Array.Empty<string>());
        Assert.True(error is null, error);
        Assert.NotNull(plan);
    }

    [Fact]
    public void TryParsePanel_SaysMissingSource_NotUnknownEmptySource()
    {
        /* The misdirecting half of the #2733 report: a mis-shaped panel has no 'source' at all, and "unknown
           source ''" sent the author hunting the catalog instead of the shape. */
        var reason = RejectReason("{\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"viz\":\"table\"}");
        Assert.Contains("missing 'source'", reason, StringComparison.Ordinal);
        Assert.DoesNotContain("unknown source", reason, StringComparison.OrdinalIgnoreCase);
    }

    /* ─────────────────────────── #2735: per-cell window pins ─────────────────────────── */

    /* A notebook is a comparison document, and one view-level window cannot say "cell 2 is Friday A, cell 3
       is Friday B". A panel cell may now carry its own `range` — relative ({hours}) or absolute
       ({windowStart, windowEnd}, the shape the run path already accepts per-run) — which the renderer applies
       over the view scope for that cell only; absent = inherit (unchanged behavior). Every acceptance case
       here was proven RED against the pre-fix validator: #2739's strict keys rejected the cell key as
       "panel has unknown key 'range'", and ParseRange rejected the absolute shape as "range.hours must be
       an integer" — the silently-ignored-then-rejected path the two issues cross-linked. */

    [Fact]
    public void ParseRange_ParsesTheAbsoluteShape_ToNaiveUtcInstants()
    {
        var (range, error) = ComposeSpec.ParseRange(
            JsonNode.Parse("{\"windowStart\":\"2026-08-21T00:00:00Z\",\"windowEnd\":\"2026-08-22T00:00:00Z\"}"),
            allowAbsolute: true);

        Assert.Null(error);
        Assert.NotNull(range);
        Assert.True(range!.IsAbsolute);
        Assert.Null(range.Hours);
        Assert.Equal(new DateTime(2026, 8, 21, 0, 0, 0), range.WindowStart);
        Assert.Equal(new DateTime(2026, 8, 22, 0, 0, 0), range.WindowEnd);
        /* Naive UTC, Kind-Unspecified — the store-binding rule every Darling read follows (a Kind=Utc value
           would infer timestamptz through Npgsql and silently zone-shift). */
        Assert.Equal(DateTimeKind.Unspecified, range.WindowStart!.Value.Kind);
    }

    [Fact]
    public void ParseRange_StillParsesTheRelativeShape_AndAbsentMeansInherit()
    {
        var (relative, relativeError) = ComposeSpec.ParseRange(JsonNode.Parse("{\"hours\":48}"), allowAbsolute: true);
        Assert.Null(relativeError);
        Assert.Equal(48, relative!.Hours);
        Assert.False(relative.IsAbsolute);

        /* The inherit pin: an ABSENT range parses to null with no error — the cell follows the view window. */
        var (inherited, inheritedError) = ComposeSpec.ParseRange(null, allowAbsolute: true);
        Assert.Null(inherited);
        Assert.Null(inheritedError);
    }

    [Theory]
    [InlineData("{\"windowStart\":\"2026-08-21T00:00:00Z\"}", "together")]
    [InlineData("{\"windowStart\":\"not-a-date\",\"windowEnd\":\"2026-08-22T00:00:00Z\"}", "ISO-8601")]
    [InlineData("{\"windowStart\":\"2026-08-22T00:00:00Z\",\"windowEnd\":\"2026-08-21T00:00:00Z\"}", "earlier")]
    [InlineData("{\"windowStart\":\"2025-01-01T00:00:00Z\",\"windowEnd\":\"2026-08-22T00:00:00Z\"}", "ceiling")]
    [InlineData("{\"hours\":24,\"windowStart\":\"2026-08-21T00:00:00Z\",\"windowEnd\":\"2026-08-22T00:00:00Z\"}", "not both")]
    public void ParseRange_RejectsAMalformedAbsoluteRange(string json, string expectedFragment)
    {
        var (range, error) = ComposeSpec.ParseRange(JsonNode.Parse(json), allowAbsolute: true);
        Assert.Null(range);
        Assert.Contains(expectedFragment, error!, StringComparison.Ordinal);
    }

    [Fact]
    public void ParseRange_RejectsTheAbsoluteShape_WhereOnlyRelativeIsAllowed()
    {
        /* The view-level range stays relative-only: an absolute window at the root would silently fall back
           to the renderer's 24h default — the exact silently-wrong-window failure #2735 exists to close —
           so the rejection points the author at the place the shape IS legal. */
        var (range, error) = ComposeSpec.ParseRange(
            JsonNode.Parse("{\"windowStart\":\"2026-08-21T00:00:00Z\",\"windowEnd\":\"2026-08-22T00:00:00Z\"}"));
        Assert.Null(range);
        Assert.Contains("notebook panel cell", error!, StringComparison.Ordinal);
    }

    [Fact]
    public void ValidateDefinition_AcceptsAPinnedNotebookCell_BothShapes()
    {
        /* The issue's two-Friday side-by-side, stored as LIVE panels: two absolutely-pinned cells, one
           relatively-pinned cell, one live cell — plus the title/hours presentation extras, so this doubles
           as the notebook cell's key-universe sync guard (the dashboard twin is
           ValidateDefinition_AcceptsEveryDeclaredComposedKey_AtOnce). RED before the fix: #2739's strict
           keys failed this with "cell 1: panel has unknown key 'range'". */
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\",\"range\":{\"hours\":24},\"cells\":[" +
            "{\"type\":\"markdown\",\"text\":\"# Two-Friday side-by-side\"}," +
            "{\"type\":\"panel\",\"title\":\"Friday A\",\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"," +
            "\"range\":{\"windowStart\":\"2026-08-21T00:00:00Z\",\"windowEnd\":\"2026-08-22T00:00:00Z\"}}," +
            "{\"type\":\"panel\",\"title\":\"Friday B\",\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"," +
            "\"range\":{\"windowStart\":\"2026-08-28T00:00:00Z\",\"windowEnd\":\"2026-08-29T00:00:00Z\"}}," +
            "{\"type\":\"panel\",\"title\":\"Relative pin\",\"hours\":48,\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"," +
            "\"range\":{\"hours\":48}}," +
            "{\"type\":\"panel\",\"title\":\"Live (inherits)\",\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}]}");
        Assert.True(result.IsValid, result.Error);
    }

    [Fact]
    public void ValidateDefinition_RejectsABadIsoCellRange_NamingTheCell()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\",\"cells\":[" +
            "{\"type\":\"panel\",\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"," +
            "\"range\":{\"windowStart\":\"nope\",\"windowEnd\":\"2026-08-22T00:00:00Z\"}}]}");
        Assert.False(result.IsValid);
        Assert.Contains("cell 0", result.Error!, StringComparison.Ordinal);
        Assert.Contains("ISO-8601", result.Error!, StringComparison.Ordinal);
    }

    [Fact]
    public void ValidateDefinition_RejectsATypodCellRangeSubKey_WithADidYouMean()
    {
        /* The #2739 discipline extended into the cell's range object: a typo'd sub-key must be named as
           itself, never silently ignored into a different window. */
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\",\"cells\":[" +
            "{\"type\":\"panel\",\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"," +
            "\"range\":{\"hours\":24,\"windwoEnd\":\"x\"}}]}");
        Assert.False(result.IsValid);
        Assert.Contains("windwoEnd", result.Error!, StringComparison.Ordinal);
        Assert.Contains("did you mean 'windowEnd'", result.Error!, StringComparison.Ordinal);
    }

    [Fact]
    public void ValidateDefinition_RejectsAnAbsoluteRange_AtTheNotebookRoot()
    {
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"kind\":\"notebook\",\"range\":{\"windowStart\":\"2026-08-21T00:00:00Z\",\"windowEnd\":\"2026-08-22T00:00:00Z\"}," +
            "\"cells\":[{\"type\":\"markdown\",\"text\":\"x\"}]}");
        Assert.False(result.IsValid);
        Assert.Contains("notebook panel cell", result.Error!, StringComparison.Ordinal);
    }

    [Fact]
    public void ValidateDefinition_RejectsARangeOnADashboardPanel_PointingAtNotebookCells()
    {
        /* A dashboard panel follows the view-level range (per-panel pins are a notebook concept); the stray
           key gets a targeted hint instead of a bare rejection, so the author lands on the right surface. */
        var result = DarlingWebEndpoints.ValidateDefinition(
            "{\"panels\":[{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"," +
            "\"range\":{\"hours\":48}}]}");
        Assert.False(result.IsValid);
        Assert.Contains("unknown key 'range'", result.Error!, StringComparison.Ordinal);
        Assert.Contains("notebook panel cell", result.Error!, StringComparison.Ordinal);
    }

    /* ─────────────────────────── D7: list-summary kind (badge/route) ─────────────────────────── */

    [Theory]
    [InlineData("notebook", "notebook")]
    [InlineData("dashboard", "dashboard")]
    /* absent kind (a legacy/plain dashboard) defaults to a concrete "dashboard" on the wire. */
    [InlineData(null, "dashboard")]
    public void BuildSummariesNode_EmitsAConcreteKind_DefaultingDashboard(string? storedKind, string expectedWireKind)
    {
        var summary = new CustomViewSummary(
            Id: 7, Name: "v", Description: null, Version: 1, UpdatedAt: DateTime.UnixEpoch, UpdatedBy: "web", Kind: storedKind, Folder: null, Personal: false, CreatedBy: null, Mine: false);

        var node = DarlingWebEndpoints.BuildSummariesNode(new[] { summary });

        var one = Assert.IsType<JsonObject>(Assert.Single(node));
        Assert.Equal(expectedWireKind, one["kind"]!.GetValue<string>());
    }

    /* ─────────────────────────── D7: seed-template drift guard ─────────────────────────── */

    [Fact]
    public void ValidateDefinition_AcceptsEverySeedNotebookTemplate()
    {
        /* Drift guard for the frontend's NOTEBOOK_TEMPLATES (wwwroot/js/notebook.js): each template's PANEL cells
           are mirrored here verbatim (the markdown prose is abbreviated — ValidateDefinition only length-checks a
           cell's text), so if a future MeasureCatalog change renames/removes a measure, dimension, or annotation
           source a seed template relies on, THIS fails loudly instead of the template silently 400ing in the UI.
           If a template's panels are added to or restructured, mirror the change here. */
        var templates = new (string Name, string Definition)[]
        {
            ("blocking-rca",
                "{\"kind\":\"notebook\",\"cells\":[" +
                "{\"type\":\"markdown\",\"text\":\"# Blocking-chain RCA\"}," +
                "{\"type\":\"markdown\",\"text\":\"## 1. Blocking over time\"}," +
                "{\"type\":\"panel\",\"source\":\"blocked_process_reports\",\"viz\":\"line\",\"timeBucket\":\"hour\",\"title\":\"Blocked-process reports over time\",\"measure\":\"bpr_wait_time_ms\",\"aggregate\":\"count\",\"unit\":\"count\",\"annotations\":[\"deadlocks\"]}," +
                "{\"type\":\"markdown\",\"text\":\"## 2. Most-contended objects\"}," +
                "{\"type\":\"panel\",\"source\":\"blocked_process_reports\",\"viz\":\"bar\",\"topN\":10,\"title\":\"Most-blocked objects\",\"groupBy\":[\"contentious_object\"],\"measure\":\"bpr_wait_time_ms\",\"aggregate\":\"count\",\"unit\":\"count\"}," +
                "{\"type\":\"markdown\",\"text\":\"## 3. Blocking by database\"}," +
                "{\"type\":\"panel\",\"source\":\"blocked_process_reports\",\"viz\":\"bar\",\"topN\":10,\"title\":\"Blocking by database\",\"groupBy\":[\"database_name\"],\"measure\":\"bpr_wait_time_ms\",\"aggregate\":\"count\",\"unit\":\"count\"}," +
                "{\"type\":\"markdown\",\"text\":\"## 4. Lock modes involved\"}," +
                "{\"type\":\"panel\",\"source\":\"blocked_process_reports\",\"viz\":\"pie\",\"topN\":8,\"title\":\"Lock modes\",\"groupBy\":[\"lock_mode\"],\"measure\":\"bpr_wait_time_ms\",\"aggregate\":\"count\",\"unit\":\"count\"}," +
                "{\"type\":\"markdown\",\"text\":\"Next steps\"}]}"),

            ("deadlock-postmortem",
                "{\"kind\":\"notebook\",\"cells\":[" +
                "{\"type\":\"markdown\",\"text\":\"# Deadlock post-mortem\"}," +
                "{\"type\":\"markdown\",\"text\":\"## Deadlocks over time\"}," +
                "{\"type\":\"panel\",\"source\":\"deadlocks\",\"viz\":\"line\",\"timeBucket\":\"hour\",\"title\":\"Deadlocks over time\",\"measure\":\"deadlock_count\",\"aggregate\":\"count\",\"unit\":\"count\",\"annotations\":[\"blocked_process_reports\"]}," +
                "{\"type\":\"markdown\",\"text\":\"## Deadlocks by database\"}," +
                "{\"type\":\"panel\",\"source\":\"deadlocks\",\"viz\":\"bar\",\"topN\":10,\"title\":\"Deadlocks by database\",\"groupBy\":[\"database_name\"],\"measure\":\"deadlock_count\",\"aggregate\":\"count\",\"unit\":\"count\"}," +
                "{\"type\":\"markdown\",\"text\":\"## Correlated blocking\"}," +
                "{\"type\":\"panel\",\"source\":\"blocked_process_reports\",\"viz\":\"line\",\"timeBucket\":\"hour\",\"title\":\"Blocked-process reports (deadlock markers)\",\"measure\":\"bpr_wait_time_ms\",\"aggregate\":\"count\",\"unit\":\"count\",\"annotations\":[\"deadlocks\"]}," +
                "{\"type\":\"markdown\",\"text\":\"Reading the deadlock graph\"}]}"),

            ("what-changed",
                "{\"kind\":\"notebook\",\"cells\":[" +
                "{\"type\":\"markdown\",\"text\":\"# What changed at 2am?\"}," +
                "{\"type\":\"markdown\",\"text\":\"## Default-trace events over time\"}," +
                "{\"type\":\"panel\",\"source\":\"default_trace_events\",\"viz\":\"line\",\"timeBucket\":\"hour\",\"title\":\"Default-trace events over time\",\"measure\":\"deftrace_duration_us\",\"aggregate\":\"count\",\"unit\":\"count\",\"annotations\":[\"system_health_events\",\"deadlocks\"]}," +
                "{\"type\":\"markdown\",\"text\":\"## Events by type\"}," +
                "{\"type\":\"panel\",\"source\":\"default_trace_events\",\"viz\":\"bar\",\"topN\":10,\"title\":\"Default-trace events by type\",\"groupBy\":[\"event_name\"],\"measure\":\"deftrace_duration_us\",\"aggregate\":\"count\",\"unit\":\"count\"}," +
                "{\"type\":\"markdown\",\"text\":\"## Events by database\"}," +
                "{\"type\":\"panel\",\"source\":\"default_trace_events\",\"viz\":\"bar\",\"topN\":10,\"title\":\"Default-trace events by database\",\"groupBy\":[\"database_name\"],\"measure\":\"deftrace_duration_us\",\"aggregate\":\"count\",\"unit\":\"count\"}," +
                "{\"type\":\"markdown\",\"text\":\"## Correlate with CPU\"}," +
                "{\"type\":\"panel\",\"source\":\"cpu_utilization_stats\",\"viz\":\"line\",\"timeBucket\":\"hour\",\"title\":\"SQL Server CPU % (event markers)\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"unit\":\"percent\",\"annotations\":[\"default_trace_events\",\"system_health_events\"]}," +
                "{\"type\":\"markdown\",\"text\":\"Where to look next\"}]}"),

            ("memory-oom",
                "{\"kind\":\"notebook\",\"cells\":[" +
                "{\"type\":\"markdown\",\"text\":\"# Memory / OOM walkthrough\"}," +
                "{\"type\":\"markdown\",\"text\":\"## Server memory over time\"}," +
                "{\"type\":\"panel\",\"source\":\"memory_stats\",\"viz\":\"line\",\"timeBucket\":\"hour\",\"title\":\"Total server memory\",\"measure\":\"mem_total_server_mb\",\"aggregate\":\"avg\",\"unit\":\"mb\"}," +
                "{\"type\":\"markdown\",\"text\":\"## Query-memory grants\"}," +
                "{\"type\":\"panel\",\"source\":\"memory_grant_stats\",\"viz\":\"line\",\"timeBucket\":\"hour\",\"title\":\"Granted query memory\",\"measure\":\"grant_granted_mb\",\"aggregate\":\"avg\",\"unit\":\"mb\"}," +
                "{\"type\":\"panel\",\"source\":\"memory_grant_stats\",\"viz\":\"line\",\"timeBucket\":\"hour\",\"title\":\"Query-memory grant used %\",\"ratio\":\"grant_used_pct\",\"unit\":\"percent\",\"thresholds\":[90]}," +
                "{\"type\":\"markdown\",\"text\":\"## Grant pressure\"}," +
                "{\"type\":\"panel\",\"source\":\"memory_grant_stats\",\"viz\":\"line\",\"timeBucket\":\"hour\",\"title\":\"Memory-grant waiters (peak)\",\"measure\":\"grant_waiters\",\"aggregate\":\"max\",\"unit\":\"count\"}," +
                "{\"type\":\"panel\",\"source\":\"memory_grant_stats\",\"viz\":\"line\",\"timeBucket\":\"hour\",\"title\":\"Memory-grant timeouts\",\"measure\":\"grant_timeouts\",\"aggregate\":\"sum\",\"unit\":\"count\"}," +
                "{\"type\":\"markdown\",\"text\":\"## Top memory clerks\"}," +
                "{\"type\":\"panel\",\"source\":\"memory_clerks\",\"viz\":\"bar\",\"topN\":10,\"title\":\"Top memory clerks\",\"groupBy\":[\"clerk_type\"],\"measure\":\"clerk_memory_mb\",\"aggregate\":\"max\",\"unit\":\"mb\"}," +
                "{\"type\":\"markdown\",\"text\":\"RESOURCE_SEMAPHORE notes\"}]}"),

            /* #991: the AG Health seed. Exercises three shapes the other four seeds do not — a dual-axis
               overlay (ungrouped line + second measure), a stacked time series, and a scalar stat tile —
               so this entry is also the drift guard for those panel modes staying valid. */
            ("ag-health",
                "{\"kind\":\"notebook\",\"cells\":[" +
                "{\"type\":\"markdown\",\"text\":\"# Availability Group health\"}," +
                "{\"type\":\"markdown\",\"text\":\"## 1. How far behind is each secondary?\"}," +
                "{\"type\":\"panel\",\"source\":\"ag_database_replica_states\",\"viz\":\"line\",\"timeBucket\":\"hour\",\"title\":\"Secondary lag by replica\",\"measure\":\"ag_secondary_lag\",\"aggregate\":\"max\",\"unit\":\"s\",\"groupBy\":[\"replica_server_name\"]}," +
                "{\"type\":\"markdown\",\"text\":\"Reading the lag panel\"}," +
                "{\"type\":\"markdown\",\"text\":\"## 2. Send vs redo: which side is the bottleneck?\"}," +
                "{\"type\":\"panel\",\"source\":\"ag_database_replica_states\",\"viz\":\"line\",\"timeBucket\":\"hour\",\"title\":\"Log send rate vs redo rate\",\"measure\":\"ag_log_send_rate\",\"aggregate\":\"avg\",\"unit\":\"kb\",\"overlay\":{\"measure\":\"ag_redo_rate\",\"aggregate\":\"avg\",\"unit\":\"kb\"}}," +
                "{\"type\":\"markdown\",\"text\":\"Reading the rate panel\"}," +
                "{\"type\":\"markdown\",\"text\":\"## 3. Where is the redo backlog?\"}," +
                "{\"type\":\"panel\",\"source\":\"ag_database_replica_states\",\"viz\":\"stacked\",\"timeBucket\":\"hour\",\"title\":\"Redo queue by database\",\"measure\":\"ag_redo_queue\",\"aggregate\":\"max\",\"unit\":\"kb\",\"groupBy\":[\"database_name\"]}," +
                "{\"type\":\"markdown\",\"text\":\"## 4. How long until the redo queue clears?\"}," +
                "{\"type\":\"panel\",\"source\":\"ag_database_replica_states\",\"viz\":\"stat\",\"title\":\"Estimated redo drain (worst, minutes)\",\"measure\":\"ag_est_redo_drain_min\",\"aggregate\":\"max\",\"unit\":\"min\"}," +
                "{\"type\":\"markdown\",\"text\":\"Blank means no drain rate\"}," +
                "{\"type\":\"markdown\",\"text\":\"## 5. Which databases are backing up on the send side?\"}," +
                "{\"type\":\"panel\",\"source\":\"ag_database_replica_states\",\"viz\":\"bar\",\"topN\":10,\"title\":\"Log send queue by database\",\"groupBy\":[\"database_name\"],\"measure\":\"ag_log_send_queue\",\"aggregate\":\"max\",\"unit\":\"kb\"}," +
                "{\"type\":\"markdown\",\"text\":\"Next steps\"}]}"),
        };

        foreach (var (name, definition) in templates)
        {
            var result = DarlingWebEndpoints.ValidateDefinition(definition);
            Assert.True(result.IsValid, $"seed template '{name}' failed validation: {result.Error}");
        }

        /* The hole a hand-written mirror always has: it protects the templates it happens to list. Read the
           REAL key list out of notebook.js and require the mirror to cover exactly it, so a sixth template
           added without a mirror entry fails here instead of silently going unvalidated until it 400s in
           someone's browser. Source-scanned rather than executed — Darling.Tests has no JS runtime, and the
           same read-the-source idiom already backs the cross-app preset pin. */
        var declaredKeys = NotebookTemplateKeys();
        Assert.NotEmpty(declaredKeys);
        Assert.Equal(declaredKeys, templates.Select(t => t.Name).OrderBy(k => k, StringComparer.Ordinal).ToArray());
    }

    /* ─────────── #2734: the editor's shape vocabulary must cover every server mode ─────────── */

    /// <summary>
    /// The category pin behind the #2743 review's save-path finding: the web composer models a panel's mode as a
    /// single <c>shape</c> enum, and a server <see cref="PanelMode"/> with NO shape to map onto does not fail
    /// loudly — it round-trips LOSSILY. A stored rank-then-bucket panel loaded as a plain "timeseries" re-saved
    /// as one, silently dropping topN/includeOther and downgrading the panel, with no validation error because
    /// the degraded result is itself valid. That is the exact silently-wrong class #2733 and this PR exist to
    /// close, reached through the editor's round trip instead of the parser.
    ///
    /// <para>So this asserts the INVARIANT, not the instance: SHAPE_LABELS (editor.js — the shape vocabulary
    /// both the dashboard composer and notebook.js share) declares exactly as many shapes as there are
    /// PanelMode values. A fifth server mode added without an editor shape fails HERE, at the seam, instead of
    /// quietly eating someone's stored panel on their next save.</para>
    /// </summary>
    [Fact]
    public void EveryServerPanelMode_HasAnEditorShape()
    {
        var shapes = EditorShapeKeys();
        Assert.Equal(Enum.GetValues<PanelMode>().Length, shapes.Length);

        /* The rank-then-bucket shape specifically, since it is the one this PR adds — and both round-trip
           functions must know it, or the save path drops a key the load path read. */
        Assert.Contains("topseries", shapes);
        var editor = EditorSource();
        Assert.Contains("hasBucket && hasTopN ? \"topseries\"", editor, StringComparison.Ordinal);
        Assert.Contains("else if (p.shape === \"topseries\")", editor, StringComparison.Ordinal);
        /* Both keys AND the residual flag survive serialization — dropping any one is the data loss. */
        Assert.Contains("d.includeOther = true;", editor, StringComparison.Ordinal);
    }

    /// <summary>
    /// The residual label is a CROSS-LANGUAGE constant: the compiler emits it into the rows, and the frontend has
    /// to recognize that exact string to keep the series out of the drill path and out of the MAX_SERIES
    /// competition (#2743 review). A mirrored literal drifts silently — rename it on one side and the residual
    /// quietly becomes drillable-into-nothing again, and starts evicting a real top-N winner — so the copy is
    /// pinned to the source of truth here.
    /// </summary>
    [Fact]
    public void TheOtherSeriesLabel_IsMirroredInTheFrontend()
    {
        var composeJs = FrontendSource("compose.js");
        Assert.Contains(
            $"const OTHER_SERIES_LABEL = \"{ComposeCompiler.OtherSeriesLabel}\";",
            composeJs,
            StringComparison.Ordinal);

        /* And the residual must be held out of BOTH places a synthetic series would otherwise be mistaken for a
           real one: the drill path and the series cap (the cap half is run by SeriesColorBehaviourTests). */
        Assert.Contains("drills.set(key, null);", composeJs, StringComparison.Ordinal);

        /* But that recognition MUST be gated on the panel actually carrying a residual, which only a
           rank-then-bucket panel with includeOther does. pivotTimeSeries serves EVERY grouped time series, and
           several groupBy dimensions are free-form user text (database_name, program_name, login_name,
           host_name), so a plain panel may legitimately hold a row whose value IS the sentinel — matching the
           string alone would strip that real member's drill and pull it out of the series cap. The compiler is
           the authority on when the fold exists; the renderer must be told, never sniff. */
        Assert.Contains("pivotTimeSeries(rows, groupDims, label, hasResidual = false)", composeJs, StringComparison.Ordinal);
        Assert.Contains("if (hasResidual && isResidualRow(r, groupDims)) {", composeJs, StringComparison.Ordinal);
        Assert.Contains(
            "const hasResidual = isRankedTimeSeries(panelSpec) && panelSpec.includeOther === true;",
            composeJs,
            StringComparison.Ordinal);
    }

    /// <summary>
    /// The composer's default Top N for a top-N-over-time panel must not exceed what the chart will actually draw
    /// (#2743 review): the mode's whole promise is "exactly these N", and compose.js draws at most MAX_SERIES, so
    /// a larger default would silently hide winners the author never chose to hide. Two files, one number.
    /// </summary>
    [Fact]
    public void TheEditorsTopSeriesDefault_DoesNotExceedWhatTheChartDraws()
    {
        var maxSeries = int.Parse(
            Regex.Match(FrontendSource("compose.js"), @"const MAX_SERIES = (?<n>\d+);").Groups["n"].Value,
            CultureInfo.InvariantCulture);
        var editorCeiling = int.Parse(
            Regex.Match(FrontendSource("editor.js"), @"const MAX_TIME_SERIES = (?<n>\d+);").Groups["n"].Value,
            CultureInfo.InvariantCulture);

        Assert.Equal(maxSeries, editorCeiling);
        Assert.Contains(
            "if (v === \"topseries\") p.topN = clampInt(p.topN, 1, MAX_TIME_SERIES, MAX_TIME_SERIES);",
            FrontendSource("editor.js"),
            StringComparison.Ordinal);
    }

    /// <summary>One wwwroot/js source file, read from the repo beside this test.</summary>
    private static string FrontendSource(string fileName, [CallerFilePath] string thisFile = "")
    {
        var path = Path.GetFullPath(Path.Combine(
            Path.GetDirectoryName(thisFile)!, "..", "PerformanceMonitor.Darling.Service", "wwwroot", "js", fileName));
        Assert.True(File.Exists(path), $"{fileName} not found at {path} (did the frontend move?)");
        return File.ReadAllText(path);
    }

    /// <summary>The shape keys declared in <c>SHAPE_LABELS</c> (wwwroot/js/editor.js) — the composer's whole
    /// mode vocabulary, shared with notebook.js, which imports both round-trip functions from it.</summary>
    private static string[] EditorShapeKeys()
    {
        var line = Regex.Match(EditorSource(), @"^const SHAPE_LABELS = \{(?<body>[^}]*)\};", RegexOptions.Multiline);
        Assert.True(line.Success, "SHAPE_LABELS not found in editor.js (did the composer's shape model move?)");
        return Regex.Matches(line.Groups["body"].Value, @"(?<key>\w+)\s*:")
            .Select(m => m.Groups["key"].Value)
            .OrderBy(k => k, StringComparer.Ordinal)
            .ToArray();
    }

    private static string EditorSource() => FrontendSource("editor.js");

    /// <summary>Every <c>key:</c> declared in <c>NOTEBOOK_TEMPLATES</c> (wwwroot/js/notebook.js), sorted.
    /// <c>key:</c> appears nowhere else in that file, so a plain line scan is unambiguous.</summary>
    private static string[] NotebookTemplateKeys([CallerFilePath] string thisFile = "")
    {
        var testDir = Path.GetDirectoryName(thisFile)!;
        var notebookJs = Path.GetFullPath(Path.Combine(
            testDir, "..", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "notebook.js"));

        Assert.True(File.Exists(notebookJs), $"notebook.js not found at {notebookJs} (did the frontend move?)");

        return Regex.Matches(File.ReadAllText(notebookJs), @"^\s*key:\s*""([^""]+)""", RegexOptions.Multiline)
            .Select(m => m.Groups[1].Value)
            .OrderBy(k => k, StringComparer.Ordinal)
            .ToArray();
    }

    /* ─────────────── #1665: availability-gated routing + the partial-window notice ─────────────── */

    /// <summary>
    /// The compile-level 42P01 repro: a store with NO rollups (plain PostgreSQL, or a probe that failed)
    /// must compile an old window against the raw table — never against a rollup relation that does not
    /// exist there. Raw is complete on that store shape, so this is the correct route, not a degraded one.
    /// </summary>
    [Fact]
    public void Compile_OldWindow_NoRollupsInStore_CompilesRaw()
    {
        var plan = ValidPlan("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"day\",\"viz\":\"line\"}");
        var end = WindowEnd;
        var (compiled, error) = ComposeCompiler.Compile(
            plan, new ComposeRunContext(null, end.AddDays(-10), end, ComposeRunContext.NoVariables, RollupAvailability.None, end, RollupCoverage.Unknown));
        Assert.True(error is null, error);
        Assert.Contains("FROM collect.query_stats AS f", compiled!.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("_hourly", compiled.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("_daily", compiled.Sql, StringComparison.Ordinal);
        Assert.Equal(ComposeSourceTier.Raw, compiled.Route.Tier);
    }

    /// <summary>The compiled result carries the route it took — the runner's input for the notice.</summary>
    [Fact]
    public void Compile_CarriesTheRouteItTook()
    {
        var (compiled, error) = CompileAged("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"day\",\"viz\":\"line\"}", 10);
        Assert.True(error is null, error);
        Assert.Equal(ComposeSourceTier.Hourly, compiled!.Route.Tier);
    }

    /// <summary>
    /// The "partial window, and says so" notice (#1665): fires only when the route's tier cannot RETAIN the
    /// window's start on a retention-active store. Plain PG (no rollups) is silent — raw is complete there —
    /// and the daily tier is silent always (kept indefinitely).
    /// </summary>
    [Fact]
    public void RetentionNotice_FiresOnlyWhenTheTierCannotRetainTheWindow()
    {
        var now = new DateTime(2026, 7, 23, 12, 0, 0, DateTimeKind.Utc);
        var rawRoute = ComposeRoute.Raw;
        var hourlyRoute = new ComposeRoute(ComposeSourceTier.Hourly, "query_stats_hourly");
        var dailyRoute = new ComposeRoute(ComposeSourceTier.Daily, "query_stats_daily");

        /* Plain PG: silent even for a 40-day raw window — nothing ever dropped raw. */
        Assert.Null(ComposeStoreAvailability.BuildRetentionNotice("query_stats", rawRoute, now.AddDays(-40), now, RollupAvailability.None, RollupCoverage.Unknown));

        /* Retention-active store, raw route, window fits raw's ~4 days: silent. */
        Assert.Null(ComposeStoreAvailability.BuildRetentionNotice("query_stats", rawRoute, now.AddDays(-1), now, RollupAvailability.All, RollupCoverage.Unknown));

        /* Retention-active store, raw route, 10-day window: partial — says so, with the tier's horizon. */
        var rawNotice = ComposeStoreAvailability.BuildRetentionNotice("query_stats", rawRoute, now.AddDays(-10), now, RollupAvailability.All, RollupCoverage.Unknown);
        Assert.NotNull(rawNotice);
        Assert.Contains("partial window", rawNotice, StringComparison.Ordinal);
        Assert.Contains("4 days", rawNotice, StringComparison.Ordinal);
        Assert.Contains("10 days back", rawNotice, StringComparison.Ordinal);

        /* Hourly route PAST its horizon (daily view missing on this store): partial. The window and the
           expected text are both derived from HourlyRetentionSpan rather than written out, because #1937 moved
           that horizon from 21 days to 90 and a hardcoded window silently stopped exercising this branch —
           40 days used to be past the horizon and is now comfortably inside it. */
        var partial = RollupAvailability.All with { QueryGrainDaily = false };
        var pastHourly = now - TimescaleSupport.HourlyRetentionSpan - TimeSpan.FromDays(10);
        var hourlyNotice = ComposeStoreAvailability.BuildRetentionNotice("query_stats", hourlyRoute, pastHourly, now, partial, RollupCoverage.Unknown);
        Assert.NotNull(hourlyNotice);
        Assert.Contains(
            $"{TimescaleSupport.HourlyRetentionSpan.TotalDays:0} days",
            hourlyNotice,
            StringComparison.Ordinal);

        /* Singular grammar (#2779-session dogfood): a store that only reaches back ONE day must read "1 day", not
           "1 days". Measured hourly floor at now-1d, window 2 days back — held rounds to "1" (singular), window
           to "2" (plural), so both arms are exercised in one notice. */
        var oneDayCoverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                [TimescaleSupport.QueryStatsHourlyView] = now.AddDays(-1),
            },
            new Dictionary<string, DateTime>(StringComparer.Ordinal));
        var singularNotice = ComposeStoreAvailability.BuildRetentionNotice(
            "query_stats", hourlyRoute, now.AddDays(-2), now, RollupAvailability.All, oneDayCoverage);
        Assert.NotNull(singularNotice);
        Assert.Contains("reaches back about 1 day,", singularNotice, StringComparison.Ordinal);
        Assert.Contains("2 days back", singularNotice, StringComparison.Ordinal);
        Assert.DoesNotContain("1 days", singularNotice, StringComparison.Ordinal);

        /* Hourly route, window INSIDE the horizon: silent. */
        Assert.Null(ComposeStoreAvailability.BuildRetentionNotice("query_stats", hourlyRoute, now.AddDays(-10), now, RollupAvailability.All, RollupCoverage.Unknown));

        /* Daily route: kept indefinitely — silent no matter the window. */
        Assert.Null(ComposeStoreAvailability.BuildRetentionNotice("query_stats", dailyRoute, now.AddDays(-400), now, RollupAvailability.All, RollupCoverage.Unknown));

        /* A NON-TIERED table (no CAGG pair) reaches Raw via the no-CAGG early return and lives on the
           30-day collector purge, not the 4-day tier — a 7-day wait_stats window is complete on raw, so
           a notice would be a false alarm even on a fully-built TimescaleDB store. */
        Assert.Null(ComposeStoreAvailability.BuildRetentionNotice("wait_stats", rawRoute, now.AddDays(-7), now, RollupAvailability.All, RollupCoverage.Unknown));
    }


    /* ─────────────── #1606 reporting layer: overlay (second measure), scatter, absolute windows ─────────────── */

    /// <summary>The overlay validation matrix: same-source only, coherent with viz/mode/groupBy, the same
    /// aggregate/unit rulebook as the primary, and scatter REQUIRES one.</summary>
    [Theory]
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"overlay\":{\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\"}}", "must share the panel's source")]
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"scatter\"}", "needs an 'overlay'")]
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"groupBy\":[\"database_name\"],\"viz\":\"line\",\"overlay\":{\"measure\":\"query_elapsed_us\",\"aggregate\":\"sum\"}}", "cannot also group")]
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"groupBy\":[\"database_name\"],\"viz\":\"stacked\",\"overlay\":{\"measure\":\"query_elapsed_us\",\"aggregate\":\"sum\"}}", "cannot carry an overlay")]
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"bar\",\"overlay\":{\"measure\":\"query_elapsed_us\",\"aggregate\":\"sum\"}}", "cannot carry an overlay")]
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"scatter\",\"overlay\":{\"measure\":\"query_avg_elapsed_us\",\"aggregate\":\"sum\"}}", "aggregation is fixed")]
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"scatter\",\"overlay\":{\"measure\":\"query_elapsed_us\",\"aggregate\":\"percentile_cont\"}}", "not valid for measure")]
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"scatter\",\"overlay\":{\"measure\":\"nope\"}}", "unknown measure")]
    [InlineData("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"scatter\",\"overlay\":{\"measure\":\"query_elapsed_us\",\"aggregate\":\"sum\"}}", "not a time series")]
    public void TryParsePanel_RejectsIncoherentOverlays(string json, string expectedFragment)
    {
        Assert.Contains(expectedFragment, RejectReason(json), StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void TryParsePanel_AcceptsAScatter_AndADualAxisLine()
    {
        var (scatter, scatterError) = ComposeSpec.TryParsePanel(PanelJson("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":25,\"groupBy\":[\"query_hash\"],\"viz\":\"scatter\",\"overlay\":{\"measure\":\"query_executions\",\"aggregate\":\"sum\"}}"), Array.Empty<string>());
        Assert.True(scatterError is null, scatterError);
        Assert.NotNull(scatter!.Overlay);
        Assert.Equal("query_executions", scatter.Overlay!.Measure.Key);

        /* A ratio overlay takes its fixed aggregation and needs no 'aggregate'. */
        var (dual, dualError) = ComposeSpec.TryParsePanel(PanelJson("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"overlay\":{\"measure\":\"query_avg_elapsed_us\"}}"), Array.Empty<string>());
        Assert.True(dualError is null, dualError);
        Assert.NotNull(dual!.Overlay);
        Assert.Equal(MeasureKind.Ratio, dual.Overlay!.Measure.Kind);
    }

    /// <summary>The overlay compiles as ONE more select expression over the same fact rows — never a join,
    /// never a parameter (the param-order pin: identical $n count with and without the overlay).</summary>
    [Fact]
    public void Compile_Overlay_EmitsValue2_AndBindsNoExtraParameters()
    {
        var with = ValidPlan("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"overlay\":{\"measure\":\"query_elapsed_us\",\"aggregate\":\"sum\"}}");
        var without = ValidPlan("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}");
        var context = new ComposeRunContext(null, WindowStart, WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.All, WindowEnd, RollupCoverage.Unknown);

        var (compiledWith, e1) = ComposeCompiler.Compile(with, context);
        var (compiledWithout, e2) = ComposeCompiler.Compile(without, context);
        Assert.True(e1 is null, e1);
        Assert.True(e2 is null, e2);

        Assert.Contains("AS value2", compiledWith!.Sql, StringComparison.Ordinal);
        Assert.Contains("SUM(f.delta_elapsed_time)", compiledWith.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("value2", compiledWithout!.Sql, StringComparison.Ordinal);
        Assert.Equal(compiledWithout.Parameters.Count, compiledWith.Parameters.Count);
    }

    /* ───────── #3653: a delta aggregate excludes the unknowable marker; nothing else is touched ───────── */

    private const string MeasuredDeltaFilter = " FILTER (WHERE f.sample_interval_seconds IS DISTINCT FROM 0)";

    /// <summary>
    /// #3653 (the Compose Cumulative-archetype item; #2234 / #3540 for the contract): on the raw tier, every
    /// SUM/AVG/MIN/MAX over a per-interval DELTA column carries its own <c>FILTER (WHERE f.sample_interval_seconds
    /// IS DISTINCT FROM 0)</c>, so a restart row's <c>(delta 0, interval 0)</c> marker is not averaged in as a
    /// measured zero and never becomes the window's MIN. Pinned on the exact text so the clause is the
    /// aggregate's own and not a statement-level WHERE (the overlay test below is why). A Delta-archetype measure
    /// on the same table compiles to the very same column and is filtered the same way — two names for one
    /// column must agree about one row.
    /// </summary>
    [Theory]
    [InlineData("wait_stats", "wait_time_ms", "avg", "AVG(f.delta_wait_time_ms)")]
    [InlineData("wait_stats", "wait_time_ms", "min", "MIN(f.delta_wait_time_ms)")]
    [InlineData("wait_stats", "wait_time_ms", "max", "MAX(f.delta_wait_time_ms)")]
    [InlineData("wait_stats", "wait_time_ms", "sum", "SUM(f.delta_wait_time_ms)")]
    [InlineData("wait_stats", "wait_time_delta_ms", "avg", "AVG(f.delta_wait_time_ms)")]
    [InlineData("perfmon_stats", "perfmon_value_delta", "min", "MIN(f.delta_cntr_value)")]
    [InlineData("query_stats", "query_worker_us", "avg", "AVG(f.delta_worker_time)")]
    [InlineData("pg_statement_stats", "pg_stmt_calls", "avg", "AVG(f.delta_calls)")]
    public void Compile_DeltaAggregate_FiltersTheUnknowableMarker(string source, string measure, string aggregate, string aggregateText)
    {
        var sql = Compile(ValidPlan($"{{\"source\":\"{source}\",\"measure\":\"{measure}\",\"aggregate\":\"{aggregate}\",\"timeBucket\":\"hour\",\"viz\":\"line\"}}"));

        /* The clause sits INSIDE the CAST, on the aggregate call itself; a unit-scaled measure (query_worker_us
           µs → ms) wraps the CAST in its factor, so the pin stops at the CAST. */
        Assert.Contains($"CAST({aggregateText}{MeasuredDeltaFilter} AS double precision)", sql, StringComparison.Ordinal);
        /* The predicate is the aggregate's, not the statement's: the WHERE never names the column. */
        Assert.DoesNotContain("AND f.sample_interval_seconds", sql, StringComparison.Ordinal);
        Assert.Single(Regex.Matches(sql, Regex.Escape(MeasuredDeltaFilter)));
    }

    /// <summary>
    /// The filter is earned by the column, not sprayed: a Gauge read at a restart pass is a real reading, a
    /// PerEvent row is a row, a ratio's SUM/SUM is indifferent to a 0/0 row, COUNT(*) counts rows, and Query
    /// Store's <c>qs_executions</c> is a Delta measure on a table OUTSIDE the ten delta families — it has no
    /// <c>sample_interval_seconds</c>, and naming it would fail at parse time. None of them carry the clause.
    /// </summary>
    [Theory]
    [InlineData("memory_grant_stats", "grant_waiters", "max", "CAST(MAX(f.waiter_count) AS double precision) AS value")]
    [InlineData("cpu_utilization_stats", "sqlserver_cpu_utilization", "avg", "CAST(AVG(f.sqlserver_cpu_utilization) AS double precision) AS value")]
    [InlineData("long_query_completions", "lqc_duration_us", "avg", "CAST(AVG(f.duration_microseconds) AS double precision)")]
    [InlineData("long_query_completions", "lqc_duration_us", "count", "CAST(COUNT(*) AS double precision) AS value")]
    [InlineData("query_store_stats", "qs_executions", "avg", "CAST(AVG(f.execution_count) AS double precision) AS value")]
    public void Compile_NonDeltaAggregate_IsUnfiltered(string source, string measure, string aggregate, string valueText)
    {
        var sql = Compile(ValidPlan($"{{\"source\":\"{source}\",\"measure\":\"{measure}\",\"aggregate\":\"{aggregate}\",\"timeBucket\":\"hour\",\"viz\":\"line\"}}"));

        Assert.Contains(valueText, sql, StringComparison.Ordinal);
        Assert.DoesNotContain("sample_interval_seconds", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_RatioOverDeltas_IsUnfiltered()
    {
        var sql = Compile(ValidPlan("{\"source\":\"wait_stats\",\"ratio\":\"signal_wait_pct\",\"timeBucket\":\"hour\",\"viz\":\"line\"}"));
        Assert.DoesNotContain("sample_interval_seconds", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// Why the clause is the aggregate's FILTER and not a WHERE: one statement aggregates its primary and its
    /// overlay over the SAME rows, and <c>memory_grant_stats</c> carries a Cumulative (<c>grant_timeouts</c>)
    /// beside a Gauge (<c>grant_waiters</c>). A WHERE would drop the restart row's real waiter reading along
    /// with the delta's marker. Here the delta aggregate is filtered, the gauge beside it is not, in both
    /// orders — and the clause binds nothing, so the parameter count is the no-overlay count.
    /// </summary>
    [Fact]
    public void Compile_Overlay_FiltersOnlyTheDeltaAggregate_InEitherPosition()
    {
        var context = new ComposeRunContext(null, WindowStart, WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.All, WindowEnd, RollupCoverage.Unknown);

        var deltaPrimary = ValidPlan("{\"source\":\"memory_grant_stats\",\"measure\":\"grant_timeouts\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"overlay\":{\"measure\":\"grant_waiters\",\"aggregate\":\"avg\"}}");
        var (compiled, e1) = ComposeCompiler.Compile(deltaPrimary, context);
        Assert.True(e1 is null, e1);
        Assert.Contains($"CAST(AVG(f.timeout_error_count_delta){MeasuredDeltaFilter} AS double precision) AS value", compiled!.Sql, StringComparison.Ordinal);
        Assert.Contains("CAST(AVG(f.waiter_count) AS double precision) AS value2", compiled.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("AND f.sample_interval_seconds", compiled.Sql, StringComparison.Ordinal);

        var gaugePrimary = ValidPlan("{\"source\":\"memory_grant_stats\",\"measure\":\"grant_waiters\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"overlay\":{\"measure\":\"grant_timeouts\",\"aggregate\":\"avg\"}}");
        var (reversed, e2) = ComposeCompiler.Compile(gaugePrimary, context);
        Assert.True(e2 is null, e2);
        Assert.Contains("CAST(AVG(f.waiter_count) AS double precision) AS value", reversed!.Sql, StringComparison.Ordinal);
        Assert.Contains($"CAST(AVG(f.timeout_error_count_delta){MeasuredDeltaFilter} AS double precision) AS value2", reversed.Sql, StringComparison.Ordinal);

        var alone = ValidPlan("{\"source\":\"memory_grant_stats\",\"measure\":\"grant_timeouts\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\"}");
        var (compiledAlone, e3) = ComposeCompiler.Compile(alone, context);
        Assert.True(e3 is null, e3);
        Assert.Equal(compiledAlone!.Parameters.Count, compiled.Parameters.Count);
    }

    /// <summary>
    /// The RankedTimeSeries rank CTE (#2734) decides membership from the same expression builder, so a
    /// series is ranked over measured rows only — a restart's zero cannot decide who is in the top N.
    /// </summary>
    [Fact]
    public void Compile_RankedTimeSeries_RanksOverMeasuredRowsOnly()
    {
        var sql = Compile(ValidPlan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"topN\":5,\"groupBy\":[\"wait_type\"],\"viz\":\"line\"}"));
        Assert.Equal(2, Regex.Matches(sql, Regex.Escape($"CAST(AVG(f.delta_wait_time_ms){MeasuredDeltaFilter} AS double precision) AS value")).Count);
    }

    /// <summary>
    /// The census behind the theories: EVERY scalar measure whose aggregated column is a delta on a table the
    /// delta calculator stamps compiles with the filter for each of its legal aggregates, every other scalar
    /// measure compiles without it, and the gate is the real schema — each filtered measure's source carries
    /// <c>sample_interval_seconds</c> as a payload column, so the FILTER can never name an absent column and
    /// fail at parse time on a live store. The rollup route is asserted clean too: the row is gone by then.
    /// </summary>
    [Fact]
    public void EveryDeltaMeasure_OnAnIntervalCarryingSource_IsFiltered_AndNothingElseIs()
    {
        var payload = PayloadColumnsByTable();
        var filtered = 0;
        foreach (var measure in MeasureCatalog.Measures.Where(m => m.Kind == MeasureKind.Scalar))
        {
            var aggregatesADelta = measure.Archetype is MeasureArchetype.Cumulative or MeasureArchetype.Delta;
            var expectFilter = aggregatesADelta && CollectorDeltaCalculator.IsDeltaFamily(measure.SourceTable);
            if (expectFilter)
            {
                filtered++;
                Assert.True(payload[measure.SourceTable].Contains("sample_interval_seconds"),
                    $"'{measure.Key}' would be filtered on sample_interval_seconds, which '{measure.SourceTable}' does not carry.");
            }

            foreach (var aggregate in measure.ValidAggs.Where(a => a != ComposeAggregate.Count))
            {
                var plan = ValidPlan($"{{\"source\":\"{measure.SourceTable}\",\"measure\":\"{measure.Key}\",\"aggregate\":\"{MeasureCatalog.WireName(aggregate)}\",\"timeBucket\":\"hour\",\"viz\":\"line\"}}");
                var sql = Compile(plan);
                Assert.Equal(expectFilter, sql.Contains(MeasuredDeltaFilter, StringComparison.Ordinal));
                Assert.Equal(expectFilter, sql.Contains("sample_interval_seconds", StringComparison.Ordinal));
            }
        }

        /* 27 today: the 25 Cumulative measures plus the two Delta measures on interval-carrying tables
           (wait_time_delta_ms, perfmon_value_delta) — qs_executions is Delta on a table without the column.
           A floor, not an equality: a new delta measure joins the filtered set by construction. */
        Assert.True(filtered >= 27, $"only {filtered} measures are filtered; the catalog carried 27 delta measures on interval-carrying sources when this was written.");

        /* The CAGG route reads pre-aggregated columns; the row-level predicate has nothing to filter there.
           query_stats is one of the three sources with a compose rollup (ComposeCaggCatalog), and a Cumulative
           AVG remaps to it. */
        var old = new ComposeRunContext(null, WindowEnd.AddDays(-10), WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.All, WindowEnd, RollupCoverage.Unknown);
        var (rollup, error) = ComposeCompiler.Compile(
            ValidPlan("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"avg\",\"timeBucket\":\"hour\",\"viz\":\"line\"}"), old);
        Assert.True(error is null, error);
        Assert.Contains("query_stats_hourly", rollup!.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("sample_interval_seconds", rollup.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_Scatter_RanksByPrimary_AndCarriesValue2()
    {
        var plan = ValidPlan("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":25,\"groupBy\":[\"query_hash\"],\"viz\":\"scatter\",\"overlay\":{\"measure\":\"query_executions\",\"aggregate\":\"sum\"}}");
        var context = new ComposeRunContext(null, WindowStart, WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.All, WindowEnd, RollupCoverage.Unknown);
        var (compiled, error) = ComposeCompiler.Compile(plan, context);
        Assert.True(error is null, error);
        Assert.Contains("AS value2", compiled!.Sql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY value DESC", compiled.Sql, StringComparison.Ordinal);
        Assert.Contains("LIMIT $", compiled.Sql, StringComparison.Ordinal);
    }

    /// <summary>The CAGG gate with an overlay (#1606): one route serves both value expressions, and a
    /// remappable pair rides the rollup with BOTH expressions remapped to the pre-aggregated columns.</summary>
    [Fact]
    public void Compile_OverlayCaggGate_RemappablePairRidesTheRollup()
    {
        var context = new ComposeRunContext(
            null, WindowEnd.AddDays(-10), WindowEnd, ComposeRunContext.NoVariables, RollupAvailability.All, WindowEnd, RollupCoverage.Unknown);

        var both = ValidPlan("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"overlay\":{\"measure\":\"query_elapsed_us\",\"aggregate\":\"sum\"}}");
        var (compiledBoth, e1) = ComposeCompiler.Compile(both, context);
        Assert.True(e1 is null, e1);
        Assert.Contains("query_stats_hourly", compiledBoth!.Sql, StringComparison.Ordinal);
        Assert.Contains("AS value2", compiledBoth.Sql, StringComparison.Ordinal);
        Assert.Contains("_sum", compiledBoth.Sql, StringComparison.Ordinal);
    }

    /// <summary>#1606 NowUtc decoupling: a purely-historical absolute window (30→25 days ago) must route by
    /// age from NOW — the daily rollup — never by age from the window's end (which would claim recency the
    /// retention tiers no longer have). This is the pin that keeps zoomed/historical windows honest.</summary>
    [Fact]
    public void Compile_HistoricalAbsoluteWindow_RoutesByAgeFromNow()
    {
        var now = WindowEnd;
        var plan = ValidPlan("{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"day\",\"viz\":\"line\"}");
        var context = new ComposeRunContext(
            null, now.AddDays(-120), now.AddDays(-115), ComposeRunContext.NoVariables, RollupAvailability.All, now, RollupCoverage.Unknown);
        var (compiled, error) = ComposeCompiler.Compile(plan, context);
        Assert.True(error is null, error);
        Assert.Contains("query_stats_daily", compiled!.Sql, StringComparison.Ordinal);
    }

    /// <summary>The absolute-window request validation (#1606): both-or-neither, parseable ISO, start
    /// strictly before end, span under the 90-day ceiling. All reject BEFORE any store round trip, so no
    /// live database is needed.</summary>
    [Theory]
    [InlineData("{\"windowStart\":\"2026-07-01T00:00:00Z\"}", "together")]
    [InlineData("{\"windowStart\":\"not-a-date\",\"windowEnd\":\"2026-07-02T00:00:00Z\"}", "ISO-8601")]
    [InlineData("{\"windowStart\":\"2026-07-02T00:00:00Z\",\"windowEnd\":\"2026-07-01T00:00:00Z\"}", "earlier than")]
    [InlineData("{\"windowStart\":\"2025-01-01T00:00:00Z\",\"windowEnd\":\"2026-07-01T00:00:00Z\"}", "ceiling")]
    public async Task RunComposedPanel_RejectsBadAbsoluteWindows(string windowJson, string expectedFragment)
    {
        var body = (JsonObject)JsonNode.Parse("{\"panel\":{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"day\",\"viz\":\"line\"}}")!;
        foreach (var kv in (JsonObject)JsonNode.Parse(windowJson)!)
        {
            body[kv.Key] = kv.Value!.DeepClone();
        }

        await using var postgres = NpgsqlDataSource.Create("Host=localhost;Port=1;Database=never_reached;Username=x");
        var outcome = await DarlingWebEndpoints.RunComposedPanelAsync(postgres, body, CancellationToken.None);
        Assert.NotNull(outcome.Error);
        Assert.Contains(expectedFragment, outcome.Error!, StringComparison.OrdinalIgnoreCase);
    }

    /* ─────────────── the hourly-raw-edges route (a count-guard verdict supplied) ─────────────── */

    private static readonly DateTime EdgeNow = new(2026, 7, 23, 12, 0, 0, DateTimeKind.Utc);

    private const string EdgePanelJson =
        "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\",\"object_name\"],\"viz\":\"table\"}";

    private static RollupCoverage EdgeCoverage() => new(
        new Dictionary<string, DateTime>(StringComparer.Ordinal) { [TimescaleSupport.QueryStatsIntervalHourlyView] = EdgeNow.AddDays(-3) },
        new Dictionary<string, DateTime>(StringComparer.Ordinal),
        RollupAvailability.All,
        new Dictionary<string, DateTime>(StringComparer.Ordinal) { [TimescaleSupport.QueryStatsIntervalHourlyView] = EdgeNow.AddMinutes(-20) });

    private static ComposeRunContext EdgeContext(PanelPlan plan, bool withVerdict, IReadOnlyList<string>? servers = null, DateTime? moduleMapThrough = null)
    {
        var coverage = EdgeCoverage();
        var start = EdgeNow.AddHours(-24);
        var candidate = ComposeSourceRouter.HourlyRawEdgesCandidate(plan, EdgeNow, start, EdgeNow, RollupAvailability.All, coverage);
        Assert.NotNull(candidate);
        return new ComposeRunContext(
            servers, start, EdgeNow, ComposeRunContext.NoVariables, RollupAvailability.All, EdgeNow, coverage,
            HourlyEdges: withVerdict ? new ComposeHourlyEdgesVerdict(candidate!.SourceTable, candidate.HourStartUtc, candidate.HourEndUtc, servers) : null,
            ModuleMapThrough: moduleMapThrough);
    }

    private static ComposeCompiled CompileEdge(PanelPlan plan, ComposeRunContext context)
    {
        var (compiled, error) = ComposeCompiler.Compile(plan, context);
        Assert.True(error is null, error);
        return compiled!;
    }

    /// <summary>#13613: a seven day panel on the hourly rollup and raw edges reads the rollup by time only when the whole fleet's query_stats is read
    /// and no hash is named. A server scope, by name or by grant, keeps the covering index.</summary>
    [Theory]
    [InlineData("query_stats", "query_worker_us", "query_hash", "", "fleet", true)]
    [InlineData("query_stats", "query_worker_us", "query_hash", "", "named", false)]
    [InlineData("query_stats", "query_worker_us", "query_hash", "", "authorized", false)]
    [InlineData("query_stats", "query_worker_us", "database_name", "query_hash", "fleet", false)]
    [InlineData("procedure_stats", "proc_worker_us", "database_name", "", "fleet", false)]
    public void Compile_RollupEdges_OnlyAFleetQueryStatsPanelWithNoHashFilter_ReadsTheRollupByTime(
        string source, string measure, string groupBy, string filterOn, string scope, bool byTime)
    {
        var filters = filterOn.Length == 0 ? "" : ",\"filters\":[{\"dimension\":\"" + filterOn + "\",\"op\":\"eq\",\"value\":\"0xA1\"}]";
        var plan = ValidPlan(
            "{\"source\":\"" + source + "\",\"measure\":\"" + measure + "\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"" + groupBy + "\"],\"viz\":\"table\"" + filters + "}");
        string[] views =
        [
            TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView,
            TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsIntervalHourlyView,
        ];
        var coverage = new RollupCoverage(
            views.ToDictionary(v => v, _ => EdgeNow.AddDays(-30), StringComparer.Ordinal),
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [source] = EdgeNow.AddDays(-4) },
            RollupAvailability.All,
            views.ToDictionary(v => v, _ => EdgeNow.AddHours(-4), StringComparer.Ordinal));

        var compiled = CompileEdge(plan, new ComposeRunContext(
            scope == "named" ? ["PROD-01"] : null, EdgeNow.AddDays(-7), EdgeNow, ComposeRunContext.NoVariables, RollupAvailability.All, EdgeNow, coverage,
            AuthorizedServerIds: scope == "authorized" ? [1] : null));

        Assert.Contains("UNION ALL", compiled.Sql, StringComparison.Ordinal);
        Assert.Equal(byTime, compiled.Sql.Contains("sample_count IS NOT NULL", StringComparison.Ordinal));
    }

    private static string EdgeFrom(string suffix)
    {
        /* #9960: the raw arms cast each SUM measure to numeric, the type the rollup's sum already has. */
        var raw = suffix == "sum"
            ? "CAST(delta_worker_time AS numeric) AS delta_worker_time, CAST(delta_elapsed_time AS numeric) AS delta_elapsed_time, CAST(delta_execution_count AS numeric) AS delta_execution_count"
            : "delta_worker_time, delta_elapsed_time, delta_execution_count";
        return EdgeFromWithRawMeasures(suffix, raw);
    }

    /* #11932: every caller is a fleet query_stats panel with no hash filter, so its middle arm names sample_count and reads the rollup by time. */
    private static string EdgeFromWithRawMeasures(string suffix, string raw) =>
        "(SELECT mid.server_id, mid.server_name, mid.database_name, mid.query_hash, mid.sql_handle, mid.bucket AS collection_time, "
        + $"mid.worker_time_{suffix} AS delta_worker_time, mid.elapsed_time_{suffix} AS delta_elapsed_time, mid.execution_count_{suffix} AS delta_execution_count, "
        + "1 AS sample_interval_seconds FROM collect.query_stats_interval_hourly AS mid WHERE mid.bucket >= $3 AND mid.bucket < $4 AND mid.sample_count IS NOT NULL "
        + $"UNION ALL SELECT server_id, server_name, database_name, query_hash, sql_handle, collection_time, {raw}, sample_interval_seconds "
        + "FROM collect.query_stats WHERE collection_time >= $3 AND collection_time < $4 AND sample_interval_seconds = 0 "
        + $"UNION ALL SELECT server_id, server_name, database_name, query_hash, sql_handle, collection_time, {raw}, sample_interval_seconds "
        + "FROM collect.query_stats WHERE collection_time >= $1 AND collection_time <= $2 AND (collection_time < $3 OR collection_time >= $4))";

    /// <summary>The module keys as two arrays, and their join inside the pre-aggregate (#13613).</summary>
    private const string ModuleKeyCte = ", mk AS MATERIALIZED (\n    SELECT array_agg(m.server_name) AS server_names, array_agg(m.sql_handle) AS sql_handles FROM m\n)\n";

    private const string ModuleKeyJoin = "    LEFT JOIN unnest((SELECT mk.server_names FROM mk), (SELECT mk.sql_handles FROM mk)) AS k(server_name, sql_handle) ON k.sql_handle = f.sql_handle AND k.server_name = f.server_name\n";

    [Fact]
    public void Compile_HourlyRawEdges_MatchingVerdict_EmitsTheFullPinnedSql()
    {
        var plan = ValidPlan(EdgePanelJson);
        var compiled = CompileEdge(plan, EdgeContext(plan, withVerdict: true));

        Assert.Equal(ComposeRawModuleCteOracleLiveTests.OldModuleCte + ModuleKeyCte
            + "SELECT f.database_name AS database_name, COALESCE(m.object_name, '(ad hoc)') AS object_name, (CAST(SUM(f.p0) AS double precision)) * 1.0 / 1000.0 AS value\n"
            + "FROM (\n"
            + "    SELECT f.server_name, k.sql_handle, f.database_name, SUM(f.delta_worker_time) FILTER (WHERE f.sample_interval_seconds IS DISTINCT FROM 0) AS p0\n"
            + "    FROM " + EdgeFrom("sum") + " AS f\n"
            + ModuleKeyJoin
            + "    WHERE f.collection_time >= $1\n"
            + "      AND f.collection_time <= $2\n"
            + "    GROUP BY f.server_name, k.sql_handle, f.database_name\n"
            + ") AS f\n"
            + "LEFT JOIN m ON m.sql_handle = f.sql_handle AND m.server_name = f.server_name\n"
            + "GROUP BY f.database_name, COALESCE(m.object_name, '(ad hoc)')\n"
            + "ORDER BY value DESC NULLS LAST, database_name, object_name\n"
            + "LIMIT $5", compiled.Sql);
        Assert.Contains("collect.procedure_stats", compiled.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("module_map", compiled.Sql, StringComparison.Ordinal);
    }

    /// <summary>The #5811 module CTE (ruling C) as the compiler emits it for a usable map watermark, with the overlay floor parameter
    /// <paramref name="floor"/> and an optional server scope. With no usable watermark the compiler emits the window ranking
    /// (<see cref="ComposeRawModuleCteOracleLiveTests.OldModuleCte"/>) instead.</summary>
    private static string ModuleCte(string floor, string? scopeParam = null) =>
        "WITH m_last AS MATERIALIZED (\n"
        + "    SELECT DISTINCT ON (rows_ps.server_name, rows_ps.sql_handle)\n"
        + "           rows_ps.server_name, rows_ps.sql_handle, rows_ps.object_name, rows_ps.schema_name, rows_ps.database_name\n"
        + "    FROM collect.servers AS srv\n"
        + "    CROSS JOIN LATERAL (\n"
        + "        SELECT p.collection_time\n"
        + "        FROM collect.procedure_stats AS p\n"
        + "        WHERE p.server_id = srv.server_id\n"
        + "          AND p.collection_time >= $1\n"
        + "          AND p.collection_time <= $2\n"
        + "        ORDER BY p.collection_time DESC\n"
        + "        LIMIT 1\n"
        + "    ) AS last_ps\n"
        + "    CROSS JOIN LATERAL (\n"
        + "        SELECT DISTINCT ON (ps.server_name, ps.sql_handle)\n"
        + "               ps.server_name, ps.sql_handle, ps.object_name, ps.schema_name, ps.database_name, max(ps.collection_time) AS collection_time\n"
        + "        FROM collect.procedure_stats AS ps\n"
        + "        WHERE ps.server_id = srv.server_id\n"
        + $"          AND ps.collection_time >= LEAST(last_ps.collection_time, {floor})\n"
        + "          AND ps.collection_time >= $1\n"
        + "          AND ps.collection_time <= $2\n"
        + "          AND ps.sql_handle IS NOT NULL\n"
        + "          AND ps.sql_handle <> ''\n"
        + "        GROUP BY ps.server_name, ps.sql_handle, ps.object_name, ps.schema_name, ps.database_name\n"
        + "        ORDER BY ps.server_name, ps.sql_handle, max(ps.collection_time) DESC\n"
        + "        OFFSET 0\n"
        + "    ) AS rows_ps\n"
        + (scopeParam is null ? string.Empty : $"    WHERE srv.server_id = ANY(ARRAY(SELECT reg.server_id FROM collect.servers AS reg WHERE reg.server_name = ANY({scopeParam})))\n")
        + "    ORDER BY rows_ps.server_name, rows_ps.sql_handle, rows_ps.collection_time DESC\n"
        + "),\n"
        + "m AS (\n"
        + "    SELECT server_name, sql_handle, object_name, schema_name, database_name FROM m_last\n"
        + "    UNION ALL\n"
        + "    SELECT mm.server_name, mm.sql_handle, mm.object_name, mm.schema_name, mm.database_name\n"
        + "    FROM collect.module_map AS mm\n"
        + "    WHERE mm.last_seen >= $1 - " + DarlingModuleMap.LastSeenWidthSql + "\n"
        + (scopeParam is null ? string.Empty : $"      AND mm.server_name = ANY({scopeParam})\n")
        + "      AND NOT EXISTS (SELECT 1 FROM m_last AS r WHERE r.server_name = mm.server_name AND r.sql_handle = mm.sql_handle)\n"
        + ")\n";

    [Fact]
    public void Compile_HourlyRawEdges_WithAModuleMapWatermark_EmitsTheMapPlusRecentOverlaySql()
    {
        var plan = ValidPlan(EdgePanelJson);
        var compiled = CompileEdge(plan, EdgeContext(plan, withVerdict: true, moduleMapThrough: EdgeNow.AddMinutes(-30)));

        Assert.Equal(ModuleCte("$5") + ModuleKeyCte
            + "SELECT f.database_name AS database_name, COALESCE(m.object_name, '(ad hoc)') AS object_name, (CAST(SUM(f.p0) AS double precision)) * 1.0 / 1000.0 AS value\n"
            + "FROM (\n"
            + "    SELECT f.server_name, k.sql_handle, f.database_name, SUM(f.delta_worker_time) FILTER (WHERE f.sample_interval_seconds IS DISTINCT FROM 0) AS p0\n"
            + "    FROM " + EdgeFrom("sum") + " AS f\n"
            + ModuleKeyJoin
            + "    WHERE f.collection_time >= $1\n"
            + "      AND f.collection_time <= $2\n"
            + "    GROUP BY f.server_name, k.sql_handle, f.database_name\n"
            + ") AS f\n"
            + "LEFT JOIN m ON m.sql_handle = f.sql_handle AND m.server_name = f.server_name\n"
            + "GROUP BY f.database_name, COALESCE(m.object_name, '(ad hoc)')\n"
            + "ORDER BY value DESC NULLS LAST, database_name, object_name\n"
            + "LIMIT $6", compiled.Sql);
        Assert.Contains("collect.module_map AS mm", compiled.Sql, StringComparison.Ordinal);
        Assert.Contains("LEAST(last_ps.collection_time, $5)", compiled.Sql, StringComparison.Ordinal);
        Assert.Contains("NOT EXISTS", compiled.Sql, StringComparison.Ordinal);
        Assert.Equal(6, compiled.Parameters.Count);
    }

    [Fact]
    public void Compile_HourlyRawEdges_TheOverlayFloor_IsTheWatermarkLessTheSlack_WhenInsideTheWindow()
    {
        var plan = ValidPlan(EdgePanelJson);
        var watermark = EdgeNow.AddMinutes(-30);
        var compiled = CompileEdge(plan, EdgeContext(plan, true, moduleMapThrough: watermark));

        Assert.Equal(watermark - DarlingModuleMap.WatermarkSlack, (DateTime)compiled.Parameters[4].Value!);
        Assert.Equal(DateTimeKind.Unspecified, ((DateTime)compiled.Parameters[4].Value!).Kind);
    }

    [Fact]
    public void Compile_HourlyRawEdges_AWatermarkOlderThanTheWindowStart_FloorsTheOverlayAtTheWindowStart()
    {
        var plan = ValidPlan(EdgePanelJson);
        var start = EdgeNow.AddHours(-24);
        var compiled = CompileEdge(plan, EdgeContext(plan, true, moduleMapThrough: start.AddHours(-5)));
        var without = CompileEdge(plan, EdgeContext(plan, true));

        /* #5811: a watermark older than the window binds no floor, so the module CTE is the window ranking, exactly as with no
           watermark (the whole window at the old cost, sorted in parallel). */
        Assert.Equal(without.Sql, compiled.Sql);
        Assert.Equal(without.Parameters.Count, compiled.Parameters.Count);
        Assert.Equal(start, (DateTime)compiled.Parameters[0].Value!);
        Assert.StartsWith(ComposeRawModuleCteOracleLiveTests.OldModuleCte, compiled.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_HourlyRawEdges_WithAModuleMapWatermark_AppliesTheServerScopeInBothArms()
    {
        var plan = ValidPlan(EdgePanelJson);
        var servers = new[] { "PROD-01" };
        var compiled = CompileEdge(plan, EdgeContext(plan, true, servers, EdgeNow.AddMinutes(-30)));

        /* $3 is the scope: the overlay's registry rows (by id), the map arm and the fact each carry it. */
        Assert.Contains("    WHERE srv." + ServerIdScope3 + "\n", compiled.Sql, StringComparison.Ordinal);
        /* module_map has no server_id (keyed server_name, sql_handle) and is small, so its arm keeps the names (#5525). */
        Assert.Contains("      AND mm.server_name = ANY($3)\n", compiled.Sql, StringComparison.Ordinal);
        Assert.Contains("  AND f." + ServerIdScope3 + "\n", compiled.Sql, StringComparison.Ordinal);
        Assert.Equal(7, compiled.Parameters.Count);
        Assert.Equal(servers, (string[])compiled.Parameters[2].Value!);
        Assert.Equal(EdgeNow.AddMinutes(-30) - DarlingModuleMap.WatermarkSlack, (DateTime)compiled.Parameters[5].Value!);
        Assert.Contains("LIMIT $7", compiled.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_HourlyRawEdges_ANullWatermark_IsByteIdenticalToTheWindowWideCte()
    {
        var plan = ValidPlan(EdgePanelJson);
        foreach (var servers in new[] { (IReadOnlyList<string>?)null, new[] { "PROD-01" } })
        {
            var withNull = CompileEdge(plan, EdgeContext(plan, true, servers, moduleMapThrough: null));
            var without = CompileEdge(plan, EdgeContext(plan, true, servers));

            Assert.Equal(without.Sql, withNull.Sql);
            Assert.Equal(without.Parameters.Count, withNull.Parameters.Count);
            Assert.StartsWith("WITH m AS (\n", withNull.Sql, StringComparison.Ordinal);
            Assert.Contains("ROW_NUMBER() OVER (PARTITION BY server_name, sql_handle ORDER BY collection_time DESC)", withNull.Sql, StringComparison.Ordinal);
            Assert.DoesNotContain("module_map", withNull.Sql, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void Compile_HourlyRawEdges_AWatermarkLaterThanNow_IsTreatedAsNoWatermark()
    {
        var plan = ValidPlan(EdgePanelJson);
        var without = CompileEdge(plan, EdgeContext(plan, true));
        foreach (var future in new[] { EdgeNow.AddMinutes(1), EdgeNow.AddDays(1) })
        {
            var compiled = CompileEdge(plan, EdgeContext(plan, true, moduleMapThrough: future));

            Assert.Equal(without.Sql, compiled.Sql);
            Assert.Equal(without.Parameters.Count, compiled.Parameters.Count);
            Assert.StartsWith(ComposeRawModuleCteOracleLiveTests.OldModuleCte, compiled.Sql, StringComparison.Ordinal);
        }

        /* A watermark exactly at now still serves the overlay. */
        var atNow = CompileEdge(plan, EdgeContext(plan, true, moduleMapThrough: EdgeNow));
        Assert.Contains("LEAST(last_ps.collection_time, $5)\n", atNow.Sql, StringComparison.Ordinal);
        Assert.Equal(EdgeNow - DarlingModuleMap.WatermarkSlack, (DateTime)atNow.Parameters[4].Value!);
    }

    [Fact]
    public void Compile_AWatermark_BoundsTheRawRouteOverlay_AndChangesNothingOnACaggRoute()
    {
        var plan = ValidPlan(EdgePanelJson);
        var start = EdgeNow.AddHours(-24);
        var watermark = EdgeNow.AddMinutes(-30);

        /* Raw: no verdict, so the hourly-raw-edges route is not taken. Since #5811 (ruling C) the watermark bounds the raw route's
           overlay too: the module CTE is the map-first shape with one floor parameter more ($3), where no watermark compiles the
           window ranking; the statement after the CTE differs only in the LIMIT's parameter number. */
        var rawWith = CompileEdge(plan, EdgeContext(plan, false, moduleMapThrough: watermark));
        var rawWithout = CompileEdge(plan, EdgeContext(plan, false));
        Assert.Equal(rawWithout.Parameters.Count + 1, rawWith.Parameters.Count);
        Assert.Equal(watermark - DarlingModuleMap.WatermarkSlack, (DateTime)rawWith.Parameters[2].Value!);
        Assert.StartsWith(ComposeRawModuleCteOracleLiveTests.OldModuleCte, rawWithout.Sql, StringComparison.Ordinal);
        Assert.StartsWith(ModuleCte("$3"), rawWith.Sql, StringComparison.Ordinal);
        Assert.Equal(
            rawWithout.Sql[ComposeRawModuleCteOracleLiveTests.OldModuleCte.Length..].Replace("LIMIT $3", "LIMIT $4", StringComparison.Ordinal),
            rawWith.Sql[ModuleCte("$3").Length..]);

        /* CAGG: a window old enough for the daily tier joins collect.module_map directly, with or without a watermark. */
        var caggStart = EdgeNow.AddDays(-20);
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.All,
            new Dictionary<string, DateTime>(StringComparer.Ordinal));
        ComposeCompiled Cagg(DateTime? through) => CompileEdge(plan, new ComposeRunContext(
            null, caggStart, EdgeNow, ComposeRunContext.NoVariables, RollupAvailability.All, EdgeNow, coverage, ModuleMapThrough: through));
        var caggWith = Cagg(watermark);
        var caggWithout = Cagg(null);
        Assert.Equal(caggWithout.Sql, caggWith.Sql);
        Assert.Equal(caggWithout.Parameters.Count, caggWith.Parameters.Count);
        Assert.Contains("LEFT JOIN collect.module_map AS m ON", caggWith.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("m_last", caggWith.Sql, StringComparison.Ordinal);
        Assert.True(start < EdgeNow);
    }

    [Fact]
    public void Compile_HourlyRawEdges_APlanWithoutTheModuleJoin_IgnoresTheWatermark()
    {
        var plan = ValidPlan(
            "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"table\"}");
        var with = CompileEdge(plan, EdgeContext(plan, true, moduleMapThrough: EdgeNow.AddMinutes(-30)));
        var without = CompileEdge(plan, EdgeContext(plan, true));

        Assert.Equal(without.Sql, with.Sql);
        Assert.Equal(without.Parameters.Count, with.Parameters.Count);
        Assert.DoesNotContain("module_map", with.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_HourlyRawEdges_BindsStartEnd_Scope_HourStart_HourEnd_Filters_ThenTopN_InOrder()
    {
        var plan = ValidPlan(
            "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"object_name\"],\"viz\":\"table\","
            + "\"filters\":[{\"dimension\":\"database_name\",\"op\":\"eq\",\"value\":\"db1\"}]}");
        var servers = new[] { "PROD-01" };
        var compiled = CompileEdge(plan, EdgeContext(plan, true, servers));

        Assert.Equal(7, compiled.Parameters.Count);
        Assert.Equal(EdgeNow.AddHours(-24), (DateTime)compiled.Parameters[0].Value!);
        Assert.Equal(EdgeNow, (DateTime)compiled.Parameters[1].Value!);
        Assert.Equal(servers, (string[])compiled.Parameters[2].Value!);
        Assert.Equal(EdgeNow.AddHours(-24), (DateTime)compiled.Parameters[3].Value!);
        Assert.Equal(EdgeNow.AddHours(-1), (DateTime)compiled.Parameters[4].Value!);
        Assert.Equal(new[] { "db1" }, (string[])compiled.Parameters[5].Value!);
        Assert.Equal(10, compiled.Parameters[6].Value);
    }

    [Theory]
    [InlineData("max")]
    [InlineData("min")]
    public void Compile_HourlyRawEdges_MaxAndMin_ProjectTheirOwnRollupColumns(string aggregate)
    {
        var plan = ValidPlan(
            "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"" + aggregate + "\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"table\"}");
        var compiled = CompileEdge(plan, EdgeContext(plan, true));

        Assert.Contains("FROM " + EdgeFrom(aggregate) + " AS f\n", compiled.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_HourlyRawEdges_NoVerdict_IsByteIdenticalToTheRawCompile_AndBindsNoEdges()
    {
        var plan = ValidPlan(EdgePanelJson);
        var withNone = CompileEdge(plan, EdgeContext(plan, false));
        var (raw, error) = ComposeCompiler.Compile(
            plan, new ComposeRunContext(null, EdgeNow.AddHours(-24), EdgeNow, ComposeRunContext.NoVariables, RollupAvailability.All, EdgeNow, EdgeCoverage()));

        Assert.True(error is null, error);
        Assert.Equal(raw!.Sql, withNone.Sql);
        Assert.Equal(3, withNone.Parameters.Count);
        Assert.Contains("FROM collect.query_stats AS f\n", withNone.Sql, StringComparison.Ordinal);
        Assert.DoesNotContain("query_stats_interval_hourly AS mid", withNone.Sql, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("wrong start hour", 0)]
    [InlineData("wrong end hour", 1)]
    [InlineData("wrong table", 2)]
    [InlineData("avg", 3)]
    [InlineData("ratio", 4)]
    [InlineData("procedure_stats", 5)]
    [InlineData("minute-grain time series", 6)]
    public void Compile_HourlyRawEdges_ANonMatchingVerdict_IsByteIdenticalToNoVerdict(string label, int kind)
    {
        var json = kind switch
        {
            3 => "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"avg\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"table\"}",
            4 => "{\"source\":\"query_stats\",\"ratio\":\"query_avg_cpu_us\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"table\"}",
            5 => "{\"source\":\"procedure_stats\",\"measure\":\"proc_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"object_name\"],\"viz\":\"table\"}",
            6 => "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"minute\",\"viz\":\"line\"}",
            _ => EdgePanelJson,
        };
        var plan = ValidPlan(json);
        var coverage = EdgeCoverage();
        var start = EdgeNow.AddHours(-24);
        var offered = ComposeSourceRouter.HourlyRawEdgesCandidate(ValidPlan(EdgePanelJson), EdgeNow, start, EdgeNow, RollupAvailability.All, coverage)!;
        var given = kind switch
        {
            0 => new ComposeHourlyEdgesVerdict(offered.SourceTable, offered.HourStartUtc.AddHours(1), offered.HourEndUtc, null),
            1 => new ComposeHourlyEdgesVerdict(offered.SourceTable, offered.HourStartUtc, offered.HourEndUtc.AddHours(-1), null),
            2 => new ComposeHourlyEdgesVerdict("procedure_stats", offered.HourStartUtc, offered.HourEndUtc, null),
            _ => new ComposeHourlyEdgesVerdict(plan.Measure.SourceTable, offered.HourStartUtc, offered.HourEndUtc, null),
        };

        var plain = new ComposeRunContext(null, start, EdgeNow, ComposeRunContext.NoVariables, RollupAvailability.All, EdgeNow, coverage);
        var (expected, expectedError) = ComposeCompiler.Compile(plan, plain);
        var (actual, actualError) = ComposeCompiler.Compile(plan, plain with { HourlyEdges = given });

        Assert.True(expected is not null, label + ": " + expectedError);
        Assert.Equal(expectedError, actualError);
        Assert.Equal(expected!.Sql, actual!.Sql);
        Assert.Equal(expected.Parameters.Count, actual.Parameters.Count);
        Assert.DoesNotContain("query_stats_interval_hourly AS mid", actual.Sql, StringComparison.Ordinal);
    }

    private static ComposeHourlyEdgesVerdict EdgeVerdict(IReadOnlyList<string>? servers)
    {
        var offered = ComposeSourceRouter.HourlyRawEdgesCandidate(ValidPlan(EdgePanelJson), EdgeNow, EdgeNow.AddHours(-24), EdgeNow, RollupAvailability.All, EdgeCoverage())!;
        return new ComposeHourlyEdgesVerdict(offered.SourceTable, offered.HourStartUtc, offered.HourEndUtc, servers);
    }

    private static (string? Plain, string? Given) EdgeSqlPair(IReadOnlyList<string>? runServers, ComposeHourlyEdgesVerdict verdict)
    {
        var plan = ValidPlan(EdgePanelJson);
        var plain = new ComposeRunContext(runServers, EdgeNow.AddHours(-24), EdgeNow, ComposeRunContext.NoVariables, RollupAvailability.All, EdgeNow, EdgeCoverage());
        var (expected, expectedError) = ComposeCompiler.Compile(plan, plain);
        var (actual, actualError) = ComposeCompiler.Compile(plan, plain with { HourlyEdges = verdict });
        Assert.True(expected is not null, expectedError);
        Assert.True(actual is not null, actualError);
        return (expected!.Sql, actual!.Sql);
    }

    [Fact]
    public void Compile_HourlyRawEdges_AFleetVerdictOnAScopedRun_IsByteIdenticalToNoVerdict()
    {
        var (plain, given) = EdgeSqlPair(new[] { "A" }, EdgeVerdict(null));
        Assert.Equal(plain, given);
        Assert.DoesNotContain("query_stats_interval_hourly AS mid", given, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_HourlyRawEdges_AScopedVerdictOnAFleetRun_IsByteIdenticalToNoVerdict()
    {
        var (plain, given) = EdgeSqlPair(null, EdgeVerdict(new[] { "A" }));
        Assert.Equal(plain, given);
        Assert.DoesNotContain("query_stats_interval_hourly AS mid", given, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_HourlyRawEdges_AnEmptyVerdictScopeIsTheFleet_AndASubsetScopeIsNotTheRunsScope()
    {
        var (plainFleet, givenFleet) = EdgeSqlPair(null, EdgeVerdict(Array.Empty<string>()));
        Assert.NotEqual(plainFleet, givenFleet);
        Assert.Contains("query_stats_interval_hourly AS mid", givenFleet, StringComparison.Ordinal);

        var (plainScoped, givenScoped) = EdgeSqlPair(new[] { "A", "B" }, EdgeVerdict(new[] { "A" }));
        Assert.Equal(plainScoped, givenScoped);
        Assert.DoesNotContain("query_stats_interval_hourly AS mid", givenScoped, StringComparison.Ordinal);
    }

    [Fact]
    public void Compile_HourlyRawEdges_AMatchingScopedVerdictInAnotherOrder_TakesTheRoute()
    {
        var (plain, given) = EdgeSqlPair(new[] { "A", "B" }, EdgeVerdict(new[] { "B", "A" }));
        Assert.NotEqual(plain, given);
        Assert.Contains("UNION ALL", given, StringComparison.Ordinal);
    }

    [Fact]
    public void RetentionNotice_HourlyRawEdges_SaysTheRawWording()
    {
        var now = EdgeNow;
        var edgesRoute = new ComposeRoute(ComposeSourceTier.HourlyRawEdges, "query_stats_interval_hourly", null, null, now.AddHours(-23), now.AddHours(-1));

        var edgesNotice = ComposeStoreAvailability.BuildRetentionNotice("query_stats", edgesRoute, now.AddDays(-10), now, RollupAvailability.All, RollupCoverage.Unknown);
        var rawNotice = ComposeStoreAvailability.BuildRetentionNotice("query_stats", ComposeRoute.Raw, now.AddDays(-10), now, RollupAvailability.All, RollupCoverage.Unknown);

        Assert.NotNull(edgesNotice);
        Assert.Equal(rawNotice, edgesNotice);
        Assert.Contains("4 days", edgesNotice, StringComparison.Ordinal);
        Assert.DoesNotContain("daily", edgesNotice, StringComparison.OrdinalIgnoreCase);
    }
}

/// <summary>
/// The ONE live compose round-trip, split out of <see cref="DarlingComposeTests"/> (#1776). It connects to the
/// shared <c>DARLING_TEST_PG</c> store and runs <c>PgMigrations.MigrateAsync</c> against it, so it must serialize
/// with the rest of the live collection. Its 126 siblings are pure and must NOT: dragging a 127-test class into
/// the serialized collection to protect one test would cost the suite far more than the race it prevents, and the
/// established shape here is exactly this pair (more than forty files already split
/// <c>...SurfaceAndSqlTests</c> from <c>...LivePostgresTests</c> for the same reason).
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingComposeLivePostgresTests
{
    private const int ServerId = -973405;
    private const string ServerName = "compose-old-window-no-rows";

    /// <summary>
    /// The live #1665 repro, end-to-end through the ONE shared runner: a >3-day window against a plain
    /// PostgreSQL store (the darling-pg CI service container — no TimescaleDB, so no rollups exist). Before
    /// the availability gate this compiled <c>collect.query_stats_hourly</c> and failed 42P01 at run time;
    /// now it routes raw, runs clean, and carries NO notice. The panel is scoped to a server that holds no rows:
    /// a fleet-wide panel would start at the oldest row any other test left in this shared store, and a store
    /// whose rows start after the window's start now says so. That server is REGISTERED (a sentinel registry
    /// row, removed afterwards), because the data-start probe reads through <c>collect.servers</c>: a name the
    /// registry does not hold asks the probe nothing, and the no-notice assertion would pass whatever the
    /// store held (#4953).
    /// </summary>
    [Fact]
    public async Task RunComposedPanel_OldWindow_AgainstPlainPostgres_RunsCleanOnRaw()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live compose-routing test.");

        var ct = TestContext.Current.CancellationToken;

        var bodySucceeded = false;
        try
        {
            await using (var connection = new NpgsqlConnection(connectionString))
            {
                await connection.OpenAsync(ct);
                await PgMigrations.MigrateAsync(connection, ct);
                await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
                /* #13018: a watched range, so the panel carries no notice. */
                await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "query_stats", DateTime.UtcNow.AddHours(-241), DateTime.UtcNow, ct);
            }

            await using var postgres = NpgsqlDataSource.Create(connectionString!);

            var body = new JsonObject
            {
                ["panel"] = JsonNode.Parse(
                    "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"day\",\"viz\":\"line\"}"),
                ["hours"] = 240, /* 10 days — far past the 3-day raw route horizon */
                ["server"] = ServerName,
            };

            var outcome = await DarlingWebEndpoints.RunComposedPanelAsync(postgres, body, ct);

            Assert.True(outcome.Error is null, $"compose run failed: {outcome.Error}");
            Assert.NotNull(outcome.Payload);
            var sql = (string)outcome.Payload!["sql"]!;
            Assert.Contains("collect.query_stats", sql, StringComparison.Ordinal);
            Assert.DoesNotContain("_hourly", sql, StringComparison.Ordinal);
            Assert.DoesNotContain("_daily", sql, StringComparison.Ordinal);
            Assert.Null(outcome.Payload["notice"]);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await DarlingMcpTestData.ExecAsync(cleanup, cleanupCt, "DELETE FROM collection_log WHERE server_id = $1", ServerId);
                await DarlingMcpTestData.ExecAsync(cleanup, cleanupCt, "DELETE FROM servers WHERE server_id = $1", ServerId);
            });
        }
    }
}

/// <summary>
/// Gated (DARLING_TEST_PG) execution of the composed Query Store panel against real Postgres. The rest of
/// the compose suite is string-only, so nothing else ever RUNS the compiler's output — and the #1841 raw
/// route is a hand-assembled derived table, exactly the shape where a string pin passes while Postgres
/// rejects the statement (or silently resolves a column the dedup forgot to project).
/// </summary>
[Collection("live-postgres")]
public sealed class ComposeQueryStoreLivePostgresTests
{
    private const int ServerId = -970820;
    private const string ServerName = "compose-qs-dedup";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ComposedQueryStorePanel_RunsOnPostgres_AndCountsEachIntervalOnce()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live compose Query Store test.");

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteAsync(connection, TestContext.Current.CancellationToken);
        /* #5525: a composed scope resolves its names through the registry, so the fixture server must be registered. */
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, TestContext.Current.CancellationToken);

        var end = new DateTime(DateTime.UtcNow.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond, DateTimeKind.Utc);
        var bucket = end.AddHours(-2);
        var firstExecA = bucket.AddMinutes(1);
        var firstExecB = bucket.AddMinutes(2);

        var bodySucceeded = false;
        try
        {
            /* Interval A re-collected three times with a FLAT count of 1, interval B twice while it grew
               10 -> 40. True total executions = 1 + 40 = 41; un-deduped = 3 + 50 = 53. */
            foreach (var minute in new[] { 5, 10, 15 })
            {
                await InsertAsync(connection, bucket.AddMinutes(minute), queryId: 1, planId: 11, firstExecA, execCount: 1);
            }

            await InsertAsync(connection, bucket.AddMinutes(5), queryId: 2, planId: 22, firstExecB, execCount: 10);
            await InsertAsync(connection, bucket.AddMinutes(10), queryId: 2, planId: 22, firstExecB, execCount: 40);

            var (plan, parseError) = ComposeSpec.TryParsePanel(
                (JsonObject)JsonNode.Parse("{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}")!,
                []);
            Assert.True(parseError is null, parseError);

            var (compiled, compileError) = ComposeCompiler.Compile(
                plan!,
                new ComposeRunContext([ServerName], end.AddHours(-3), end, ComposeRunContext.NoVariables,
                    RollupAvailability.All, end, RollupCoverage.Unknown));
            Assert.True(compileError is null, compileError);

            /* A 3-hour window ending now stays inside the raw tier, so this is the deduped raw route
               under test and not the CAGG (whose sums #1841 tier 2 still owes a fix). */
            Assert.False(compiled!.Route.IsCagg, "the window must stay on the raw route for this test to mean anything");

            await using var command = new NpgsqlCommand(compiled.Sql, connection);
            foreach (var parameter in compiled.Parameters)
            {
                command.Parameters.Add(parameter);
            }

            var total = 0.0;
            await using (var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken))
            {
                while (await reader.ReadAsync(TestContext.Current.CancellationToken))
                {
                    /* Time-series shape: bucket, then value. */
                    total += reader.GetDouble(reader.GetOrdinal("value"));
                }
            }

            Assert.Equal(41.0, total, 3);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task ComposedQueryStoreTotalCpuPanel_RunsOnPostgres_AndSumsTheProductOverDedupedIntervals()
    {
        /* #2732: the WeightedSum raw route — SUM(avg_cpu_time_us * execution_count) — must ride the same #1841
           dedup wrapper as everything else on this source. Every row carries avg_cpu_time_us = 500, so the
           deduped total is 500 * 41 = 20500 µs; an un-deduped product-sum would read 500 * 53 = 26500. */
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live compose Query Store test.");

        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteAsync(connection, TestContext.Current.CancellationToken);
        /* #5525: a composed scope resolves its names through the registry, so the fixture server must be registered. */
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, TestContext.Current.CancellationToken);

        var end = new DateTime(DateTime.UtcNow.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond, DateTimeKind.Utc);
        var bucket = end.AddHours(-2);
        var firstExecA = bucket.AddMinutes(1);
        var firstExecB = bucket.AddMinutes(2);

        var bodySucceeded = false;
        try
        {
            /* The dedup test's fixture: interval A re-collected three times flat at 1, interval B twice while
               it grew 10 -> 40. Deduped executions = 41. */
            foreach (var minute in new[] { 5, 10, 15 })
            {
                await InsertAsync(connection, bucket.AddMinutes(minute), queryId: 1, planId: 11, firstExecA, execCount: 1);
            }

            await InsertAsync(connection, bucket.AddMinutes(5), queryId: 2, planId: 22, firstExecB, execCount: 10);
            await InsertAsync(connection, bucket.AddMinutes(10), queryId: 2, planId: 22, firstExecB, execCount: 40);

            /* unit 'us' (not the 's' default) so the expected value stays integral. */
            var (plan, parseError) = ComposeSpec.TryParsePanel(
                (JsonObject)JsonNode.Parse("{\"source\":\"query_store_stats\",\"ratio\":\"qs_total_cpu_us\",\"unit\":\"us\",\"timeBucket\":\"hour\",\"viz\":\"line\"}")!,
                []);
            Assert.True(parseError is null, parseError);

            var (compiled, compileError) = ComposeCompiler.Compile(
                plan!,
                new ComposeRunContext([ServerName], end.AddHours(-3), end, ComposeRunContext.NoVariables,
                    RollupAvailability.All, end, RollupCoverage.Unknown));
            Assert.True(compileError is null, compileError);
            Assert.False(compiled!.Route.IsCagg, "the window must stay on the raw route for this test to mean anything");

            await using var command = new NpgsqlCommand(compiled.Sql, connection);
            foreach (var parameter in compiled.Parameters)
            {
                command.Parameters.Add(parameter);
            }

            var total = 0.0;
            await using (var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken))
            {
                while (await reader.ReadAsync(TestContext.Current.CancellationToken))
                {
                    total += reader.GetDouble(reader.GetOrdinal("value"));
                }
            }

            Assert.Equal(20500.0, total, 3);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteAsync(cleanup, cleanupCt));
        }
    }

    private static async Task DeleteAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand("DELETE FROM collect.query_store_stats WHERE server_id = $1", connection);
        command.Parameters.AddWithValue(ServerId);
        await command.ExecuteNonQueryAsync(ct);

        await using (var deleteServer = new NpgsqlCommand("DELETE FROM collect.servers WHERE server_id = $1", connection))
        {
            deleteServer.Parameters.AddWithValue(ServerId);
            await deleteServer.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task InsertAsync(
        NpgsqlConnection connection, DateTime collectionTimeUtc, long queryId, long planId, DateTime firstExecutionTimeUtc, long execCount)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO collect.query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     query_hash, execution_count, avg_duration_us, avg_cpu_time_us)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)", connection);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue("ComposeDb");
        command.Parameters.AddWithValue(queryId);
        command.Parameters.AddWithValue(planId);
        command.Parameters.AddWithValue("Regular");
        command.Parameters.AddWithValue(DateTime.SpecifyKind(firstExecutionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue("0xCOMPOSEHASH");
        command.Parameters.AddWithValue(execCount);
        command.Parameters.AddWithValue(1000L);
        command.Parameters.AddWithValue(500L);
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }
}

/// <summary>
/// Gated (DARLING_TEST_PG) execution of the #2734 rank-then-bucket shape against real Postgres — the string
/// pins above prove the TEXT, this proves the ARITHMETIC: the top-N membership comes from the WINDOW TOTAL
/// (not any single bucket), the residual "(other)" series carries exactly what the excluded members did per
/// bucket, and without includeOther the excluded members simply vanish. The fixture is adversarial on
/// purpose: the loudest single-bucket spike belongs to a member that must NOT rank (window-total beats
/// bucket-loudness), and its name sorts alphabetically first so an accidental min()/first-N would pick it.
/// </summary>
[Collection("live-postgres")]
public sealed class ComposeTopSeriesLivePostgresTests
{
    private const int ServerId = -973401;
    private const string ServerName = "compose-topn-bucket";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task RankedTimeSeriesPanel_RunsOnPostgres_TopNByWindowTotal_AndResidualArithmetic()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live rank-then-bucket test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);
        /* #5525: a composed scope resolves its names through the registry, so the fixture server must be registered. */
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        /* Two hourly buckets ending on the last whole hour. Window totals: PAGELATCH_BIG 1000,
           SOS_MEDIUM 500, AAA_LOUD_EARLY 300, ZZZ_LATE 200 — so topN=2 keeps PAGELATCH_BIG + SOS_MEDIUM.
           The trap: in bucket 1 AAA_LOUD_EARLY (300) OUTSCORES SOS_MEDIUM (100); a per-bucket ranker (or
           an alphabetical tie-break) would seat it. Window-total ranking must not. */
        /* Capture Ticks ONCE: two UtcNow reads straddle by a few microseconds, which lands 'hour' just
           BEFORE the boundary and no derived bucket key ever matches date_trunc's output. */
        var nowTicks = DateTime.UtcNow.Ticks;
        var hour = new DateTime(nowTicks - (nowTicks % TimeSpan.TicksPerHour), DateTimeKind.Utc);
        var bucket1 = hour.AddHours(-2);
        var bucket2 = hour.AddHours(-1);

        var bodySucceeded = false;
        try
        {
            await InsertAsync(connection, bucket1.AddMinutes(10), "PAGELATCH_BIG", 900, ct);
            await InsertAsync(connection, bucket2.AddMinutes(10), "PAGELATCH_BIG", 100, ct);
            await InsertAsync(connection, bucket1.AddMinutes(15), "SOS_MEDIUM", 100, ct);
            await InsertAsync(connection, bucket2.AddMinutes(15), "SOS_MEDIUM", 400, ct);
            await InsertAsync(connection, bucket1.AddMinutes(20), "AAA_LOUD_EARLY", 300, ct);
            await InsertAsync(connection, bucket2.AddMinutes(20), "ZZZ_LATE", 200, ct);

            /* includeOther: the two winners keep their names, everything else folds into "(other)". */
            var withOther = await RunAsync(connection,
                "{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":2,\"groupBy\":[\"wait_type\"],\"includeOther\":true,\"viz\":\"stacked\"}",
                hour, ct);

            Assert.Equal(
                new[] { ComposeCompiler.OtherSeriesLabel, "PAGELATCH_BIG", "SOS_MEDIUM" },
                withOther.Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray());

            Assert.Equal(900.0, withOther["PAGELATCH_BIG"][bucket1], 3);
            Assert.Equal(100.0, withOther["PAGELATCH_BIG"][bucket2], 3);
            Assert.Equal(100.0, withOther["SOS_MEDIUM"][bucket1], 3);
            Assert.Equal(400.0, withOther["SOS_MEDIUM"][bucket2], 3);

            /* The residual is per-bucket honest: 300 (AAA_LOUD_EARLY) then 200 (ZZZ_LATE) — so every
               bucket still sums to the window total (1300 and 700). */
            Assert.Equal(300.0, withOther[ComposeCompiler.OtherSeriesLabel][bucket1], 3);
            Assert.Equal(200.0, withOther[ComposeCompiler.OtherSeriesLabel][bucket2], 3);

            /* Default (no includeOther): the excluded members vanish entirely — two series, no residual. */
            var withoutOther = await RunAsync(connection,
                "{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":2,\"groupBy\":[\"wait_type\"],\"viz\":\"line\"}",
                hour, ct);

            Assert.Equal(
                new[] { "PAGELATCH_BIG", "SOS_MEDIUM" },
                withoutOther.Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray());
            Assert.Equal(900.0, withoutOther["PAGELATCH_BIG"][bucket1], 3);
            Assert.Equal(400.0, withoutOther["SOS_MEDIUM"][bucket2], 3);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>Parses + compiles the panel, runs the SHIPPED statement, and shapes the rows as
    /// series → bucket → value for assertion.</summary>
    private static async Task<Dictionary<string, Dictionary<DateTime, double>>> RunAsync(
        NpgsqlConnection connection, string panelJson, DateTime windowEnd, CancellationToken ct)
    {
        var (plan, parseError) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(panelJson)!, []);
        Assert.True(parseError is null, parseError);

        var (compiled, compileError) = ComposeCompiler.Compile(
            plan!,
            new ComposeRunContext([ServerName], windowEnd.AddHours(-3), windowEnd, ComposeRunContext.NoVariables,
                RollupAvailability.All, windowEnd, RollupCoverage.Unknown));
        Assert.True(compileError is null, compileError);

        await using var command = new NpgsqlCommand(compiled!.Sql, connection);
        foreach (var parameter in compiled.Parameters)
        {
            command.Parameters.Add(parameter);
        }

        var series = new Dictionary<string, Dictionary<DateTime, double>>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var bucket = reader.GetDateTime(reader.GetOrdinal("bucket"));
            var name = reader.GetString(reader.GetOrdinal("wait_type"));
            var value = reader.GetDouble(reader.GetOrdinal("value"));
            if (!series.TryGetValue(name, out var points))
            {
                series[name] = points = new Dictionary<DateTime, double>();
            }

            points[bucket] = value;
        }

        return series;
    }

    private static async Task InsertAsync(
        NpgsqlConnection connection, DateTime collectionTimeUtc, string waitType, long deltaWaitMs, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO collect.wait_stats
    (collection_id, collection_time, server_id, server_name, wait_type,
     waiting_tasks_count, wait_time_ms, signal_wait_time_ms,
     delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)", connection);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(waitType);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(deltaWaitMs); /* the cumulative column; unread by the SUM */
        command.Parameters.AddWithValue(0L);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(deltaWaitMs); /* delta_wait_time_ms — what the measure aggregates */
        command.Parameters.AddWithValue(0L);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var command = new NpgsqlCommand("DELETE FROM collect.wait_stats WHERE server_id = $1", connection);
        command.Parameters.AddWithValue(ServerId);
        await command.ExecuteNonQueryAsync(ct);

        await using (var deleteServer = new NpgsqlCommand("DELETE FROM collect.servers WHERE server_id = $1", connection))
        {
            deleteServer.Parameters.AddWithValue(ServerId);
            await deleteServer.ExecuteNonQueryAsync(ct);
        }
    }
}

/// <summary>
/// Gated (DARLING_TEST_PG) execution of the #2737 ad-hoc fold against real Postgres. The string pins above
/// prove the SHAPE; only a live run proves the SEMANTICS — that COALESCE inside a <c>&lt;&gt; ALL</c> really
/// keeps the ad-hoc rows a bare NULL comparison dropped, that the bucket groups under one label, and that the
/// statement fallback keeps ad-hoc rows distinct per hash. Fixture: one named module (sql_handle 0xH1 →
/// usp_ComposeNamed, 100 µs) beside two ad-hoc statements (0xH2/0xH3 with distinct hashes, 200 + 300 µs) —
/// deliberately a MIXED sample, since a one-situation fixture can never expose a cross-population defect.
/// </summary>
[Collection("live-postgres")]
public sealed class ComposeAdHocModuleLivePostgresTests
{
    private const int ServerId = -973708;
    private const string ServerName = "compose-adhoc-fold";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ComposedObjectNamePanels_LabelFilterAndSplitTheAdHocPopulation()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live ad-hoc fold test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);
        /* #5525: a composed scope resolves its names through the registry, so the fixture server must be registered. */
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        var end = new DateTime(DateTime.UtcNow.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond, DateTimeKind.Utc);
        var collectionTime = end.AddHours(-1);

        var bodySucceeded = false;
        try
        {
            await using (var insertProc = new NpgsqlCommand(@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle, delta_worker_time, delta_execution_count)
VALUES (1, $1, $2, $3, 'ComposeDb', 'dbo', 'usp_ComposeNamed', '0xH1', 100, 1)", connection))
            {
                insertProc.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified));
                insertProc.Parameters.AddWithValue(ServerId);
                insertProc.Parameters.AddWithValue(ServerName);
                await insertProc.ExecuteNonQueryAsync(ct);
            }

            await using (var insertQueries = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_execution_count)
VALUES (1, $1, $2, $3, 'ComposeDb', '0xHASHP', '0xH1', 100, 1),
       (1, $1, $2, $3, 'ComposeDb', '0xHASHA', '0xH2', 200, 1),
       (1, $1, $2, $3, 'ComposeDb', '0xHASHB', '0xH3', 300, 1)", connection))
            {
                insertQueries.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified));
                insertQueries.Parameters.AddWithValue(ServerId);
                insertQueries.Parameters.AddWithValue(ServerName);
                await insertQueries.ExecuteNonQueryAsync(ct);
            }

            /* The labeled bucket: the named module attributes alone; BOTH ad-hoc statements land in one
               visible "(ad hoc)" row carrying their combined weight (unit us keeps expectations integral). */
            var byObject = await RunGroupedAsync(connection, end,
                "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"unit\":\"us\",\"topN\":10,\"groupBy\":[\"object_name\"],\"viz\":\"bar\"}",
                "object_name", ct);
            Assert.Equal(100.0, ValueOf(byObject, "usp_ComposeNamed"), 3);
            Assert.Equal(500.0, ValueOf(byObject, MeasureCatalog.AdHocLabel), 3);
            Assert.Equal(2, byObject.Count);

            /* The #2737 neq trap, run for real: before the fold this read 0 — NULL fails "<> ALL", so
               excluding ONE procedure silently excluded the whole ad-hoc population with it. */
            var neqNamed = await RunGroupedAsync(connection, end,
                "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"unit\":\"us\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"table\"," +
                "\"filters\":[{\"dimension\":\"object_name\",\"op\":\"neq\",\"value\":\"usp_ComposeNamed\"}]}",
                "database_name", ct);
            Assert.Equal(500.0, ValueOf(neqNamed, "ComposeDb"), 3);

            /* Filtering TO and AWAY FROM the bucket — the explicit reads the null row never allowed. */
            var eqAdHoc = await RunGroupedAsync(connection, end,
                "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"unit\":\"us\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"table\"," +
                "\"filters\":[{\"dimension\":\"object_name\",\"op\":\"eq\",\"value\":\"(ad hoc)\"}]}",
                "database_name", ct);
            Assert.Equal(500.0, ValueOf(eqAdHoc, "ComposeDb"), 3);

            var neqAdHoc = await RunGroupedAsync(connection, end,
                "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"unit\":\"us\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"table\"," +
                "\"filters\":[{\"dimension\":\"object_name\",\"op\":\"neq\",\"value\":\"(ad hoc)\"}]}",
                "database_name", ct);
            Assert.Equal(100.0, ValueOf(neqAdHoc, "ComposeDb"), 3);

            /* The statement fallback identity: the named module keeps its name, the ad-hoc statements stay
               DISTINCT by hash instead of pooling — the actual "top statements" panel. */
            var byStatement = await RunGroupedAsync(connection, end,
                "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"unit\":\"us\",\"topN\":10,\"groupBy\":[\"statement\"],\"viz\":\"bar\"}",
                "statement", ct);
            Assert.Equal(100.0, ValueOf(byStatement, "usp_ComposeNamed"), 3);
            Assert.Equal(200.0, ValueOf(byStatement, "0xHASHA"), 3);
            Assert.Equal(300.0, ValueOf(byStatement, "0xHASHB"), 3);
            Assert.Equal(3, byStatement.Count);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>#10165: <c>not_like</c> keeps the rows <c>like</c> drops and drops the rows <c>like</c> keeps,
    /// run for real. The NULL-database row is in neither answer: <c>NULL LIKE x</c> and <c>NULL NOT LIKE x</c>
    /// are both NULL, the same way <c>neq</c>'s <c>&lt;&gt; ALL</c> drops it.</summary>
    [Fact]
    public async Task NotLikeFilter_KeepsTheRowsLikeDrops_AndDropsTheNullRow()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live not_like test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        var end = new DateTime(DateTime.UtcNow.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond, DateTimeKind.Utc);
        var collectionTime = end.AddHours(-1);

        var bodySucceeded = false;
        try
        {
            await using (var insertQueries = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_execution_count)
VALUES (1, $1, $2, $3, 'KeepDb', '0xKEEP', '0xH1', 100, 1),
       (1, $1, $2, $3, 'SkipDb_one', '0xSKIP1', '0xH2', 200, 1),
       (1, $1, $2, $3, 'SkipDb_two', '0xSKIP2', '0xH3', 300, 1),
       (1, $1, $2, $3, NULL, '0xNULLDB', '0xH4', 400, 1)", connection))
            {
                insertQueries.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified));
                insertQueries.Parameters.AddWithValue(ServerId);
                insertQueries.Parameters.AddWithValue(ServerName);
                await insertQueries.ExecuteNonQueryAsync(ct);
            }

            static string Panel(string op) =>
                "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"unit\":\"us\",\"topN\":10,\"groupBy\":[\"query_hash\"],\"viz\":\"table\"," +
                "\"filters\":[{\"dimension\":\"database_name\",\"op\":\"" + op + "\",\"value\":\"SkipDb%\"}]}";

            var like = await RunGroupedAsync(connection, end, Panel("like"), "query_hash", ct);
            Assert.Equal(new[] { "0xSKIP1", "0xSKIP2" }, like.Keys.OrderBy(k => k, StringComparer.Ordinal).ToArray());

            var notLike = await RunGroupedAsync(connection, end, Panel("not_like"), "query_hash", ct);
            Assert.Equal(new[] { "0xKEEP" }, notLike.Keys.ToArray());
            Assert.Equal(100.0, ValueOf(notLike, "0xKEEP"), 3);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>The row's value for <paramref name="key"/>, failing with the WHOLE result rendered when the
    /// row is missing — a bare KeyNotFoundException would hide which groups actually came back.</summary>
    private static double ValueOf(Dictionary<string, double> rows, string key)
    {
        Assert.True(rows.TryGetValue(key, out var value),
            $"expected a '{key}' row; got: {string.Join(", ", rows.Select(r => $"{r.Key}={r.Value}"))}");
        return value;
    }

    /// <summary>Parses, compiles, and RUNS one panel (3-hour window ending <paramref name="endUtc"/>, scoped
    /// to the fixture server — well inside the raw horizon, so this exercises the #1568 CTE route), returning
    /// dimension value → value. The compiled artifact itself is what executes — never a retyped copy.</summary>
    private static async Task<Dictionary<string, double>> RunGroupedAsync(
        NpgsqlConnection connection, DateTime endUtc, string panelJson, string dimensionName, CancellationToken ct)
    {
        var (plan, parseError) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(panelJson)!, []);
        Assert.True(parseError is null, parseError);

        var (compiled, compileError) = ComposeCompiler.Compile(
            plan!,
            new ComposeRunContext([ServerName], endUtc.AddHours(-3), endUtc, ComposeRunContext.NoVariables,
                RollupAvailability.All, endUtc, RollupCoverage.Unknown));
        Assert.True(compileError is null, compileError);
        Assert.False(compiled!.Route.IsCagg, "the window must stay on the raw route so the #1568 CTE path is what runs");

        await using var command = new NpgsqlCommand(compiled.Sql, connection);
        foreach (var parameter in compiled.Parameters)
        {
            command.Parameters.Add(parameter);
        }

        var rows = new Dictionary<string, double>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows[reader.GetString(reader.GetOrdinal(dimensionName))] = reader.GetDouble(reader.GetOrdinal("value"));
        }

        return rows;
    }

    private static async Task DeleteAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using (var deleteQueries = new NpgsqlCommand("DELETE FROM collect.query_stats WHERE server_id = $1", connection))
        {
            deleteQueries.Parameters.AddWithValue(ServerId);
            await deleteQueries.ExecuteNonQueryAsync(ct);
        }

        await using (var deleteProcs = new NpgsqlCommand("DELETE FROM collect.procedure_stats WHERE server_id = $1", connection))
        {
            deleteProcs.Parameters.AddWithValue(ServerId);
            await deleteProcs.ExecuteNonQueryAsync(ct);
        }

        await using (var deleteServer = new NpgsqlCommand("DELETE FROM collect.servers WHERE server_id = $1", connection))
        {
            deleteServer.Parameters.AddWithValue(ServerId);
            await deleteServer.ExecuteNonQueryAsync(ct);
        }
    }
}
