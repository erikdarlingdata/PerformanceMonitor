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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the optional-TimescaleDB contract. Ungated: the hypertable scope is EXACTLY the shared
/// collector catalog (the registry/config/analysis tables can never sneak in), every
/// create_hypertable partitions by_range on the definition's own prefix time column
/// (collection_time almost everywhere; the config snapshots' capture_time) with if_not_exists +
/// migrate_data, compression segments by server_id, and the policy is the hardcoded 1-day
/// if_not_exists shape. Gated on DARLING_TEST_PG (the dev fixture has the extension): detect →
/// convert (idempotent) → a 40-day-old wait_stats row and a 70-day-old collection_log row are removed
/// by the drop_chunks-based purge (collection_log is a hypertable since V23) while a fresh row holds →
/// the compression policy applies idempotently and lands in timescaledb_information.jobs.
/// </summary>
/* Live-fixture tests share one Postgres store; the collection serializes them so
   cross-test row churn (inserts/purges/deletes/chunk drops) cannot race another class. */
[Collection("live-postgres")]
public sealed class TimescaleSupportTests
{
    /// <summary>Distinctive fake id — a real server_id is a storage-name hash, never this.</summary>
    private const int TestServerId = -717171;

    [Fact]
    public void HypertableScope_IsExactlyTheCollectorCatalog()
    {
        /* Scope = the catalog, table-for-table: 26 collector tables, nothing else. */
        Assert.Equal(
            CollectorCatalog.All.Where(s => !s.StaysPlainTable && !s.CompressionOffGrid).Select(s => s.TargetTable).ToArray(),
            TimescaleSupport.HypertableTables.Select(s => s.TargetTable).ToArray());

        /* The registry/config/analysis tables stay plain: registries keep their PRIMARY KEYs
           (which hypertables reject unless they include the partition column), and
           analysis_findings — designed keyless so it COULD convert later — is a deliberate
           not-yet. Widening the scope must consciously break this pin. */
        var hypertables = TimescaleSupport.HypertableTables.Select(s => s.TargetTable).ToHashSet(StringComparer.OrdinalIgnoreCase);
        foreach (var excluded in new[]
        {
            "servers",
            "config_alert_log", "config_edge_trigger_watermarks", "config_mute_rules",
            "analysis_findings", "analysis_muted", "darling_schema_version",
        })
        {
            Assert.False(hypertables.Contains(excluded), $"'{excluded}' must never be converted to a hypertable");
        }

        /* collection_log IS a hypertable (since V23) but is deliberately NOT in the catalog: it is converted +
           compressed DIRECTLY — authoritatively by EnsureCollectionLogHypertableAsync at runtime, plus a
           best-effort V23-migration fast-path — and purged directly by DarlingRetention, so the catalog-driven
           runtime loops (ConvertToHypertables / ApplyCompressionPolicy) must never touch it. Its +1 IS reflected
           in the worker-sizing count, though (HypertableCount). */
        Assert.False(hypertables.Contains("collection_log"),
            "collection_log must stay OUT of the collector catalog — it is converted directly, not via the catalog loop");
        Assert.Equal(TimescaleSupport.HypertableTables.Count + 1, TimescaleSupport.HypertableCount);
    }

    [Fact]
    public void CreateHypertableSql_PartitionsByEachDefinitionsOwnTimeColumn()
    {
        var byName = CollectorCatalog.All.ToDictionary(d => d.Name, StringComparer.OrdinalIgnoreCase);

        Assert.Equal(
            "SELECT create_hypertable('wait_stats', by_range('collection_time', INTERVAL '1 days'), if_not_exists => true, migrate_data => true)",
            TimescaleSupport.CreateHypertableSql(byName["wait_stats"]));

        /* The config snapshots partition on their capture_time, not collection_time. */
        Assert.Equal(
            "SELECT create_hypertable('server_config', by_range('capture_time', INTERVAL '1 days'), if_not_exists => true, migrate_data => true)",
            TimescaleSupport.CreateHypertableSql(byName["server_config"]));
        Assert.Equal(
            "SELECT create_hypertable('trace_flags', by_range('capture_time', INTERVAL '1 days'), if_not_exists => true, migrate_data => true)",
            TimescaleSupport.CreateHypertableSql(byName["trace_flags"]));

        /* Every table: its own prefix time column, 1-day chunk interval, idempotent, and existing
           plain-PG data migrates into chunks. */
        foreach (var schema in CollectorCatalog.All)
        {
            var sql = TimescaleSupport.CreateHypertableSql(schema);
            Assert.Contains($"create_hypertable('{schema.TargetTable}', by_range('{schema.PrefixTimeColumnName}', INTERVAL '1 days')", sql, StringComparison.Ordinal);
            Assert.Contains("if_not_exists => true", sql, StringComparison.Ordinal);
            Assert.Contains("migrate_data => true", sql, StringComparison.Ordinal);
        }

        /* collection_log's runtime conversion (the raw-name overload, since it has no ICollectorSchemaInfo) —
           the AUTHORITATIVE path EnsureCollectionLogHypertableAsync runs, identical shape to the collectors. */
        Assert.Equal(
            "SELECT create_hypertable('collection_log', by_range('collection_time', INTERVAL '1 days'), if_not_exists => true, migrate_data => true)",
            TimescaleSupport.CreateHypertableSql(TimescaleSupport.CollectionLogTable, TimescaleSupport.CollectionLogTimeColumn));
    }

    [Fact]
    public void CompressionSql_SegmentsByServerId_OneDayPolicy_IfNotExists()
    {
        var byName = CollectorCatalog.All.ToDictionary(d => d.Name, StringComparer.OrdinalIgnoreCase);

        Assert.Equal(
            "ALTER TABLE wait_stats SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id')",
            TimescaleSupport.EnableCompressionSql(byName["wait_stats"]));
        /* #3035: initial_start is named too, which is what puts the job on a FIXED schedule. The minute
           is interpolated from the grid rather than restated so this pin cannot disagree with it; the
           grid itself is pinned literally, and wait_stats' own minute too, by the #3035 tests below —
           so a moved grid is loud there rather than silently agreed with here. */
        Assert.True(TimescaleSupport.TryCompressionPhaseMinutesFor("wait_stats", out var waitStatsPhase));
        /* #4510: wait_stats is one of the heavy tables staggered by HeavyCompressAfterOffsetHours, so its
           compress_after literal carries that table's own extra hours rather than the plain day every
           other pin in this file still expects. CompressAfterFor is the single source both the statement
           and this assertion read, so they cannot disagree. */
        Assert.Equal(
            $"SELECT add_compression_policy('wait_stats', compress_after => INTERVAL '{TimescaleSupport.CompressAfterFor("wait_stats")}', schedule_interval => INTERVAL '1 hour', if_not_exists => true, "
            + "initial_start => date_trunc('hour', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' + INTERVAL '1 hour' + INTERVAL '"
            + waitStatsPhase.ToString(CultureInfo.InvariantCulture) + " minutes')",
            TimescaleSupport.AddCompressionPolicySql(byName["wait_stats"]));

        /* 1 day, fixed on every table since #4211 (decision 1: A no longer tracks a narrowed raw table's
           chunk_time_interval — RawChunkIntervalPlanner only ever moves I). Originally chosen to match the
           1-day chunk interval so chunks become compressible quickly, keeping the managed store compact
           (#1458). */
        Assert.Equal(1, TimescaleSupport.CompressAfterDays);

        /* #1778: schedule_interval is passed EXPLICITLY on every table. Omitting it does not mean "some
           sensible default" — TimescaleDB computes 12 hours for a 1-day chunk interval, which is the
           twice-daily tick the field reported, so an omitted argument here is a silent half-day of latency. */
        Assert.Equal("1 hour", TimescaleSupport.CompressScheduleInterval);

        foreach (var schema in CollectorCatalog.All)
        {
            /* #5574: perfmon_stats segments by counter as well; #9216: attention_events by event kind; #11222: file_io_stats by database; every other collector table keeps server_id alone. */
            var wantedSegmentBy = schema.TargetTable == TimescaleSupport.PerfmonStatsTable ? "server_id, counter_name"
                : schema.TargetTable == TimescaleSupport.AttentionEventsTable ? "server_id, event_kind"
                : schema.TargetTable == TimescaleSupport.FileIoStatsTable ? "server_id, database_name" : "server_id";
            Assert.Contains($"timescaledb.compress_segmentby = '{wantedSegmentBy}'",
                TimescaleSupport.EnableCompressionSql(schema), StringComparison.Ordinal);
            /* #11404, #14024: query_stats and procedure_stats are given an orderby; no other collector table is. */
            if (schema.TargetTable is TimescaleSupport.QueryStatsTable or TimescaleSupport.ProcedureStatsTable)
            {
                Assert.NotNull(TimescaleSupport.CompressionOrderByFor(schema.TargetTable));
            }
            else
            {
                Assert.Null(TimescaleSupport.CompressionOrderByFor(schema.TargetTable));
            }

            Assert.Contains("if_not_exists => true",
                TimescaleSupport.AddCompressionPolicySql(schema), StringComparison.Ordinal);
            Assert.Contains($"schedule_interval => INTERVAL '{TimescaleSupport.CompressScheduleInterval}'",
                TimescaleSupport.AddCompressionPolicySql(schema), StringComparison.Ordinal);
        }

        /* collection_log gets its compression via the raw-name overloads (the runtime path), segmented by
           collector as well as by server (#4951): its reads ask for one collector on one server, so a
           server_id-only segment made every such read decompress every collector's runs on that server. */
        Assert.Equal(
            "ALTER TABLE collection_log SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id, collector_name')",
            TimescaleSupport.EnableCompressionSql(TimescaleSupport.CollectionLogTable));

        /* The one lookup behind both the statement and the convergence read: collection_log alone gets the
           collector column, every collector table keeps server_id, and collection_log's ALTER waits a bounded
           time for its lock. */
        Assert.Equal("server_id, collector_name", TimescaleSupport.CollectionLogSegmentBy);
        Assert.Equal(TimescaleSupport.CollectionLogSegmentBy, TimescaleSupport.CompressionSegmentByFor(TimescaleSupport.CollectionLogTable));
        /* #5574: perfmon_stats alone among the collector tables also segments by counter. */
        Assert.Equal("server_id, counter_name", TimescaleSupport.PerfmonStatsSegmentBy);
        Assert.Equal(TimescaleSupport.FileIoStatsSegmentBy, TimescaleSupport.CompressionSegmentByFor(TimescaleSupport.FileIoStatsTable));
        Assert.All(CollectorCatalog.All.Where(schema => schema.TargetTable != TimescaleSupport.PerfmonStatsTable && schema.TargetTable != TimescaleSupport.AttentionEventsTable && schema.TargetTable != TimescaleSupport.FileIoStatsTable), schema => Assert.Equal("server_id", TimescaleSupport.CompressionSegmentByFor(schema.TargetTable)));
        Assert.Equal(TimescaleSupport.PerfmonStatsSegmentBy, TimescaleSupport.CompressionSegmentByFor(TimescaleSupport.PerfmonStatsTable));

        /* Callers spell tables both ways ("collect.x" and bare "x"). A schema-qualified collection_log must get the
           same value as the bare name the convergence read compares against, or the read never sees the table as
           converged and every hourly pass issues the ALTER (#3817's divergence, reached through a spelling). */
        Assert.Equal(TimescaleSupport.CollectionLogSegmentBy, TimescaleSupport.CompressionSegmentByFor("collect." + TimescaleSupport.CollectionLogTable));
        Assert.Equal(
            "ALTER TABLE collect.collection_log SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id, collector_name')",
            TimescaleSupport.EnableCompressionSql("collect." + TimescaleSupport.CollectionLogTable));
        Assert.All(CollectorCatalog.All.Where(schema => schema.TargetTable != TimescaleSupport.PerfmonStatsTable && schema.TargetTable != TimescaleSupport.AttentionEventsTable && schema.TargetTable != TimescaleSupport.FileIoStatsTable), schema => Assert.Equal("server_id", TimescaleSupport.CompressionSegmentByFor("collect." + schema.TargetTable)));
        Assert.Equal(TimescaleSupport.PerfmonStatsSegmentBy, TimescaleSupport.CompressionSegmentByFor("collect." + TimescaleSupport.PerfmonStatsTable));
        Assert.Equal("3s", TimescaleSupport.HourlyDdlLockTimeout);
        Assert.True(TimescaleSupport.TryCompressionPhaseMinutesFor(TimescaleSupport.CollectionLogTable, out var logPhase));
        Assert.Equal(
            "SELECT add_compression_policy('collection_log', compress_after => INTERVAL '1 days', schedule_interval => INTERVAL '1 hour', if_not_exists => true, "
            + "initial_start => date_trunc('hour', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' + INTERVAL '1 hour' + INTERVAL '"
            + logPhase.ToString(CultureInfo.InvariantCulture) + " minutes')",
            TimescaleSupport.AddCompressionPolicySql(TimescaleSupport.CollectionLogTable));
    }

    /* ---------------- raw compress_after floor (#4211) ---------------- */

    [Fact]
    public void CompressAfterDays_IsAtLeastTheHourlyRefreshStartOffset()
    {
        /* #4211 ruling decision 1: a raw table's compress_after (A) stays fixed regardless of how far
           RawChunkIntervalPlanner narrows that table's own chunk_time_interval (I). The reason is this
           invariant — A below HourlyRefreshStartOffset would let a chunk compress before the hourly
           continuous-aggregate refresh has finished reading it uncompressed, removing the gap the product's
           lock safety relies on. Pinned as a span comparison, not a re-parse of the "1 day" strings, so it
           breaks loudly if either side ever moves without the other. */
        Assert.True(
            TimeSpan.FromDays(TimescaleSupport.CompressAfterDays) >= TimescaleSupport.HourlyRefreshStartSpan,
            $"CompressAfterDays ({TimescaleSupport.CompressAfterDays} days) must stay at least HourlyRefreshStartOffset ({TimescaleSupport.HourlyRefreshStartSpan}).");
    }

    /* ---------------- compression-job self-heal (#1581) — pure predicate ---------------- */

    private static readonly DateTime s_now = new(2026, 7, 19, 12, 0, 0, DateTimeKind.Utc);

    [Fact]
    public void IsCompressionJobStuck_NextStartNegativeInfinity_IsStuck()
    {
        /* The dominant failure mode: next_start = -infinity on a job that is NOT running — the scheduler
           abandoned it and never re-fires it. ONE read says so here, and one read is what the predicate
           judges; since #3575 the reader (ReadStuckPolicyJobsAsync) asks twice five seconds apart before
           it believes this arm, because the view assembles "not running" and "-infinity" from independent
           sources and reads this exact shape for a few milliseconds at either edge of every healthy run.
           The predicate itself stays single-shot — CompressionStuckConfirmReadTests pins the second read. */
        Assert.True(TimescaleSupport.IsPolicyJobStuck(
            nextStartIsNegativeInfinity: true, jobStatus: "Scheduled", lastRunStartedAtUtc: null,
            scheduleInterval: TimeSpan.FromHours(12), nowUtc: s_now, out var reason));
        Assert.Contains("-infinity", reason, StringComparison.Ordinal);
    }

    [Fact]
    public void IsCompressionJobStuck_NegativeInfinityWhileRunning_IsTheMidRunMarker_NotStuck()
    {
        /* Measured live on TimescaleDB 2.x: from scheduler pickup to run completion, next_start reads
           -infinity WITH job_status = 'Running' — the engine only computes the real next start when the
           run finishes. An unconditioned -infinity arm flagged every healthy job caught mid-run (the
           field's transient stuck→self-healed alert noise, and the CI flake where the live test caught
           its own re-arm-triggered run). Mid-run belongs to the elapsed-bound arm.

           This guard was necessary and was not sufficient (#3575): 'Running' is pg_stat_activity, read
           live, and -infinity is the bgw_job_stat row, read under the statement's snapshot, so the guard
           is blind for the milliseconds between the scheduler committing -infinity and the worker
           reporting itself active, and again between the worker leaving and its mark_end becoming
           visible. That is the reader's problem to close (it re-reads), not this predicate's: */
        Assert.False(TimescaleSupport.IsPolicyJobStuck(
            nextStartIsNegativeInfinity: true, jobStatus: "Running", lastRunStartedAtUtc: s_now.AddMinutes(-3),
            scheduleInterval: TimeSpan.FromHours(12), nowUtc: s_now, out _));

        /* ...which still catches a genuinely HUNG run that carries the mid-run marker. */
        Assert.True(TimescaleSupport.IsPolicyJobStuck(
            nextStartIsNegativeInfinity: true, jobStatus: "Running", lastRunStartedAtUtc: s_now.AddHours(-30),
            scheduleInterval: TimeSpan.FromHours(12), nowUtc: s_now, out var reason));
        Assert.Contains("Running", reason, StringComparison.Ordinal);
    }

    [Fact]
    public void IsCompressionJobStuck_HealthyScheduled_IsNotStuck()
    {
        /* A normally scheduled job (finite next_start, not running) is healthy. */
        Assert.False(TimescaleSupport.IsPolicyJobStuck(
            nextStartIsNegativeInfinity: false, jobStatus: "Scheduled", lastRunStartedAtUtc: s_now.AddMinutes(-5),
            scheduleInterval: TimeSpan.FromHours(12), nowUtc: s_now, out var reason));
        Assert.Equal("", reason);
    }

    [Fact]
    public void IsCompressionJobStuck_RunningPastBound_IsStuck()
    {
        /* Running since well past max(2x interval, floor). At the #1778 tick the FLOOR dominates (2x 1h = 2h,
           floor 6h), so it takes more than six hours to call a run hung — 8h elapsed does. */
        Assert.True(TimescaleSupport.IsPolicyJobStuck(
            nextStartIsNegativeInfinity: false, jobStatus: "Running", lastRunStartedAtUtc: s_now.AddHours(-8),
            scheduleInterval: TimeSpan.FromHours(1), nowUtc: s_now, out var reason));
        Assert.Contains("Running", reason, StringComparison.Ordinal);

        /* And the run the field actually measured (1h33m) is NOT hung at that same tick — the regression #1778
           would otherwise have introduced by shortening the interval without raising the floor. */
        Assert.False(TimescaleSupport.IsPolicyJobStuck(
            nextStartIsNegativeInfinity: false, jobStatus: "Running", lastRunStartedAtUtc: s_now.AddMinutes(-93),
            scheduleInterval: TimeSpan.FromHours(1), nowUtc: s_now, out _));
    }

    [Fact]
    public void IsCompressionJobStuck_RunningWithinBound_IsNotStuck()
    {
        /* Running for 10 minutes with a 12h interval (bound = 24h) — legitimately in progress, not stuck. */
        Assert.False(TimescaleSupport.IsPolicyJobStuck(
            nextStartIsNegativeInfinity: false, jobStatus: "Running", lastRunStartedAtUtc: s_now.AddMinutes(-10),
            scheduleInterval: TimeSpan.FromHours(12), nowUtc: s_now, out _));
    }

    [Fact]
    public void IsCompressionJobStuck_RunningButNoStartTime_IsNotStuck()
    {
        /* Running with an unknown last_run_started_at cannot be judged as hung — do not false-flag. */
        Assert.False(TimescaleSupport.IsPolicyJobStuck(
            nextStartIsNegativeInfinity: false, jobStatus: "Running", lastRunStartedAtUtc: null,
            scheduleInterval: TimeSpan.FromHours(1), nowUtc: s_now, out _));
    }

    [Fact]
    public void IsCompressionJobStuck_RunningWithNeverRanSentinel_IsNotStuck()
    {
        /* #1760: TimescaleDB's never-ran sentinel is -infinity, which Npgsql maps to DateTime.MinValue. Read
           literally that is a run "started" in year 1 — an elapsed of ~739,000 days that clears every bound —
           so a healthy job got flagged as stuck for the whole of its FIRST run. StuckPolicyJobsSql NULLIFs
           the sentinel; this is the second line of defence, so a future caller reading the column un-guarded
           cannot resurrect the false positive. */
        Assert.False(TimescaleSupport.IsPolicyJobStuck(
            nextStartIsNegativeInfinity: false, jobStatus: "Running", lastRunStartedAtUtc: DateTime.MinValue,
            scheduleInterval: TimeSpan.FromHours(12), nowUtc: s_now, out _));
    }

    [Fact]
    public void StuckCompressionJobsSql_GuardsTheNeverRanSentinel()
    {
        /* The guard lives in the ONE query the detector and the live test both run. Containment, not shape:
           the point is that last_run_started_at is never read raw. */
        Assert.Contains("NULLIF(js.last_run_started_at, '-infinity'::timestamptz)",
            TimescaleSupport.StuckPolicyJobsSql, StringComparison.Ordinal);
    }

    /* ---------------- collection_log's settings change, by TimescaleDB version (#4951) ---------------- */

    [Theory]
    [InlineData("2.13.0")]
    [InlineData("2.13.1")]
    [InlineData("2.13.1-dev")]
    public void CollectionLogSettingsChange_BelowTheRelease_WaitsWhileAChunkIsCompressed(string extversion)
    {
        /* Before 2.14 TimescaleDB refuses a compression-settings change while any chunk is compressed, so the
           ensure skips it there; with no compressed chunk, any 2.x takes the ALTER. */
        var version = TimescaleSupport.ParseTimescaleVersion(extversion);
        Assert.NotNull(version);
        Assert.True(TimescaleSupport.CompressionSettingsChangeBlocked(version, hasCompressedChunks: true));
        Assert.False(TimescaleSupport.CompressionSettingsChangeBlocked(version, hasCompressedChunks: false));
    }

    [Theory]
    [InlineData("2.14")]
    [InlineData("2.14.0")]
    [InlineData("2.17.2")]
    [InlineData("2.30.1")]
    [InlineData(null)]
    [InlineData("not-a-version")]
    public void CollectionLogSettingsChange_FromTheRelease_OrUnknown_IsAttempted(string? extversion)
    {
        /* From 2.14 the change applies to chunks compressed after it. An unknown version is attempted too: skipping
           it would keep a new store on the old setting forever, and a refused ALTER only rolls back and logs. A
           two-part "2.14" must not rank below the floor, which is why the floor has two parts. */
        Assert.Equal(new Version(2, 14), TimescaleSupport.CompressionSettingsChangeWithCompressedChunksFrom);
        var version = TimescaleSupport.ParseTimescaleVersion(extversion);
        Assert.False(TimescaleSupport.CompressionSettingsChangeBlocked(version, hasCompressedChunks: true));
        Assert.False(TimescaleSupport.CompressionSettingsChangeBlocked(version, hasCompressedChunks: false));
    }

    /* ---------------- the -infinity arm's sentence, by TimescaleDB version (#3591) ---------------- */

    [Theory]
    [InlineData(null)]
    [InlineData("2.14.2")]
    [InlineData("2.26.0")]
    [InlineData("2.26.3")]
    public void NegInfinityArm_BelowTheFix_OrUnknown_SaysTheSchedulerWillNeverRunIt(string? extversion)
    {
        /* Below 2.26.4 a persisted -infinity is returned to the scheduler as the due time and the job is never
           due again — #1581's sentence, byte for byte, because it is true there. An unknown version (null: the
           read failed, or the pre-#3591 callers) gets the same text on purpose: it is the sentence that costs
           nothing when wrong on a new store and everything when wrong on an old one. */
        var version = TimescaleSupport.ParseTimescaleVersion(extversion);
        Assert.False(TimescaleSupport.SchedulerRecoversNegativeInfinity(version));

        var arm = TimescaleSupport.ClassifyPolicyJob(
            nextStartIsNegativeInfinity: true, jobStatus: "Scheduled", lastRunStartedAtUtc: s_now.AddHours(-1),
            scheduleInterval: TimeSpan.FromHours(1), nowUtc: s_now, timescaleVersion: version, out var reason);

        Assert.Equal(StuckPolicyJobArm.NextStartNegativeInfinity, arm);
        Assert.Equal("next_start is -infinity — the scheduler will never run it again", reason);
        Assert.Equal(TimescaleSupport.NextStartNegativeInfinityPermanentReason, reason);
    }

    [Theory]
    [InlineData("2.26.4")]
    [InlineData("2.27.0")]
    [InlineData("2.28.1")]
    [InlineData("2.29.0-dev")]
    public void NegInfinityArm_FromTheFix_SaysCrashBackoff_AndStillFires(string extversion)
    {
        /* Upstream #9360 shipped in 2.26.4 (the CHANGELOG lists it there, not under 2.27.0), so from 2.26.4 the
           only persistent -infinity is a crashed run in the scheduler's crash backoff. Same arm — the verdict
           does not move — different sentence, naming the fix so the reader knows where the claim comes from. */
        var version = TimescaleSupport.ParseTimescaleVersion(extversion);
        Assert.NotNull(version);
        Assert.True(TimescaleSupport.SchedulerRecoversNegativeInfinity(version));

        var arm = TimescaleSupport.ClassifyPolicyJob(
            nextStartIsNegativeInfinity: true, jobStatus: "Scheduled", lastRunStartedAtUtc: s_now.AddHours(-1),
            scheduleInterval: TimeSpan.FromHours(1), nowUtc: s_now, timescaleVersion: version, out var reason);

        Assert.Equal(StuckPolicyJobArm.NextStartNegativeInfinity, arm);
        Assert.Equal(TimescaleSupport.NextStartNegativeInfinityCrashBackoffReason, reason);
        Assert.Contains("crash backoff", reason, StringComparison.Ordinal);
        Assert.Contains("retry_period", reason, StringComparison.Ordinal);
        Assert.Contains("2.26.4", reason, StringComparison.Ordinal);
        Assert.DoesNotContain("never", reason, StringComparison.Ordinal);

        /* And the boolean projection with the version agrees with the classifier. */
        Assert.True(TimescaleSupport.IsPolicyJobStuck(
            nextStartIsNegativeInfinity: true, jobStatus: "Scheduled", lastRunStartedAtUtc: s_now.AddHours(-1),
            scheduleInterval: TimeSpan.FromHours(1), nowUtc: s_now, timescaleVersion: version, out var boolReason));
        Assert.Equal(reason, boolReason);
    }

    [Fact]
    public void NegInfinityArm_TheVersionChangesTheSentenceOnly_NeverTheVerdict()
    {
        /* Every row shape the predicate knows, on both sides of the fix: the arm is identical, and only the
           -infinity arm's text differs. The stuck-Running arm did not change upstream and reads the version
           for nothing. */
        var old = new Version(2, 26, 3);
        var fixedVersion = new Version(2, 28, 1);
        foreach (var (negInf, status, started) in new (bool, string, DateTime?)[]
        {
            (true, "Scheduled", null),                   /* the dead-job / crash-backoff arm */
            (true, "Running", s_now.AddMinutes(-3)),     /* mid-run marker */
            (true, "Running", s_now.AddHours(-30)),      /* hung run carrying the marker */
            (false, "Scheduled", s_now.AddMinutes(-5)),  /* healthy */
            (false, "Running", s_now.AddHours(-8)),      /* hung run */
            (false, "Running", DateTime.MinValue),       /* #1760 sentinel */
        })
        {
            var armOld = TimescaleSupport.ClassifyPolicyJob(negInf, status, started, TimeSpan.FromHours(1), s_now, old, out var reasonOld);
            var armNew = TimescaleSupport.ClassifyPolicyJob(negInf, status, started, TimeSpan.FromHours(1), s_now, fixedVersion, out var reasonNew);
            var armNone = TimescaleSupport.ClassifyPolicyJob(negInf, status, started, TimeSpan.FromHours(1), s_now, out var reasonNone);

            Assert.Equal(armOld, armNew);
            Assert.Equal(armOld, armNone);
            Assert.Equal(reasonOld, reasonNone);  /* version-less IS the old text */
            if (armOld == StuckPolicyJobArm.NextStartNegativeInfinity)
            {
                Assert.NotEqual(reasonOld, reasonNew);
            }
            else
            {
                Assert.Equal(reasonOld, reasonNew);
            }
        }
    }

    [Fact]
    public void TimescaleNextStartSanitizedFrom_Is_2_26_4()
    {
        /* Pinned to the release the upstream CHANGELOG lists #9360 under. The issue and the first brief said
           2.27.0; a check keyed there would have told every 2.26.4–2.26.x store the old lie. */
        Assert.Equal(new Version(2, 26, 4), TimescaleSupport.TimescaleNextStartSanitizedFrom);
    }

    [Theory]
    [InlineData("2.28.1", "2.28.1")]
    [InlineData(" 2.26.4 ", "2.26.4")]
    [InlineData("2.29.0-dev", "2.29.0")]
    [InlineData("2.28", "2.28")]
    public void ParseTimescaleVersion_TakesTheNumericPrefix(string raw, string expected)
    {
        Assert.Equal(Version.Parse(expected), TimescaleSupport.ParseTimescaleVersion(raw));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("2")]
    [InlineData("dev")]
    [InlineData("v2.28.1")]
    public void ParseTimescaleVersion_AnythingElse_IsNull_WhichReadsAsOld(string? raw)
    {
        var parsed = TimescaleSupport.ParseTimescaleVersion(raw);
        Assert.Null(parsed);
        Assert.False(TimescaleSupport.SchedulerRecoversNegativeInfinity(parsed));
    }

    [Fact]
    public void StuckRunningBound_UsesMaxOfTwiceIntervalAndFloor()
    {
        /* 2x a large interval wins over the floor. */
        Assert.Equal(TimeSpan.FromHours(24), TimescaleSupport.StuckRunningBound(TimeSpan.FromHours(12)));
        /* The floor wins over 2x a tiny interval — and since #1778 shortened the tick to an hour, the floor is
           what holds this bound up in production rather than a term that never bound anything. */
        Assert.Equal(TimeSpan.FromHours(6), TimescaleSupport.StuckRunningBound(TimeSpan.FromMinutes(1)));
        /* A missing/zero interval falls back to the floor. */
        Assert.Equal(TimeSpan.FromHours(6), TimescaleSupport.StuckRunningBound(null));
        Assert.Equal(TimeSpan.FromHours(6), TimescaleSupport.StuckRunningBound(TimeSpan.Zero));
    }

    [Fact]
    public void RearmJobSql_IsParameterized_NotInterpolated()
    {
        /* The job_id is ALWAYS bound as $1, never interpolated; next_start is SQL now(), not a value. */
        Assert.Equal("SELECT alter_job($1::integer, next_start => now())", TimescaleSupport.RearmJobSql);
        Assert.Contains("$1", TimescaleSupport.RearmJobSql, StringComparison.Ordinal);
        Assert.Contains("next_start => now()", TimescaleSupport.RearmJobSql, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ReadStuckCompressionJobs_StoreUnavailable_ReturnsEmpty_DoesNotThrow()
    {
        /* Failure-isolated: when the timescaledb_information views are absent (a plain-PostgreSQL store — the
           belt-and-suspenders behind the worker's _timescaleAvailable gate) or the store is unreachable, the
           read returns an empty list and logs at Debug, NEVER throwing into the sweep loop. An unopened
           connection exercises that catch deterministically without a live store. */
        using var connection = new NpgsqlConnection("Host=localhost;Port=1;Database=darling-does-not-exist");
        var result = await TimescaleSupport.ReadStuckPolicyJobsAsync(
            connection, DateTime.UtcNow, logger: null, TestContext.Current.CancellationToken);

        /* #3816: an unreadable pass is StorePolicyJobHealth.Unread — no stuck jobs AND no census. Both halves
           are asserted, because the census is what the summary line reports: a pass that read nothing must
           not be able to log "0 jobs read, nothing wrong" as if it had looked. #12628: nor may it end an alert. */
        Assert.False(result.Read);
        Assert.Empty(result.Stuck);
        Assert.Empty(result.Jobs);
    }

    [Fact]
    public async Task TryRearmJob_StoreUnavailable_ReturnsFalse_DoesNotThrow()
    {
        /* An alter_job failure (permission denied on a least-privilege BYO store, or a store hiccup) degrades to
           false + a single log line — never a crash. An unopened connection stands in for any such failure. */
        using var connection = new NpgsqlConnection("Host=localhost;Port=1;Database=darling-does-not-exist");
        Assert.False(await TimescaleSupport.TryRearmJobAsync(
            connection, jobId: 1234, logger: null, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task EndToEnd_DetectConvertAndDropChunksPurge_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live Timescale test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        /* The dev fixture has the extension (validated live on 2.28.1): enable must succeed and
           detection must agree. */
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");
        Assert.True(await TimescaleSupport.DetectAsync(connection, ct));

        /* Conversion covers every collector table and is idempotent (if_not_exists no-ops). */
        Assert.Equal(TimescaleSupport.ConvertedTables.Count, await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct));
        Assert.Equal(TimescaleSupport.ConvertedTables.Count, await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct));

        /* wait_stats really is a hypertable now — so the purge below genuinely exercises
           drop_chunks, not the per-table DELETE fallback. */
        using (var isHypertable = new NpgsqlCommand(
            "SELECT COUNT(*) FROM timescaledb_information.hypertables WHERE hypertable_name = 'wait_stats'", connection))
        {
            Assert.Equal(1L, await isHypertable.ExecuteScalarAsync(ct));
        }

        /* collection_log is ALSO a hypertable now — but NOT via ConvertToHypertablesAsync (it is outside the
           collector catalog). The V23 migration converts it only on an upgrade where the extension already
           exists; on a store whose migrations ran BEFORE CREATE EXTENSION (this shared test database, and any
           fresh managed store) V23's guard skips and the AUTHORITATIVE runtime path is
           EnsureCollectionLogHypertableAsync — the same call the service makes right after TryEnableAsync on
           every start. Exercise it exactly like the service does, then the purge below genuinely hits
           drop_chunks, not the DELETE fallback. */
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct),
            "EnsureCollectionLogHypertableAsync is expected to convert (or no-op on) collection_log once the extension is enabled");

        using (var logIsHypertable = new NpgsqlCommand(
            "SELECT COUNT(*) FROM timescaledb_information.hypertables WHERE hypertable_name = 'collection_log'", connection))
        {
            Assert.Equal(1L, await logIsHypertable.ExecuteScalarAsync(ct));
        }

        /* Clear leftovers from an earlier aborted run so the assertions below are deterministic. */
        await DeleteTestRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);

        var bodySucceeded = false;
        try
        {
            /* All timestamps Kind-Unspecified — naive-UTC storage, see PgCollectorRowWriter. */
            var utcNow = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);

            /* wait_stats retention is 30 days. The old row is 40 days back so its WHOLE chunk
               (7-day default width → spanning at most now-43d..now-36d) is past the horizon —
               drop_chunks only drops fully-expired chunks. The fresh row lives in the current
               chunk, which can never be fully expired. */
            using (var insert = new NpgsqlCommand(
                "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name) VALUES ($1, $2, $3, $4)", connection))
            {
                insert.Parameters.AddWithValue(1L);
                insert.Parameters.AddWithValue(utcNow.AddDays(-40));
                insert.Parameters.AddWithValue(TestServerId);
                insert.Parameters.AddWithValue("timescale-e2e");
                await insert.ExecuteNonQueryAsync(ct);
            }

            using (var insert = new NpgsqlCommand(
                "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name) VALUES ($1, $2, $3, $4)", connection))
            {
                insert.Parameters.AddWithValue(2L);
                insert.Parameters.AddWithValue(utcNow.AddHours(-1));
                insert.Parameters.AddWithValue(TestServerId);
                insert.Parameters.AddWithValue("timescale-e2e");
                await insert.ExecuteNonQueryAsync(ct);
            }

            /* collection_log is a hypertable since V23, so in Timescale mode it purges via drop_chunks too.
               drop_chunks only drops WHOLE expired chunks, so this row must be past collection_log's own 2x
               horizon (60 days) for its 1-day chunk to be fully expired: 70 days back. (A row inside the 60-day
               window would survive — exercised on the plain-PG DELETE path in DarlingRetentionTests.) */
            using (var insert = new NpgsqlCommand(
                "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status) VALUES ($1, $2, $3, $4, $5, $6)", connection))
            {
                insert.Parameters.AddWithValue(1L);
                insert.Parameters.AddWithValue(TestServerId);
                insert.Parameters.AddWithValue("timescale-e2e");
                insert.Parameters.AddWithValue("wait_stats");
                insert.Parameters.AddWithValue(utcNow.AddDays(-70));
                insert.Parameters.AddWithValue("SUCCESS");
                await insert.ExecuteNonQueryAsync(ct);
            }

            /* The Timescale purge. Deliberately NO assertion on the returned global activity count
               (#1564): chunk drops are per-table + time-window across the WHOLE shared store, so sibling
               collection classes' rows make the global number order-dependent. The contract is the
               OWN-SCOPED evidence below: this server's fresh row survives, its old rows are gone — plus
               the is-hypertable assertions above proving the drop_chunks branch was in play. If
               drop_chunks transiently fails (e.g. a lock clash with the shared fixture's compression
               policy jobs, which run mid-suite), the time-sliced DELETE fallback now clears the rows even
               inside a compressed chunk — the capturing logger surfaces any such fallback in the failure
               text instead of silencing it (a silent skip was #1564's whole failure mode). */
            var purgeLog = new CapturingTestLogger();
            await DarlingRetention.PurgeAsync(postgres, timescaleAvailable: true, purgeLog, ct);

            using (var read = new NpgsqlCommand(
                "SELECT collection_time FROM wait_stats WHERE server_id = $1", connection))
            {
                read.Parameters.AddWithValue(TestServerId);
                using var reader = await read.ExecuteReaderAsync(ct);
                Assert.True(await reader.ReadAsync(ct), $"the fresh wait_stats row did not survive the drop_chunks purge; {purgeLog.Joined}");
                var survivor = reader.GetDateTime(0);
                Assert.True(survivor > utcNow.AddDays(-1), $"the surviving row should be the 1-hour one, got {survivor:O}; {purgeLog.Joined}");
                Assert.False(await reader.ReadAsync(ct), $"the 40-day wait_stats row survived the drop_chunks purge; {purgeLog.Joined}");
            }

            /* The 70-day collection_log row went — via drop_chunks (past the 60-day horizon), or via the
               DELETE fallback if drop_chunks transiently failed. */
            using (var read = new NpgsqlCommand(
                "SELECT COUNT(*) FROM collection_log WHERE server_id = $1", connection))
            {
                read.Parameters.AddWithValue(TestServerId);
                var remaining = (long)(await read.ExecuteScalarAsync(ct))!;
                Assert.True(remaining == 0L, $"the 70-day collection_log row survived the purge ({remaining} row(s)); {purgeLog.Joined}");
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteTestRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task EndToEnd_CompressionPolicyApplies_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live compression test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");

        /* Compression needs hypertables first — idempotent, so safe regardless of test order. */
        Assert.Equal(TimescaleSupport.ConvertedTables.Count, await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct));

        /* Applies cleanly and idempotently (the second pass re-runs ALTER SET and the policy
           no-ops on if_not_exists). */
        Assert.Equal(TimescaleSupport.HypertableTables.Count, await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct));
        Assert.Equal(TimescaleSupport.HypertableTables.Count, await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct));

        /* The background job really exists. proc_name is 'policy_compression' on the long-stable
           API; the LIKE also tolerates the 2.18+ columnstore rebrand's naming. */
        using (var job = new NpgsqlCommand(@"
SELECT COUNT(*)
FROM timescaledb_information.jobs
WHERE hypertable_name = 'wait_stats'
  AND (proc_name LIKE '%compression%' OR proc_name LIKE '%columnstore%')", connection))
        {
            var jobs = (long)(await job.ExecuteScalarAsync(ct))!;
            Assert.True(jobs >= 1, "expected a compression policy job on wait_stats in timescaledb_information.jobs");
        }

        /* Deliberately NO policy removal on cleanup: the applied policies are the service's
           real end state on this fixture, and if_not_exists keeps every rerun a no-op. */
    }

    /* ---------------- the compression TICK (#1778) ---------------- */

    /// <summary>
    /// The converge statements, pinned ungated. Scope is the thing that matters: a statement that retunes
    /// "policy jobs" instead of COMPRESSION policy jobs would silently re-cadence the retention policies, whose
    /// armed/paused state is #1680's whole guarantee.
    /// </summary>
    [Fact]
    public void CompressionScheduleConverge_ScopesToCompressionJobs_AndCastsJobIdToInteger()
    {
        var probe = TimescaleSupport.CompressionPolicyStateSql;

        /* The same tolerant proc_name scoping the stuck-job reader uses — 'policy_compression' plus the 2.18+
           columnstore rebrand — and NOTHING else. */
        Assert.Contains("proc_name LIKE '%compression%'", probe, StringComparison.Ordinal);
        Assert.Contains("proc_name LIKE '%columnstore%'", probe, StringComparison.Ordinal);
        Assert.DoesNotContain("policy_retention", probe, StringComparison.Ordinal);

        /* Compared as SECONDS rather than as text: '01:00:00' and '1 hour' are the same interval and must
           not be seen as a difference to converge on every single start. The comparison itself moved out
           of the WHERE clause in #3035 — the wanted MINUTE is per hypertable, so a job stale only on its
           phase would be filtered out before the caller ever saw it — which is why this pin is on the
           emitted seconds and not on a predicate. */
        Assert.Contains("EXTRACT(EPOCH FROM j.schedule_interval)::bigint", probe, StringComparison.Ordinal);

        /* #1586: alter_job takes job_id INTEGER and PostgreSQL will not down-cast a bigint bind during function
           resolution — an un-cast parameter fails 42883 at runtime while every string pin still passes. */
        Assert.Equal(
            "SELECT alter_job($1::integer, schedule_interval => INTERVAL '1 hour')",
            TimescaleSupport.SetCompressionScheduleSql);
    }

    /// <summary>
    /// THE COUPLED CONSTANT (#1778). <see cref="TimescaleSupport.StuckRunningBound"/> is
    /// <c>max(2x schedule_interval, floor)</c>, so shortening the tick shortens the bound. While the interval was
    /// TimescaleDB's 12-hour default the first term dominated at 24h; at a 1-hour tick the FLOOR is the only
    /// thing left holding it up. If the floor is not raised to compensate, the #1581 self-heal starts re-arming
    /// compressions that are legitimately running — the field measured a query_stats compression still going at
    /// 1h33m and characterized them as hours-long.
    /// </summary>
    [Fact]
    public void StuckRunningBound_StaysAboveTheFieldsLongestLegitimateRun_UnderTheShorterTick()
    {
        var tick = TimeSpan.FromHours(1);
        Assert.Equal("1 hour", TimescaleSupport.CompressScheduleInterval);

        /* The longest legitimately-running compression #1778 recorded on the field box. The bound must clear it
           with headroom, or the self-heal fights a healthy store. */
        var longestObservedFieldRun = TimeSpan.FromMinutes(93);
        var bound = TimescaleSupport.StuckRunningBound(tick);

        Assert.True(bound > longestObservedFieldRun,
            $"the stuck-Running bound at a {tick} tick is {bound}, which would flag the field's own {longestObservedFieldRun} compression as hung");

        /* Specifically: the floor now dominates, and 2x the tick does not. */
        Assert.Equal(TimeSpan.FromHours(6), bound);
        Assert.Equal(TimeSpan.FromHours(6), TimescaleSupport.StuckRunningBound(null));

        /* Still derived from the interval when the interval is the larger term — the shape is unchanged. */
        Assert.Equal(TimeSpan.FromHours(24), TimescaleSupport.StuckRunningBound(TimeSpan.FromHours(12)));
    }

    /// <summary>The activity record's pure logic: a running job reports its elapsed time; a finished one reports
    /// nothing to watch; store/service clock skew can never produce a negative elapsed.</summary>
    [Fact]
    public void CompressionActivity_ReportsElapsedForRunningJobsOnly_AndClampsClockSkew()
    {
        var now = new DateTime(2026, 7, 27, 12, 0, 0, DateTimeKind.Utc);

        var running = new CompressionActivity("query_stats", "Running", now.AddMinutes(-93), null, 2);
        Assert.True(running.IsRunning);
        Assert.Equal(TimeSpan.FromMinutes(93), running.RunningFor(now));

        var scheduled = new CompressionActivity("wait_stats", "Scheduled", now.AddMinutes(-5), TimeSpan.FromSeconds(12), 0);
        Assert.False(scheduled.IsRunning);
        Assert.Null(scheduled.RunningFor(now));

        /* A store clock slightly ahead of the service must read as "just started", never as negative. */
        var skewed = new CompressionActivity("procedure_stats", "Running", now.AddMinutes(3), null, 0);
        Assert.Equal(TimeSpan.Zero, skewed.RunningFor(now));

        /* A running job that never recorded a start has nothing to report rather than a bogus elapsed. */
        Assert.Null(new CompressionActivity("deadlocks", "Running", null, null, 0).RunningFor(now));

        /* THE SEAM WITH #1760. TimescaleDB's never-ran sentinel is -infinity, which Npgsql maps to
           DateTime.MinValue, and job_status comes from pg_stat_activity INDEPENDENTLY of the start time — so a
           policy's very first run genuinely reads Running with a MinValue start. That must read as "no elapsed
           to report", never as ~739,000 days. Note the zero-clamp cannot catch this: the sentinel yields a huge
           POSITIVE elapsed, so it needs its own guard. */
        var neverRan = new CompressionActivity("query_stats", "Running", DateTime.MinValue, null, 1);
        Assert.True(neverRan.IsRunning);
        Assert.Null(neverRan.RunningFor(now));
    }

    /// <summary>
    /// The #1760 guard belongs on BOTH compression queries, and this pins that it is on the one #1778 added.
    /// The two were written in parallel branches and each was green alone; only the seam between them is where
    /// the never-ran sentinel leaks back in.
    /// </summary>
    [Fact]
    public void CompressionActivitySql_GuardsTheNeverRanSentinel_LikeTheStuckJobQuery()
    {
        /* EVERY read of the column is guarded, not merely the first one. Asserting Contains would pass while an
           unguarded read sat further down the statement — which is exactly the state this query was in when the
           SELECT list had the NULLIF and the duration CASE two lines below still read the column raw. Counting
           makes the pin cover what it looks like it covers. */
        foreach (var (name, sql) in new[]
        {
            ("CompressionActivitySql", TimescaleSupport.CompressionActivitySql),
            ("StuckPolicyJobsSql", TimescaleSupport.StuckPolicyJobsSql),
        })
        {
            var reads = CountOccurrences(sql, "js.last_run_started_at");
            var guarded = CountOccurrences(sql, "NULLIF(js.last_run_started_at, '-infinity'::timestamptz)");

            Assert.True(reads > 0, $"{name} is expected to read last_run_started_at at all");
            Assert.True(reads == guarded,
                $"{name} reads js.last_run_started_at {reads} time(s) but guards it {guarded} time(s) — an unguarded read lets TimescaleDB's -infinity never-ran sentinel through as DateTime.MinValue");
        }
    }

    private static int CountOccurrences(string haystack, string needle)
    {
        var count = 0;
        for (var at = haystack.IndexOf(needle, StringComparison.Ordinal); at >= 0;
             at = haystack.IndexOf(needle, at + needle.Length, StringComparison.Ordinal))
        {
            count++;
        }

        return count;
    }

    /// <summary>
    /// THE LATENCY PIN (#1778), live. Two halves, and the second is the one that reaches real deployments:
    /// <list type="number">
    /// <item>A policy created by the product carries a 1-hour <c>schedule_interval</c> — not TimescaleDB's
    /// computed default, which this test first MEASURES as 12 hours on a 1-day-chunk hypertable so the pin
    /// rests on the shipped extension's behavior rather than on documentation.</item>
    /// <item>A store that already has a 12-hour policy is CONVERGED to 1 hour. <c>add_compression_policy</c>
    /// with <c>if_not_exists => true</c> returns -1 and skips against an existing policy, so without the
    /// converge every store that ever ran an older build — including the one #1778 was reported from — keeps
    /// the twice-daily tick forever.</item>
    /// </list>
    /// </summary>
    [Fact]
    public async Task EndToEnd_CompressionTick_IsHourly_AndConvergesAnExistingTwelveHourPolicy_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live compression-tick test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");

        const string Legacy = "tick1778_legacy";
        const string Fresh = "tick1778_fresh";

        var bodySucceeded = false;
        try
        {
            await DropTickTableAsync(connection, Legacy, ct);
            await DropTickTableAsync(connection, Fresh, ct);

            /* (1) A store as an OLDER BUILD left it: the policy created with no schedule_interval at all. */
            await CreateTickTableAsync(connection, Legacy, ct);
            await ExecAsync(connection,
                $"SELECT add_compression_policy('collect.{Legacy}', compress_after => INTERVAL '{TimescaleSupport.CompressAfterDays} days', if_not_exists => true)", ct);

            /* MEASURED, not assumed: this is the twice-daily tick the field reported, and it is TimescaleDB's
               default for a 1-day chunk interval rather than anything the product chose. */
            Assert.Equal(TimeSpan.FromHours(12), await ScheduleIntervalAsync(connection, Legacy, ct));

            /* The create statement ALONE cannot fix it — if_not_exists skips an existing policy outright. */
            await ExecAsync(connection, TimescaleSupport.AddCompressionPolicySql($"collect.{Legacy}"), ct);
            Assert.Equal(TimeSpan.FromHours(12), await ScheduleIntervalAsync(connection, Legacy, ct));

            /* (2) A fresh policy the product creates carries the tick from the start. */
            await CreateTickTableAsync(connection, Fresh, ct);
            await ExecAsync(connection, TimescaleSupport.AddCompressionPolicySql($"collect.{Fresh}"), ct);
            Assert.Equal(TimeSpan.FromHours(1), await ScheduleIntervalAsync(connection, Fresh, ct));

            /* THE ASSERTION THE WHOLE ISSUE COMES DOWN TO: the legacy store converges. Logged through a
               capturing logger because that line IS the operator's evidence the cadence changed on their box,
               and a structured-logging placeholder/argument mismatch would render it wrong with no error
               anywhere — the one defect that cannot be caught by asserting on the return value. */
            var convergeLog = new CapturingTestLogger();
            var converged = await TimescaleSupport.ConvergeCompressionScheduleAsync(connection, convergeLog, ct);
            Assert.True(converged >= 1, $"expected the 12-hour legacy policy to be retuned; {convergeLog.Joined}");
            Assert.Equal(TimeSpan.FromHours(1), await ScheduleIntervalAsync(connection, Legacy, ct));

            /* The rendered line names the table, the cadence it LEFT, and the cadence it is on now — all three,
               or an operator cannot tell a converged store from an untouched one. */
            Assert.Contains($"retuned {Legacy}'s compression policy from a 12:00:00 tick to 1 hour",
                convergeLog.Joined, StringComparison.Ordinal);

            /* Idempotent: a converged store finds nothing on the next start, so this never churns alter_job. */
            Assert.Equal(0, await TimescaleSupport.ConvergeCompressionScheduleAsync(connection, null, ct));

            /* Scope: retention policies keep their own cadence. Retuning those would re-cadence the armed/paused
               machinery #1680 depends on.

               The test plants its OWN retention policy rather than asserting over whatever the shared fixture
               happens to hold: "no policy_retention job has a 1-hour cadence" is trivially satisfied on a store
               with no retention jobs at all, so without this the scope check could pass while proving nothing. */
            await ExecAsync(connection,
                $"SELECT add_retention_policy('collect.{Fresh}', drop_after => INTERVAL '30 days', if_not_exists => true)", ct);

            var retentionBefore = await RetentionScheduleIntervalAsync(connection, Fresh, ct);
            Assert.NotNull(retentionBefore);
            Assert.NotEqual(TimeSpan.FromHours(1), retentionBefore);

            /* Converging again with a retention policy present must leave it exactly as it was. */
            await TimescaleSupport.ConvergeCompressionScheduleAsync(connection, null, ct);
            Assert.Equal(retentionBefore, await RetentionScheduleIntervalAsync(connection, Fresh, ct));

            using var retention = new NpgsqlCommand(@"
SELECT COUNT(*)
FROM timescaledb_information.jobs
WHERE proc_name = 'policy_retention'
AND   schedule_interval = INTERVAL '1 hour'", connection);
            Assert.Equal(0L, (long)(await retention.ExecuteScalarAsync(ct))!);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await DropTickTableAsync(cleanup, Legacy, cleanupCt);
                await DropTickTableAsync(cleanup, Fresh, cleanupCt);
            });
        }
    }

    /// <summary>
    /// The CHECK logic the tick drives (#1778): when a compression policy fires it compresses the chunks that
    /// are closed AND past the eligibility delay, and leaves a chunk that is still too young alone. Runs the
    /// real policy body via <c>run_job</c> rather than waiting out a schedule — the cadence is pinned separately
    /// by the latency test, and this pins what a firing actually does.
    ///
    /// <para>This is also the guard on the boundary between the two levers: #1768's eligibility DELAY decides
    /// WHAT is eligible and this change only decides WHEN eligible chunks get taken. A change that compressed
    /// the young chunk would be reaching across that line.</para>
    /// </summary>
    [Fact]
    public async Task EndToEnd_CompressionRun_TakesEligibleChunksAndLeavesYoungOnes_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live compression-run test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");

        const string Table = "tick1778_eligibility";

        var bodySucceeded = false;
        try
        {
            await DropTickTableAsync(connection, Table, ct);
            await CreateTickTableAsync(connection, Table, ct);

            /* Policy first, parked, while there is nothing to compress — see AddCompressionPolicyParkedAsync.
               Adding it after the inserts hands the scheduler two eligible chunks and a head start on the
               assertions below. */
            await AddCompressionPolicyParkedAsync(connection, Table, ct);

            /* One chunk five days back (closed, well past the 1-day delay) and one from midday TODAY (still
               open, and young either way).

               MIDDAY, not now() (#1972). These seeds span 200 seconds, and the chunks are day-aligned
               (ChunkIntervalDays), so a now()-relative span straddles a chunk boundary whenever the suite runs
               within ~200 seconds of midnight: the one intended chunk becomes two and the counts below fail
               deterministically. Both directions were real — a young seed run in 00:00:00-00:03:20 split into
               yesterday's tail plus today's and failed the uncompressed count (caught live at 00:01:38 UTC),
               and an old seed run in 23:56:40-23:59:59 split into two closed, both-eligible chunks and failed
               the compressed count. Anchoring to midday puts 200 seconds of slack against 12 hours of margin
               on either side, so chunk placement no longer depends on what time the suite runs. */
            await ExecAsync(connection,
                $"INSERT INTO collect.{Table} SELECT date_trunc('day', now()::timestamp) - INTERVAL '5 days' + INTERVAL '12 hours' + (g || ' seconds')::interval, {TestServerId}, g FROM generate_series(1, 200) g", ct);
            await ExecAsync(connection,
                $"INSERT INTO collect.{Table} SELECT date_trunc('day', now()::timestamp) + INTERVAL '12 hours' + (g || ' seconds')::interval, {TestServerId}, g FROM generate_series(1, 200) g", ct);

            await RunPolicyAsync(connection, Table, ct);

            Assert.Equal(1, await ChunkCountAsync(connection, Table, compressed: true, ct));
            Assert.Equal(1, await ChunkCountAsync(connection, Table, compressed: false, ct));

            /* And the one left uncompressed is the YOUNG one, not an arbitrary survivor. The midday anchor
               keeps this true with room to spare: midday today sits in today's chunk, whose range_end is
               tomorrow's midnight, so range_end > now() - CompressAfterDays holds at every hour of the day. */
            using var young = new NpgsqlCommand($@"
SELECT COUNT(*)
FROM timescaledb_information.chunks
WHERE hypertable_schema = 'collect'
AND   hypertable_name = '{Table}'
AND   NOT is_compressed
AND   range_end > now() - INTERVAL '{TimescaleSupport.CompressAfterDays} days'", connection);
            Assert.Equal(1L, (long)(await young.ExecuteScalarAsync(ct))!);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DropTickTableAsync(cleanup, Table, cleanupCt));
        }
    }

    /// <summary>
    /// FAILURE ISOLATION at the chunk level (#1778, the #1775 shape): one chunk that cannot be compressed must
    /// not stop the policy from compressing the rest. Made deterministic by holding ACCESS EXCLUSIVE on the
    /// middle chunk from a second connection while the policy runs under a short <c>lock_timeout</c> — the
    /// compression of that chunk fails for real, exactly as a chunk locked by live collection would.
    /// </summary>
    [Fact]
    public async Task EndToEnd_CompressionRun_OneUncompressibleChunkDoesNotBlockTheRest_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live compression-isolation test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");

        const string Table = "tick1778_isolation";

        var bodySucceeded = false;
        try
        {
            await DropTickTableAsync(connection, Table, ct);
            await CreateTickTableAsync(connection, Table, ct);

            /* Policy first, parked, while there is nothing to compress. This test is the one the unparked
               scheduler actually broke on CI, in both directions — see AddCompressionPolicyParkedAsync. */
            await AddCompressionPolicyParkedAsync(connection, Table, ct);

            /* Three chunks, all eligible. Midday-anchored, not now()-relative (#1972): run in the last ~200
               seconds before midnight, a now()-relative seed crosses the day boundary N days back and lands
               FOUR chunks here instead of three, failing the counts below. */
            foreach (var daysBack in new[] { 7, 5, 3 })
            {
                await ExecAsync(connection,
                    $"INSERT INTO collect.{Table} SELECT date_trunc('day', now()::timestamp) - INTERVAL '{daysBack} days' + INTERVAL '12 hours' + (g || ' seconds')::interval, {TestServerId}, g FROM generate_series(1, 200) g", ct);
            }

            string middleChunk;
            using (var probe = new NpgsqlCommand($@"
SELECT chunk_schema || '.' || chunk_name
FROM timescaledb_information.chunks
WHERE hypertable_schema = 'collect' AND hypertable_name = '{Table}'
ORDER BY range_start
OFFSET 1 LIMIT 1", connection))
            {
                middleChunk = (string)(await probe.ExecuteScalarAsync(ct))!;
            }

            /* A second connection holds the middle chunk; its transaction is rolled back in the finally. */
            using var blocker = new NpgsqlConnection(connectionString);
            await blocker.OpenAsync(ct);
            await using var blocking = await blocker.BeginTransactionAsync(ct);
            using (var take = new NpgsqlCommand($"LOCK TABLE {middleChunk} IN ACCESS EXCLUSIVE MODE", blocker, blocking))
            {
                await take.ExecuteNonQueryAsync(ct);
            }

            await ExecAsync(connection, "SET lock_timeout = '3s'", ct);
            var policyRan = false;
            try
            {
                await RunPolicyAsync(connection, Table, ct);
                policyRan = true;
            }
            finally
            {
                /* RunOwnedAsync, not RunAsync (#1896): both statements MUST run on the connections this test
                   already holds. lock_timeout is a session setting, so resetting it on a fresh connection would
                   leave the real session at 3s; and the lock can only be released by the transaction holding
                   it. What is borrowed is the masking rule — if RunPolicyAsync threw, that is the failure worth
                   reporting, and a broken session throwing again here must not stand in front of it. */
                await LiveStoreCleanup.RunOwnedAsync(policyRan, async () =>
                {
                    await ExecAsync(connection, "SET lock_timeout = 0", ct);
                    await blocking.RollbackAsync(ct);
                });
            }

            /* THE PIN: the two reachable chunks compressed anyway. A run that aborted on the first failure
               would leave one or zero. */
            Assert.Equal(2, await ChunkCountAsync(connection, Table, compressed: true, ct));
            Assert.Equal(1, await ChunkCountAsync(connection, Table, compressed: false, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DropTickTableAsync(cleanup, Table, cleanupCt));
        }
    }

    /// <summary>
    /// FAILURE ISOLATION in the converge loop itself (#1778): one policy whose <c>alter_job</c> fails — the
    /// bring-your-own-store case where the login does not own that job — must leave the remaining policies
    /// converged rather than abandoning the sweep partway. Made deterministic by row-locking one job's
    /// <c>bgw_job</c> tuple from a second connection, which is what an <c>alter_job</c> failure looks like from
    /// the caller's side.
    /// </summary>
    [Fact]
    public async Task EndToEnd_ConvergeCompressionSchedule_OneFailingJobDoesNotBlockTheRest_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live converge-isolation test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");

        const string Blocked = "tick1778_blocked";
        const string Reachable = "tick1778_reachable";

        var bodySucceeded = false;
        try
        {
            await DropTickTableAsync(connection, Blocked, ct);
            await DropTickTableAsync(connection, Reachable, ct);

            /* Two stores-worth of legacy policies: both created the OLD way, so both are stale. */
            foreach (var table in new[] { Blocked, Reachable })
            {
                await CreateTickTableAsync(connection, table, ct);
                await ExecAsync(connection,
                    $"SELECT add_compression_policy('collect.{table}', compress_after => INTERVAL '{TimescaleSupport.CompressAfterDays} days', if_not_exists => true)", ct);
                Assert.Equal(TimeSpan.FromHours(12), await ScheduleIntervalAsync(connection, table, ct));
            }

            int blockedJobId;
            using (var probe = new NpgsqlCommand($@"
SELECT job_id
FROM timescaledb_information.jobs
WHERE hypertable_schema = 'collect' AND hypertable_name = '{Blocked}'
AND   (proc_name LIKE '%compression%' OR proc_name LIKE '%columnstore%')", connection))
            {
                blockedJobId = Convert.ToInt32((await probe.ExecuteScalarAsync(ct))!, CultureInfo.InvariantCulture);
            }

            using var blocker = new NpgsqlConnection(connectionString);
            await blocker.OpenAsync(ct);
            await using var blocking = await blocker.BeginTransactionAsync(ct);
            using (var take = new NpgsqlCommand("SELECT id FROM _timescaledb_config.bgw_job WHERE id = $1::integer FOR UPDATE", blocker, blocking))
            {
                take.Parameters.AddWithValue(blockedJobId);
                await take.ExecuteNonQueryAsync(ct);
            }

            await ExecAsync(connection, "SET lock_timeout = '3s'", ct);
            int converged;
            var convergeRan = false;
            try
            {
                converged = await TimescaleSupport.ConvergeCompressionScheduleAsync(connection, null, ct);
                convergeRan = true;
            }
            finally
            {
                /* RunOwnedAsync for the same reason as the isolation test above: a session setting and a
                   transaction's own rollback cannot be moved to a fresh connection. See #1896. */
                await LiveStoreCleanup.RunOwnedAsync(convergeRan, async () =>
                {
                    await ExecAsync(connection, "SET lock_timeout = 0", ct);
                    await blocking.RollbackAsync(ct);
                });
            }

            /* THE PIN: the reachable policy converged even though the other one threw. A sweep that let the
               first failure escape would leave this at 12 hours. */
            Assert.Equal(TimeSpan.FromHours(1), await ScheduleIntervalAsync(connection, Reachable, ct));
            Assert.True(converged >= 1, "expected the reachable policy to be counted as converged");

            /* And the failure is reported honestly rather than counted as success: the blocked one is untouched
               and still stale, so the next start retries it. */
            Assert.Equal(TimeSpan.FromHours(12), await ScheduleIntervalAsync(connection, Blocked, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await DropTickTableAsync(cleanup, Blocked, cleanupCt);
                await DropTickTableAsync(cleanup, Reachable, cleanupCt);
            });
        }
    }

    /// <summary>Live activity read (#1778): the observability surface returns a row per compression policy and
    /// reports the eligible-but-uncompressed backlog that the tick exists to keep at zero.</summary>
    [Fact]
    public async Task EndToEnd_CompressionActivity_ReportsBacklogAndClearsAfterARun_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live compression-activity test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");

        const string Table = "tick1778_activity";

        var bodySucceeded = false;
        try
        {
            await DropTickTableAsync(connection, Table, ct);
            await CreateTickTableAsync(connection, Table, ct);

            /* Policy first, parked, while there is nothing to compress. The backlog assertion below is the most
               exposed of the three: it reads EligibleUncompressedChunks BEFORE running the job, so a background
               run that got there first would report a settled zero and fail the test for being correct. */
            await AddCompressionPolicyParkedAsync(connection, Table, ct);

            /* Midday-anchored, not now()-relative (#1972): in the last ~200 seconds before midnight a
               now()-relative seed crosses the day boundary five days back and puts TWO eligible chunks in the
               backlog, failing the count below. */
            await ExecAsync(connection,
                $"INSERT INTO collect.{Table} SELECT date_trunc('day', now()::timestamp) - INTERVAL '5 days' + INTERVAL '12 hours' + (g || ' seconds')::interval, {TestServerId}, g FROM generate_series(1, 200) g", ct);

            var before = await TimescaleSupport.ReadCompressionActivityAsync(connection, null, ct);
            var waiting = Assert.Single(before, a => string.Equals(a.HypertableName, Table, StringComparison.Ordinal));
            Assert.Equal(1, waiting.EligibleUncompressedChunks);

            await RunPolicyAsync(connection, Table, ct);

            var after = await TimescaleSupport.ReadCompressionActivityAsync(connection, null, ct);
            var settled = Assert.Single(after, a => string.Equals(a.HypertableName, Table, StringComparison.Ordinal));
            Assert.Equal(0, settled.EligibleUncompressedChunks);

            /* Logging must survive every shape the store can hand back, including a null logger. */
            TimescaleSupport.LogCompressionActivity(after, DateTime.UtcNow, null);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DropTickTableAsync(cleanup, Table, cleanupCt));
        }
    }

    /// <summary>Live (#10264): the activity read carries the job's own <c>fixed_schedule</c>, so the clearance
    /// exception can tell a fixed-schedule job from the #3112 store's finish-to-start one. A job converted with
    /// <c>alter_job(fixed_schedule => true)</c> reads true, and the read still returns the policy's row.</summary>
    [Fact]
    public async Task EndToEnd_CompressionActivity_ReadsTheJobsFixedSchedule_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live compression-activity test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");

        const string Table = "tick10264_fixed";

        var bodySucceeded = false;
        try
        {
            await DropTickTableAsync(connection, Table, ct);
            await CreateTickTableAsync(connection, Table, ct);
            await AddCompressionPolicyParkedAsync(connection, Table, ct);

            var before = await TimescaleSupport.ReadCompressionActivityAsync(connection, null, ct);
            var policy = Assert.Single(before, a => string.Equals(a.HypertableName, Table, StringComparison.Ordinal));
            Assert.NotNull(policy.JobId);
            Assert.NotNull(policy.JobOnFixedSchedule);

            await ExecAsync(connection,
                $"SELECT alter_job({policy.JobId}, fixed_schedule => true, initial_start => date_trunc('hour', now()) + INTERVAL '2 hours 17 minutes')", ct);

            var after = await TimescaleSupport.ReadCompressionActivityAsync(connection, null, ct);
            var fixedJob = Assert.Single(after, a => string.Equals(a.HypertableName, Table, StringComparison.Ordinal));
            Assert.True(fixedJob.JobOnFixedSchedule);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DropTickTableAsync(cleanup, Table, cleanupCt));
        }
    }

    /// <summary>
    /// THE REFRESH-WINDOW PIN (#3012), live — the half that reaches already-deployed stores, which is the
    /// only population the incident was reported from.
    ///
    /// <para><b>What it would mean for this test not to exist.</b>
    /// <c>add_continuous_aggregate_policy(if_not_exists =&gt; true)</c> returns -1 against a policy the store
    /// already has and changes nothing about it, so a store still on the 3-day window keeps re-materializing
    /// three days every hour and the fix is INERT while the whole suite stays green. That failure direction is
    /// worse than a red one, not milder: an inert fix with a passing suite is a fix nobody looks at again.
    /// String-shape assertions on the SQL cannot see it, because they never run the statement.</para>
    ///
    /// <para><b>It found two defects on its first two runs, which is the argument for its existence.</b> The
    /// join was written on <c>materialization_hypertable_schema/name</c>, because that is the id the
    /// underlying <c>bgw_job</c> row carries — and <c>timescaledb_information.jobs</c> resolves a
    /// continuous-aggregate job back to its USER VIEW, so the read found nothing at all and the converge would
    /// have reported a tidy zero on every store. Then, with the join fixed:
    /// <c>add_continuous_aggregate_policy(if_not_exists =&gt; true)</c> does NOT skip an existing policy
    /// quietly the way its compression and retention siblings do — against a differing window it raises
    /// <c>22023</c>, which makes the converge/ensure ORDER a correctness requirement rather than a
    /// preference. Neither is visible to a string assertion on the SQL, because a string assertion never runs
    /// the statement.</para>
    ///
    /// <para><b>The remaining assumptions this settles</b>, all named as unverified when the change was
    /// written: that <c>alter_job</c> takes <c>fixed_schedule</c> and <c>initial_start</c> together on this
    /// runtime; that <c>jsonb_set</c> produces a <c>start_offset</c> TimescaleDB then honours; and that a
    /// policy CREATED with <c>initial_start</c> comes back <c>fixed_schedule = true</c> — on which the
    /// converge's own no-op-ness rests, because a fresh store whose jobs read <c>false</c> would be re-altered
    /// on every start forever.</para>
    ///
    /// <para><b>The fixed schedule is not a refinement.</b> Measured on the production store roughly two hours
    /// after the offsets were applied by hand: every job read <c>fixed_schedule = f</c> and only one of six
    /// hourly refreshes was still on the minute it was set to. TimescaleDB computes the next start from the
    /// previous FINISH when <c>initial_start</c> is absent, so a hand-applied stagger decays back into
    /// coincidence within hours — correct at apply time and gone by the afternoon. A stagger that drifts is not
    /// a stagger, which is why <c>fixed_schedule</c> is asserted here rather than only the minute.</para>
    /// </summary>
    [Fact]
    public async Task EndToEnd_HourlyRefreshWindow_ConvergesAThreeDayFinishToStartPolicy_AndLeavesTheDailyTierAlone_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live refresh-window converge test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

        /* Two REAL views, because the converge is scoped by membership of HourlyRefreshPhaseOrder and a
           throwaway name would be skipped — which is a property worth having, and is asserted at the end.
           #3653 LC: query_stats_hourly/query_stats_daily are two of the frozen six now — LEFT
           HourlyRefreshPhaseOrder entirely, and EnsureContinuousAggregatesAsync actively strips any refresh
           policy off a frozen view every start, so this test's whole "converge a drifted policy" premise can
           no longer run against them at all (AddHourlyRefreshPolicySql(Hourly) throws before ever reaching
           Postgres). query_stats_interval_hourly/query_stats_interval_daily are still on the grid and still
           refreshing the same way the legacy pair used to, so they stand in as the example. */
        /* #10226: the query interval pair is frozen too, so the db-grain interval pair, still on the grid and refreshing,
           stands in. */
        const string Hourly = TimescaleSupport.QueryStatsDbIntervalHourlyView;
        const string Daily = TimescaleSupport.QueryStatsDbIntervalDailyView;

        /* This test MUTATES the shared fixture's shape (creating the hourly/daily CAGGs changes compose's tier
           routing), so it restores it: snapshot what already exists and drop only what it creates. */
        var preexistingCaggs = await ExistingCaggsAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            /* The settled baseline: everything created with the shipped values, so every policy matches and
               the count is what a healthy store reports. Held so step (4) can show the ensure UNDER-reporting
               by exactly one when a single policy is left stale. */
            var createLog = new CapturingTestLogger();
            var readyAll = await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, createLog, ct);
            Assert.True(readyAll > 0, $"the fixture did not build the aggregates; {createLog.Joined}");

            /* ---- (1) A policy as an OLDER BUILD left it: 3-day window, no initial_start. ---- */
            await ExecAsync(connection, $"SELECT remove_continuous_aggregate_policy('collect.{Hourly}', if_exists => true)", ct);
            await ExecAsync(connection,
                $"SELECT add_continuous_aggregate_policy('collect.{Hourly}', start_offset => INTERVAL '3 days', end_offset => INTERVAL '1 hour', schedule_interval => INTERVAL '1 hour', if_not_exists => true)", ct);

            /* Counted a SECOND way, on nothing but proc_name, before the view-keyed read is trusted. The
               view-keyed read and the shipped converge share a join, so a wrong join makes both of them find
               nothing and a bare Assert.NotNull below would report "no policy" for a store that has one. That
               is not hypothetical: the materialization-hypertable-only join shipped first and did exactly
               this, and this counter is what tells the two apart. */
            Assert.True(await RefreshPolicyCountAsync(connection, ct) > 0,
                "no continuous-aggregate refresh job exists at all — the fixture did not build the aggregates");

            var legacy = await RefreshPolicyStateAsync(connection, Hourly, ct);
            Assert.NotNull(legacy);
            Assert.Equal(TimeSpan.FromDays(3).TotalSeconds, legacy!.StartOffsetSeconds);

            /* MEASURED, not assumed: omitting initial_start is what leaves a job on finish-to-start
               scheduling, which is the mechanism by which the production store's hand-set offsets drifted. */
            Assert.False(legacy.FixedSchedule,
                "a policy created without initial_start is expected to be finish-to-start on this runtime");

            /* ---- (2) The CREATE statement alone cannot fix it, and NOT for the reason the sibling
                    converges taught. add_compression_policy and add_retention_policy skip an existing policy
                    quietly and return -1. add_continuous_aggregate_policy does that only when the window
                    MATCHES: against one whose window DIFFERS it RAISES. So the create path is not merely
                    unable to move a deployed store, it cannot even run before the converge has. ---- */
            var overlap = await Assert.ThrowsAsync<PostgresException>(
                async () => await ExecAsync(connection, TimescaleSupport.AddHourlyRefreshPolicySql(Hourly), ct));
            Assert.Equal("22023", overlap.SqlState);

            var afterCreate = await RefreshPolicyStateAsync(connection, Hourly, ct);
            Assert.Equal(TimeSpan.FromDays(3).TotalSeconds, afterCreate!.StartOffsetSeconds);
            Assert.False(afterCreate.FixedSchedule);

            /* ---- (3) THE ORDERING CONTRACT, functionally. Run in the wrong order the ensure meets that
                    raise, swallows it in its per-aggregate catch, and comes back one short — reporting the
                    aggregate as unready when only its refresh window was stale. Pinned as a COUNT rather than
                    a log substring so it fails on the behaviour and not on the wording. ---- */
            var wrongOrderLog = new CapturingTestLogger();
            Assert.Equal(readyAll - 1, await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, wrongOrderLog, ct));
            Assert.Contains(Hourly, wrongOrderLog.Joined, StringComparison.Ordinal);

            /* ---- (4) THE ASSERTION THE WHOLE CHANGE COMES DOWN TO: the deployed store converges. ---- */
            var convergeLog = new CapturingTestLogger();
            var converged = await TimescaleSupport.ConvergeContinuousAggregateRefreshAsync(connection, convergeLog, ct);
            Assert.True(converged >= 1,
                $"expected the 3-day finish-to-start policy on {Hourly} to be moved; {convergeLog.Joined}");

            var moved = await RefreshPolicyStateAsync(connection, Hourly, ct);
            Assert.NotNull(moved);
            Assert.Equal(TimescaleSupport.HourlyRefreshStartSpan.TotalSeconds, moved!.StartOffsetSeconds);
            Assert.True(moved.FixedSchedule,
                $"the converge must pin the schedule, or the phase drifts back to coincidence within hours; {convergeLog.Joined}");
            Assert.Equal(TimescaleSupport.RefreshPhaseMinutesFor(Hourly), moved.PhaseMinutes);

            /* end_offset must survive untouched — the converge writes start_offset with jsonb_set against the
               job's OWN config, so losing a sibling key here would mean it replaced the config wholesale. */
            Assert.Equal(TimeSpan.FromHours(1), moved.EndOffset);

            /* The rendered line names the view and the window it is on now, because that line IS the
               operator's evidence the store changed. A structured-logging placeholder/argument mismatch would
               render it wrong with no error anywhere — the one defect asserting on the return value cannot see. */
            Assert.Contains($"moved {Hourly}'s refresh policy to a {TimescaleSupport.HourlyRefreshStartOffset} window",
                convergeLog.Joined, StringComparison.Ordinal);

            /* ---- (5) And NOW the ensure is whole again — the shipped order, on the store state that
                    exposed the requirement. This is the assertion that would go red if the two calls in
                    DarlingWorker were ever swapped back. ---- */
            var rightOrderLog = new CapturingTestLogger();
            Assert.Equal(readyAll, await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, rightOrderLog, ct));

            /* ---- (6) Idempotent: a converged store finds nothing, so this never churns alter_job. ---- */
            Assert.Equal(0, await TimescaleSupport.ConvergeContinuousAggregateRefreshAsync(connection, null, ct));

            /* ---- (7) The CREATE path on a store with no policy yet: both halves from the start. ---- */
            await ExecAsync(connection, $"SELECT remove_continuous_aggregate_policy('collect.{Hourly}', if_exists => true)", ct);
            await ExecAsync(connection, TimescaleSupport.AddHourlyRefreshPolicySql(Hourly), ct);

            var fresh = await RefreshPolicyStateAsync(connection, Hourly, ct);
            Assert.NotNull(fresh);
            Assert.Equal(TimescaleSupport.HourlyRefreshStartSpan.TotalSeconds, fresh!.StartOffsetSeconds);
            Assert.True(fresh.FixedSchedule,
                "passing initial_start is expected to put the job on a fixed schedule; if it does not, the converge re-alters every hourly policy on every start");
            Assert.Equal(TimescaleSupport.RefreshPhaseMinutesFor(Hourly), fresh.PhaseMinutes);

            /* And therefore the converge is a no-op against a FRESH store too, not only a settled one. */
            Assert.Equal(0, await TimescaleSupport.ConvergeContinuousAggregateRefreshAsync(connection, null, ct));

            /* ---- (8) SCOPE: the DAILY tier keeps its 4-day window and its finish-to-start schedule. ---- */
            var daily = await RefreshPolicyStateAsync(connection, Daily, ct);
            Assert.NotNull(daily);
            Assert.Equal(TimescaleSupport.DailyRefreshStartSpan.TotalSeconds, daily!.StartOffsetSeconds);
            Assert.False(daily.FixedSchedule, "the daily tier is deliberately left on finish-to-start scheduling");

            /* Deliberately AFTER a converge has run and reported 0: "the daily policy is still on 4 days" is
               trivially true if the converge never looked at anything, so the check has to follow a pass that
               did look at the hourly policies and chose not to touch this one. */
            await ExecAsync(connection,
                $@"SELECT alter_job(j.job_id, config => jsonb_set(j.config, '{{start_offset}}', to_jsonb('3 days'::text)))
FROM timescaledb_information.jobs AS j
JOIN timescaledb_information.continuous_aggregates AS ca
  ON  (ca.view_schema = j.hypertable_schema AND ca.view_name = j.hypertable_name)
  OR  (ca.materialization_hypertable_schema = j.hypertable_schema AND ca.materialization_hypertable_name = j.hypertable_name)
WHERE j.proc_name = 'policy_refresh_continuous_aggregate'
AND   ca.view_schema = 'collect'
AND   ca.view_name = '{Daily}'", ct);

            Assert.Equal(TimeSpan.FromDays(3).TotalSeconds,
                (await RefreshPolicyStateAsync(connection, Daily, ct))!.StartOffsetSeconds);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await new LiveCleanupBatch(cleanup).DropContinuousAggregatesAsync(
                    (await ExistingCaggsAsync(cleanup, cleanupCt)).Except(preexistingCaggs, StringComparer.Ordinal), cleanupCt));
        }
    }

    /// <summary>One continuous aggregate's live refresh-policy state, read the same way
    /// <see cref="TimescaleSupport.ContinuousAggregateRefreshStateSql"/> reads it — by VIEW NAME, recovered
    /// through the materialization-hypertable join, never by job id.</summary>
    private sealed record RefreshPolicyState(double StartOffsetSeconds, bool FixedSchedule, int? PhaseMinutes, TimeSpan? EndOffset);

    /// <summary>How many continuous-aggregate refresh jobs the store has, keyed on nothing but
    /// <c>proc_name</c> — deliberately sharing no join with the read under test, so "the policy is missing"
    /// and "the read cannot find the policy" are distinguishable.</summary>
    private static async Task<long> RefreshPolicyCountAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "SELECT COUNT(*) FROM timescaledb_information.jobs WHERE proc_name = 'policy_refresh_continuous_aggregate'", connection);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<RefreshPolicyState?> RefreshPolicyStateAsync(
        NpgsqlConnection connection, string view, System.Threading.CancellationToken ct)
    {
        using var command = new NpgsqlCommand($@"
SELECT
    EXTRACT(EPOCH FROM (j.config->>'start_offset')::interval)::double precision,
    j.fixed_schedule,
    CASE
        WHEN j.initial_start IS NULL THEN NULL
        ELSE EXTRACT(MINUTE FROM j.initial_start AT TIME ZONE 'UTC')::int
    END,
    (j.config->>'end_offset')::interval
FROM timescaledb_information.jobs AS j
JOIN timescaledb_information.continuous_aggregates AS ca
  ON  (ca.view_schema = j.hypertable_schema AND ca.view_name = j.hypertable_name)
  OR  (ca.materialization_hypertable_schema = j.hypertable_schema AND ca.materialization_hypertable_name = j.hypertable_name)
WHERE j.proc_name = 'policy_refresh_continuous_aggregate'
AND   ca.view_schema = 'collect'
AND   ca.view_name = '{view}'", connection);

        using var reader = await command.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return null;
        }

        return new RefreshPolicyState(
            reader.GetDouble(0),
            !reader.IsDBNull(1) && reader.GetBoolean(1),
            reader.IsDBNull(2) ? null : reader.GetInt32(2),
            reader.IsDBNull(3) ? null : reader.GetFieldValue<TimeSpan>(3));
    }

    /* ---- #1778 live-test helpers: throwaway hypertables shaped like a collector table ---- */

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, System.Threading.CancellationToken ct)
    {
        using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task CreateTickTableAsync(NpgsqlConnection connection, string table, System.Threading.CancellationToken ct)
    {
        await ExecAsync(connection,
            $"CREATE TABLE collect.{table} (collection_time timestamp NOT NULL, server_id integer NOT NULL, value bigint)", ct);
        await ExecAsync(connection, TimescaleSupport.CreateHypertableSql($"collect.{table}", "collection_time"), ct);
        await ExecAsync(connection, TimescaleSupport.EnableCompressionSql($"collect.{table}"), ct);
    }

    /* DROP TABLE takes the hypertable, its chunks and its compression policy with it — and #1873 makes the
       removal verified, so a leftover tick table cannot masquerade as a clean teardown. */
    private static async Task DropTickTableAsync(NpgsqlConnection connection, string table, System.Threading.CancellationToken ct)
        => await new LiveCleanupBatch(connection).DropTableAsync(table, ct);

    private static async Task<TimeSpan?> ScheduleIntervalAsync(NpgsqlConnection connection, string table, System.Threading.CancellationToken ct)
    {
        using var command = new NpgsqlCommand($@"
SELECT schedule_interval
FROM timescaledb_information.jobs
WHERE hypertable_schema = 'collect' AND hypertable_name = '{table}'
AND   (proc_name LIKE '%compression%' OR proc_name LIKE '%columnstore%')", connection);
        return await command.ExecuteScalarAsync(ct) is TimeSpan interval ? interval : null;
    }

    /* The RETENTION policy's cadence on a table — the scope control for the compression converge. */
    private static async Task<TimeSpan?> RetentionScheduleIntervalAsync(NpgsqlConnection connection, string table, System.Threading.CancellationToken ct)
    {
        using var command = new NpgsqlCommand($@"
SELECT schedule_interval
FROM timescaledb_information.jobs
WHERE hypertable_schema = 'collect' AND hypertable_name = '{table}'
AND   proc_name = 'policy_retention'", connection);
        return await command.ExecuteScalarAsync(ct) is TimeSpan interval ? interval : null;
    }

    /* Runs the policy body NOW instead of waiting out its schedule. job_id is INTEGER (#1586). */
    /// <summary>
    /// Adds the PRODUCT's compression policy and immediately PARKS the job it creates, so the only thing that
    /// ever compresses these chunks is the test's own <see cref="RunPolicyAsync"/> call.
    ///
    /// <para><b>MUST be called before the table has any eligible chunk.</b> That is not tidiness, it is the
    /// half of this that closes the race. <c>add_compression_policy</c> creates the job SCHEDULED with no
    /// <c>initial_start</c>, and TimescaleDB launches it within a second or two — measured on 2.28.1: against a
    /// hypertable holding three eligible chunks, adding the policy and then doing nothing at all compressed all
    /// three inside six seconds, with <c>run_job</c> never called. Parking a job that has already launched does
    /// not recall the run in flight; adding the policy while there is nothing to compress does, because that
    /// run finds an empty chunk list and the park stops every run after it.</para>
    ///
    /// <para><b>What that background run did to these tests.</b> It has no <c>lock_timeout</c> (the default is
    /// wait-forever), so in the isolation test it queued behind the ACCESS EXCLUSIVE lock the test takes on the
    /// middle chunk, and compressed that chunk the instant the test rolled the blocker back — landing directly
    /// on the assertions. CI caught it twice, in both of its arms: <c>Expected 2 / Actual 3</c> when the
    /// background run beat the first assertion, and <c>Expected 1 / Actual 0</c> when the chunk flipped BETWEEN
    /// the two reads, so neither count saw it. Same cause, two unrecognizably different failures, on a test
    /// whose subject was never involved.</para>
    ///
    /// <para><b>Why it hid so well.</b> Whether the job launches at all depends on a free background-worker
    /// slot, and this repo's <c>pg-runtime</c> sets <c>timescaledb.max_background_workers = 16</c> against
    /// PostgreSQL's <c>max_worker_processes = 8</c> — so launches routinely fail outright ("failed to start a
    /// background worker" in the server log) and the race simply does not happen. Twenty consecutive local runs
    /// passed for that reason alone; raising <c>max_worker_processes</c> on the same rig made the background
    /// run fire every time. The suite was not immune, it was under-resourced.</para>
    ///
    /// <para>The idiom is already in this file — the #1760 stuck-sentinel probe parks its job "so it cannot run
    /// mid-assertion" — and is the same lever <c>PayloadDimensionLiveTests.EnsureAggregatesWithoutPoliciesAsync</c>
    /// pulls against the identical #1788 behaviour on the aggregate side. <c>run_job</c> still executes a parked
    /// job, verified live, so the deterministic foreground path these tests are built on is unaffected.</para>
    /// </summary>
    private static async Task AddCompressionPolicyParkedAsync(NpgsqlConnection connection, string table, System.Threading.CancellationToken ct)
    {
        /* Create and park in ONE transaction (#1888), the same lever the product pulls for retention
           policies (#1705, EnsureRetentionPoliciesAsync): "the only way to never expose an armed job is to
           keep the bgw_job row invisible until it already reads scheduled = false — the scheduler is a
           separate backend and cannot see an uncommitted row."

           As two autocommit statements this left a real window. add_compression_policy creates the job
           SCHEDULED and TimescaleDB launches it within a second or two (#1788), so the scheduler could take
           it between the create and the park — and parking a job that has ALREADY launched does not recall
           the run in flight (#1874). The launched run then evaluates its body when it gets a worker, which
           under full-suite load is late enough that the test's rows have landed, so it compresses chunks the
           test is about to count and the deterministic run_job below is no longer the only thing that
           compressed. That is why these tests passed alone and in their own class but failed in the full
           suite once #1888 gave the scheduler enough workers to launch reliably: more parallel load widens
           the launch-to-execute gap, and more slots make the launch itself certain. */
        await using var tx = await connection.BeginTransactionAsync(ct);

        using (var create = new NpgsqlCommand(TimescaleSupport.AddCompressionPolicySql($"collect.{table}"), connection, tx))
        {
            await create.ExecuteNonQueryAsync(ct);
        }

        /* Same job-lookup predicate as RunPolicyAsync, including the 2.18+ columnstore rename. The
           uncommitted job row is visible to THIS session, so the park lands on it before anyone else can
           see it armed. */
        using (var park = new NpgsqlCommand($@"
SELECT alter_job(job_id, scheduled => false, next_start => 'infinity'::timestamptz)
FROM timescaledb_information.jobs
WHERE hypertable_schema = 'collect' AND hypertable_name = '{table}'
AND   (proc_name LIKE '%compression%' OR proc_name LIKE '%columnstore%')", connection, tx))
        {
            await park.ExecuteNonQueryAsync(ct);
        }

        await tx.CommitAsync(ct);
    }

    private static async Task RunPolicyAsync(NpgsqlConnection connection, string table, System.Threading.CancellationToken ct)
    {
        int jobId;
        using (var probe = new NpgsqlCommand($@"
SELECT job_id
FROM timescaledb_information.jobs
WHERE hypertable_schema = 'collect' AND hypertable_name = '{table}'
AND   (proc_name LIKE '%compression%' OR proc_name LIKE '%columnstore%')", connection))
        {
            jobId = Convert.ToInt32((await probe.ExecuteScalarAsync(ct))!, CultureInfo.InvariantCulture);
        }

        using var run = new NpgsqlCommand("CALL run_job($1::integer)", connection);
        run.Parameters.AddWithValue(jobId);
        await run.ExecuteNonQueryAsync(ct);
    }

    private static async Task<int> ChunkCountAsync(NpgsqlConnection connection, string table, bool compressed, System.Threading.CancellationToken ct)
    {
        using var command = new NpgsqlCommand($@"
SELECT COUNT(*)
FROM timescaledb_information.chunks
WHERE hypertable_schema = 'collect'
AND   hypertable_name = '{table}'
AND   is_compressed = {(compressed ? "true" : "false")}", connection);
        return Convert.ToInt32((await command.ExecuteScalarAsync(ct))!, CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// #1705: EXECUTES the retention policies instead of string-matching the SQL. The bug this replaces shipped
    /// precisely because the only pin asserted the generated string contained <c>scheduled =&gt; false</c> — an
    /// argument <c>add_retention_policy</c> has never had — so the pin passed while the statement failed 42883 on
    /// every store and the per-policy catch downgraded it to a warning. Nothing that reads a string can catch
    /// that; only running it can. Asserts every policy is created (not swallowed), lands in
    /// <c>timescaledb_information.jobs</c>, and is created PAUSED so #1680's guarantee still holds.
    /// </summary>
    [Fact]
    public async Task EndToEnd_RetentionPoliciesActuallyApply_AndAreCreatedPaused_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live retention test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");
        Assert.Equal(TimescaleSupport.ConvertedTables.Count, await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct));
        /* #3949: collection_log is OUTSIDE CollectorCatalog (see EnsureCollectionLogHypertableAsync's own
           test above), and the off-grid collection_health_hourly aggregate this test's RetentionPolicyCount
           counts on is built FROM it. The shipped order (DarlingWorker's s_storeObjectConvergence) always
           runs this before EnsureContinuousAggregatesAsync; this test must too, or "all 21 applied" depends
           on some OTHER live-postgres class having already converted collection_log first — a run-order
           flake caught live: collection_health_hourly's CREATE failed 0A000 invalid continuous aggregate
           view when this test ran before anything else on the shared store had done the conversion. */
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct),
            "EnsureCollectionLogHypertableAsync is expected to convert (or no-op on) collection_log once the extension is enabled");

        /* This test MUTATES the shared fixture's shape, so it restores it. Creating the hourly CAGGs changes
           compose's tier routing (RunComposedPanel_OldWindow_AgainstPlainPostgres_RunsCleanOnRaw asserts a
           10-day window lands on RAW, which only holds while no rollup exists), and leaving an ARMED raw
           retention policy behind could drop chunks another live test planted. Snapshot what already exists,
           and drop only what this test creates. */
        var preexistingCaggs = await ExistingCaggsAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            /* Retention targets the hourly CAGGs as well as the raw tables, so the aggregates must exist first —
               the same ordering EnsureRetentionPoliciesAsync documents. */
            /* #2818: capture, don't discard. Every failure inside EnsureRetentionPoliciesAsync lands in a
               per-relation catch that logs a warning and moves on — the right behaviour for the service, but
               with a null logger the only surviving evidence is the count, and "expected 17, got 0" cannot be
               triaged (that exact failure was written off as a flake once already). Same repair as #1564's
               purge E2Es: pass the capturing logger and fold Joined into every count assertion, so the next
               failure names the actual Postgres error in the CI log. */
            var retentionLog = new CapturingTestLogger();
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, retentionLog, ct);

            /* THE assertion: every policy applied. A 42883 would be caught per-policy and counted as 0. InPlace is
               the count this method returned as a bare int before #3812 replaced it with the whole tally. */
            var applied = (await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, retentionLog, ct)).InPlace;
            Assert.True(applied == RetentionPolicyCount,
                $"expected all {RetentionPolicyCount} retention policies to apply, got {applied} — a swallowed error means the policy SQL is invalid on this TimescaleDB; {retentionLog.Joined}");

            /* Idempotent: the second pass hits if_not_exists (job_id -1) and must not throw on alter_job(-1).
               Fresh logger — CapturingTestLogger has no reset, and EnsureRetentionPoliciesAsync always logs an
               Information summary even on success, so reusing retentionLog would bury this pass's own evidence
               under the first pass's already-explained noise (review finding on #2887). */
            var reapplyLog = new CapturingTestLogger();
            var reapplied = (await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, reapplyLog, ct)).InPlace;
            Assert.True(reapplied == RetentionPolicyCount,
                $"the idempotent second pass should count all {RetentionPolicyCount} policies, got {reapplied}; {reapplyLog.Joined}");

            using var job = new NpgsqlCommand(@"
SELECT COUNT(*)
FROM timescaledb_information.jobs
WHERE proc_name = 'policy_retention'
AND   hypertable_schema = 'collect'", connection);
            var jobs = (long)(await job.ExecuteScalarAsync(ct))!;
            Assert.True(jobs >= RetentionPolicyCount,
                $"expected at least {RetentionPolicyCount} policy_retention jobs on collect.*, found {jobs}");

            /* Created PAUSED (#1680). The invariant that holds whether or not the safety check armed a policy:
               none may be ARMED while its source still holds rows its coverage tier does not cover. An
               un-paused creation is exactly what would violate it. */
            using var unsafeArmed = new NpgsqlCommand(@"
SELECT COUNT(*)
FROM timescaledb_information.jobs AS j
WHERE j.proc_name = 'policy_retention'
AND   j.hypertable_schema = 'collect'
AND   j.scheduled
AND   j.hypertable_name = 'query_stats'
AND   (SELECT min(collection_time) FROM collect.query_stats) IS NOT NULL
AND   ((SELECT min(bucket) FROM collect.query_stats_hourly) IS NULL
       OR (SELECT min(bucket) FROM collect.query_stats_hourly) > (SELECT min(collection_time) FROM collect.query_stats))", connection);
            var bad = (long)(await unsafeArmed.ExecuteScalarAsync(ct))!;
            Assert.True(bad == 0, "a retention policy is ARMED while its coverage tier does not cover everything the source holds — creation was not paused");

            bodySucceeded = true;
        }
        finally
        {
            /* Retention policies first (they reference the relations), then only the CAGGs this test created —
               DROP ... CASCADE takes each aggregate's own policy with it.

               Every removal is VERIFIED (#1873), and this is the site with the most to verify: unlike its
               sibling in PayloadDimensionLiveTests, this test calls EnsureContinuousAggregatesAsync DIRECTLY,
               so the refresh policies it attaches are still armed and still firing immediately (#1788) while
               the drops below run. DropContinuousAggregatesAsync takes each policy off before dropping its
               aggregate, which bounds the collision to the one refresh already executing; the retry then
               outlasts that. Left as it was, this finally raced an active scheduler and reported success
               either way.

               On a FRESH connection since #1896: this is also the heaviest teardown in the class — sixteen
               retention policies and up to fourteen aggregates — so it is the one with the most to lose from
               running on a session the body's failure may have closed, where every statement after the first
               would be abandoned. */
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                var batch = new LiveCleanupBatch(cleanup);

                foreach (var relation in RetentionRelations)
                {
                    await batch.RemoveRetentionPolicyAsync(relation, cleanupCt);
                }

                await batch.DropContinuousAggregatesAsync(
                    (await ExistingCaggsAsync(cleanup, cleanupCt)).Except(preexistingCaggs, StringComparer.Ordinal), cleanupCt);
            });
        }
    }

    /// <summary>
    /// #1937's upgrade half, measured rather than assumed: <c>add_retention_policy(if_not_exists)</c> leaves an
    /// existing policy's <c>drop_after</c> alone, so a horizon change would reach fresh installs only — the
    /// sweep must CONVERGE existing policies onto the constants, and the convergence must not touch anything
    /// else about the job. Both scheduled states are proven here: a policy demoted to the old 21-day horizon
    /// while HELD comes back at 90 still held, and one demoted while ARMED comes back at 90 still armed with
    /// its <c>next_start</c> unmoved — converging a horizon must never trigger an immediate purge (#1680's
    /// never-expose-an-armed-window discipline, held through an update rather than only at creation).
    ///
    /// <para>The <c>next_start</c> half is asserted through <see cref="AssertConvergenceLeftNextStartAlone"/>
    /// rather than as raw equality, because the policy under test is deliberately ARMED and an armed
    /// TimescaleDB job is one its background scheduler may run at any moment — see that helper for the two
    /// events being separated and for what the separation cannot see (#2937).</para>
    ///
    /// <para>The settled third sweep additionally asserts the convergence reported moving NOTHING, because
    /// that is the only observable difference between the no-op the <c>IS DISTINCT FROM</c> guard promises and
    /// a redundant re-apply of every horizon - see <see cref="HorizonMovesReported"/>.</para>
    /// </summary>
    [Fact]
    public async Task EnsureRetentionPolicies_ConvergesAnOldHorizon_PreservingScheduledStateAndNextStart_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live convergence test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");
        Assert.Equal(TimescaleSupport.ConvertedTables.Count, await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct));
        /* #3949: same ordering requirement as the EndToEnd retention test above - collection_log must be a
           hypertable before EnsureContinuousAggregatesAsync builds the off-grid collection_health_hourly
           aggregate RetentionPolicyCount counts on, or this test's "all 21 applied" depends on run order
           across the whole live-postgres collection instead of on its own setup. */
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct),
            "EnsureCollectionLogHypertableAsync is expected to convert (or no-op on) collection_log once the extension is enabled");

        var preexistingCaggs = await ExistingCaggsAsync(connection, ct);

        const string HeldRelation = "query_stats";
        const string ArmedRelation = "procedure_stats_hourly";

        var bodySucceeded = false;
        try
        {
            /* One query_stats row 30 days back keeps that relation's coverage SHORT for the whole test: it is
               outside the hourly CAGG's 3-day refresh window, so even the policies' immediate first fire
               (#1788) cannot materialize it, and the #1909 gate keeps HOLDING the policy on every sweep. That
               makes held-ness the gate's own genuine verdict rather than test-forced state — on an empty
               relation the gate legitimately ARMS (nothing to protect), which is exactly what the
               procedure_stats side demonstrates. */
            using (var seed = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count)
VALUES (1, $1, 9137, 'converge-1937', 'TestDb', decode(md5('converge'), 'hex'), decode(md5('h'), 'hex'), 1, 1, 1)", connection))
            {
                seed.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-30), DateTimeKind.Unspecified));
                await seed.ExecuteNonQueryAsync(ct);
            }

            /* #2818: the nightly's one "expected 17, got 0" on this exact line was untriageable because every
               per-relation warning went to a null logger. Capture instead, and carry the evidence in the
               assertion message — see the EndToEnd test above for the full reasoning. A FRESH logger per pass
               below: this fixture keeps query_stats HELD for the whole test (see the comment above), so every
               pass logs a benign "... HELD PAUSED ..." warning for it plus EnsureRetentionPoliciesAsync's own
               Information summary — sharing one CapturingTestLogger (which has no reset) would bury whichever
               pass actually fails under the earlier passes' expected noise (review finding on #2887). */
            var createLog = new CapturingTestLogger();
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, createLog, ct);
            var created17 = (await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, createLog, ct)).InPlace;
            Assert.True(created17 == RetentionPolicyCount,
                $"the creation pass should apply all {RetentionPolicyCount} retention policies, got {created17}; {createLog.Joined}");

            /* The gate's own verdicts, asserted as preconditions: short coverage holds, empty coverage arms. */
            var created = new
            {
                Held = await PolicyStateAsync(connection, HeldRelation, ct),
                Armed = await PolicyStateAsync(connection, ArmedRelation, ct),
            };
            Assert.False(created.Held.Scheduled, "short coverage must HOLD the policy at creation");
            Assert.True(created.Armed.Scheduled, "empty coverage must ARM the policy at creation");

            /* Demote both to the pre-#1937 horizon, exactly as an upgraded store presents them. The armed one
               gets a far-future next_start, so it cannot fire a real purge while the test runs — and that
               pushed-out next_start is precisely what must survive the convergence unmoved. */
            await DemoteHorizonAsync(connection, HeldRelation, "21 days", ct);
            await DemoteHorizonAsync(connection, ArmedRelation, "21 days", ct);
            using (var push = new NpgsqlCommand(@"
SELECT alter_job(j.job_id, next_start => now() + interval '1 hour')
FROM timescaledb_information.jobs AS j
WHERE j.proc_name = 'policy_retention'
AND   j.hypertable_schema = 'collect'
AND   j.hypertable_name = '" + ArmedRelation + "'", connection))
            {
                await push.ExecuteNonQueryAsync(ct);
            }

            var before = new
            {
                Held = await PolicyStateAsync(connection, HeldRelation, ct),
                Armed = await PolicyStateAsync(connection, ArmedRelation, ct),
            };
            Assert.Equal(("21 days", false), (before.Held.DropAfter, before.Held.Scheduled));
            Assert.Equal(("21 days", true), (before.Armed.DropAfter, before.Armed.Scheduled));

            /* THE measured claim: the sweep converges both onto the constant, preserving everything else.
               Fresh logger — see the fixture-level #2818 comment above. */
            var convergeLog = new CapturingTestLogger();
            var converged = (await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, convergeLog, ct)).InPlace;
            Assert.True(converged == RetentionPolicyCount,
                $"the convergence pass should count all {RetentionPolicyCount} policies, got {converged}; {convergeLog.Joined}");

            /* ... and it reports moving exactly the two horizons that drifted, read off the LOG rather than
               the catalog. This is the POSITIVE CONTROL for the settled sweep's zero further down: a reading
               that matched nothing would make that zero a claim about nothing, so the same reading has to fire
               here, on the pass that really does move something. */
            var convergeMoves = HorizonMovesReported(convergeLog);
            Assert.True(convergeMoves == 2,
                $"the convergence pass should report moving exactly the two demoted horizons, got {convergeMoves}; {convergeLog.Joined}");
            Assert.Contains($"Retention policy for {HeldRelation} moved to a 4 days horizon", convergeLog.Joined, StringComparison.Ordinal);
            Assert.Contains($"Retention policy for {ArmedRelation} moved to a 90 days horizon", convergeLog.Joined, StringComparison.Ordinal);

            var after = new
            {
                Held = await PolicyStateAsync(connection, HeldRelation, ct),
                Armed = await PolicyStateAsync(connection, ArmedRelation, ct),
            };
            /* Each relation converges to ITS OWN constant: the raw table to 4 days, the hourly CAGG to
               #1937's 90 - the sweep reads the horizon per policy from RetentionPolicies, not one number. */
            Assert.Equal("4 days", after.Held.DropAfter);
            Assert.False(after.Held.Scheduled, "a HELD policy must stay held across a horizon convergence");
            Assert.Equal("90 days", after.Armed.DropAfter);
            Assert.True(after.Armed.Scheduled, "an ARMED policy must stay armed across a horizon convergence");
            AssertConvergenceLeftNextStartAlone(before.Armed, after.Armed, "the convergence sweep");

            /* Idempotence: a third sweep finds nothing distinct from the constants and moves nothing.
               Fresh logger — see the fixture-level #2818 comment above. */
            var settledLog = new CapturingTestLogger();
            var settled17 = (await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, settledLog, ct)).InPlace;
            Assert.True(settled17 == RetentionPolicyCount,
                $"the idempotent third sweep should count all {RetentionPolicyCount} policies, got {settled17}; {settledLog.Joined}");

            /* THE guard's claim, and the one thing the state reads below cannot see. Every value they compare
               is identical whether this sweep was a no-op or re-applied all 17 horizons on top of themselves,
               because a returned row is the convergence's ONLY effect beyond the horizon itself - it is what
               increments the sweep's converged count and logs the per-relation line. So idempotence has to be
               asserted as "moved nothing", not as "ended up the same".

               Measured with the IS DISTINCT FROM guard deleted from ConvergeRetentionHorizonSql, on
               TimescaleDB 2.29.2 / PostgreSQL 17.11: the statement then returns a row for all 17 relations on
               EVERY start, a fresh store's first one included, and this is the only assertion in the test that
               notices - state, counts and next_start all still match. An operator would be told 17 tiers had
               just been migrated off an earlier default when none had, on every restart, forever. #1958's
               defect class exactly: a log line that did not survive being checked. */
            var settledMoves = HorizonMovesReported(settledLog);
            Assert.True(settledMoves == 0,
                $"the settled sweep must report moving NO horizon - the IS DISTINCT FROM guard makes the convergence a no-op once every policy is on its constant - got {settledMoves}; {settledLog.Joined}");
            var settled = await PolicyStateAsync(connection, ArmedRelation, ct);
            Assert.Equal(("90 days", true), (settled.DropAfter, settled.Scheduled));
            AssertConvergenceLeftNextStartAlone(after.Armed, settled, "the idempotent third sweep");
            Assert.Equal("4 days", (await PolicyStateAsync(connection, HeldRelation, ct)).DropAfter);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                var batch = new LiveCleanupBatch(cleanup);

                foreach (var relation in RetentionRelations)
                {
                    await batch.RemoveRetentionPolicyAsync(relation, cleanupCt);
                }

                await batch.DropContinuousAggregatesAsync(
                    (await ExistingCaggsAsync(cleanup, cleanupCt)).Except(preexistingCaggs, StringComparer.Ordinal), cleanupCt);

                using var unseed = new NpgsqlCommand(
                    "DELETE FROM collect.query_stats WHERE server_name = 'converge-1937'", cleanup);
                await unseed.ExecuteNonQueryAsync(cleanupCt);
            });
        }
    }

    /// <summary>
    /// How many relations a sweep REPORTED moving onto a new horizon, counted off the captured log rather than
    /// out of the catalog. <c>ConvergeRetentionHorizonSql</c> ends in an <c>IS DISTINCT FROM</c> comparison
    /// whose entire purpose is to return NO row for a policy already sitting on its constant, and a returned
    /// row is the only thing that statement does beyond the horizon itself: it is what increments
    /// <see cref="TimescaleSupport.EnsureRetentionPoliciesAsync"/>'s converged count and logs one line per
    /// relation. The resulting job state therefore cannot tell a no-op from a redundant re-apply of the value
    /// already there - the log is the only place that difference exists at all.
    ///
    /// <para>Counted by phrase, and the phrase is deliberately a fragment: the sweep's own end-of-run summary
    /// says "moved ONTO a new horizon", so it cannot be miscounted here. The fragment is pinned in BOTH
    /// directions by the two callers - the convergence pass requires a positive count AND the exact
    /// per-relation text, so a reword that stopped matching fails loudly there rather than quietly turning the
    /// settled pass's expected zero into a tautology.</para>
    /// </summary>
    private static int HorizonMovesReported(CapturingTestLogger log)
    {
        const string Moved = "moved to a";

        var captured = log.Joined;
        var reported = 0;
        for (var at = captured.IndexOf(Moved, StringComparison.Ordinal); at >= 0;
             at = captured.IndexOf(Moved, at + Moved.Length, StringComparison.Ordinal))
        {
            reported++;
        }

        return reported;
    }

    /// <summary>Sets a retention policy's <c>drop_after</c> directly, standing in for a store created under an
    /// older default. Named <c>config</c> only, like the convergence itself, so the demotion cannot arm.</summary>
    private static async Task DemoteHorizonAsync(NpgsqlConnection connection, string relation, string horizon, System.Threading.CancellationToken ct)
    {
        using var demote = new NpgsqlCommand(@"
SELECT alter_job(j.job_id, config => jsonb_set(j.config, '{drop_after}', to_jsonb($1::text)))
FROM timescaledb_information.jobs AS j
WHERE j.proc_name = 'policy_retention'
AND   j.hypertable_schema = 'collect'
AND   j.hypertable_name = '" + relation + "'", connection);
        demote.Parameters.AddWithValue(horizon);
        await demote.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One policy's observable state: the horizon it would drop at, whether it is armed, when it
    /// would next run, and — since #2937 — the scheduler's own run bookkeeping for the same job, which is what
    /// makes a <c>next_start</c> that moved attributable. See
    /// <see cref="AssertConvergenceLeftNextStartAlone"/>.</summary>
    private sealed record RetentionPolicyState(
        string DropAfter,
        bool Scheduled,
        DateTime? NextStart,
        long Runs,
        DateTime? LastRunStartedAt,
        string? JobStatus);

    private static async Task<RetentionPolicyState> PolicyStateAsync(
        NpgsqlConnection connection, string relation, System.Threading.CancellationToken ct)
    {
        /* Joined on job_id, NEVER on the hypertable name: timescaledb_information.jobs resolves a continuous
           aggregate's policy to the USER VIEW (collect.procedure_stats_hourly, via
           COALESCE(ca.user_view_schema, ...)), while job_stats reports the same job against the internal
           materialization hypertable (_timescaledb_internal._materialized_hypertable_N). Measured on 2.29.2 -
           filtering job_stats by this relation name matches nothing, which would read as "never run" and make
           the gate below permanently blind. */
        using var read = new NpgsqlCommand(@"
SELECT j.config->>'drop_after', j.scheduled, j.next_start,
       coalesce(s.total_runs, 0), s.last_run_started_at, s.job_status
FROM timescaledb_information.jobs AS j
LEFT JOIN timescaledb_information.job_stats AS s
  ON s.job_id = j.job_id
WHERE j.proc_name = 'policy_retention'
AND   j.hypertable_schema = 'collect'
AND   j.hypertable_name = '" + relation + "'", connection) { CommandTimeout = PolicyReadTimeoutSeconds };
        using var reader = await read.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), $"no policy_retention job found for collect.{relation}");

        /* next_start is NULL for a HELD job - a paused policy has no next run (the same sentinel family as
           job_stats' -infinity). */
        return new RetentionPolicyState(
            reader.GetString(0),
            reader.GetBoolean(1),
            await reader.IsDBNullAsync(2, ct) ? null : reader.GetDateTime(2),
            reader.GetInt64(3),
            await reader.IsDBNullAsync(4, ct) ? null : reader.GetDateTime(4),
            await reader.IsDBNullAsync(5, ct) ? null : reader.GetString(5));
    }

    /// <summary>Catalog read against the live fixture, explicit rather than on Npgsql's undocumented 30-second
    /// default (#2874).</summary>
    private const int PolicyReadTimeoutSeconds = 30;

    /// <summary>
    /// The <c>next_start</c>-unmoved claim, stated so that TimescaleDB's background scheduler cannot decide it
    /// either way (#2937). The policy under test is deliberately ARMED — that is the state #1680 cares about —
    /// and an armed job is one the scheduler may run at any moment, after which <c>next_start</c> LEGITIMATELY
    /// advances. Raw equality conflated that with the defect this test exists for, so it went red on healthy
    /// behaviour at whatever rate the sweep overlapped the job's schedule; three earlier flakes in this family
    /// (#1889, #2143, #2818) were all a live test racing the same scheduler.
    ///
    /// <para><b>The two events, and what separates them.</b> Measured on TimescaleDB 2.29.2 / PostgreSQL 17:
    /// none of the sweep's own statements touch <c>next_start</c> — not <c>alter_job(config =&gt; ...)</c> (the
    /// convergence), not <c>alter_job(scheduled =&gt; true)</c> on an already-armed job, not a hold followed by
    /// a re-arm. A scheduler RUN is the only thing that moves it, and a run is independently visible in the
    /// same catalog row: <c>total_runs</c> increments when the run STARTS, leaving <c>next_start</c> at the
    /// <c>-infinity</c> in-progress sentinel with <c>job_status = 'Running'</c>, and completion sets
    /// <c>next_start = last_successful_finish + schedule_interval</c> — ~24 hours out for a retention policy,
    /// which is the exact value the CI failure reported.</para>
    ///
    /// <para>So <b>no run and <c>next_start</c> moved is a defect</b>, and stays a hard failure asserted as
    /// the same equality it always was: that is the branch a convergence which re-arms or re-times the policy
    /// lands in. A run HAVING happened is the scheduler's own entitlement, and what still has to hold there is
    /// that the resulting value is one a run produces — the in-progress sentinel, or a next run strictly later
    /// than the run that explains it — rather than an immediate-purge window.</para>
    ///
    /// <para><b>What this cannot see</b>, named rather than papered over: a sweep that both re-timed the policy
    /// AND had a scheduler run land in the same window takes the second branch and passes, because the pre-run
    /// value is gone by then and nothing in the catalog attributes a run to a cause. The strict branch is where
    /// the claim lives; the tolerant branch only declines to blame the sweep for what the scheduler is
    /// documented to do.</para>
    /// </summary>
    private static void AssertConvergenceLeftNextStartAlone(
        RetentionPolicyState before, RetentionPolicyState after, string sweep)
    {
        /* The evidence travels WITH the assertion - a bare "values differ" on this line was untriageable, and
           #2818 was filed about exactly that on this test. */
        var evidence =
            $"next_start {Stamp(before.NextStart)} -> {Stamp(after.NextStart)}, "
            + $"total_runs {before.Runs} -> {after.Runs}, "
            + $"last_run_started_at {Stamp(before.LastRunStartedAt)} -> {Stamp(after.LastRunStartedAt)}, "
            + $"job_status {before.JobStatus ?? "(null)"} -> {after.JobStatus ?? "(null)"}";

        if (after.Runs == before.Runs && !RunInFlight(before))
        {
            /* No run intervened, so the sweep is the ONLY thing that could have moved next_start. */
            Assert.True(after.NextStart == before.NextStart,
                $"{sweep} moved an ARMED policy's next_start with no scheduler run to account for it - "
                + $"converging a horizon must never re-time or re-arm the job (#1680); {evidence}");
            return;
        }

        /* Either a new run started (total_runs increments at run START, not at completion) or one that was
           ALREADY in flight at the earlier observation has since finished - and a completion moves next_start
           with the run count static, so it has to reach this branch too or it would read as a sweep. */
        Assert.True(after.Scheduled, $"a scheduler run must not leave the policy held; {evidence}");

        if (RunInFlight(after))
        {
            /* Still executing. next_start is the -infinity sentinel, which Npgsql surfaces as
               DateTime.MinValue; pin that rather than accepting whatever is there. */
            Assert.True(after.NextStart == DateTime.MinValue,
                $"a run in progress must leave next_start at the -infinity in-progress sentinel; {evidence}");
            return;
        }

        Assert.True(after.LastRunStartedAt is not null && after.NextStart > after.LastRunStartedAt,
            $"{sweep} left an ARMED policy's next run at or before the run that supposedly explains it, "
            + $"which is an immediate-purge window and not a scheduled one (#1680); {evidence}");

        static string Stamp(DateTime? value) => value?.ToString("O", CultureInfo.InvariantCulture) ?? "(null)";

        /* A run TimescaleDB has started and not finished. job_status is the view's own word for it; the
           -infinity next_start is the same state read off the row, kept as a second tell because it is the
           value the assertions above actually compare and Npgsql surfaces it as DateTime.MinValue. */
        static bool RunInFlight(RetentionPolicyState state)
            => string.Equals(state.JobStatus, "Running", StringComparison.Ordinal)
            || state.NextStart == DateTime.MinValue;
    }

    /// <summary>The continuous aggregates present in <c>collect</c> right now, so the retention test can drop
    /// exactly the ones it created and leave a pre-existing store's shape alone.</summary>
    private static async Task<string[]> ExistingCaggsAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "SELECT view_name FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect'", connection);
        using var reader = await command.ExecuteReaderAsync(ct);
        var names = new System.Collections.Generic.List<string>();
        while (await reader.ReadAsync(ct))
        {
            names.Add(reader.GetString(0));
        }

        return names.ToArray();
    }


    /// <summary>
    /// The relations EnsureRetentionPoliciesAsync attaches policies to, for teardown: the three raw tables,
    /// the four hourly CAGGs, and the seven baseline aggregates (#1757; nine until #2007). The last group is DERIVED from the
    /// product's own list rather than restated, so adding a baseline aggregate cannot leave an armed retention
    /// policy behind on this shared fixture.
    /// </summary>
    private static readonly string[] RetentionRelations = new[]
    {
        "query_stats", "procedure_stats", "query_store_stats",
        "query_stats_hourly", "procedure_stats_hourly", "query_store_stats_hourly", "query_stats_db_hourly",
        /* The corrected Query Store tier (#1849): the interval-grain dedup layer on its own short horizon,
           and the corrected hourly on the standard 21-day one. The corrected DAILY is kept indefinitely like
           every other daily, so it carries no policy and must not appear here — and neither does #1869's
           day-grain daily beside it, for the same reason. Its interval-grain DAILY source does, on its own
           slightly longer horizon: it has to outlive the hourly dedup layer whose purge waits on it. */
        TimescaleSupport.QueryStoreStatsIntervalHourlyView,
        TimescaleSupport.QueryStoreStatsCorrectedHourlyView,
        TimescaleSupport.QueryStoreStatsIntervalDailyView,
    }
    /* The three interval-honest hourly successors (#3653, Q12) carry the hourly tier's 90-day policy like the
       legacies they supersede, and are DERIVED from the supersession registry so a fourth pair cannot leave an
       armed policy behind on the shared fixture. 20 relations since Q12 (17 before). */
    .Concat(TimescaleSupport.SupersededHourlyRollups.Select(s => s.Successor))
    /* #5329: the two io hourlies carry the leaf rule's 90-day policy too (Coverage = themselves): 23 relations. */
    .Concat(new[] { TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
    .Concat(TimescaleSupport.BaselineAggregates.Select(a => a.View))
    /* #3893: the off-grid fleet collection-health rollup carries its own 8-day leaf policy. 21 relations. */
    .Concat(TimescaleSupport.OffGridAggregates.Select(a => a.View))
    /* #8549: the oldest-run rollup under the Job History note is off-grid too but carries NO retention policy: DarlingRetention purges it
       with job_history at that table's own (configurable) horizon, so it is not in RetentionPolicies. 25 relations before it, 24 policies. */
    .Where(view => view != TimescaleSupport.JobHistoryOldestDailyView)
    /* #10226: the io dailies are off-grid and, like the interval dailies they stand for, kept indefinitely: no retention policy. */
    .Where(view => view != TimescaleSupport.QueryStatsIoDailyView && view != TimescaleSupport.ProcedureStatsIoDailyView)
    /* #10226: the interval hourlies' sample-count children are frozen with their parents (FrozenRollupAggregates, not the
       off-grid list) and keep their parents' retention policy. */
    .Concat(IntervalHourlySampleCounts.Pairs.Select(p => p.Child))
    .ToArray();

    /// <summary>The policy set EnsureRetentionPoliciesAsync attaches, derived so the two cannot drift.</summary>
    private static readonly int RetentionPolicyCount = RetentionRelations.Length;

    [Fact]
    public async Task CompressionJobSelfHeal_DetectionQueryValid_AndRearmSucceeds_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live compression self-heal test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");
        Assert.Equal(TimescaleSupport.ConvertedTables.Count, await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct));
        Assert.Equal(TimescaleSupport.HypertableTables.Count, await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct));

        /* Pick one real compression policy job (on wait_stats). */
        long jobId;
        using (var find = new NpgsqlCommand(@"
SELECT j.job_id
FROM timescaledb_information.jobs AS j
WHERE j.hypertable_name = 'wait_stats'
  AND (j.proc_name LIKE '%compression%' OR j.proc_name LIKE '%columnstore%')
ORDER BY j.job_id
LIMIT 1", connection))
        {
            var result = await find.ExecuteScalarAsync(ct);
            Assert.NotNull(result);
            jobId = Convert.ToInt64(result, System.Globalization.CultureInfo.InvariantCulture);
        }

        /* (1) The detection query is valid SQL against the REAL timescaledb_information job_stats/jobs views
           (including the `next_start = '-infinity'::timestamptz` comparison), and a healthy compression job is
           NOT flagged — no false alarm. This is the full ReadStuckPolicyJobsAsync path against the live
           schema.

           A just-added compression policy job can momentarily read next_start = '-infinity' in job_stats
           BEFORE TimescaleDB's background scheduler assigns its first real next run — and the detector is
           CORRECT to flag -infinity — so asserting immediately after ApplyCompressionPolicy raced that window
           and intermittently false-failed on a slow CI runner. Deterministically settle the job into the
           healthy state the assertion is actually about: give it a real FUTURE next_start (via the same
           alter_job the self-heal uses), then wait for the detector itself to report it healthy.

           The wait's RESULT is what the assertion below reads, and that is the whole point rather than a
           convenience: a wait that only proves "healthy at some instant", followed by a fresh read, asserts
           against a DIFFERENT observation than the one it validated, and the job can leave the healthy state
           in the gap between them (the scheduler picking it up reads next_start = -infinity with status
           Running mid-run — see leg 3). That gap is this test's third flake in the same class, after #1760
           polled a copy of one detector arm and after the wait was introduced to close it; it survived
           because the helper's guarantee stops at the moment it returns. Consuming the returned snapshot
           makes settled-according-to-the-wait and settled-according-to-the-assertion the same observation
           by construction, which is what the helper's contract claimed all along. */
        using (var arm = new NpgsqlCommand("SELECT alter_job($1::integer, next_start => now() + interval '1 hour')", connection))
        {
            arm.Parameters.Add(new NpgsqlParameter { Value = jobId });
            await arm.ExecuteNonQueryAsync(ct);
        }
        var healthy = await WaitUntilDetectorReportsHealthyAsync(connection, jobId, ct);

        /* The SQL really is valid against the live catalog, and this job really is in its result set.
           ReadStuckPolicyJobsAsync is failure-isolated (a broken query is swallowed and returns an EMPTY
           list), so DoesNotContain ALONE would pass just as happily against SQL that never compiled — the one
           thing this leg claims to prove. Run the production const directly, where a syntax or column error
           throws, and require the job to be present: only then does "not flagged" mean the detector looked at
           this job and judged it healthy.

           This one keeps its OWN read, which is safe where the health assertion is not: StuckPolicyJobsSql
           filters on proc_name alone, so it returns every compression job whatever state it is in, and "this job
           is in the result set" cannot race. Flagging is the C# predicate applied on top of those rows, and that
           is the only part that moves. */
        var observed = await ReadObservedJobIdsAsync(connection, ct);
        Assert.Contains(jobId, observed);

        /* Deliberately tautological, and kept for what it documents rather than what it can catch: `healthy` is
           the snapshot the wait already found clean, so this cannot fail today. It states the property leg (1)
           exists to assert, at the place a reader looks for it, and it fails loudly if the helper is ever
           changed to return something other than the satisfying poll's own result. The load-bearing check is
           the wait's bounded loop, which fails carrying the detector's reason string. */
        Assert.DoesNotContain(healthy, s => s.JobId == jobId);

        /* (2) The #1586 REGRESSION GUARD: the production re-arm runs the real alter_job against TimescaleDB and
           SUCCEEDS. The job_id MUST be sent as `integer`, not `bigint` — an un-cast bound long fails with
           `42883: function alter_job(bigint, ...) does not exist`, which shipped in #1585 and made every
           self-heal re-arm silently throw. This drives the exact production path (TryRearmJobAsync ->
           RearmJobSql `alter_job($1::integer, next_start => now())`), which the unit tests — using a fake re-arm
           delegate — cannot reach.

           We deliberately do NOT simulate the stuck state by forcing next_start to -infinity: TimescaleDB
           REJECTS `alter_job(..., next_start => '-infinity')` with `22023: cannot set next start to -infinity`
           (the dead-scheduler -infinity arises from TimescaleDB's own background scheduler on a failed run, not
           from a user call, so it cannot be injected through the public API). The -infinity / Running-past-bound
           DETECTION logic is covered by the pure IsPolicyJobStuck unit tests. */
        Assert.True(await TimescaleSupport.TryRearmJobAsync(connection, jobId, null, ct));

        /* (3) After a real re-arm (next_start => now()) the job settles healthy. SETTLES, not "reads healthy
           on one snapshot": next_start => now() makes the job immediately due, the scheduler picks it up, and
           from pickup to completion job_stats reads next_start = -infinity with status Running — the mid-run
           marker (measured live; the detector now defers that state to its elapsed-bound arm). A single
           un-settled read raced the very run the re-arm triggered, which was this test's own flake.

           Since #3575 the detector also re-reads five seconds later before it reports the -infinity arm, so
           the run-instant EDGES (-infinity while the worker is not yet, or no longer, visible as Running —
           the shape that paged a production store) clear inside one call rather than surfacing as a flagged
           poll here. The wait stays: it is the assertion's contract, and a poll that lands on the edge now
           costs five seconds of confirm rather than a flagged iteration. */
        await WaitUntilDetectorReportsHealthyAsync(connection, jobId, ct);
    }

    /// <summary>
    /// Wait until <see cref="TimescaleSupport.ReadStuckPolicyJobsAsync"/> — the DETECTION QUERY ITSELF,
    /// the thing under test — stops flagging this job. #1760: the predecessor polled
    /// <c>next_start &lt;&gt; '-infinity'</c> directly, which is only ONE of the two arms the detector
    /// evaluates, so "settled" and "the assertion will pass" were different statements and the gap between
    /// them was the flake. Worse, the value it polled was the one the caller's own
    /// <c>alter_job(next_start =&gt; …)</c> had just written, so it was satisfied on its first poll and waited
    /// for nothing at all — no timeout increase could ever have helped.
    ///
    /// <para>Polling the detector closes that by construction: there is one predicate, not two copies that
    /// drift, so settled-according-to-the-wait IS settled-according-to-the-assertion. Bounded, and it fails
    /// loudly carrying the detector's OWN reason string — a job that never settles is genuinely stuck and must
    /// not silently pass, and the reason names which arm held it rather than assuming <c>next_start</c>.</para>
    ///
    /// <para>RETURNS the flagged list from the poll that satisfied it, and callers must assert against THAT
    /// rather than issuing a fresh read. The guarantee above holds only at the instant this returns: the
    /// scheduler is free to pick the job up immediately afterward, and mid-run it reads
    /// <c>next_start = -infinity</c> with status Running, which the detector flags and is right to flag. A
    /// caller that re-queries is therefore asserting on an observation this method never validated — which is
    /// exactly how the race came back after being closed once.</para>
    /// </summary>
    private static async Task<IReadOnlyList<StuckPolicyJob>> WaitUntilDetectorReportsHealthyAsync(
        NpgsqlConnection connection, long jobId, System.Threading.CancellationToken ct)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
        while (true)
        {
            var flagged = (await TimescaleSupport.ReadStuckPolicyJobsAsync(connection, DateTime.UtcNow, null, ct)).Stuck;
            var mine = flagged.FirstOrDefault(s => s.JobId == jobId);
            if (mine is null)
            {
                return flagged;
            }

            Assert.True(DateTime.UtcNow < deadline,
                $"compression job {jobId} was still flagged as stuck after 30s: {mine.Reason}");
            await Task.Delay(250, ct);
        }
    }

    /// <summary>
    /// Every job_id the production detection query OBSERVES — not just the ones it flags — by running
    /// <see cref="TimescaleSupport.StuckPolicyJobsSql"/> itself. Sharing the const is the whole point: a
    /// paraphrase here could compile happily while the real query did not.
    /// </summary>
    private static async Task<List<long>> ReadObservedJobIdsAsync(
        NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        var ids = new List<long>();
        using var command = new NpgsqlCommand(TimescaleSupport.StuckPolicyJobsSql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            ids.Add(Convert.ToInt64(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture));
        }

        return ids;
    }

    /// <summary>
    /// #1760 root cause, pinned deterministically: TimescaleDB's never-ran sentinel in
    /// <c>last_run_started_at</c> is <b>-infinity</b>, not NULL, and Npgsql maps that to
    /// <see cref="DateTime.MinValue"/>. Un-guarded, that turned "never ran" into "started in year 1" — an
    /// elapsed of ~739,000 days that clears every <see cref="TimescaleSupport.StuckRunningBound"/> — so a
    /// healthy job was flagged stuck for the whole of its FIRST run, whenever the detector's read landed while
    /// <c>job_status</c> already said <c>Running</c>. Those two fields come from independent sources in
    /// TimescaleDB's own view (<c>pg_stat_activity.state</c> vs <c>bgw_job_stat.last_start</c>), so that window
    /// is structural, not hypothetical.
    ///
    /// <para>Deterministic, not timing-dependent: a freshly added policy has no <c>bgw_job_stat</c> row at all
    /// (every column NULL), and it is <c>alter_job</c> that materialises the row carrying the -infinity
    /// sentinel — so arming it an hour out both creates the row and guarantees the scheduler cannot run the job
    /// out from under the assertion. Asserts the raw column really does carry the sentinel (otherwise the
    /// NULLIF guard would be dead code that passes for the wrong reason) AND that the production query hands
    /// back NULL for it.</para>
    /// </summary>
    [Fact]
    public async Task StuckCompressionJobsSql_NeverRunJob_ReadsNullLastRunStartedAt_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the never-ran sentinel pin.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);

        /* Migrate first, as every other gated test in this class does. It is not the schema this test wants —
           it is the search_path: the migration sets the database to collect, config, public, and WITHOUT public
           on the path TimescaleDB's own by_range is unresolvable, so create_hypertable fails to resolve its
           argument and the whole statement dies as 42883 by_range(unknown, interval) does not exist. Skipping
           this line is what made the test pass on a rig whose search_path a previous run had already set, and
           fail on CI's throwaway cluster. */
        await PgMigrations.MigrateAsync(connection, ct);

        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");

        const string table = "stuck_sentinel_probe_1760";
        var bodySucceeded = false;
        try
        {
            await ExecuteAsync(connection, $"DROP TABLE IF EXISTS {table} CASCADE", ct);
            await ExecuteAsync(connection,
                $"CREATE TABLE {table} (collection_time timestamptz NOT NULL, server_id integer NOT NULL)", ct);
            /* The product's own SQL builders, not hand-rolled equivalents: a one-argument by_range('col') is
               accepted by TimescaleDB 2.28 but not by the older version CI's fixture carries, and the point of
               this test is the catalog's behaviour rather than a second dialect of the same DDL. */
            await ExecuteAsync(connection, TimescaleSupport.CreateHypertableSql(table, "collection_time"), ct);
            await ExecuteAsync(connection, TimescaleSupport.EnableCompressionSql(table), ct);

            /* PARKED, in one transaction — the same lever #1889 pulled for the three compression tests, and
               this one needs it MORE than they do. Their assertions are about which chunks a run compressed;
               this one asserts the job has NEVER RUN (last_run_started_at = '-infinity', the #1760 sentinel),
               which a single background launch destroys outright and no amount of re-reading recovers. An
               unparked add_compression_policy creates the job SCHEDULED and TimescaleDB launches it within a
               second or two (#1788), so the window between creating it and parking it below was the whole
               defect: observed failing as Expected: True / Actual: False on a full-suite run, twice. */
            await AddCompressionPolicyParkedAsync(connection, table, ct);

            long jobId;
            using (var find = new NpgsqlCommand(
                $"SELECT job_id FROM timescaledb_information.jobs WHERE hypertable_name = '{table}' "
                + "AND (proc_name LIKE '%compression%' OR proc_name LIKE '%columnstore%') ORDER BY job_id LIMIT 1",
                connection))
            {
                var found = await find.ExecuteScalarAsync(ct);
                Assert.NotNull(found);
                jobId = Convert.ToInt64(found, System.Globalization.CultureInfo.InvariantCulture);
            }

            /* Materialise the stat row and park the job an hour out so it cannot run mid-assertion. */
            using (var arm = new NpgsqlCommand(
                "SELECT alter_job($1::integer, next_start => now() + interval '1 hour')", connection))
            {
                arm.Parameters.Add(new NpgsqlParameter { Value = jobId });
                await arm.ExecuteNonQueryAsync(ct);
            }

            /* The sentinel is really there — the guard is not dead code. */
            using (var raw = new NpgsqlCommand(
                "SELECT last_run_started_at = '-infinity'::timestamptz FROM timescaledb_information.job_stats WHERE job_id = $1::integer",
                connection))
            {
                raw.Parameters.Add(new NpgsqlParameter { Value = jobId });
                Assert.Equal(true, await raw.ExecuteScalarAsync(ct));
            }

            /* ...and the production query neutralises it, so the stuck-Running arm cannot fire on a job that
               has never run. Without the NULLIF this reads DateTime.MinValue. */
            using (var guarded = new NpgsqlCommand(TimescaleSupport.StuckPolicyJobsSql, connection))
            {
                await using var reader = await guarded.ExecuteReaderAsync(ct);
                var sawJob = false;
                while (await reader.ReadAsync(ct))
                {
                    if (Convert.ToInt64(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture) != jobId)
                    {
                        continue;
                    }

                    sawJob = true;
                    Assert.True(reader.IsDBNull(3),
                        "a never-run compression job must read a NULL last_run_started_at through the production "
                        + "query; a non-null value here is the year-1 elapsed that flagged healthy jobs as stuck.");
                }

                Assert.True(sawJob, $"the production query did not observe compression job {jobId}.");
            }

            /* The pure predicate agrees end to end: never-ran + Running is NOT stuck. */
            Assert.False(
                TimescaleSupport.IsPolicyJobStuck(false, "Running", null, TimeSpan.FromHours(12), DateTime.UtcNow, out _));

            bodySucceeded = true;
        }
        finally
        {
            /* Through LiveCleanupBatch rather than a bare DROP (#1873's verification, #1896's connection): the
               probe table is a hypertable carrying a compression policy, and its removal has a postcondition
               worth checking rather than assuming. The bare name resolves through the cleanup connection's
               search_path to collect, which is where it was created. */
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await new LiveCleanupBatch(cleanup).DropTableAsync(table, cleanupCt));
        }
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, System.Threading.CancellationToken ct)
    {
        using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Takes its cancellation token rather than reaching for <c>TestContext.Current.CancellationToken</c>
    /// (#1896). As teardown this runs under <see cref="LiveStoreCleanup"/>, which passes
    /// <see cref="System.Threading.CancellationToken.None"/> on purpose so a CANCELLED run still restores the
    /// shared store — and a helper that fetched the test's own token would have re-signalled itself on exactly
    /// that path, skipping the delete it exists to perform.
    /// </summary>
    private static async Task DeleteTestRowsAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM wait_stats WHERE server_id = {TestServerId}; DELETE FROM collection_log WHERE server_id = {TestServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }

    /* ---------------- the compression PHASE grid (#3035) ---------------- */

    /// <summary>
    /// The grid's actual invariant: every minute a compression policy may start on is clear of the guard band
    /// after each LIGHT refresh, and none of them is inside the heaviest refresh's window at all.
    ///
    /// <para><b>Not "different from the refresh minutes".</b> That weaker property is satisfied by the minute
    /// straight after the heaviest refresh's start, and that minute sits squarely inside the 896 s it
    /// occupies — a compression tick there is exactly the arrangement #3012's convoy formed on. What has to
    /// hold is a DISTANCE from each refresh START, because the convoy needs compression's
    /// <c>AccessExclusiveLock</c> request to arrive while a refresh already holds its shared lock.</para>
    ///
    /// <para><b>RE-DERIVED, not renumbered (#3174).</b> The old grid's minutes were the second half of each
    /// uniform refresh slot, and there is no uniform slot to take a half of any more. The rule is unchanged;
    /// its output is a contiguous band at the tail of the hour because the refresh bands are contiguous too.
    /// Both the derived WIDTH and the whole minute list are pinned: a test that only re-derived the rule
    /// would agree with any derivation, including a wrong one, and the width is what ties the band to the
    /// catalog rather than to whatever the refreshes happened to leave.</para>
    /// </summary>
    [Fact]
    public void CompressionPhaseGrid_ClearsEveryRefreshSlotsGuardBand_AndTheHeaviestRefreshsSlotWhole()
    {
        /* The two chosen inputs, as literals, and every derived width as an identity beside its literal —
           a re-derivation-only assertion agrees with any derivation, including a frozen one. */
        Assert.Equal(1, TimescaleSupport.LightRefreshStepMinutes);
        Assert.Equal(3, TimescaleSupport.CompressionPhaseMaxPerMinute);

        /* The guard's width is CHOSEN, so it is pinned as a literal and NOT as an identity against the
           light-refresh ceiling (#3188). The identity that used to sit here was
           `guard == ceil(OtherHourlyRefreshObservedCeilingSeconds / 60)`, and it is now false by design
           while STILL PASSING, because 4 and ceil(226.8 / 60) are both 4 - an equality between a declared
           width and a rounded measurement certifies a derivation the code does not have as soon as the two
           coincide. What replaces it is the requirement the width actually has to meet, which is an
           inequality no coincidence satisfies. */
        Assert.Equal(4, TimescaleSupport.CompressionPhaseGuardMinutes);
        Assert.True(
            TimescaleSupport.CompressionPhaseGuardMinutes
                <= TimescaleSupport.WidestFeasibleCompressionPhaseGuardMinutes,
            $"the declared {TimescaleSupport.CompressionPhaseGuardMinutes}-minute guard is wider than the "
            + $"{TimescaleSupport.WidestFeasibleCompressionPhaseGuardMinutes} minutes the hour carries at the "
            + "recorded heaviest ceiling, so the heaviest refresh's window no longer clears that ceiling with "
            + "the watch line's lead intact - re-take the width against its own upper bound (#3188)");

        /* #12769: pg_connection_stats takes the hypertable count to 76, so the band is 76 / 3 rounded up = 26 minutes. The heaviest
           refresh starts at :13 now that the light band keeps no position for the query_stats io hourly, so its window is the remainder
           60 - 13 - 26 - 1 = 20 minutes: the slot is 1,200 s, the watch line 1,000 s, the guard-width alternative 960 s. A 79th
           hypertable takes the next minute. */
        Assert.Equal(26, TimescaleSupport.CompressionPhaseBandMinutes);
        Assert.Equal(
            (TimescaleSupport.HypertableCount + TimescaleSupport.CompressionPhaseMaxPerMinute - 1)
            / TimescaleSupport.CompressionPhaseMaxPerMinute,
            TimescaleSupport.CompressionPhaseBandMinutes);

        /* RE-DERIVED at #3653 (Q12) to fifteen light members when the three interval-honest hourly successors
           were APPENDED beside the legacy trio, and RE-DERIVED AGAIN at #3653 (LC) back to twelve: the freeze
           moved the legacy trio off this grid entirely (into FrozenRollupAggregates) while the successors took
           its three positions in HourlyAggregates rather than joining behind it, so the count returns to
           thirteen hourly policies, twelve of them light. The light band spans (12 - 1) * 1 = 11 minutes (was
           14 at Q12, 11 before it), the heaviest refresh starts at 11 + the 4-minute guard = :15 (was :18, :15
           before Q12), and its window is the remainder 60 - 15 - 24 = 21 minutes (was 18, 21 before Q12). The
           literals move WITH the identities beside them; nothing here was renumbered by hand. */
        /* RE-DERIVED AGAIN at #5329 by appending the two io hourlies (query_stats_io_hourly and
           procedure_stats_io_hourly): fifteen hourly policies, fourteen of them light, so the light band spans
           (14 - 1) * 1 = 13 minutes (was 11), the heaviest refresh starts at 13 + the 4-minute guard = :17 (was
           :15), and its window is 60 - 17 - 24 = 19 minutes (was 21). */
        /* #8053: the one hourly built from another hourly (the corrected Query Store hourly, from the interval
           hourly) is on the hour's TAIL, after the compression band, so it runs after its source's slot and
           window. It leaves the light band: thirteen light members span (13 - 1) * 1 = 12 minutes, the heaviest
           refresh starts at 12 + the 4-minute guard = :16, and its window is 60 - 16 - 24 - 1 = 19 minutes — the
           tail's minute is the light band's minute, so the window does not move. */
        var tail = HourlyRefreshLineage.HierarchicalPairs().Count;
        Assert.Equal(1, tail);
        /* #10226: the freeze takes the query and procedure interval hourlies off this grid (FrozenRollupAggregates),
           so eleven light members span (11 - 1) * 1 = 10 minutes, the heaviest refresh starts at 10 + the 4-minute
           guard = :14, and its window is 60 - 14 - 24 - 1 = 21 minutes. */
        /* #12769: the query_stats io hourly refreshes past the heaviest refresh's recorded run (#11477) and the band keeps no position
           for it, so ten light members span 9 minutes and the heaviest refresh starts at 9 + 4 = :13. */
        Assert.Equal(10, TimescaleSupport.LightHourlyRefreshCount);
        Assert.Equal(9, TimescaleSupport.LightBandSpanMinutes);
        Assert.Equal(13, TimescaleSupport.HeaviestRefreshStartMinute);
        Assert.Equal(
            TimescaleSupport.LightBandSpanMinutes + TimescaleSupport.CompressionPhaseGuardMinutes,
            TimescaleSupport.HeaviestRefreshStartMinute);
        Assert.Equal(20, TimescaleSupport.HeaviestRefreshWindowMinutes);
        Assert.Equal(
            TimescaleSupport.MinutesInHourlyCadence
            - TimescaleSupport.HeaviestRefreshStartMinute
            - TimescaleSupport.CompressionPhaseBandMinutes
            - tail,
            TimescaleSupport.HeaviestRefreshWindowMinutes);

        /* THE OPERATING ENVELOPE, as assertions rather than as prose. The whole grid rests on the heaviest
           refresh finishing inside the window the hour can spare, with the watch line's lead time intact; a
           downgrade whose condition is only written in a comment reads as unconditional to whoever finds it
           next. A recorded ceiling that outgrew the window therefore has to FAIL here rather than be
           renumbered through — and the window is a REMAINDER, so there is no wider one to give it. */
        Assert.Equal(896, TimescaleSupport.HeaviestHourlyRefreshObservedCeilingSeconds);
        Assert.Equal(226.8, TimescaleSupport.OtherHourlyRefreshObservedCeilingSeconds);
        Assert.True(
            TimescaleSupport.HeaviestHourlyRefreshObservedCeilingSeconds < TimescaleSupport.RefreshPhaseSlotSeconds,
            $"the heaviest hourly refresh's recorded ceiling is {TimescaleSupport.HeaviestHourlyRefreshObservedCeilingSeconds}s "
            + $"against a {TimescaleSupport.RefreshPhaseSlotSeconds}s window — it no longer fits inside the window the "
            + "hour can spare, so excluding that window is no longer enough and the compression grid has to be re-derived");

        /* THE TWO RELATIONSHIPS THE SHAPE RESTS ON, which replace the old "more than 4x" ratio (#3174).
           The ratio was never what the geometry consumed, and at 896 s against 226.8 s it is 3.95x — so a
           guard written as Other * 4 < Heaviest was red at every possible step while the geometry it was
           supposed to protect was sound. What the geometry consumes is: a light refresh fits inside the
           guard band, and the heaviest one does not. */
        Assert.True(
            TimescaleSupport.CompressionPhaseGuardMinutes * 60 >= TimescaleSupport.OtherHourlyRefreshObservedCeilingSeconds,
            $"the {TimescaleSupport.CompressionPhaseGuardMinutes}-minute guard band is "
            + $"{TimescaleSupport.CompressionPhaseGuardMinutes * 60}s against a "
            + $"{TimescaleSupport.OtherHourlyRefreshObservedCeilingSeconds}s recorded ceiling for a non-heaviest hourly "
            + "refresh — a compression policy can now start while a light refresh still holds AccessShareLock, "
            + "which is #3012's mechanism");
        Assert.True(
            TimescaleSupport.CompressionPhaseGuardMinutes * 60 < TimescaleSupport.HeaviestHourlyRefreshObservedCeilingSeconds,
            "the guard band now clears the heaviest refresh, so excluding its whole window is over-conservative "
            + "and the grid should be widened deliberately rather than left as-is");

        var refreshMinutes = TimescaleSupport.HourlyRefreshPhaseOrder
            .Select(TimescaleSupport.RefreshPhaseMinutesFor)
            .Distinct()
            .OrderBy(m => m)
            .ToArray();
        /* Twelve light minutes :00-:11 and the heaviest at :15 (fifteen light minutes :00-:14 and :18 during
           #3653's Q12, before the freeze moved the legacy trio off this grid). The compression band does NOT
           move: it is the hour's remainder after the heaviest window, and the window grew back by exactly
           what the light band shrank, so :36-:59 stays where #3174 left it. */
        /* #5329: fourteen light minutes :00-:13 and the heaviest at :17 (the two io hourlies); the compression
           band still does NOT move, :36-:59, because the window is the hour's remainder (17 + 19 = :36). */
        /* #8053: thirteen light minutes :00-:12, the heaviest at :16, and the corrected Query Store hourly on the
           hour's tail at :59, after the compression band. The band keeps its 24 minutes and moves back by the
           light band's lost minute, :35-:58, so :59 is clear of it; the tail member's guard wraps onto :00-:02,
           which the light band's own guard already excludes. */
        /* #10226: eleven light minutes :00-:10, the heaviest at :14 and the corrected Query Store hourly at :59. The
           band keeps :35-:58, because 14 + 21 = :35. */
        /* #11477: the query_stats io hourly's end offset asks for a refresh minute of :15 or later, so it starts on the first minute after the heaviest
           refresh's recorded run, :28. #12769: the light band keeps no position for it, so ten light minutes :00-:09 and the heaviest at :13. */
        Assert.Equal(new[] { 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 13, 28, 59 }, refreshMinutes);
        Assert.Equal(TimescaleSupport.HourlyRefreshPhaseOrder.Count, refreshMinutes.Length);

        var heaviestMinute = TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.HeaviestHourlyRefreshView);

        Assert.Equal(
            new[] { 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58 },
            TimescaleSupport.CompressionPhaseMinutes.ToArray());
        Assert.Equal(TimescaleSupport.CompressionPhaseBandMinutes, TimescaleSupport.CompressionPhaseMinutes.Count);

        static int MinutesPastStart(int minute, int start, int cadence) => (minute - start + cadence) % cadence;

        foreach (var minute in TimescaleSupport.CompressionPhaseMinutes)
        {
            Assert.DoesNotContain(minute, refreshMinutes);

            foreach (var view in TimescaleSupport.HourlyRefreshPhaseOrder)
            {
                var start = TimescaleSupport.RefreshPhaseMinutesFor(view);
                var band = string.Equals(view, TimescaleSupport.HeaviestHourlyRefreshView, StringComparison.Ordinal)
                    ? TimescaleSupport.HeaviestRefreshWindowMinutes
                    : TimescaleSupport.CompressionPhaseGuardMinutes;

                Assert.True(
                    MinutesPastStart(minute, start, TimescaleSupport.MinutesInHourlyCadence) >= band,
                    $":{minute.ToString("00", CultureInfo.InvariantCulture)} is only "
                    + $"{MinutesPastStart(minute, start, TimescaleSupport.MinutesInHourlyCadence)} minute(s) past "
                    + $"{view}'s :{start.ToString("00", CultureInfo.InvariantCulture)} start, inside its "
                    + $"{band}-minute band");
            }
        }

        /* THE CONTROL: both exclusions actually removed a population. Every assertion in the loop above
           passes vacuously on an empty or already-clear list, so the excluded sets are named, shown
           non-empty, shown disjoint from the grid, and shown to account for exactly the minutes missing
           from it — which is the difference between "the filter matched what it was aimed at" and "the
           filter produced output". */
        var excludedByGuard = TimescaleSupport.HourlyRefreshPhaseOrder
            .Where(v => !string.Equals(v, TimescaleSupport.HeaviestHourlyRefreshView, StringComparison.Ordinal))
            .SelectMany(v => Enumerable
                .Range(TimescaleSupport.RefreshPhaseMinutesFor(v), TimescaleSupport.CompressionPhaseGuardMinutes)
                .Select(m => m % TimescaleSupport.MinutesInHourlyCadence))
            .Distinct()
            .ToArray();
        var excludedByHeaviestWindow = Enumerable
            .Range(heaviestMinute, TimescaleSupport.HeaviestRefreshWindowMinutes)
            .Select(m => m % TimescaleSupport.MinutesInHourlyCadence)
            .ToArray();

        /* Twelve light starts at :00-:11, each excluding its own minute and the three after it: :00-:14, fifteen
           minutes (was :00-:17, eighteen, during Q12). The heaviest window is the 21 minutes :15-:35 (was 18,
           :18-:35, during Q12). */
        /* #5329: fourteen light starts at :00-:13 exclude :00-:16, seventeen minutes, and the heaviest window is
           the 19 minutes :17-:35. */
        /* #10226: eleven light starts at :00-:10 exclude :00-:13 and the tail at :59 excludes :59, fifteen minutes,
           and the heaviest window is the 21 minutes :14-:34. */
        /* #12769: ten light starts at :00-:09 exclude :00-:12, the io hourly at :28 excludes :28-:31 inside the heaviest window, and the tail
           at :59 excludes :59, eighteen minutes. The band is 26 minutes, so the heaviest window is the 20 minutes :13-:32. */
        Assert.Equal(18, excludedByGuard.Length);
        Assert.Equal(20, excludedByHeaviestWindow.Length);
        Assert.Contains(heaviestMinute + 1, excludedByHeaviestWindow);
        Assert.Empty(excludedByGuard.Intersect(TimescaleSupport.CompressionPhaseMinutes));
        Assert.Empty(excludedByHeaviestWindow.Intersect(TimescaleSupport.CompressionPhaseMinutes));
        Assert.Equal(
            TimescaleSupport.MinutesInHourlyCadence
            - excludedByGuard.Union(excludedByHeaviestWindow).Count(),
            TimescaleSupport.CompressionPhaseMinutes.Count);
    }

    /// <summary>
    /// The relationship the recorded ceiling exists to hold: NO compression minute starts while the heaviest
    /// hourly refresh is still running. Measured in SECONDS from that refresh's own start, against the
    /// constant, so the two things that could break it — the ceiling rising, or the grid moving a minute
    /// closer — are both red here.
    ///
    /// <para><b>Why this is separate from the guard-band check above.</b> That one asks whether each
    /// compression minute clears every refresh's own band, which is a statement about the bands. This asks
    /// whether it clears the HEAVIEST refresh's measured RUNTIME, which is the only quantity that keeps the
    /// recorded ceiling load-bearing: the window is a remainder of the hour and does not consult the
    /// ceiling, so without this the ceiling could drift with nothing noticing.</para>
    ///
    /// <para><b>The discriminating case is asserted too.</b> A comparison over a grid that already clears the
    /// refresh by a wide margin is satisfied by almost anything, so the minute that WOULD violate it is
    /// computed and shown to violate it. Without that, a check that had stopped measuring the right quantity
    /// would still be green.</para>
    ///
    /// <para><b>The watch-line half went RED on #3166's census and #3174's re-derived grid answered it.</b>
    /// At a 896 s ceiling against the 750 s line a 15-minute slot produced, <c>ceiling &lt; watch</c> was
    /// false — the sizing figure sat 146 s above the line, so the watch reported the grid's own sizing rather
    /// than anything new. The answer was the geometry, not a re-typed band: against the window the hour can
    /// spare the line is 1,050 s and the ceiling is 154 s below it. The gap literal moved with the two terms,
    /// which is what it is for.</para>
    /// </summary>
    [Fact]
    public void NoCompressionMinuteStartsWhileTheHeaviestRefreshIsStillRunning()
    {
        var heaviestSlot = TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.HeaviestHourlyRefreshView);
        var ceiling = TimescaleSupport.HeaviestHourlyRefreshObservedCeilingSeconds;
        var cadence = TimescaleSupport.MinutesInHourlyCadence;

        int SecondsPastStart(int minute, int start) => (minute - start + cadence) % cadence * 60;

        Assert.NotEmpty(TimescaleSupport.CompressionPhaseMinutes);
        foreach (var minute in TimescaleSupport.CompressionPhaseMinutes)
        {
            Assert.True(
                SecondsPastStart(minute, heaviestSlot) >= ceiling,
                $":{minute.ToString("00", CultureInfo.InvariantCulture)} starts "
                + $"{SecondsPastStart(minute, heaviestSlot)}s after the heaviest refresh's "
                + $":{heaviestSlot.ToString("00", CultureInfo.InvariantCulture)} start, which is inside the "
                + $"{ceiling}s that refresh is recorded as taking — the compression grid is no longer clear of "
                + "the refresh it is placed against (#3035/#3101)");
        }

        /* The comparison discriminates: the last minute still inside the refresh must fail it. Derived from
           the ceiling rather than written down, so it moves with the constant. */
        var lastMinuteInsideTheRefresh = (heaviestSlot + ((ceiling - 1) / 60)) % cadence;
        Assert.True(SecondsPastStart(lastMinuteInsideTheRefresh, heaviestSlot) < ceiling);
        Assert.DoesNotContain(lastMinuteInsideTheRefresh, TimescaleSupport.CompressionPhaseMinutes);

        /* And the ceiling is strictly below the watch line, which is what makes a live reading in the warning
           band news rather than a restatement of the grid's own sizing figure. The GAP is pinned too, since
           RefreshSlotWarningSeconds states it as a percentage and a percentage in prose cannot notice that
           its own two terms have moved. */
        Assert.True(
            ceiling < TimescaleSupport.RefreshSlotWarningSeconds,
            $"the recorded ceiling is {ceiling}s against a {TimescaleSupport.RefreshSlotWarningSeconds}s watch "
            + "line, so the figure the grid is sized against classifies as a warning and the watch reports the "
            + "grid's own sizing rather than anything new");

        /* The line the live watch speaks at is the lower of the lead-time line and the io hourly's start, so
           the ordering the watch rests on is held against THAT line too: a ceiling at or past the io hourly's
           start would classify the grid's own sizing figure as a warning (#11477). */
        Assert.True(
            ceiling < TimescaleSupport.HeaviestRefreshWatchLineSeconds,
            $"the recorded ceiling is {ceiling}s against a {TimescaleSupport.HeaviestRefreshWatchLineSeconds}s "
            + "live watch line, so the figure the grid is sized against classifies as a warning and the watch "
            + "reports the grid's own sizing rather than anything new");

        /* #3653's LC freeze restores the 21-minute window: the line is 1,260 * 5 / 6 = 1,050 s, and the
           ceiling sits 154 s under it — 17% of itself (where Q12's briefly-narrowed 18-minute window had left
           only 4 s, 0%). The ordering the pin holds still holds, by the ceiling essay's own arithmetic; the
           GAP is stated in seconds beside the percentage because a percentage that truncates to 0 can read as
           "none" when it is not. A fourth light member, or a ceiling re-derived one run higher, turns this
           red — which is the ruling the grid asks for at that point rather than a hand-tuned band. */
        /* RE-DERIVED at #5329 (the two io hourlies, window 21 -> 19 minutes): the line is 1,140 * 5 / 6 =
           950 s, and the ceiling sits 54 s under it, 6% of itself (was 154 s, 17%). Still ordered, so the
           pin holds; the headroom is what the io views spent. The next light member turns the ordering
           red at the same ceiling, which is the ruling the grid asks for then. */
        /* #10226: the freeze takes the two interval hourlies off the grid, the window is 21 minutes again, the line is
           1,260 * 5 / 6 = 1,050 s and the ceiling sits 154 s under it, 17% of itself. */
        /* #12769: the band is 26 minutes, the heaviest starts at :13 and the window is 20, so the line is 1,200 * 5 / 6 = 1,000 s and the ceiling
           sits 104 s under it, 11% of itself. Still ordered. */
        Assert.Equal(11, (TimescaleSupport.RefreshSlotWarningSeconds - ceiling) * 100 / ceiling);
        Assert.Equal(104, TimescaleSupport.RefreshSlotWarningSeconds - ceiling);
    }

    /* ─────────────────── #3044: the watch on the LIVE figure, not the constant ─────────────────── */

    /// <summary>
    /// The window and the watch line are DERIVED from
    /// <see cref="TimescaleSupport.HeaviestRefreshWindowMinutes"/>, so a re-derived grid moves them.
    ///
    /// <para><b>Both forms, because either alone is passable by the wrong code.</b> The literals are what
    /// make a moved line loud — a re-derivation-only test agrees with any derivation, including a hardcoded
    /// one. The identities are what make it MOVE: a warning line frozen at a literal 1050 satisfies the
    /// literal pin and fails <c>RefreshSlotWarningSeconds * 6 == RefreshPhaseSlotSeconds * 5</c> the moment
    /// the window changes. That identity is stated as a cross-multiplication rather than a division so it is
    /// exact at every width — <c>HeaviestRefreshWindowMinutes * 60</c> is divisible by 6 for any integer
    /// number of minutes.</para>
    /// </summary>
    [Fact]
    public void TheRefreshSlotWatchLines_AreDerivedFromTheWindow_NotWrittenDown()
    {
        /* #3653's LC freeze moved the legacy trio off this grid (into FrozenRollupAggregates) while their
           successors took its three positions in HourlyAggregates, so the heaviest window is back to 21
           minutes (see CompressionPhaseGrid_ClearsEveryRefreshSlotsGuardBand_AndTheHeaviestRefreshsSlotWhole
           for the derivation) — the slot is 21 * 60 = 1,260 s (was 18 * 60 = 1,080 during Q12, when the
           successors were briefly appended behind the legacy trio instead) and the five-sixths line is
           1,260 * 5 / 6 = 1,050 s (was 900). The identities beside the literals are what moved them. */
        /* #5329: the two io hourlies take the window to 19 minutes, so the slot is 19 * 60 = 1,140 s and the
           five-sixths line 1,140 * 5 / 6 = 950 s (was 1,260 and 1,050). */
        /* #10226: the freeze takes the two interval hourlies off the grid, the window is 21 minutes, the slot
           21 * 60 = 1,260 s and the five-sixths line 1,260 * 5 / 6 = 1,050 s. */
        /* #12769: the window is 20 minutes, the slot 1,200 s and the line 1,200 * 5 / 6 = 1,000 s. */
        Assert.Equal(1200, TimescaleSupport.RefreshPhaseSlotSeconds);
        Assert.Equal(TimescaleSupport.HeaviestRefreshWindowMinutes * 60, TimescaleSupport.RefreshPhaseSlotSeconds);

        Assert.Equal(1000, TimescaleSupport.RefreshSlotWarningSeconds);
        Assert.Equal(
            TimescaleSupport.RefreshPhaseSlotSeconds * 5 / 6,
            TimescaleSupport.RefreshSlotWarningSeconds);
        Assert.Equal(
            TimescaleSupport.RefreshPhaseSlotSeconds * 5,
            TimescaleSupport.RefreshSlotWarningSeconds * 6);

        /* The slot the watch is against is the SAME expression the build-time envelope assertion bounds
           the recorded ceiling with, so the two can never disagree about where the wall is. */
        Assert.True(
            TimescaleSupport.HeaviestHourlyRefreshObservedCeilingSeconds < TimescaleSupport.RefreshPhaseSlotSeconds,
            "the recorded ceiling no longer fits the slot the runtime watch is against");

        /* And the watch line is strictly inside the wall, with real lead time — the whole point of having
           a second line rather than only the wall. */
        Assert.True(
            TimescaleSupport.RefreshSlotWarningSeconds < TimescaleSupport.RefreshPhaseSlotSeconds,
            "the watch line is at or past the slot it is meant to give warning of");
        /* The remaining sixth: 1,140 / 6 = 190 s of lead (was 1,260 / 6 = 210 before #5329). */
        /* #12769: 1,200 / 6 = 200 s of lead. */
        Assert.Equal(200, TimescaleSupport.RefreshPhaseSlotSeconds - TimescaleSupport.RefreshSlotWarningSeconds);
    }

    /// <summary>
    /// The classifier's bands, pinned on the numbers #3044 was filed on rather than on invented ones.
    ///
    /// <para><b>The load-bearing assertion is the one on the recorded ceiling.</b> It classifies as INSIDE,
    /// and the watch line sits ABOVE it — so a live reading in the warning band is this job exceeding its own
    /// recorded range rather than a restatement of the figure the compression grid is sized against. The five
    /// readings taken during #3044's review all classify INSIDE too, which is the anti-crying-wolf half; the
    /// largest of them, at 47.1% of the window, was the recorded ceiling when the record was sixteen runs
    /// long.</para>
    ///
    /// <para><b>The ceiling assertion below went RED on #3166's census and #3174's re-derived grid answered
    /// it.</b> Against the 750 s line a 15-minute slot produced, 896 s classified <c>ApproachingSlot</c> and
    /// sat 146 s above the watch line, so the relationship this test is named for had inverted. It was
    /// restored by moving the geometry — the window the hour can spare is 1,260 s, so the line is 1,050 s —
    /// and not by re-typing the expected band, which would have hidden it while deciding nothing.</para>
    ///
    /// <para>Both boundaries are pinned inclusive on purpose: the wall matches the build-time assertion's
    /// <c>&lt;</c>, so a value AT the window width fails both.</para>
    /// </summary>
    [Fact]
    public void TheRefreshSlotClassifier_BandsTheLiveReadings_AndKeepsTheWatchLineAboveTheRecordedCeiling()
    {
        /* The five live readings from #3044's review, in the order they were taken. */
        foreach (var seconds in new double[] { 335, 594, 465, 359, 293 })
        {
            Assert.Equal(
                TimescaleSupport.RefreshSlotHeadroom.InsideSlot,
                TimescaleSupport.ClassifyRefreshSlotHeadroom(seconds));
        }

        /* THE RELATIONSHIP, as an assertion: the number the grid is sized against is INSIDE the slot and
           below the watch line, so the warning band is reserved for readings the record has no instance of. */
        Assert.Equal(
            TimescaleSupport.RefreshSlotHeadroom.InsideSlot,
            TimescaleSupport.ClassifyRefreshSlotHeadroom(
                TimescaleSupport.HeaviestHourlyRefreshObservedCeilingSeconds));
        Assert.True(
            TimescaleSupport.HeaviestHourlyRefreshObservedCeilingSeconds < TimescaleSupport.HeaviestRefreshWatchLineSeconds,
            "the recorded ceiling classifies as a warning again, so the watch line no longer reports anything "
            + "the grid's own sizing figure does not already say");

        /* Boundaries, inclusive both times. The watch line is the one the classifier reads: the lower of the
           lead-time line and the io hourly's start (#11477). */
        Assert.Equal(
            TimescaleSupport.RefreshSlotHeadroom.InsideSlot,
            TimescaleSupport.ClassifyRefreshSlotHeadroom(TimescaleSupport.HeaviestRefreshWatchLineSeconds - 1));
        Assert.Equal(
            TimescaleSupport.RefreshSlotHeadroom.ApproachingSlot,
            TimescaleSupport.ClassifyRefreshSlotHeadroom(TimescaleSupport.HeaviestRefreshWatchLineSeconds));
        Assert.Equal(
            TimescaleSupport.RefreshSlotHeadroom.ApproachingSlot,
            TimescaleSupport.ClassifyRefreshSlotHeadroom(TimescaleSupport.RefreshPhaseSlotSeconds - 1));
        Assert.Equal(
            TimescaleSupport.RefreshSlotHeadroom.SlotExceeded,
            TimescaleSupport.ClassifyRefreshSlotHeadroom(TimescaleSupport.RefreshPhaseSlotSeconds));

        /* The pre-narrowing band (#3012's 3,301-6,330 s) is what invalidation looks like. */
        Assert.Equal(
            TimescaleSupport.RefreshSlotHeadroom.SlotExceeded,
            TimescaleSupport.ClassifyRefreshSlotHeadroom(3301));

        /* An impossible catalog reading costs the line, never the sweep. */
        Assert.Equal(
            TimescaleSupport.RefreshSlotHeadroom.InsideSlot,
            TimescaleSupport.ClassifyRefreshSlotHeadroom(-1));
        Assert.Equal(
            TimescaleSupport.RefreshSlotHeadroom.InsideSlot,
            TimescaleSupport.ClassifyRefreshSlotHeadroom(double.NaN));
    }

    /// <summary>
    /// The reason <see cref="TimescaleSupport.RefreshSlotWarningSeconds"/> rejects the alternative its doc
    /// comment names — window less one <see cref="TimescaleSupport.CompressionPhaseGuardMinutes"/> band —
    /// RE-TAKEN at #3174, because the reason it used to give stopped being true (#3107).
    ///
    /// <para><b>The old rejection was an ORDERING and the ordering is gone.</b> Under the uniform grid the
    /// guard was half a slot, the alternative was 480 s, and 480 s sat BELOW the recorded ceiling: a line
    /// under the ceiling warns on the very run the compression grid is sized against, which is the
    /// crying-wolf failure the five-sixths choice exists to avoid. Re-deriving the guard from the light
    /// refreshes' own ceiling shrank it from seven minutes to four, so the alternative rose to 1,020 s and
    /// now sits ABOVE the ceiling. Both lines clear it, they are 30 s apart, and lead time argues mildly FOR
    /// the lower one. The ordering therefore cannot carry the decision any more, and this test asserts that
    /// it cannot — the inversion is pinned rather than papered over, because a rejection whose stated reason
    /// has quietly reversed is worse than no rejection.</para>
    ///
    /// <para><b>What rejects it now is COUPLING, and that is asserted as the two derivations.</b> The
    /// alternative is a function of <see cref="TimescaleSupport.CompressionPhaseGuardMinutes"/>, which is a
    /// function of <see cref="TimescaleSupport.OtherHourlyRefreshObservedCeilingSeconds"/> — a measurement
    /// of the TWELVE OTHER refresh policies. So the alternative would move the heaviest refresh's watch line
    /// whenever a light refresh got slower, which is a dependency the watch line has no business having.
    /// Five sixths of <see cref="TimescaleSupport.RefreshPhaseSlotSeconds"/> depends on the window this job
    /// has to fit inside and on nothing else. Under the uniform grid both lines were functions of the same
    /// step, which is exactly why the argument had to be about ordering then and can be about coupling
    /// now.</para>
    ///
    /// <para><b>Coupling is a stable reason where a share of the readings is not.</b> How large a fraction of
    /// any quoted population a threshold would fire on moves as that population grows while the threshold
    /// and the decision behind it stand still. Which constants a line is a function of moves only when the
    /// derivations move, and then the decision genuinely does have to be re-taken — as it just was.</para>
    ///
    /// <para><b>RE-TAKEN AGAIN at #3653 (Q12), because the inversion this test pinned had reversed.</b> The
    /// three interval-honest hourly successors were APPENDED behind the legacy trio, re-deriving the window
    /// to 18 minutes, so the alternative became 1,080 - 240 = 840 s — 56 s BELOW the 896 s recorded ceiling.
    /// The ordering argument #3174 lost was briefly available again alongside the coupling one.</para>
    ///
    /// <para><b>AND RE-TAKEN A THIRD TIME at #3653 (LC), because the freeze reverses Q12's append.</b> The
    /// legacy trio left this grid entirely (into <see cref="TimescaleSupport.FrozenRollupAggregates"/>) and
    /// the successors took its three positions in <see cref="TimescaleSupport.HourlyAggregates"/> rather than
    /// staying appended behind it, so the window is back to #3174's 21 minutes and the alternative is back to
    /// 1,020 s — ABOVE the 896 s ceiling, exactly as it was between #3174 and Q12. The ordering argument is
    /// gone again and COUPLING is once more the only reason left; #3174's coupling paragraph above needed no
    /// change to say so, which is what makes it the durable half and the ordering paragraphs the transient
    /// ones.</para>
    /// </summary>
    [Fact]
    public void TheRejectedWatchLineAlternative_NoLongerSitsBelowTheRecordedCeiling_SoTheRejectionIsCouplingAgain()
    {
        /* Derived as the prose derives it, then held to the literal too — a re-derivation-only assertion
           agrees with any derivation, including one frozen at 480 or at Q12's 840. */
        var alternative =
            TimescaleSupport.RefreshPhaseSlotSeconds - (TimescaleSupport.CompressionPhaseGuardMinutes * 60);
        /* #10226: the 1,260 s window gives 1,260 - 240 = 1,020 s. */
        /* #12769: the 1,200 s window gives 1,200 - 240 = 960 s, still above the 896 s ceiling. */
        Assert.Equal(960, alternative);
        Assert.True(
            alternative < TimescaleSupport.RefreshSlotWarningSeconds,
            "the alternative is no longer the LOWER of the two lines, so the paragraph rejecting it as the "
            + "lower one is about something else now");

        /* THE INVERSION, pinned as it stands at LC's restored window: the alternative clears the recorded
           ceiling, so the ordering the rejection rested on at Q12 no longer discriminates between the two
           lines. If this ever goes back to false (a narrower window, or a ceiling re-derived upward), the
           ordering argument is available again alongside the coupling one — re-read #3107 and #3174 rather
           than editing this assertion. */
        var ceiling = TimescaleSupport.HeaviestHourlyRefreshObservedCeilingSeconds;
        Assert.True(
            ceiling < alternative,
            $"the {alternative} s alternative sits at or below the {ceiling} s recorded ceiling again, so the "
            + "ordering no longer discriminates and the coupling argument is the load-bearing one alone — "
            + "re-read #3107 and #3174 rather than editing this assertion");
        /* #5329: 900 - 896 = 4 s (was 124 s at the 1,260 s window): the alternative is still the higher of the
           two numbers, by almost nothing, so the ordering argument is nearly gone and the coupling is the
           load-bearing one. The next light member would reverse it, and this assertion is where that shows. */
        /* #10226: 1,020 - 896 = 124 s at the 1,260 s window. */
        /* #12769: 960 - 896 = 64 s at the 1,200 s window. */
        Assert.Equal(64, alternative - ceiling);

        /* The chosen line still clears the ceiling; the alternative would too. Stated as the verdicts the
           classifier produces where it can be (the ceiling against the shipped line) and as the inequality
           where it cannot (a line is a compile-time value and the classifier cannot be re-run against the
           alternative). The gap between the two lines is one guard band less one sixth of the window:
           240 - 210 = 30 s (was 240 - 180 = 60 during Q12). */
        Assert.Equal(
            TimescaleSupport.RefreshSlotHeadroom.InsideSlot,
            TimescaleSupport.ClassifyRefreshSlotHeadroom(ceiling));
        Assert.True(
            ceiling < TimescaleSupport.RefreshSlotWarningSeconds,
            $"the chosen {TimescaleSupport.RefreshSlotWarningSeconds} s line no longer sits above the "
            + $"{ceiling} s recorded ceiling");
        /* #10226: 1,050 - 1,020 = 30 s at the 1,260 s window. */
        /* #12769: 1,000 - 960 = 40 s at the 1,200 s window. */
        Assert.Equal(40, TimescaleSupport.RefreshSlotWarningSeconds - alternative);

        /* THE COUPLING, as the derivations rather than as prose. The alternative is the slot less one guard
           band, so it moves with the light class's declared width; the chosen line tracks only the window.
           What is asserted is the SECOND half, because that is the one a future change could break: a
           warning line that started depending on the guard fails the cross-multiplication below.

           The first half used to be asserted as `guard == ceil(OtherHourlyRefreshObservedCeilingSeconds/60)`,
           which said the alternative tracked a MEASUREMENT. #3188 declared the width, so it now tracks a
           scheduling choice instead - a narrower coupling and still a coupling, which is why the rejection
           on RefreshSlotWarningSeconds stands. That identity is gone rather than restated: it is false by
           design and it passed anyway, on 4 == ceil(226.8/60). */
        Assert.Equal(
            TimescaleSupport.RefreshPhaseSlotSeconds * 5,
            TimescaleSupport.RefreshSlotWarningSeconds * 6);
        Assert.Equal(
            TimescaleSupport.HeaviestRefreshWindowMinutes * 60,
            TimescaleSupport.RefreshPhaseSlotSeconds);

        /* The rule the inequalities above are read through: at or past the line warns, one second
           below it does not. Without this the ordering would be arithmetic with no stated consequence. The
           line the classifier reads is the lower of the lead-time line and the io hourly's start (#11477). */
        Assert.Equal(
            TimescaleSupport.RefreshSlotHeadroom.ApproachingSlot,
            TimescaleSupport.ClassifyRefreshSlotHeadroom(TimescaleSupport.HeaviestRefreshWatchLineSeconds));
        Assert.Equal(
            TimescaleSupport.RefreshSlotHeadroom.InsideSlot,
            TimescaleSupport.ClassifyRefreshSlotHeadroom(TimescaleSupport.HeaviestRefreshWatchLineSeconds - 1));

        /* And the lead time each line leaves, as the two figures rather than as the inequality between them
           — which is the same inequality asserted above and would add nothing on its own. The lower line
           leaves the larger margin, so lead time argues FOR it and cannot be part of its rejection; at LC's
           restored window the guard band (240 s) is unchanged and the sixth is 210 s (was 180 during Q12). */
        Assert.Equal(240, TimescaleSupport.RefreshPhaseSlotSeconds - alternative);
        /* #12769: 1,200 / 6 = 200 s of lead. */
        Assert.Equal(200, TimescaleSupport.RefreshPhaseSlotSeconds - TimescaleSupport.RefreshSlotWarningSeconds);
    }

    /// <summary>
    /// The reading carries the derived answers, so a caller cannot log the seconds and drop the verdict — and
    /// the headroom goes NEGATIVE past the wall rather than clamping, because how far through the wall a run
    /// went is what sizes the re-derivation.
    ///
    /// <para><b>The overrun case is DERIVED from the window, not written down (#3174).</b> It used to probe
    /// with a literal 1200 s and assert <c>-300</c>. That is a bound expressed over the grid and written as
    /// a value, and it fails in the worst way available: at a 20-minute geometry 1200 s IS the window, so
    /// the reading's headroom becomes 0, <c>Assert.Equal(-300, ...)</c> would be the only thing to notice —
    /// and had the expected figure been re-typed to match, the case would have stopped testing negative
    /// headroom while staying green. Derived, the probe is past the wall at every window width, and the
    /// overrun is asserted to be strictly positive so a degenerate geometry cannot make the case
    /// vacuous.</para>
    /// </summary>
    [Fact]
    public void TheRefreshSlotReading_CarriesItsOwnVerdict_AndReportsOverrunAsNegativeHeadroom()
    {
        var atTheCeiling = new HeaviestRefreshSlotReading(
            TimescaleSupport.HeaviestHourlyRefreshView,
            TimescaleSupport.HeaviestHourlyRefreshObservedCeilingSeconds);

        /* The recorded ceiling against LC's restored 1,260 s window: 896 / 1,260 = 71.1% of it and
           1,260 - 896 = 364 s clear (was 83.0% and 184 s of Q12's 1,080 s window), inside the routine band by
           154 s. That band assertion went RED on #3166's census against a 15-minute slot and #3174 answered
           it with geometry rather than with a renumbered band — see the classifier test for the ordering it
           restored; the freeze re-derived the geometry back to that same shape, and the band held. */
        Assert.Equal(TimescaleSupport.RefreshSlotHeadroom.InsideSlot, atTheCeiling.Headroom);
        /* #5329: the 1,140 s window leaves 1,140 - 896 = 244 s clear, 78.6% of the window. */
        /* #10226: the 1,260 s window leaves 1,260 - 896 = 364 s clear, 71.1% of the window. */
        /* #12769: the 1,200 s window leaves 1,200 - 896 = 304 s clear, 74.7% of the window. */
        Assert.Equal(304, atTheCeiling.ClearOfSlotSeconds);
        Assert.Equal(74.7, atTheCeiling.PercentOfSlot, 1);

        /* The lead-time line, five sixths of the window: 83.3% of it, 1,260 / 6 = 210 s clear (the percentage
           is the same five-sixths fraction at any window width). The run is past the watch line too, which is
           the lower of the two (#11477), so it is APPROACHING. */
        var atTheLeadLine = new HeaviestRefreshSlotReading(
            TimescaleSupport.HeaviestHourlyRefreshView, TimescaleSupport.RefreshSlotWarningSeconds);
        Assert.Equal(TimescaleSupport.RefreshSlotHeadroom.ApproachingSlot, atTheLeadLine.Headroom);
        /* #10226: the window is 1,260 s, so the sixth is 210 s clear. */
        /* #12769: the window is 1,200 s, so the sixth is 200 s clear. */
        Assert.Equal(200, atTheLeadLine.ClearOfSlotSeconds);
        Assert.Equal(83.3, atTheLeadLine.PercentOfSlot, 1);

        /* The watch line, which is where APPROACHING starts: the slot less the line is the clearance a run
           has left at that point, derived from the two named values. */
        var atTheWatchLine = new HeaviestRefreshSlotReading(
            TimescaleSupport.HeaviestHourlyRefreshView, TimescaleSupport.HeaviestRefreshWatchLineSeconds);
        Assert.Equal(TimescaleSupport.RefreshSlotHeadroom.ApproachingSlot, atTheWatchLine.Headroom);
        Assert.Equal(
            TimescaleSupport.RefreshPhaseSlotSeconds - TimescaleSupport.HeaviestRefreshWatchLineSeconds,
            atTheWatchLine.ClearOfSlotSeconds);

        /* OVERRUN, derived: a run one sixth of the window past the wall. The sixth is the same fraction the
           watch line is expressed over, so this needs no second chosen number, and it is asserted positive
           first — a zero overrun would make every assertion below pass while testing nothing. */
        var overrunBy = TimescaleSupport.RefreshPhaseSlotSeconds / 6;
        Assert.True(
            overrunBy > 0,
            "the derived overrun is zero, so the negative-headroom case below is vacuous — the window has "
            + "collapsed and the grid needs re-deriving (#3174)");

        var through = new HeaviestRefreshSlotReading(
            TimescaleSupport.HeaviestHourlyRefreshView, TimescaleSupport.RefreshPhaseSlotSeconds + overrunBy);
        Assert.Equal(TimescaleSupport.RefreshSlotHeadroom.SlotExceeded, through.Headroom);
        Assert.Equal(-overrunBy, through.ClearOfSlotSeconds);
        Assert.True(
            through.ClearOfSlotSeconds < 0,
            "headroom past the wall is not negative, so the overrun clamps instead of reporting how far "
            + "through the wall the run went");
    }

    /// <summary>
    /// The log level is proportionate: Debug for the routine band (an hourly Information line about a healthy
    /// job is how a signal gets buried), Warning while the grid's precondition still holds, Error once it is
    /// false. A null reading — a fresh store, a plain-PostgreSQL store, a swallowed read — says NOTHING rather
    /// than logging a zero, which would read as "finished instantly".
    /// </summary>
    [Fact]
    public void TheRefreshSlotLogLine_IsLeveledByBand_AndSaysNothingWithoutAReading()
    {
        var quiet = new CapturingTestLogger();
        TimescaleSupport.LogHeaviestRefreshSlotHeadroom(null, quiet);
        Assert.Equal("(no log lines captured)", quiet.Joined);

        /* THE ROUTINE-BAND CASE IS FED THE GRID'S OWN SIZING FIGURE, which is what makes asserting Debug
           here worth anything. The recorded ceiling is 896 s, 71.1% of the 1,260 s slot and 4 s below the
           900 s watch line (the io hourly's start, #11477) — so
           ClassifyRefreshSlotHeadroom bands it InsideSlot and the line comes out at Debug. A lower literal
           would cover the level table just as well while dropping the claim this case exists to hold: that
           the figure the grid is SIZED AROUND is a routine reading, not a warning. Because both sides are
           read from TimescaleSupport rather than written as literals here, the two can only meet by a real
           change — a census raising the ceiling (#3166) or a re-derivation narrowing the slot (#3174,
           #3178) — and when they do, this case goes red instead of the product quietly calling its own
           sizing figure a warning. */
        var inside = new CapturingTestLogger();
        TimescaleSupport.LogHeaviestRefreshSlotHeadroom(
            new HeaviestRefreshSlotReading(
                TimescaleSupport.HeaviestHourlyRefreshView,
                TimescaleSupport.HeaviestHourlyRefreshObservedCeilingSeconds),
            inside);
        Assert.StartsWith("Debug:", inside.Joined, StringComparison.Ordinal);
        Assert.Contains(TimescaleSupport.HeaviestHourlyRefreshView, inside.Joined, StringComparison.Ordinal);

        var approaching = new CapturingTestLogger();
        TimescaleSupport.LogHeaviestRefreshSlotHeadroom(
            new HeaviestRefreshSlotReading(
                TimescaleSupport.HeaviestHourlyRefreshView, TimescaleSupport.HeaviestRefreshWatchLineSeconds),
            approaching);
        Assert.StartsWith("Warning:", approaching.Joined, StringComparison.Ordinal);

        /* #3119: the Warning line names the route that can answer a maximum question. The hourly
           self-metrics series serves a last-snapshot-per-day point, so it cannot stand alone as the
           per-run history an operator following this line goes looking for. */
        Assert.Contains("timescaledb_information.job_history", approaching.Joined, StringComparison.Ordinal);

        /* #3175: and the line says WHEN that route is empty, which is the half a pointer cannot carry on its
           own. job_history only records executions where timescaledb.enable_job_execution_logging is on, it
           is off by default, and the conf block that sets it cannot be healed onto an older cluster - so an
           operator following this line on such a store gets zero rows and reads them as a quiet hour.
           Pinned because the shape is a known one: get_store_metrics' description pin has required this same
           route to be NAMED since #3119 and passed the whole time the route answered nothing there. A pin on
           a pointer's presence cannot tell you the thing pointed at replies. */
        Assert.Contains("enable_job_execution_logging", approaching.Joined, StringComparison.Ordinal);

        var exceeded = new CapturingTestLogger();
        TimescaleSupport.LogHeaviestRefreshSlotHeadroom(
            new HeaviestRefreshSlotReading(
                TimescaleSupport.HeaviestHourlyRefreshView, TimescaleSupport.RefreshPhaseSlotSeconds),
            exceeded);
        Assert.StartsWith("Error:", exceeded.Joined, StringComparison.Ordinal);

        /* The breach line names the REMEDY the code's own envelope states — re-derive #3035's grid — and not
           #2136's "extend the job's schedule_interval", which for this job changes what the aggregate
           materializes (the hourly schedule interval is also its end_offset) and does nothing about the
           slot. */
        Assert.Contains("#3035", exceeded.Joined, StringComparison.Ordinal);
        Assert.DoesNotContain("schedule_interval", exceeded.Joined, StringComparison.Ordinal);
    }

    /// <summary>
    /// A heaviest run that is still going when the io hourly's refresh starts is APPROACHING the slot, and the wall stays
    /// where the compression grid's precondition is false (#11477).
    ///
    /// <para><b>The probes are derived from the two views' own minutes on the shipped phase map.</b> The io hourly starts a
    /// whole number of minutes after the heaviest refresh, and a run longer than that overlaps it while still under the
    /// five-sixths lead-time line. The vacuity guard says so first: the io hourly's start has to be the LOWER of the two
    /// lines, or the probe between them covers nothing and the case is not about this finding.</para>
    /// </summary>
    [Fact]
    public void ARunThatReachesTheIoHourlysStart_IsApproachingTheSlot_AndTheWallStaysAtTheSlot()
    {
        var ioStart =
            (TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.QueryStatsIoHourlyView)
                - TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.HeaviestHourlyRefreshView)) * 60;
        Assert.Equal(ioStart, TimescaleSupport.QueryStatsIoHourlyStartOffsetSeconds);

        var overlapping = (ioStart + TimescaleSupport.RefreshSlotWarningSeconds) / 2;
        Assert.True(
            ioStart > 0 && ioStart < overlapping && overlapping < TimescaleSupport.RefreshSlotWarningSeconds,
            $"a {overlapping}s run is not between the io hourly's {ioStart}s start and the "
            + $"{TimescaleSupport.RefreshSlotWarningSeconds}s lead-time line, so the io hourly's start is no longer "
            + "the lower of the two lines and this case no longer covers the band it names");

        /* The recorded ceiling is inside the routine band, so the grid's own sizing figure stays a Debug line. */
        Assert.True(TimescaleSupport.HeaviestHourlyRefreshObservedCeilingSeconds < ioStart);
        Assert.Equal(
            TimescaleSupport.RefreshSlotHeadroom.InsideSlot,
            TimescaleSupport.ClassifyRefreshSlotHeadroom(ioStart - 1));
        Assert.Equal(
            TimescaleSupport.RefreshSlotHeadroom.ApproachingSlot,
            TimescaleSupport.ClassifyRefreshSlotHeadroom(ioStart));
        Assert.Equal(
            TimescaleSupport.RefreshSlotHeadroom.ApproachingSlot,
            TimescaleSupport.ClassifyRefreshSlotHeadroom(overlapping));

        /* The wall is the slot, not the io hourly's start: a run under it keeps the grid's precondition true. */
        Assert.Equal(
            TimescaleSupport.RefreshSlotHeadroom.ApproachingSlot,
            TimescaleSupport.ClassifyRefreshSlotHeadroom(TimescaleSupport.RefreshPhaseSlotSeconds - 1));
        Assert.Equal(
            TimescaleSupport.RefreshSlotHeadroom.SlotExceeded,
            TimescaleSupport.ClassifyRefreshSlotHeadroom(TimescaleSupport.RefreshPhaseSlotSeconds));

        /* The watch's log line follows the band: Warning for the overlapping run, and it names the io hourly so an
           operator knows which refresh the run now overlaps; Debug one second before the io hourly's start. */
        var overlappingLog = new CapturingTestLogger();
        TimescaleSupport.LogHeaviestRefreshSlotHeadroom(
            new HeaviestRefreshSlotReading(TimescaleSupport.HeaviestHourlyRefreshView, overlapping), overlappingLog);
        Assert.StartsWith("Warning:", overlappingLog.Joined, StringComparison.Ordinal);
        Assert.Contains(TimescaleSupport.QueryStatsIoHourlyView, overlappingLog.Joined, StringComparison.Ordinal);

        var routineLog = new CapturingTestLogger();
        TimescaleSupport.LogHeaviestRefreshSlotHeadroom(
            new HeaviestRefreshSlotReading(TimescaleSupport.HeaviestHourlyRefreshView, ioStart - 1), routineLog);
        Assert.StartsWith("Debug:", routineLog.Joined, StringComparison.Ordinal);
    }

    /// <summary>
    /// The io hourly's minute is at or after the whole minutes of its own end offset (#11477): a refresh that starts earlier
    /// in the hour than its end offset reaches materializes only to the hour before the one just closed, so every run would
    /// stop one hour short. A relation between the two named values, not a pin of either.
    /// </summary>
    [Fact]
    public void TheIoHourlysMinute_IsAtOrAfterTheWholeMinutesOfItsEndOffset()
    {
        var parts = TimescaleSupport.QueryStatsIoHourlyEndOffset.Split(' ');
        Assert.True(
            parts.Length == 2 && parts[1] == "minutes",
            $"the io hourly's end offset '{TimescaleSupport.QueryStatsIoHourlyEndOffset}' is no longer a whole number of "
            + "minutes, so the minute-of-hour comparison below has to be restated for its unit");

        var endOffsetMinutes = int.Parse(parts[0], CultureInfo.InvariantCulture);
        Assert.True(
            endOffsetMinutes > 0 && endOffsetMinutes < TimescaleSupport.MinutesInHourlyCadence,
            $"the io hourly's {endOffsetMinutes}-minute end offset is not inside the hour, so a minute-of-hour cannot be compared to it");
        Assert.True(
            TimescaleSupport.QueryStatsIoHourlyRefreshMinute >= endOffsetMinutes,
            $"the io hourly refreshes at :{TimescaleSupport.QueryStatsIoHourlyRefreshMinute}, before the {endOffsetMinutes} "
            + "minutes its end offset reaches back, so each run would stop an hour short of the hour just closed");
    }

    /// <summary>
    /// The runtime read is keyed on the VIEW, through
    /// <see cref="TimescaleSupport.ContinuousAggregateRefreshStateSql"/>'s MEASURED OR-join.
    ///
    /// <para>Three properties, each of which was a live defect somewhere in this file's history. The
    /// materialization-hypertable identity alone reads back nothing, so both arms have to be present. A job
    /// id would name a different job on any other deployment, so the read must not be keyed on one. And a
    /// failed run's duration is not an envelope reading, which is why #2136's <c>last_run_status</c> filter is
    /// carried here too.</para>
    /// </summary>
    [Fact]
    public void TheHeaviestRefreshRuntimeRead_IsKeyedOnTheView_ThroughTheMeasuredJoin()
    {
        var sql = TimescaleSupport.HeaviestRefreshRuntimeSql;

        Assert.Contains("j.proc_name = 'policy_refresh_continuous_aggregate'", sql, StringComparison.Ordinal);
        Assert.Contains(
            $"ca.view_name = '{TimescaleSupport.HeaviestHourlyRefreshView}'", sql, StringComparison.Ordinal);
        Assert.Contains("ca.view_schema = 'collect'", sql, StringComparison.Ordinal);

        /* BOTH arms of the measured OR-join — the materialization-only form shipped once and found nothing. */
        Assert.Contains(
            "ca.view_schema = j.hypertable_schema AND ca.view_name = j.hypertable_name",
            sql, StringComparison.Ordinal);
        Assert.Contains(
            "ca.materialization_hypertable_schema = j.hypertable_schema AND ca.materialization_hypertable_name = j.hypertable_name",
            sql, StringComparison.Ordinal);

        /* The duration comes from job_stats and only from a SUCCESSFUL run. */
        Assert.Contains("js.last_run_duration", sql, StringComparison.Ordinal);
        Assert.Contains("js.last_run_status = 'Success'", sql, StringComparison.Ordinal);

        /* Not keyed on a job id, which is per-deployment. */
        Assert.DoesNotContain("job_id =", sql, StringComparison.Ordinal);

        /* The live test corroborates the join by re-running this statement with ONLY its status filter
           spliced out. That splice is string work on a verbatim literal in a CRLF file, so it is pinned HERE
           rather than discovered against a live store: a splice that silently matched nothing would leave the
           live test running the unmodified statement and passing for the wrong reason — the "test that agrees
           with any derivation" failure, one layer down. */
        var relaxed = sql
            .Replace("\r\n", "\n", StringComparison.Ordinal)
            .Replace("\nAND   js.last_run_status = 'Success'", "", StringComparison.Ordinal);

        Assert.DoesNotContain("last_run_status", relaxed, StringComparison.Ordinal);
        Assert.Contains("ca.view_schema = 'collect'", relaxed, StringComparison.Ordinal);
        Assert.Equal(
            sql.Replace("\r\n", "\n", StringComparison.Ordinal).Length - "\nAND   js.last_run_status = 'Success'".Length,
            relaxed.Length);
    }

    /// <summary>
    /// The reason #3044 is a LOG LINE and not a second self-alert, pinned so the coincidence it rests on
    /// cannot rot silently.
    ///
    /// <para>#2136's Store Job Over Cadence warns at a store-backed percent of a job's OWN schedule interval,
    /// default 25. For an hourly job that is 900 s. So an alert at the same place would fire on the same job,
    /// the same reading and the same hour as #2136 does, which is what rules the alert form out.</para>
    ///
    /// <para><b>The 900 s was exactly one refresh slot until #3174, and now it is not — which is why the
    /// relationship this test pins is an ORDERING rather than an equality.</b> The knob was
    /// <c>100 / RefreshPhaseSlots</c>; the re-derived grid has no uniform slot count, and V57's applied
    /// column default means the figure cannot move without a rung
    /// (<see cref="TimescaleSupport.RefreshSlotPercentOfHourlyCadence"/>). So the knob lands 360 s INSIDE
    /// the window the compression grid assumes a refresh fits in, which is the safe direction: #2136 speaks
    /// before the wall rather than after it. What is asserted is that ordering, plus the two ways it can
    /// break — the knob's clamp letting an operator move the effective line past the wall, and a future
    /// re-derivation shrinking the window below where the knob already fires.</para>
    ///
    /// <para><b>The knob is clamped [5, 100] with no relationship to the grid at all.</b> At the clamp's top
    /// it lands at 3,600 s, well past the window, with the grid's precondition broken and nothing said —
    /// which is the whole argument for a bound derived from the grid instead, and #3044's line is that
    /// bound.</para>
    /// </summary>
    [Fact]
    public void TheJobCadenceKnob_FiresInsideTheWindow_WhichIsWhyTheSlotWatchIsSeparate()
    {
        var hourlyCadenceSeconds = (int)TimescaleSupport.HourlyRefreshScheduleSpan.TotalSeconds;

        Assert.Equal(3600, hourlyCadenceSeconds);

        /* #2136's shipped default, and where it lands on an hourly job today. */
        const int ShippedWarnPercent = 25;
        Assert.Equal(
            ShippedWarnPercent, new DarlingConfig().Alerts.StoreJobCadenceWarnPercent);
        Assert.Equal(
            ShippedWarnPercent, TimescaleSupport.RefreshSlotPercentOfHourlyCadence);
        Assert.Equal(900, hourlyCadenceSeconds * ShippedWarnPercent / 100);

        /* THE ORDERING, which is what survives the grid re-derivation: the knob fires strictly inside the
           window, so it arrives before #3035's precondition is false rather than after. A window that shrank
           below 900 s would put #2136 past the wall, and that is red here. */
        Assert.True(
            hourlyCadenceSeconds * ShippedWarnPercent / 100 < TimescaleSupport.RefreshPhaseSlotSeconds,
            $"#2136's shipped default fires at {hourlyCadenceSeconds * ShippedWarnPercent / 100}s against a "
            + $"{TimescaleSupport.RefreshPhaseSlotSeconds}s window — at or past the wall, so the cadence alert "
            + "would arrive after #3035's precondition is already false. The knob cannot move without a rung "
            + "(V57), so the repair is the grid");
        /* #3653's LC freeze restores the 1,260 s window, leaving the knob 360 s inside the wall (was 180
           inside Q12's 1,080 s window, before the freeze moved the legacy trio off this grid). */
        /* #5329: the two io hourlies take the window to 1,140 s, so the knob sits 240 s inside the wall. */
        /* #10226: the freeze takes the window back to 1,260 s, so the knob sits 360 s inside the wall. */
        /* #12769: the window is 1,200 s, so the knob sits 300 s inside the wall. */
        Assert.Equal(300, TimescaleSupport.RefreshPhaseSlotSeconds - (hourlyCadenceSeconds * ShippedWarnPercent / 100));

        /* And where the knob's own clamp lets an operator move it to — well past the wall, with the
           grid's precondition broken and nothing said. */
        Assert.True(
            hourlyCadenceSeconds * 100 / 100 > TimescaleSupport.RefreshPhaseSlotSeconds,
            "the knob's clamp can no longer be raised past the window, so the argument for a separate "
            + "grid-derived line has changed");

        /* THE ORDERING BETWEEN THE TWO SIGNALS INVERTED at #3174, COLLAPSED TO A COINCIDENCE at #3653 (Q12),
           and REOPENED at #3653 (LC) — each asserted in its direction rather than left to be discovered.
           #3044's watch used to fire at 750 s, BEFORE #2136's 900 s default; #3174's 21-minute window put it
           at 1,050 s, AFTER it, which was forced: the watch line has to clear the 896 s ceiling and the knob
           is frozen at 900 s by V57, and 896 < window * 50 < 900 has no integer solution. Q12 re-derived the
           window to 18 minutes when the three successors were appended behind the legacy trio, and
           18 * 50 = 900 EXACTLY — the one integer window whose five-sixths line lands ON the knob. LC's
           freeze moved the legacy trio off the grid and put the successors in its three positions instead,
           re-deriving the window back to 21 minutes and the watch line back to 1,050 s — AFTER the knob
           again, by the same 150 s #3174 originally measured. The gap is pinned as an inequality rather than
           an equality now that the coincidence is gone; a window of 18 minutes exactly would restore it, and
           the assertion below says so by failing on that width. What is asserted here is the five-sixths
           LEAD-TIME line (RefreshSlotWarningSeconds). The line the live watch speaks at is the lower of that
           and the io hourly's start (HeaviestRefreshWatchLineSeconds, #11477), which lands on the knob's 900 s. */
        Assert.True(
            hourlyCadenceSeconds * ShippedWarnPercent / 100 < TimescaleSupport.RefreshSlotWarningSeconds,
            $"the knob's {hourlyCadenceSeconds * ShippedWarnPercent / 100} s line no longer fires strictly "
            + $"before the {TimescaleSupport.RefreshSlotWarningSeconds} s watch line, so the two signals have "
            + "collapsed to a coincidence again — re-read #3174 and Q12 rather than editing this assertion");
        /* #5329: 950 - 900 = 50 s (was 150 s at the 1,260 s window). */
        /* #10226: the freeze takes the window back to 1,260 s, so 1,050 - 900 = 150 s. */
        /* #12769: the line is 1,000 s, so 1,000 - 900 = 100 s. */
        Assert.Equal(100, TimescaleSupport.RefreshSlotWarningSeconds - (hourlyCadenceSeconds * ShippedWarnPercent / 100));
        Assert.True(
            hourlyCadenceSeconds * ShippedWarnPercent / 100 <= TimescaleSupport.RefreshSlotWarningSeconds
            && TimescaleSupport.RefreshSlotWarningSeconds < TimescaleSupport.RefreshPhaseSlotSeconds,
            "the three lines are no longer ordered knob <= watch < wall");

        /* And the evidence that #2136 does not know this job's size, as a number rather than as prose:
           the recorded ceiling is 24.9% of the same cadence, while the clamp in DarlingAlertSettings is
           justified on "the production worst runs ~7% of cadence" — 252 s, well under half of it. Pinned so
           the doc comment's claim cannot quietly stop being true. */
        Assert.Equal(
            24.9,
            100.0 * TimescaleSupport.HeaviestHourlyRefreshObservedCeilingSeconds / hourlyCadenceSeconds,
            1);
        Assert.True(
            hourlyCadenceSeconds * 7 / 100 * 2 < TimescaleSupport.HeaviestHourlyRefreshObservedCeilingSeconds,
            "the ~7%-of-cadence figure #2136's clamp is justified on is no longer under half the heaviest "
            + "refresh's recorded ceiling, so the two calibrations may have been reconciled — re-read both");
    }

    /// <summary>
    /// The #3044 read against a LIVE TimescaleDB catalog: it resolves, its join finds the heaviest refresh's
    /// own policy, and with no completed run yet it returns an HONEST EMPTY rather than a swallowed error.
    ///
    /// <para><b>Why this is the shape rather than an end-to-end duration reading.</b> Driving a real
    /// <c>last_run_duration</c> needs the actual scheduler — foreground <c>run_job</c> does NOT update that
    /// accounting, which CI proved on <c>StoreSelfMetricsTests</c>' first version — so a duration assertion
    /// here would mean arming, polling and parking a refresh policy for the sake of a column whose behaviour
    /// that test already pins. What is unproven without a live store is everything else: that the three-way
    /// join resolves, that <c>USING (job_id)</c> is unambiguous across it, that the column names and the
    /// <c>EXTRACT ... ::double precision</c> cast exist on this runtime, and that the OR-join actually finds a
    /// view — the exact defect that shipped once, when the materialization-only form read back nothing.</para>
    ///
    /// <para><b>The load-bearing assertion is that the logger stayed silent.</b>
    /// <see cref="TimescaleSupport.ReadHeaviestRefreshRuntimeAsync"/> is failure-isolated to null, so a wrong
    /// column, a broken join or a bad cast all return null too — indistinguishable from "no successful run
    /// yet" by the return value alone. The Debug line it emits on failure is what separates them, so a silent
    /// null is the proof and a null on its own would be worth nothing.</para>
    ///
    /// <para>And the join is corroborated INDEPENDENTLY, the way
    /// <see cref="RefreshPolicyCountAsync"/> corroborates its sibling: the shipped statement is re-run with
    /// only its <c>last_run_status</c> filter spliced out — the shipped text, not a retyped copy — and must
    /// then find exactly the policy a proc_name-only count says exists. That is what tells "no Success run
    /// yet" apart from "the read cannot find the job".</para>
    /// </summary>
    [Fact]
    public async Task HeaviestRefreshRuntimeRead_ResolvesAndFindsThePolicy_AndIsHonestlyEmptyBeforeAnyRun_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live refresh-slot read test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

        const string Heaviest = TimescaleSupport.HeaviestHourlyRefreshView;

        /* Creating the aggregates changes compose's tier routing, so snapshot and restore. */
        var preexistingCaggs = await ExistingCaggsAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            var createLog = new CapturingTestLogger();
            Assert.True(await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, createLog, ct) > 0,
                $"the fixture did not build the aggregates; {createLog.Joined}");

            /* (1) The shipped statement RESOLVES on this runtime. Executed for its side effect of not
                   throwing — the columns, the three-way join and the cast are all only checkable here. */
            long rows;
            using (var shipped = new NpgsqlCommand(TimescaleSupport.HeaviestRefreshRuntimeSql, connection))
            {
                rows = 0;
                using var reader = await shipped.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    rows++;
                }
            }

            Assert.True(rows <= 1, $"the read returned {rows} rows for one view; it must identify at most one policy");

            /* (2) The independent corroboration, in two steps so a failure at (3) names ONE cause instead of
                   a plausible-sounding guess. First: refresh jobs exist at all, counted on nothing this read
                   joins on. Second: the heaviest view exists as a continuous aggregate, so "the fixture did
                   not build THIS view" is separated from "the join cannot reach it". */
            Assert.True(await RefreshPolicyCountAsync(connection, ct) > 0,
                "no continuous-aggregate refresh job exists at all — the fixture did not build the aggregates");

            Assert.Contains(Heaviest, await ExistingCaggsAsync(connection, ct), StringComparer.Ordinal);

            /* (3) The join finds THAT policy. The shipped text with only its status filter spliced out, so
                   this cannot pass against a statement the product does not ship. */
            var relaxed = TimescaleSupport.HeaviestRefreshRuntimeSql
                .Replace("\r\n", "\n", StringComparison.Ordinal)
                .Replace("\nAND   js.last_run_status = 'Success'", "", StringComparison.Ordinal);
            Assert.DoesNotContain("last_run_status", relaxed, StringComparison.Ordinal);

            using (var probe = new NpgsqlCommand(relaxed, connection))
            {
                using var reader = await probe.ExecuteReaderAsync(ct);
                /* The message states what was observed and offers the candidates as candidates — it must not
                   assert a cause it has not established, the discipline this file's own converge catch is
                   written to. The two checks above have already ruled out an empty store and a missing view. */
                Assert.True(await reader.ReadAsync(ct),
                    $"the OR-join found no refresh policy for {Heaviest}, though refresh jobs exist and the view "
                    + "does too. Candidates, not a conclusion: this runtime reports a continuous-aggregate job's "
                    + "identity under neither of the two names the join matches (the materialization-only form "
                    + "shipped once and read back nothing this way), or the view has no refresh policy of its own "
                    + "because EnsureContinuousAggregatesAsync's per-aggregate try swallowed a failure for it, or "
                    + "a sibling test on this shared fixture removed it.");
                Assert.Equal(Heaviest, reader.GetString(0));
            }

            /* (4) THE ASSERTION THIS TEST EXISTS FOR. No run has completed, so the reading is null — and the
                   logger must be SILENT, because a swallowed failure returns null too. */
            var readLog = new CapturingTestLogger();
            var reading = await TimescaleSupport.ReadHeaviestRefreshRuntimeAsync(connection, readLog, ct);

            Assert.Equal("(no log lines captured)", readLog.Joined);

            /* Either state is legitimate on a shared fixture — what must never happen is a reading that
               came back through the catch. If a Success run HAS happened, hold it to the real contract. */
            if (reading is not null)
            {
                Assert.Equal(Heaviest, reading.View);
                Assert.True(reading.LastRunSeconds >= 0, $"a duration of {reading.LastRunSeconds}s is not a duration");
                Assert.Equal(TimescaleSupport.ClassifyRefreshSlotHeadroom(reading.LastRunSeconds), reading.Headroom);
            }
            else
            {
                Assert.Equal(0, rows);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await new LiveCleanupBatch(cleanup).DropContinuousAggregatesAsync(
                    (await ExistingCaggsAsync(cleanup, cleanupCt)).Except(preexistingCaggs, StringComparer.Ordinal), cleanupCt));
        }
    }

    /// <summary>
    /// Every hypertable this product owns gets a minute on the grid, and they stay SPREAD across it.
    ///
    /// <para><b>The spread is a property, not an accident of the modulo.</b> All the compression policies
    /// could share one minute as far as locks go — they compress different hypertables and so never contend
    /// with each other — but <see cref="TimescaleSupport.CompressAfterDays"/> and
    /// <see cref="TimescaleSupport.ChunkIntervalDays"/> are both 1 and TimescaleDB aligns 1-day chunks to the
    /// epoch, so every hypertable's newest closed chunk becomes eligible at the same UTC midnight. The number
    /// of policies sharing a minute is therefore the number of hypertables rewritten SIMULTANEOUSLY once a
    /// day, and collapsing the grid onto one minute would be this change introducing a burst rather than
    /// removing one. Pinned as a per-minute ceiling so that collapse is red.</para>
    ///
    /// <para>One assignment is pinned literally, on the catalog's FIRST entry, so appending a collector
    /// cannot move it and the pin does not have to be re-touched for unrelated work.</para>
    /// </summary>
    [Fact]
    public void EveryHypertableWeOwn_GetsACompressionMinuteOnTheGrid_AndTheyStaySpread()
    {
        Assert.Equal(TimescaleSupport.HypertableCount, TimescaleSupport.CompressionPhaseOrder.Count);
        Assert.Equal(TimescaleSupport.HypertableTables.Count + 1, TimescaleSupport.CompressionPhaseOrder.Count);
        Assert.Equal(TimescaleSupport.CollectionLogTable, TimescaleSupport.CompressionPhaseOrder[^1]);

        var byMinute = new Dictionary<int, List<string>>();
        foreach (var table in TimescaleSupport.CompressionPhaseOrder)
        {
            Assert.True(
                TimescaleSupport.TryCompressionPhaseMinutesFor(table, out var minute),
                $"{table} carries a compression policy but no phase, so its policy would be created finish-to-start and drift");
            Assert.Contains(minute, TimescaleSupport.CompressionPhaseMinutes);

            if (!byMinute.TryGetValue(minute, out var tables))
            {
                byMinute[minute] = tables = new List<string>();
            }

            tables.Add(table);
        }

        Assert.Equal(TimescaleSupport.CompressionPhaseMinutes.Count, byMinute.Count);

        /* The per-minute ceiling is the INPUT the band's width is derived from since #3174, so it is held to
           the constant rather than to a literal read off whatever the refreshes left over. A catalog grown
           past MaxPerMinute * BandMinutes reddens here, and the repair is a wider band — which the hour can
           only pay for out of the heaviest refresh's window. */
        var ceiling = (TimescaleSupport.CompressionPhaseOrder.Count + TimescaleSupport.CompressionPhaseMinutes.Count - 1)
            / TimescaleSupport.CompressionPhaseMinutes.Count;
        Assert.Equal(3, ceiling);
        Assert.Equal(TimescaleSupport.CompressionPhaseMaxPerMinute, ceiling);
        Assert.True(
            TimescaleSupport.HypertableCount
            <= TimescaleSupport.CompressionPhaseMaxPerMinute * TimescaleSupport.CompressionPhaseBandMinutes,
            $"{TimescaleSupport.HypertableCount} hypertables cannot spread over "
            + $"{TimescaleSupport.CompressionPhaseBandMinutes} minutes at "
            + $"{TimescaleSupport.CompressionPhaseMaxPerMinute} per minute — the band has to widen, out of "
            + "the heaviest refresh's window (#3174)");

        var crowded = byMinute.Where(kv => kv.Value.Count > ceiling).ToArray();
        Assert.True(crowded.Length == 0,
            "compression policies are bunched onto one minute, which is one simultaneous chunk rewrite per hypertable once a day: "
            + string.Join("; ", crowded.Select(kv => $":{kv.Key.ToString("00", CultureInfo.InvariantCulture)}={kv.Value.Count}")));

        Assert.Equal("wait_stats", TimescaleSupport.CompressionPhaseOrder[0]);
        Assert.True(TimescaleSupport.TryCompressionPhaseMinutesFor("wait_stats", out var waitStats));
        /* #8053: the band opens at :35, the minute after the heaviest refresh's window. */
        /* #12769: the band is 26 minutes, so it opens at :33. */
        Assert.Equal(33, waitStats);
        Assert.Equal(TimescaleSupport.CompressionPhaseMinutes[0], waitStats);

        /* A FOREIGN hypertable is left unphased rather than assigned a minute this code has no basis for
           choosing — CompressionPhaseOrder is derived from the catalog, so an unrecognised name means "not
           ours", never "forgotten". */
        Assert.False(TimescaleSupport.TryCompressionPhaseMinutesFor("someone_elses_hypertable", out _));
        Assert.False(TimescaleSupport.TryCompressionPhaseMinutesFor("", out _));

        /* Bare or collect.-qualified resolve to the SAME minute: the product passes the bare TargetTable,
           but the raw-name overload is reachable with a qualified one. */
        Assert.True(TimescaleSupport.TryCompressionPhaseMinutesFor("collect.wait_stats", out var qualified));
        Assert.Equal(waitStats, qualified);
    }

    /// <summary>
    /// The converge statements: identity is the HYPERTABLE, the job id only ever reaches
    /// <c>alter_job</c> as a bound <c>::integer</c>, and the phased form pins the schedule as well as the
    /// minute.
    ///
    /// <para>#3012's evidence names TimescaleDB job ids. Those are assigned per deployment and would name
    /// entirely different jobs on any other store, so a fix that encoded one would be correct on exactly one
    /// box. Unlike a refresh job, a compression job reports its own hypertable directly, which is why this
    /// read needs no catalog join to recover identity.</para>
    /// </summary>
    [Fact]
    public void CompressionScheduleConverge_OwnsCadenceAndPhase_KeyedOnTheHypertable_NeverAJobId()
    {
        var read = TimescaleSupport.CompressionPolicyStateSql;

        /* The same tolerant proc_name scoping the stuck-job reader uses, and NOTHING else: retuning a
           retention job would re-cadence the armed/paused machinery #1680 depends on. */
        Assert.Contains("proc_name LIKE '%compression%'", read, StringComparison.Ordinal);
        Assert.Contains("proc_name LIKE '%columnstore%'", read, StringComparison.Ordinal);
        Assert.DoesNotContain("policy_retention", read, StringComparison.Ordinal);
        Assert.DoesNotContain("policy_refresh_continuous_aggregate", read, StringComparison.Ordinal);

        Assert.Contains("j.hypertable_name", read, StringComparison.Ordinal);

        /* Cadence as SECONDS so '01:00:00' and '1 hour' cannot read as a difference and re-alter the same
           job on every start; phase as a minute already converted to UTC, because a bare EXTRACT would read
           the SESSION time zone and skew the whole store on a quarter-hour zone. */
        Assert.Contains("EXTRACT(EPOCH FROM j.schedule_interval)::bigint", read, StringComparison.Ordinal);
        Assert.Contains("j.fixed_schedule", read, StringComparison.Ordinal);
        Assert.Contains("EXTRACT(MINUTE FROM j.initial_start AT TIME ZONE 'UTC')::int", read, StringComparison.Ordinal);

        /* The staleness test is deliberately NOT in the WHERE clause, and it cannot be: the wanted minute
           is per hypertable, so no single SQL literal stands for it and a job stale only on its phase would
           be filtered out before the caller ever saw it. */
        Assert.DoesNotContain("IS DISTINCT FROM", read, StringComparison.Ordinal);

        /* THE ORDINAL CONTRACT. The reader positions its columns by index, and hypertable_schema and
           #4510's compress_after_seconds were APPENDED rather than inserted precisely so no existing index
           moved — an ordinal shift in a column list is a defect only a live store can see, and it would
           silently read a phase out of a boolean. So hypertable_schema is asserted second-to-last and
           compress_after_seconds last, of exactly eight selected columns, which is the property the C#
           index depends on. */
        var selected = SelectedColumns(read);

        /* Control on the split itself: a CASE expression carries no top-level comma, so eight parts is the
           column count and not an artifact of splitting inside one. */
        Assert.Equal(8, selected.Length);
        Assert.StartsWith("j.job_id", selected[0], StringComparison.Ordinal);
        Assert.Equal("j.hypertable_schema", selected[6]);
        Assert.Contains("compress_after", selected[7], StringComparison.Ordinal);

        /* And the phase is gated on it: CompressionPhaseOrder holds BARE names, so a foreign hypertable
           called like one of ours must not inherit its minute. The cadence converge stays unscoped on
           purpose — that is #1778's reach. */
        Assert.Contains("j.hypertable_schema", read, StringComparison.Ordinal);
        Assert.DoesNotContain("hypertable_schema = ", read, StringComparison.Ordinal);

        /* THE FALLBACK'S SHAPE PARITY. fixed_schedule and initial_start are younger columns than
           schedule_interval, so a store that lacks them takes the narrow read rather than losing #1778's
           cadence converge along with a phase it cannot use. One reader serves both statements, so the
           narrow one's columns must be the wide one's FIRST FOUR, in the same order — a divergence there
           reads a phase out of the wrong column and only a live old-runtime store could see it. Raised by
           review. */
        var narrowSelected = SelectedColumns(TimescaleSupport.CompressionCadenceOnlyStateSql);

        Assert.Equal(4, narrowSelected.Length);
        Assert.Equal(selected[..4], narrowSelected);
        Assert.DoesNotContain("fixed_schedule", TimescaleSupport.CompressionCadenceOnlyStateSql, StringComparison.Ordinal);
        Assert.DoesNotContain("initial_start", TimescaleSupport.CompressionCadenceOnlyStateSql, StringComparison.Ordinal);
        Assert.DoesNotContain("hypertable_schema", TimescaleSupport.CompressionCadenceOnlyStateSql, StringComparison.Ordinal);

        /* Same scope as the wide read, so falling back cannot quietly change WHICH jobs get converged. */
        Assert.Contains("proc_name LIKE '%compression%'", TimescaleSupport.CompressionCadenceOnlyStateSql, StringComparison.Ordinal);
        Assert.Contains("proc_name LIKE '%columnstore%'", TimescaleSupport.CompressionCadenceOnlyStateSql, StringComparison.Ordinal);

        var phased = TimescaleSupport.SetCompressionSchedulePhaseSql;

        Assert.Contains("$1::integer", phased, StringComparison.Ordinal);
        Assert.Contains($"schedule_interval => INTERVAL '{TimescaleSupport.CompressScheduleInterval}'", phased, StringComparison.Ordinal);
        Assert.Contains("fixed_schedule => true", phased, StringComparison.Ordinal);
        Assert.Contains("($2::int * INTERVAL '1 minute')", phased, StringComparison.Ordinal);

        /* UTC, not the session time zone — a bare date_trunc('hour', now()) lands off-grid on the half-hour
           and quarter-hour zones. */
        Assert.Contains("now() AT TIME ZONE 'UTC'", phased, StringComparison.Ordinal);
        Assert.DoesNotContain("date_trunc('hour', now())", phased, StringComparison.Ordinal);

        /* Every un-named alter_job parameter means "leave unchanged", so the converge cannot arm a paused
           job. Load-bearing rather than defensive: the fixture idiom for a deterministic compression test
           is a policy created and parked at scheduled = false in one transaction (#1888). */
        Assert.DoesNotContain("scheduled =>", phased, StringComparison.Ordinal);
        Assert.DoesNotContain("next_start =>", phased, StringComparison.Ordinal);

        /* The FOREIGN-hypertable form is #1778's statement, unchanged: cadence only, so this code never
           decides when a hypertable it does not own compresses. */
        Assert.Equal(
            "SELECT alter_job($1::integer, schedule_interval => INTERVAL '1 hour')",
            TimescaleSupport.SetCompressionScheduleSql);
        Assert.DoesNotContain("fixed_schedule", TimescaleSupport.SetCompressionScheduleSql, StringComparison.Ordinal);
        Assert.DoesNotContain("initial_start", TimescaleSupport.SetCompressionScheduleSql, StringComparison.Ordinal);

        /* THE TWIN CROSS-CHECK, and it has to PARSE the literal rather than pin both sides to their own
           constant. Two independent literal pins force the edit on whichever side the editor happens to be
           looking at and force nothing on the other: change the interval to "30 minutes", update the string
           pin because it went red, and CompressScheduleSpan keeps an hour with its own pin still green. The
           consequence is not cosmetic — `desiredSeconds` in ConvergeCompressionScheduleAsync comes off the
           SPAN while the policy is created with the STRING, so a divergence makes `cadenceStale` true forever
           and the converge re-alters every compression policy on every service start. That is the exact
           "same interval read as a difference" failure the read's own doc comment is careful about,
           reintroduced through the twin. Same mechanism as
           TimescaleContinuousAggregateTests.EveryRetentionIntervalLiteral_EqualsItsTimeSpanTwin. Raised by
           review. */
        Assert.Equal("1 hour", TimescaleSupport.CompressScheduleInterval);
        Assert.Equal(ParsePostgresInterval(TimescaleSupport.CompressScheduleInterval), TimescaleSupport.CompressScheduleSpan);

        /* Control on the parser, in the identical form: it must return the value under test for the shipped
           literal AND reject a shape it cannot read, or a parser that answered TimeSpan.Zero to everything
           would make the assertion above vacuous the moment the literal changed. */
        Assert.Equal(TimeSpan.FromHours(1), ParsePostgresInterval("1 hour"));
        Assert.Equal(TimeSpan.FromDays(3), ParsePostgresInterval("3 days"));
        Assert.Equal(TimeSpan.Zero, ParsePostgresInterval("30 minutes"));
    }

    /// <summary>"1 hour" / "4 days" -> a <see cref="TimeSpan"/>, so a string literal and its
    /// <see cref="TimeSpan"/> twin can be compared against ONE representation instead of two hand-maintained
    /// ones. Unreadable shapes come back <see cref="TimeSpan.Zero"/> rather than throwing, which fails the
    /// comparison loudly instead of passing it quietly — deliberately the same shape as
    /// TimescaleContinuousAggregateTests' own parser, so the two do not disagree about what a literal
    /// means.</summary>
    private static TimeSpan ParsePostgresInterval(string interval)
    {
        var parts = interval.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length != 2 || !int.TryParse(parts[0], NumberStyles.Integer, CultureInfo.InvariantCulture, out var count))
        {
            return TimeSpan.Zero;
        }

        return parts[1].StartsWith("day", StringComparison.OrdinalIgnoreCase)
            ? TimeSpan.FromDays(count)
            : parts[1].StartsWith("hour", StringComparison.OrdinalIgnoreCase)
                ? TimeSpan.FromHours(count)
                : TimeSpan.Zero;
    }

    /// <summary>
    /// The refresh grid, minute by minute and view by view — and the compression grid's one input from it
    /// pinned separately.
    ///
    /// <para><b>Why a compression change pins the refresh assignment.</b> The stagger pin asserts that the
    /// phases are DISTINCT and on the right band, so a reordering that permutes which view gets which minute
    /// passes it. The compression grid is built by excluding the window
    /// <see cref="TimescaleSupport.HeaviestHourlyRefreshView"/> occupies, so a permutation that moved the
    /// heaviest refresh out of that window is exactly the edit that could put a compression minute back
    /// inside 896 s of refresh while every other pin in the tree stayed green. Both halves are asserted:
    /// the full assignment, and the heaviest view's own minute.</para>
    ///
    /// <para><b>The table is the whole map, not a sample, and #3185 moved the light band's half of it.</b>
    /// The heaviest refresh is answered by identity; the unbounded-cardinality light views take every
    /// fourth position from the first, and the deployment-bounded ones fill the positions those leave
    /// in registry order. So this table is also the readable statement of what "sixteen distinct minutes"
    /// resolves to on today's list — the one place a reader can see the grid without re-deriving it, and
    /// the one place the interleaving is visible as minutes rather than as a rule.</para>
    ///
    /// <para><b>RE-DERIVED at #3653 (Q12) by appending three successors, and RE-DERIVED AGAIN at #3653 (LC) by
    /// freezing their legacies off the grid — the derivation is in the table.</b> The freeze moved the legacy
    /// trio (<c>query_stats_hourly</c>, <c>procedure_stats_hourly</c>, <c>query_stats_db_hourly</c>) out of
    /// <see cref="TimescaleSupport.HourlyAggregates"/> into <see cref="TimescaleSupport.FrozenRollupAggregates"/>
    /// — the daily tier no longer needs them on the grid to stay hierarchical (LB's successor dailies cover the
    /// window above the freeze floor) — while the successors took the three positions the legacy trio held,
    /// rather than staying appended behind it. Thirteen hourly policies again, twelve of them light, so the band
    /// holds positions 0-11. <c>query_store_stats_hourly</c> and <c>query_store_stats_corrected_hourly</c> are
    /// the first two unbounded members (positions 0 and 4); <c>query_stats_interval_hourly</c> groups by
    /// statement like the legacy it replaces, so it is the THIRD unbounded member and takes position 2 * 4 = 8.
    /// The other two successors are deployment-bounded like their legacies and are dealt in registry order with
    /// the rest of that class, over the positions the unbounded set leaves (1, 2, 3, 5, 6, 7, 9, 10, 11):
    /// <c>procedure_stats_interval_hourly</c> takes 1, <c>query_stats_db_interval_hourly</c> takes 2, and the
    /// seven baseline members fill 3, 5, 6, 7, 9, 10, 11 in order — nine sub-3 s policies re-phased ONCE by the
    /// converge on the first start that carries this build, which is what the converge exists for. The heaviest
    /// moves back 18→15 with the band it follows.</para>
    /// </summary>
    [Fact]
    public void TheRefreshGridIsUnchanged_AndTheCompressionGridsOneInputFromItIsPinned()
    {
        var expected = new (string View, int Minute)[]
        {
            /* #3653 (LC): the Query Store family leads (unchanged since before Q12), then the three
               successors in the three positions their legacies held — not appended behind the family, which
               is what keeps the grid at thirteen policies instead of sixteen. */
            /* #8053: the corrected Query Store hourly is built FROM the interval hourly, so it is answered by
               identity with the hour's tail minute, :59, after its source's :16 slot and 19-minute window and
               after the compression band. It leaves the light band, which holds positions 0-12. Because the tail
               member's guard wraps onto the band's first three positions, the unbounded members start at position
               3 and take every fourth from there: query_store_stats_hourly 3, query_stats_interval_hourly 7,
               query_stats_io_hourly 11. The deployment-bounded members fill 0, 1, 2, 4, 5, 6, 8, 9, 10, 12 in
               registry order. */
            /* #10226, #12769: the query and procedure interval hourlies are frozen, off the grid, and the query_stats io
               hourly has a minute of its own. The light band holds positions 0-9, query_store_stats_hourly takes 3, the
               deployment-bounded members fill 0, 1, 2, 4, 5, 6, 7, 8, 9 in registry order, and the heaviest starts at
               :13. */
            (TimescaleSupport.QueryStoreStatsHourlyView, 3),
            (TimescaleSupport.QueryStoreStatsIntervalHourlyView, 13),
            (TimescaleSupport.QueryStoreStatsCorrectedHourlyView, 59),
            (TimescaleSupport.QueryStatsDbIntervalHourlyView, 0),
            /* #11477: the query_stats io hourly refreshes to 15 minutes before now, so it takes the first minute after the heaviest refresh's
               recorded run. */
            (TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.QueryStatsIoHourlyRefreshMinute),
            (TimescaleSupport.ProcedureStatsIoHourlyView, 1),
            (TimescaleSupport.PerfmonIntervalBaselineView, 2),
            (TimescaleSupport.WaitStatsCadenceBaselineView, 4),
            (TimescaleSupport.SessionStatsBaselineView, 5),
            (TimescaleSupport.QueryStatsBaselineView, 6),
            (TimescaleSupport.BlockedProcessBaselineView, 7),
            (TimescaleSupport.DeadlockBaselineView, 8),
            (TimescaleSupport.MemoryBaselineView, 9),
        };

        Assert.Equal(expected.Length, TimescaleSupport.HourlyRefreshPhaseOrder.Count);
        for (var index = 0; index < expected.Length; index++)
        {
            Assert.Equal(expected[index].View, TimescaleSupport.HourlyRefreshPhaseOrder[index]);
            Assert.Equal(expected[index].Minute, TimescaleSupport.RefreshPhaseMinutesFor(expected[index].View));
        }

        Assert.Equal(TimescaleSupport.QueryStoreStatsIntervalHourlyView, TimescaleSupport.HeaviestHourlyRefreshView);
        Assert.Equal(
            TimescaleSupport.HeaviestRefreshStartMinute,
            TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.HeaviestHourlyRefreshView));

        /* No compression minute falls inside the heaviest refresh's WINDOW — the property the permutation
           above would break. Expressed as the window rather than as a slot index, because a slot index
           needed a uniform step to exist. */
        Assert.Empty(
            Enumerable
                .Range(
                    TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.HeaviestHourlyRefreshView),
                    TimescaleSupport.HeaviestRefreshWindowMinutes)
                .Select(m => m % TimescaleSupport.MinutesInHourlyCadence)
                .Intersect(TimescaleSupport.CompressionPhaseMinutes));

        /* The daily refresh tier stays off the grid entirely, so nothing added here can drag one on. */
        Assert.Throws<ArgumentOutOfRangeException>(
            () => TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.QueryStatsDailyView));

        /* And the refresh STATEMENTS are untouched: still the refresh phase, still no compression in them.
           ProcedureStatsHourlyView is frozen off this grid since LC (FrozenRollupAggregates); its successor
           holds the position it used to and is what a live policy is built for now. */
        /* #10226: the procedure interval hourly is frozen too, and the procedure io hourly is the live policy. */
        var refreshSql = TimescaleSupport.AddHourlyRefreshPolicySql(TimescaleSupport.ProcedureStatsIoHourlyView);
        Assert.Contains($"INTERVAL '{TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.ProcedureStatsIoHourlyView).ToString(CultureInfo.InvariantCulture)} minutes'", refreshSql, StringComparison.Ordinal);
        Assert.Contains("add_continuous_aggregate_policy", refreshSql, StringComparison.Ordinal);
        Assert.DoesNotContain("compression", refreshSql, StringComparison.Ordinal);
        Assert.DoesNotContain("columnstore", refreshSql, StringComparison.Ordinal);
    }

    /// <summary>
    /// Compression has no DAILY tier to exempt, which is the whole answer to the question #3024's daily
    /// carve-out raises here.
    ///
    /// <para>#3024 left the daily refresh policies at a 3-day window on finish-to-start scheduling because a
    /// daily job's window is 3 days of scan against an 86,400-second cadence rather than a 3,600-second one,
    /// and it never appeared in the convoy. There is no counterpart on the compression side: ONE cadence
    /// constant exists, every policy is created with it, and the converge moves every policy to it — so the
    /// decision is not "which tier follows the convention", it is that there is only one tier. Pinned so a
    /// second cadence cannot be introduced without landing here, which is where the exemption question would
    /// then have to be answered.</para>
    /// </summary>
    [Fact]
    public void CompressionHasNoDailyTier_OneCadenceAndOnePhaseGridForEveryHypertable()
    {
        const string Anchor = "+ INTERVAL '1 hour' + INTERVAL '";

        var statements = TimescaleSupport.CompressionPhaseOrder
            .Select(t => TimescaleSupport.AddCompressionPolicySql(t))
            .ToArray();

        Assert.Equal(TimescaleSupport.HypertableCount, statements.Length);

        for (var i = 0; i < statements.Length; i++)
        {
            var sql = statements[i];

            /* #4510: the heaviest tables now render compress_after with an extra per-table offset
               (CompressAfterFor), so this checks the compress_after literal matches THAT table's own
               value rather than assuming every table shares the plain day literal. */
            Assert.Contains($"compress_after => INTERVAL '{TimescaleSupport.CompressAfterFor(TimescaleSupport.CompressionPhaseOrder[i])}'", sql, StringComparison.Ordinal);
            Assert.Contains($"schedule_interval => INTERVAL '{TimescaleSupport.CompressScheduleInterval}'", sql, StringComparison.Ordinal);
            Assert.Contains("if_not_exists => true", sql, StringComparison.Ordinal);
            Assert.Contains("initial_start => date_trunc('hour', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC' " + Anchor, sql, StringComparison.Ordinal);
        }

        /* THE CONTROL on the loop above: the statements really do differ in their minute, so those
           Assert.Contains calls were matching a per-table value and not one constant substring that happens
           to appear in all seventy strings. Recovered from the shipped text, then checked to cover the whole
           grid and nothing outside it. */
        var minutes = statements
            .Select(sql =>
            {
                var at = sql.IndexOf(Anchor, StringComparison.Ordinal) + Anchor.Length;
                var end = sql.IndexOf(' ', at);
                Assert.True(end > at, $"could not recover a phase from the shipped statement: {sql}");
                return int.Parse(sql[at..end], CultureInfo.InvariantCulture);
            })
            .ToArray();

        Assert.Equal(TimescaleSupport.CompressionPhaseMinutes.Count, minutes.Distinct().Count());
        Assert.Empty(minutes.Except(TimescaleSupport.CompressionPhaseMinutes));

        /* A foreign hypertable gets the statement with NO initial_start — the one shape that stays
           finish-to-start, and deliberately so. */
        var foreignSql = TimescaleSupport.AddCompressionPolicySql("collect.someone_elses_hypertable");
        Assert.DoesNotContain("initial_start", foreignSql, StringComparison.Ordinal);
        Assert.Contains($"schedule_interval => INTERVAL '{TimescaleSupport.CompressScheduleInterval}'", foreignSql, StringComparison.Ordinal);
    }

    /// <summary>
    /// The converge really references the phase-setting statement, read out of the IL — because a string pin
    /// asserts what a statement SAYS and never that anything runs it.
    ///
    /// <para><b>What this catches, measured rather than assumed.</b> It goes red when the phased branch is
    /// wired to the cadence-only statement — the phase computed, selected on, logged, and never written —
    /// which is the shape where the whole feature is inert and every other pin in this file stays green.
    /// That was proven by mutation.</para>
    ///
    /// <para><b>And what it does NOT catch, which matters more than what it does.</b> Making the branch
    /// GUARD always false leaves this pin green: the call is still emitted into the unreachable branch, so
    /// its presence in the IL says the statement is wired, not that the branch is taken. Reachability
    /// through that guard is only covered by the live converge test, which runs in CI's PostgreSQL job
    /// alone. Both of those were run; this comment records the boundary rather than implying there
    /// isn't one.</para>
    ///
    /// <para>Scanned inside the compiler-generated state machine, because an async method's body lives there
    /// after compilation and not in the source method. The cadence-only statement is the control: it has to
    /// appear too, so a scan that resolved nothing cannot satisfy this by finding zero of everything — and
    /// the state-machine name is asserted present first, for the same reason.</para>
    /// </summary>
    [Fact]
    public void ConvergeCompressionSchedule_ReferencesThePhaseStatement_NotOnlyTheCadenceOne()
    {
        const string Machine = "<ConvergeCompressionScheduleAsync>d__";
        const string Phase = "get_SetCompressionSchedulePhaseSql";
        const string Cadence = "get_SetCompressionScheduleSql";

        var assemblyPath = typeof(TimescaleSupport).Assembly.Location;
        Assert.True(File.Exists(assemblyPath), $"Storage assembly not found at '{assemblyPath}'.");

        var byMachine = IlCallSiteScanner.CountCallsByStateMachine(
            assemblyPath,
            [Machine],
            [Phase, Cadence]);

        Assert.True(byMachine.ContainsKey(Machine),
            $"no state machine whose name starts with {Machine} in {assemblyPath} — a renamed or inlined machine "
            + "would report zero calls to everything and satisfy this pin for the wrong reason");

        var counts = byMachine[Machine];

        Assert.True(counts[Phase] >= 1,
            "the converge never reads the phase-setting statement, so a deployed store's compression policies would keep drifting while every string pin stayed green");
        Assert.True(counts[Cadence] >= 1,
            "the converge never reads the cadence-only statement, so #1778's reach onto a foreign hypertable is gone");
    }

    /// <summary>
    /// THE PHASE PIN (#3035), live — the half that reaches already-deployed stores, and the only way to
    /// settle whether <c>add_compression_policy</c> behaves like the refresh function it is being modelled
    /// on.
    ///
    /// <para><b>The sibling question, answered by running it.</b>
    /// <c>add_continuous_aggregate_policy(if_not_exists =&gt; true)</c> RAISES <c>22023</c> against a policy
    /// whose window differs, which is what forced #3024's converge to run BEFORE its create.
    /// <c>add_compression_policy</c> was assumed to do the opposite — key on the policy EXISTING and skip
    /// quietly — and this test is what makes that an observation rather than an analogy. It matters twice
    /// over: it is why the compression create can stay where it is, ahead of the converge, and it is why
    /// the create path cannot move a deployed store at all.</para>
    ///
    /// <para><b>What it would mean for this test not to exist.</b> Every assertion the phase rests on is
    /// invisible to a string pin, because a string pin never runs the statement: that a policy created with
    /// <c>initial_start</c> comes back <c>fixed_schedule = true</c> (on which the converge's own no-op-ness
    /// rests — a store whose jobs read <c>false</c> would be re-altered on every start forever), that
    /// <c>alter_job</c> takes <c>schedule_interval</c>, <c>fixed_schedule</c> and <c>initial_start</c>
    /// together on this runtime, and that the minute survives the round trip through
    /// <c>timescaledb_information.jobs</c>.</para>
    ///
    /// <para><b>The #1581 interaction is checked too</b>, because a fixed schedule is the one thing that
    /// could plausibly break the stuck-job self-heal: it re-arms a job with
    /// <c>alter_job(next_start =&gt; now())</c>, which has to be accepted against a fixed-schedule job and
    /// has to leave it on its slot afterwards. Under finish-to-start a re-arm re-phases the job
    /// permanently, which is the drift this change removes.</para>
    /// </summary>
    [Fact]
    public async Task EndToEnd_CompressionSchedule_PinsADriftingPolicyToItsPhase_AndLeavesForeignHypertablesUnphased_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live compression-phase converge test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

        /* A REAL collector hypertable, because the phase is scoped by membership of CompressionPhaseOrder
           and a throwaway name would be skipped — which is a property worth having, and is asserted below
           against a planted foreign hypertable. */
        const string Owned = "wait_stats";
        const string Foreign = "tick3035_foreign";
        const string Phased = "tick3035_phased";
        const int PlantedPhase = 37;

        Assert.True(TimescaleSupport.TryCompressionPhaseMinutesFor(Owned, out var ownedPhase));
        Assert.False(TimescaleSupport.TryCompressionPhaseMinutesFor(Foreign, out _));
        var ownedPhaseText = ownedPhase.ToString("00", CultureInfo.InvariantCulture);

        /* Idempotent, and needed before add_compression_policy will accept the table at all — the product
           runs this on every start. */
        await ExecAsync(connection, TimescaleSupport.EnableCompressionSql($"collect.{Owned}"), ct);

        var bodySucceeded = false;
        try
        {
            await DropTickTableAsync(connection, Foreign, ct);
            await DropTickTableAsync(connection, Phased, ct);

            /* ---- (1) A REAL hypertable's policy as an OLDER BUILD left it: no schedule_interval and no
                    initial_start. Both halves MEASURED rather than assumed — the 12 hours is TimescaleDB's
                    computed default, and the finish-to-start scheduling is the drift itself. ---- */
            await ExecAsync(connection, $"SELECT remove_compression_policy('collect.{Owned}', if_exists => true)", ct);
            await ExecAsync(connection,
                $"SELECT add_compression_policy('collect.{Owned}', compress_after => INTERVAL '{TimescaleSupport.CompressAfterDays} days', if_not_exists => true)", ct);

            var legacy = await CompressionPolicyStateAsync(connection, Owned, ct);
            Assert.NotNull(legacy);
            Assert.Equal(TimeSpan.FromHours(12), legacy!.ScheduleInterval);
            Assert.False(legacy.FixedSchedule,
                "a compression policy created without initial_start is expected to be finish-to-start on this runtime — that is the drift #3035 is about");
            Assert.Null(legacy.PhaseMinutes);

            /* ---- (2) THE SIBLING BEHAVIOUR, settled. The shipped create statement carries BOTH the tick
                    and the phase, runs cleanly against the existing policy, and changes NOTHING. Contrast
                    the refresh side, where the same call raises 22023 against a differing window. ---- */
            await ExecAsync(connection, TimescaleSupport.AddCompressionPolicySql($"collect.{Owned}"), ct);

            var afterCreate = await CompressionPolicyStateAsync(connection, Owned, ct);
            Assert.Equal(TimeSpan.FromHours(12), afterCreate!.ScheduleInterval);
            Assert.False(afterCreate.FixedSchedule);
            Assert.Null(afterCreate.PhaseMinutes);

            /* ---- (3) A FOREIGN hypertable on the same store, planted so the scope check at (5) is not
                    satisfied vacuously by a store that has none. ---- */
            await CreateTickTableAsync(connection, Foreign, ct);
            await ExecAsync(connection,
                $"SELECT add_compression_policy('collect.{Foreign}', compress_after => INTERVAL '{TimescaleSupport.CompressAfterDays} days', if_not_exists => true)", ct);
            Assert.Equal(TimeSpan.FromHours(12), (await CompressionPolicyStateAsync(connection, Foreign, ct))!.ScheduleInterval);

            /* ---- (4) THE ASSERTION THE WHOLE CHANGE COMES DOWN TO: the deployed store converges, on both
                    properties, and the phase is the one the grid chose for THIS hypertable. ---- */
            var convergeLog = new CapturingTestLogger();
            var converged = await TimescaleSupport.ConvergeCompressionScheduleAsync(connection, convergeLog, ct);
            Assert.True(converged >= 2,
                $"expected both the owned and the planted foreign policy to be converged; {convergeLog.Joined}");

            var moved = await CompressionPolicyStateAsync(connection, Owned, ct);
            Assert.NotNull(moved);
            Assert.Equal(TimescaleSupport.CompressScheduleSpan, moved!.ScheduleInterval);
            Assert.True(moved.FixedSchedule,
                $"the converge must pin the schedule, or the minute slides off by the run's own duration every cycle; {convergeLog.Joined}");
            Assert.Equal(ownedPhase, moved.PhaseMinutes);

            /* The rendered line names the hypertable, the cadence it left and the minute it is on now,
               because that line IS the operator's evidence the store changed — and a structured-logging
               placeholder/argument mismatch would render it wrong with no error anywhere. */
            Assert.Contains(
                $"retuned {Owned}'s compression policy from a 12:00:00 tick to 1 hour on a fixed :{ownedPhaseText} schedule",
                convergeLog.Joined, StringComparison.Ordinal);

            /* ---- (5) SCOPE: the foreign hypertable gets #1778's cadence and NOT a phase, deliberately.
                    Checked AFTER a converge that demonstrably moved things, so "it was left alone" cannot
                    be a sweep that looked at nothing. ---- */
            var foreignAfter = await CompressionPolicyStateAsync(connection, Foreign, ct);
            Assert.Equal(TimescaleSupport.CompressScheduleSpan, foreignAfter!.ScheduleInterval);
            Assert.False(foreignAfter.FixedSchedule,
                "a hypertable this product does not own must keep its own scheduling — the grid is derived from the collector catalog");
            Assert.False(foreignAfter.HasInitialStart);

            /* ---- (6) Idempotent: nothing left stale, so a settled store never churns alter_job. This is
                    also what fails if a policy created with initial_start does not come back
                    fixed_schedule = true. ---- */
            Assert.Equal(0, await TimescaleSupport.ConvergeCompressionScheduleAsync(connection, null, ct));

            /* ---- (7) The CREATE path on a hypertable with no policy yet: both halves from the start, which
                    is the FRESH-store state — the mirror of the refresh converge, which sees an empty set on
                    a fresh store because its aggregates do not exist yet. ---- */
            await ExecAsync(connection, $"SELECT remove_compression_policy('collect.{Owned}', if_exists => true)", ct);
            await ExecAsync(connection, TimescaleSupport.AddCompressionPolicySql(Owned), ct);

            var fresh = await CompressionPolicyStateAsync(connection, Owned, ct);
            Assert.NotNull(fresh);
            Assert.Equal(TimescaleSupport.CompressScheduleSpan, fresh!.ScheduleInterval);
            Assert.True(fresh.FixedSchedule,
                "passing initial_start is expected to put the job on a fixed schedule; if it does not, the converge re-alters every compression policy on every start");
            Assert.Equal(ownedPhase, fresh.PhaseMinutes);
            Assert.Equal(0, await TimescaleSupport.ConvergeCompressionScheduleAsync(connection, null, ct));

            /* ---- (8) THE #1581 INTERACTION. Planted on a throwaway so the fixture's own policies are not
                    made to run mid-suite, and pinned with the SHIPPED alter statement so the statement
                    itself is exercised independently of the converge's selection logic. ---- */
            await CreateTickTableAsync(connection, Phased, ct);
            await ExecAsync(connection,
                $"SELECT add_compression_policy('collect.{Phased}', compress_after => INTERVAL '{TimescaleSupport.CompressAfterDays} days', if_not_exists => true)", ct);

            int phasedJobId;
            using (var probe = new NpgsqlCommand($@"
SELECT job_id
FROM timescaledb_information.jobs
WHERE hypertable_schema = 'collect' AND hypertable_name = '{Phased}'
AND   (proc_name LIKE '%compression%' OR proc_name LIKE '%columnstore%')", connection))
            {
                phasedJobId = Convert.ToInt32((await probe.ExecuteScalarAsync(ct))!, CultureInfo.InvariantCulture);
            }

            using (var pin = new NpgsqlCommand(TimescaleSupport.SetCompressionSchedulePhaseSql, connection))
            {
                pin.Parameters.AddWithValue(phasedJobId);
                pin.Parameters.AddWithValue(PlantedPhase);
                await pin.ExecuteNonQueryAsync(ct);
            }

            var pinned = await CompressionPolicyStateAsync(connection, Phased, ct);
            Assert.NotNull(pinned);
            Assert.Equal(TimescaleSupport.CompressScheduleSpan, pinned!.ScheduleInterval);
            Assert.True(pinned.FixedSchedule);
            Assert.Equal(PlantedPhase, pinned.PhaseMinutes);

            using (var rearm = new NpgsqlCommand(TimescaleSupport.RearmJobSql, connection))
            {
                rearm.Parameters.AddWithValue(phasedJobId);
                await rearm.ExecuteNonQueryAsync(ct);
            }

            var rearmed = await CompressionPolicyStateAsync(connection, Phased, ct);
            Assert.NotNull(rearmed);
            Assert.True(rearmed!.FixedSchedule,
                "the #1581 self-heal must not knock a compression job off its fixed schedule, or one re-arm undoes the pinning for good");
            Assert.Equal(PlantedPhase, rearmed.PhaseMinutes);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await DropTickTableAsync(cleanup, Foreign, cleanupCt);
                await DropTickTableAsync(cleanup, Phased, cleanupCt);
            });
        }
    }

    /// <summary>
    /// THE DEGRADATION DIRECTION (#3035), live: a probe failure costs the PHASE and nothing else.
    ///
    /// <para><b>Why this is the assertion that makes the widened read safe.</b>
    /// <see cref="TimescaleSupport.CompressionPolicyStateSql"/> names <c>fixed_schedule</c> and
    /// <c>initial_start</c>, which entered <c>timescaledb_information.jobs</c> later than
    /// <c>schedule_interval</c> did. Nothing in this product declares a TimescaleDB floor or checks
    /// <c>extversion</c>, and the file's own comments state a 2.x compatibility target, handle a store where
    /// <c>force</c> does not exist, and name "a TimescaleDB too old to expose <c>initial_start</c>" as a
    /// state that reaches the continuous-aggregate converge's catch. So on a store inside the stated range the
    /// wide read can throw — and if that returned 0, the store would silently lose #1778's cadence converge
    /// as well, which had worked there before this change ever existed. A total regression wearing a
    /// partial's clothes.</para>
    ///
    /// <para><b>Proven by inducing the failure rather than by reading the catch.</b> The fixture is 2.28.1 and
    /// has the columns, so the only way to exercise the fallback is to hand the converge a wide statement that
    /// fails — which is what <see cref="TimescaleSupport.ConvergeCompressionScheduleAsync(NpgsqlConnection, Microsoft.Extensions.Logging.ILogger, string, System.Threading.CancellationToken)"/>
    /// exists for. The fallback statement itself is NOT injectable, so this cannot pass against a statement
    /// the product does not ship.</para>
    ///
    /// <para>The planted hypertable is FOREIGN on purpose: it is the population #1778 exists for, and it also
    /// makes the "phase not applied" half of the assertion unambiguous — a foreign hypertable would be left
    /// unphased on the happy path too, so the pin that separates the two is that the CADENCE moved.</para>
    /// </summary>
    [Fact]
    public async Task EndToEnd_CompressionSchedule_AProbeFailureCostsThePhaseAndKeepsTheCadenceConverge_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live compression-converge degradation test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");

        const string Stale = "tick3035_degrade";

        /* A wide read shaped exactly like the shipped one except for a column no job catalog has — so it
           fails the same way a missing fixed_schedule/initial_start would, at the same point, and the SCOPE
           it would have selected is identical. */
        const string BrokenPhasedRead = @"
SELECT
    j.job_id,
    j.hypertable_name,
    j.schedule_interval::text,
    EXTRACT(EPOCH FROM j.schedule_interval)::bigint AS schedule_interval_seconds,
    j.fixed_schedule,
    j.initial_start_column_that_does_not_exist,
    j.hypertable_schema
FROM timescaledb_information.jobs AS j
WHERE (j.proc_name LIKE '%compression%' OR j.proc_name LIKE '%columnstore%')";

        var bodySucceeded = false;
        try
        {
            await DropTickTableAsync(connection, Stale, ct);
            await CreateTickTableAsync(connection, Stale, ct);

            /* A policy on the 12-hour default — the #1778 population, which must survive the degradation. */
            await ExecAsync(connection,
                $"SELECT add_compression_policy('collect.{Stale}', compress_after => INTERVAL '{TimescaleSupport.CompressAfterDays} days', if_not_exists => true)", ct);
            Assert.Equal(TimeSpan.FromHours(12), (await CompressionPolicyStateAsync(connection, Stale, ct))!.ScheduleInterval);

            /* CONTROL, first: the broken read really does fail, and fails on its own rather than because
               the store is unreachable. Without this the test could "prove" the fallback while the wide read
               was quietly succeeding. */
            var broken = await Assert.ThrowsAsync<PostgresException>(
                async () => await ExecAsync(connection, BrokenPhasedRead, ct));
            Assert.Equal("42703", broken.SqlState);

            /* And the shipped wide read does NOT fail on this runtime — so the fallback below is being
               reached by the induced failure and not by an ambient one. */
            await ExecAsync(connection, TimescaleSupport.CompressionPolicyStateSql, ct);

            /* ---- THE ASSERTION: the phase is lost, the cadence converge is not. ---- */
            var log = new CapturingTestLogger();
            var converged = await TimescaleSupport.ConvergeCompressionScheduleAsync(connection, log, BrokenPhasedRead, ct);

            Assert.True(converged >= 1,
                $"a failed phase probe returned no conversions, so the store lost #1778's cadence converge along with the phase it could not have; {log.Joined}");

            var after = await CompressionPolicyStateAsync(connection, Stale, ct);
            Assert.NotNull(after);
            Assert.Equal(TimescaleSupport.CompressScheduleSpan, after!.ScheduleInterval);

            /* The phase half is genuinely absent, so this is a DEGRADATION and not a silent success. */
            Assert.False(after.FixedSchedule);
            Assert.False(after.HasInitialStart);

            /* The operator is told which half was lost and which was kept — the line is the only signal a
               store has silently dropped to cadence-only. */
            Assert.Contains("retrying without it", log.Joined, StringComparison.Ordinal);
            Assert.Contains("#1778", log.Joined, StringComparison.Ordinal);

            /* Idempotent on the fallback path too: the cadence now matches, so a second degraded pass finds
               nothing rather than re-altering the same job on every start. */
            Assert.Equal(0, await TimescaleSupport.ConvergeCompressionScheduleAsync(connection, null, BrokenPhasedRead, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DropTickTableAsync(cleanup, Stale, cleanupCt));
        }
    }

    /// <summary>The top-level items of a statement's SELECT list, trimmed and newline-flattened — used to
    /// assert the ORDINAL contract the compression converge's reader depends on. Split on commas, which is
    /// safe for these two statements specifically because neither carries a top-level comma inside an
    /// expression; the caller asserts the resulting count, which is what would catch it if that ever stopped
    /// being true.</summary>
    private static string[] SelectedColumns(string sql)
        => sql[(sql.IndexOf("SELECT", StringComparison.Ordinal) + "SELECT".Length)
                ..sql.IndexOf("FROM timescaledb_information.jobs", StringComparison.Ordinal)]
            .Split(',')
            .Select(part => part.Trim().Replace("\r", string.Empty, StringComparison.Ordinal).Replace("\n", " ", StringComparison.Ordinal))
            .Where(part => part.Length > 0)
            .ToArray();

    /// <summary>A compression policy's schedule as the store reports it: cadence, whether that cadence is a
    /// FIXED schedule, and which minute of the hour it is anchored to (in UTC, for the same reason the shipped
    /// read converts it there). <c>HasInitialStart</c> is carried separately so "no anchor at all" is
    /// distinguishable from "anchored to minute zero".</summary>
    private sealed record CompressionPolicyState(TimeSpan? ScheduleInterval, bool FixedSchedule, int? PhaseMinutes, bool HasInitialStart);

    private static async Task<CompressionPolicyState?> CompressionPolicyStateAsync(
        NpgsqlConnection connection, string table, System.Threading.CancellationToken ct)
    {
        using var command = new NpgsqlCommand($@"
SELECT
    j.schedule_interval,
    j.fixed_schedule,
    CASE
        WHEN j.initial_start IS NULL THEN NULL
        ELSE EXTRACT(MINUTE FROM j.initial_start AT TIME ZONE 'UTC')::int
    END,
    (j.initial_start IS NOT NULL)
FROM timescaledb_information.jobs AS j
WHERE j.hypertable_schema = 'collect' AND j.hypertable_name = '{table}'
AND   (j.proc_name LIKE '%compression%' OR j.proc_name LIKE '%columnstore%')", connection);

        await using var reader = await command.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return null;
        }

        return new CompressionPolicyState(
            reader.IsDBNull(0) ? null : reader.GetFieldValue<TimeSpan>(0),
            !reader.IsDBNull(1) && reader.GetBoolean(1),
            reader.IsDBNull(2) ? null : reader.GetInt32(2),
            !reader.IsDBNull(3) && reader.GetBoolean(3));
    }

    /// <summary>
    /// #3816, against a real TimescaleDB catalog: the widened read sees every policy family this product
    /// creates, names an aggregate's policy after the aggregate, reports a HELD policy as held rather than
    /// dead, and EXCLUDES both the extension's own jobs and the families this product does not create.
    ///
    /// <para><b>Why the exclusions are the half that needs a live store.</b> Their proof is the catalog's
    /// content, not our statement's text: <c>policy_telemetry</c> exists on every install, names no
    /// hypertable, and on an air-gapped store sits at a PERSISTENT <c>next_start = -infinity</c> with
    /// <c>consecutive_crashes = 1</c> — the confirmed dead-job shape (measured on a virgin PG18 +
    /// TimescaleDB 2.28.1 container with no network). Reading it would page about TimescaleDB's phone-home
    /// on every such store, forever. So this test first proves those job ids EXIST in
    /// <c>timescaledb_information.jobs</c> and then proves the widened read does not return them — a pin that
    /// only asserted absence would pass just as well against a catalog that had none of them.</para>
    ///
    /// <para>The held-versus-dead arm is the same fixture the pure pins use
    /// (<c>PolicyJobFamilyTests</c>), driven through the production read: a retention policy paused the way
    /// #1680/#1877's coverage gate pauses one must arrive as <c>Held</c> in the census and must NOT be in the
    /// stuck list, because the next thing that happens to a stuck row is <c>alter_job</c>.</para>
    /// </summary>
    [Fact]
    public async Task StuckPolicyJobsSql_ReadsEveryFamily_HoldsAreNotDead_ExtensionJobsExcluded_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the policy-family census.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);

        /* Migrate for the search_path reason the #1760 pin above states, not for the schema. */
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct),
            "the dev fixture is expected to have TimescaleDB installed");

        const string table = "policy_family_probe_3816";
        const string view = table + "_hourly";
        var bodySucceeded = false;

        try
        {
            await ExecuteAsync(connection, $"DROP MATERIALIZED VIEW IF EXISTS collect.{view} CASCADE", ct);
            await ExecuteAsync(connection, $"DROP TABLE IF EXISTS collect.{table} CASCADE", ct);
            await ExecuteAsync(connection,
                $"CREATE TABLE collect.{table} (collection_time timestamptz NOT NULL, server_id integer NOT NULL, v bigint NOT NULL)", ct);
            await ExecuteAsync(connection, TimescaleSupport.CreateHypertableSql($"collect.{table}", "collection_time"), ct);
            await ExecuteAsync(connection, TimescaleSupport.EnableCompressionSql($"collect.{table}"), ct);

            /* Family 1: compression, parked for the #1888 reason the helper states. */
            await AddCompressionPolicyParkedAsync(connection, table, ct);

            /* Family 2: retention, created and PAUSED in one transaction — byte for byte how
               EnsureRetentionPoliciesAsync creates one (#1705), which is to say: HELD. */
            long heldRetentionJobId;
            await using (var tx = await connection.BeginTransactionAsync(ct))
            {
                using (var create = new NpgsqlCommand(TimescaleSupport.AddRetentionPolicySql(table, "4 days"), connection, tx))
                {
                    heldRetentionJobId = Convert.ToInt64(
                        await create.ExecuteScalarAsync(ct) ?? -1L, System.Globalization.CultureInfo.InvariantCulture);
                }

                Assert.True(heldRetentionJobId > 0, "the retention policy is expected to be created, not skipped");
                using (var pause = new NpgsqlCommand(TimescaleSupport.PauseJobSql, connection, tx))
                {
                    pause.Parameters.AddWithValue((int)heldRetentionJobId);
                    await pause.ExecuteNonQueryAsync(ct);
                }

                await tx.CommitAsync(ct);
            }

            /* Family 3: a continuous aggregate and its refresh policy — the family this issue is mostly
               about, and the one whose catalog identity is reported from the VIEW rather than the
               materialization. */
            await ExecuteAsync(connection, $@"
CREATE MATERIALIZED VIEW collect.{view} WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '1 hour', collection_time) AS bucket, server_id, sum(v) AS v
FROM collect.{table}
GROUP BY 1, 2
WITH NO DATA", ct);
            /* The generic builder, not AddHourlyRefreshPolicySql: that one demands the view be a registered
               member of the hourly phase grid (#3012), and a probe table is deliberately not one. The
               statement shape — and therefore the catalog row this test reads — is the same one every
               product refresh policy is created by. */
            await ExecuteAsync(
                connection,
                TimescaleSupport.AddContinuousAggregatePolicySql(view, "3 days", "1 hour", "1 hour", phaseMinutes: null),
                ct);

            /* And a family this product does NOT create, so its exclusion is measured rather than assumed. */
            await ExecuteAsync(connection, $"CREATE INDEX {table}_srv ON collect.{table} (server_id, collection_time DESC)", ct);
            await ExecuteAsync(connection, $"SELECT add_reorder_policy('collect.{table}', '{table}_srv')", ct);

            /* The extension's own jobs, read FIRST so the exclusion assertion cannot pass vacuously. */
            var extensionJobIds = await JobIdsByProcAsync(
                connection, new[] { "policy_telemetry", "policy_job_stat_history_retention" }, ct);
            Assert.NotEmpty(extensionJobIds);

            var reorderJobIds = await JobIdsByProcAsync(connection, new[] { "policy_reorder" }, ct);
            Assert.NotEmpty(reorderJobIds);

            var reading = await TimescaleSupport.ReadStuckPolicyJobsAsync(connection, DateTime.UtcNow, null, ct);
            var mine = reading.Jobs
                .Where(j => string.Equals(j.RelationName, table, StringComparison.Ordinal)
                    || string.Equals(j.RelationName, view, StringComparison.Ordinal))
                .ToList();

            /* Every family this product creates is read, and the aggregate's policies are named after the
               AGGREGATE (j.hypertable_name) rather than _materialized_hypertable_N (js.hypertable_name). */
            Assert.Contains(mine, j => j.Family == TimescaleSupport.StorePolicyJobFamily.Compression
                && string.Equals(j.RelationName, table, StringComparison.Ordinal));
            Assert.Contains(mine, j => j.Family == TimescaleSupport.StorePolicyJobFamily.Refresh
                && string.Equals(j.RelationName, view, StringComparison.Ordinal));
            Assert.Contains(mine, j => j.Family == TimescaleSupport.StorePolicyJobFamily.Retention
                && j.JobId == heldRetentionJobId);
            Assert.DoesNotContain(mine, j => j.RelationName is not null
                && j.RelationName.StartsWith("_materialized_hypertable", StringComparison.Ordinal));

            /* THE HOLD: read as held, and absent from the stuck list, which is the list the re-arm acts on. */
            var held = Assert.Single(mine, j => j.JobId == heldRetentionJobId);
            Assert.True(held.Held, "a retention policy paused the way the coverage gate pauses one must read as HELD");
            Assert.DoesNotContain(reading.Stuck, s => s.JobId == heldRetentionJobId);

            /* THE EXCLUSIONS: the extension's own jobs and the family we do not create are enumerated by the
               catalog and returned by neither arm of the statement. */
            foreach (var excluded in extensionJobIds.Concat(reorderJobIds))
            {
                Assert.DoesNotContain(reading.Jobs, j => j.JobId == excluded);
            }

            /* No row reaches the evaluator without a band, which is the other half of the scope agreement:
               a family with no sentence is skipped with a warning rather than paged under another's name. */
            Assert.DoesNotContain(reading.Jobs, j => j.Family == TimescaleSupport.StorePolicyJobFamily.Other);

            bodySucceeded = true;
        }
        finally
        {
            /* #1902: teardown on a connection of its own, through LiveStoreCleanup — cleaning up on the
               body's own connection leaves a throw-from-finally that replaces the body's exception, and the
               conversion ratchet fails any live test that tries. */
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await ExecuteAsync(cleanup, $"DROP MATERIALIZED VIEW IF EXISTS collect.{view} CASCADE", cleanupCt);
                await ExecuteAsync(cleanup, $"DROP TABLE IF EXISTS collect.{table} CASCADE", cleanupCt);
            });
        }
    }

    /// <summary>Every job id the catalog holds for the named procs — read straight from
    /// <c>timescaledb_information.jobs</c> so an exclusion pin can prove the rows it expects to be excluded
    /// actually exist.</summary>
    private static async Task<List<long>> JobIdsByProcAsync(
        NpgsqlConnection connection, IReadOnlyList<string> procNames, System.Threading.CancellationToken ct)
    {
        var ids = new List<long>();
        using var command = new NpgsqlCommand(
            "SELECT job_id FROM timescaledb_information.jobs WHERE proc_name = ANY($1)", connection);
        command.Parameters.AddWithValue(procNames.ToArray());

        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            ids.Add(Convert.ToInt64(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture));
        }

        return ids;
    }
}
