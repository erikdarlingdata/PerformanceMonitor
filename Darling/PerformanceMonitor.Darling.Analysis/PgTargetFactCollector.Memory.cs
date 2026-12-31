/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// The memory terms from the latest <c>pg_server_config</c> snapshot at or before the window end (anchor and <c>source</c> exclusion of
    /// <c>PgTargetConfigSnapshotSql</c>). <c>pg_settings</c> reports <c>wal_buffers</c> resolved, so <c>-1</c> never reaches this read.
    /// <c>$1</c> server_id, <c>$2</c> window end, <c>$3</c> lower bound from <see cref="ConfigSnapshotLowerBounds"/> (#3928).
    /// A separate read, not the config facts: some terms have no fact, and an unnormalised one is silently absent.
    /// Bytes per term travel on the fact's metadata so advice never re-parses text.
    /// </summary>
    public const string PgTargetMemoryConfigSql = @"
SELECT
    c.name,
    c.setting,
    c.unit,
    c.collection_time
FROM pg_server_config AS c
WHERE c.server_id = $1
AND   c.collection_time >= $3
AND   c.collection_time = (
          SELECT MAX(collection_time)
          FROM pg_server_config
          WHERE server_id = $1
          AND   collection_time >= $3
          AND   collection_time <= $2)
AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
AND   coalesce(c.source, '') NOT IN ('user', 'database', 'database user')
/* V138 (#3691): server-wide rows only. The per-database and per-role overrides pg_server_config now also
   holds repeat a setting's NAME under a different scope, and the memory facts key on the name - an
   override row would shadow the server-wide value. The inner MAX(collection_time) is per SERVER, so it
   needs no predicate of its own. work_mem is the setting most often overridden per database, which is
   exactly why this filter is not optional here. */
AND   c.database_name IS NULL
AND   c.role_name IS NULL
AND   c.name IN (
          'shared_buffers', 'work_mem', 'max_connections', 'max_parallel_workers_per_gather',
          'maintenance_work_mem', 'autovacuum_work_mem', 'autovacuum_max_workers',
          'wal_buffers', 'effective_cache_size')";

    /// <summary>
    /// Host memory, one row per <c>pg_cpu_utilization</c> capture in time order. Every row is returned, with or without memory: the
    /// unavailable rule is a ratio and the consecutive-sample gate needs the gaps. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive
    /// UTC).
    /// Only Aurora has rows (<c>PgCpuUtilizationCollector.AppliesTo</c>). Zero rows is <c>reason_no_host_memory_source</c>, never a made-up
    /// denominator.
    /// </summary>
    public const string PgTargetMemoryHostSql = @"
SELECT
    w.collection_time,
    w.memory_total_bytes,
    w.memory_free_bytes,
    w.memory_cached_bytes,
    w.memory_active_bytes,
    w.configured_memory_bytes,
    w.memory_buffers_bytes,
    w.memory_percent
FROM pg_cpu_utilization AS w
WHERE w.server_id = $1
AND   w.collection_time >= $2
AND   w.collection_time <= $3
ORDER BY w.collection_time";

    /// <summary>
    /// Host memory over the window from <c>pg_host_stats</c> (#12100), the self-hosted source, in <see cref="PgTargetMemoryHostSql"/>'s column
    /// order so one reader maps both. <c>system_stats</c> reports no active, buffers or configured figure, so those are NULL.
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC).
    /// </summary>
    public const string PgTargetHostStatsMemorySql = @"
SELECT
    w.collection_time,
    w.memory_total_bytes,
    w.memory_free_bytes,
    w.memory_cache_bytes,
    CAST(NULL AS bigint) AS memory_active_bytes,
    CAST(NULL AS bigint) AS configured_memory_bytes,
    CAST(NULL AS bigint) AS memory_buffers_bytes,
    CAST(NULL AS double precision) AS memory_percent
FROM pg_host_stats AS w
WHERE w.server_id = $1
AND   w.collection_time >= $2
AND   w.collection_time <= $3
ORDER BY w.collection_time";

    /// <summary>One <c>pg_cpu_utilization</c> row's memory columns; every field nullable because a pre-V136 row (or a
    /// Performance Insights endpoint without <c>os.memory.*</c>) has them NULL.</summary>
    internal readonly record struct HostMemorySample(long? TotalBytes, long? FreeBytes, long? CachedBytes, long? ActiveBytes, long? ConfiguredBytes, long? BuffersBytes = null, double? MemoryPercent = null, DateTime? At = null);

    /// <summary>
    /// Host-memory summary of the window's samples. <c>SamplesWithMemory</c> counts a positive <c>memory_total_bytes</c> (a zero total is not a measurement).
    /// Shares use each sample's own total so a Serverless instance that scaled mid-window reads correctly.
    /// <c>SustainedMinReclaimableShare</c> is the minimum over runs of <c>sustain</c> consecutive memory-carrying rows of the run's maximum share,
    /// null when no run exists (a memory-less row, or more than <c>maxGap</c> between two rows, breaks a run). <c>PeakBuffersShare</c> is stated, not folded into the reclaimable (free + cached) share.
    /// </summary>
    internal readonly record struct HostMemorySummary(
        int Samples,
        int SamplesWithMemory,
        long? TotalMinBytes,
        long? TotalMaxBytes,
        long? ConfiguredMinBytes,
        double? MinReclaimableShare,
        double? MeanReclaimableShare,
        double? SustainedMinReclaimableShare,
        double? PeakActiveShare,
        double? PeakBuffersShare,
        int SamplesWithPercent = 0);

    /// <summary>The longest time between two rows of one run: three collection intervals, and never under 15 minutes.</summary>
    internal static TimeSpan HostMemoryRunGap(int intervalMinutes) => TimeSpan.FromMinutes(Math.Max(15, 3 * intervalMinutes));

    internal static HostMemorySummary SummariseHostMemory(IReadOnlyList<HostMemorySample> samples, int sustain, TimeSpan? maxGap = null)
    {
        var withMemory = 0;
        var withPercent = 0;
        long? totalMin = null, totalMax = null, configuredMin = null;
        double? minShare = null, peakActive = null, sustainedMin = null, peakBuffers = null;
        var shareSum = 0.0;
        var run = new List<double>(Math.Max(sustain, 1));

        DateTime? previousAt = null;

        foreach (var s in samples)
        {
            if (maxGap is { } gap && s.At - previousAt > gap) run.Clear();
            previousAt = s.At;

            /* A total with no percent, free or cached figure beside it says nothing about how full the host is (#13471). */
            if (s.TotalBytes is not { } total || total <= 0 || (s.FreeBytes is null && s.CachedBytes is null))
            {
                /* #12299: an Azure Monitor or Google Cloud Monitoring row carries memory_percent (percent in use) and no free or cached bytes. Its reclaimable share is
                   the rest of the percent, read minute by minute like the byte shares. A Cloud SQL row has the instance's size beside it. No total is derived from the percent. */
                if (s.MemoryPercent is { } percentUsed && s.TotalBytes is null or > 0)
                {
                    withMemory++;
                    withPercent++;
                    if (s.TotalBytes is { } size)
                    {
                        totalMin = Math.Min(totalMin ?? size, size);
                        totalMax = Math.Max(totalMax ?? size, size);
                    }

                    var share = Math.Clamp(1.0 - percentUsed / 100.0, 0.0, 1.0);
                    shareSum += share;
                    minShare = minShare is { } pm ? Math.Min(pm, share) : share;
                    run.Add(share);
                    if (run.Count > sustain) run.RemoveAt(0);
                    if (run.Count == sustain)
                    {
                        var held = run[0];
                        for (var i = 1; i < run.Count; i++) held = Math.Max(held, run[i]);
                        sustainedMin = sustainedMin is { } psm ? Math.Min(psm, held) : held;
                    }

                    continue;
                }

                run.Clear();
                continue;
            }

            withMemory++;
            totalMin = totalMin is { } tmin ? Math.Min(tmin, total) : total;
            totalMax = totalMax is { } tmax ? Math.Max(tmax, total) : total;
            if (s.ConfiguredBytes is { } configured && configured > 0)
                configuredMin = configuredMin is { } cmin ? Math.Min(cmin, configured) : configured;

            /* Reclaimable = free + cached, one NULL read as 0 — a missing cached counter understates what the OS could
               give back, which errs toward reporting pressure, never toward hiding it. Clamped to [0, 1]: PI's minute
               averages of separately sampled counters can sum a hair past the total. */
            var reclaimable = Math.Clamp(((s.FreeBytes ?? 0) + (s.CachedBytes ?? 0)) / (double)total, 0.0, 1.0);
            shareSum += reclaimable;
            minShare = minShare is { } m ? Math.Min(m, reclaimable) : reclaimable;

            if (s.ActiveBytes is { } active)
            {
                var activeShare = Math.Clamp(active / (double)total, 0.0, 1.0);
                peakActive = peakActive is { } p ? Math.Max(p, activeShare) : activeShare;
            }

            if (s.BuffersBytes is { } buffers)
            {
                var buffersShare = Math.Clamp(buffers / (double)total, 0.0, 1.0);
                peakBuffers = peakBuffers is { } pb ? Math.Max(pb, buffersShare) : buffersShare;
            }

            run.Add(reclaimable);
            if (run.Count > sustain) run.RemoveAt(0);
            if (run.Count == sustain)
            {
                var worstHeld = run[0];
                for (var i = 1; i < run.Count; i++) worstHeld = Math.Max(worstHeld, run[i]);
                sustainedMin = sustainedMin is { } sm ? Math.Min(sm, worstHeld) : worstHeld;
            }
        }

        return new HostMemorySummary(
            Samples: samples.Count,
            SamplesWithMemory: withMemory,
            TotalMinBytes: totalMin,
            TotalMaxBytes: totalMax,
            ConfiguredMinBytes: configuredMin,
            MinReclaimableShare: minShare,
            MeanReclaimableShare: withMemory > 0 ? shareSum / withMemory : null,
            SustainedMinReclaimableShare: sustainedMin,
            PeakActiveShare: peakActive,
            PeakBuffersShare: peakBuffers,
            SamplesWithPercent: withPercent);
    }

    /// <summary>The memory terms normalised from the snapshot. Optional terms are nullable so the fact states which were present
    /// and never a zero that claims a knob is unset. The last two are not configuration: the window's peak <c>pg_database_stats.numbackends</c>
    /// and how many sampled instants carried it (<see cref="PgTargetNumbackendsPeakSql"/>, attached after the host read) (#3691).</summary>
    internal readonly record struct MemoryTerms(
        long SharedBuffersBytes,
        long WorkMemBytes,
        double MaxConnections,
        double? ParallelWorkersPerGather,
        long? MaintWorkMemBytes,
        long? AutovacuumWorkMemBytes,
        double? AutovacuumMaxWorkers,
        long? WalBuffersBytes,
        long? EffectiveCacheSizeBytes,
        double? PeakBackends = null,
        long PeakBackendsSamples = 0)
    {
        /// <summary><c>max_connections × work_mem × (1 + max_parallel_workers_per_gather)</c> — each backend may run one sort
        /// or hash at <c>work_mem</c> and each of its parallel workers another; an absent parallel knob multiplies by 1.</summary>
        public double BackendTermBytes
        {
            get { return MaxConnections * WorkMemBytes * (1 + Math.Max(0, ParallelWorkersPerGather ?? 0)); }
        }

        /// <summary><c>autovacuum_max_workers × (autovacuum_work_mem, else maintenance_work_mem)</c> — PostgreSQL's own
        /// substitution rule; 0 when neither per-worker term is known or the worker count is.</summary>
        public double AutovacuumTermBytes
        {
            get
            {
                return AutovacuumMaxWorkers is { } workers && (AutovacuumWorkMemBytes ?? MaintWorkMemBytes) is { } perWorker
                    ? Math.Max(0, workers) * perWorker
                    : 0;
            }
        }

        /// <summary>The whole configured worst case in bytes.</summary>
        public double WorstCaseBytes
        {
            get { return SharedBuffersBytes + BackendTermBytes + AutovacuumTermBytes + Math.Max(0, WalBuffersBytes ?? 0); }
        }

        /// <summary>
        /// <c>min(peak numbackends, max_connections) × work_mem × (1 + max_parallel_workers_per_gather)</c>, the backend term at the concurrency the
        /// window reached. Null when no instant sampled the level, so "not observed" is never read as zero backends.
        /// The clamp: <c>numbackends</c> also counts autovacuum and parallel workers, which hold no connection slot, and the snapshot's
        /// <c>max_connections</c> may postdate a restart inside the window. Counting those workers reads a hair high, the safe direction.
        /// </summary>
        public double? ObservedBackendTermBytes
        {
            get
            {
                return PeakBackendsSamples > 0 && PeakBackends is { } peak
                    ? Math.Min(Math.Max(0, peak), MaxConnections) * WorkMemBytes * (1 + Math.Max(0, ParallelWorkersPerGather ?? 0))
                    : null;
            }
        }

        /// <summary>The worst case with the observed backend term in place of the configured one; every other term is the
        /// same configured figure (shared_buffers, the autovacuum workers and wal_buffers do not scale with concurrency).
        /// Null exactly when <see cref="ObservedBackendTermBytes"/> is.</summary>
        public double? ObservedWorstCaseBytes
        {
            get
            {
                return ObservedBackendTermBytes is { } observed
                    ? SharedBuffersBytes + observed + AutovacuumTermBytes + Math.Max(0, WalBuffersBytes ?? 0)
                    : null;
            }
        }
    }

    /// <summary>
    /// <c>CONFIG_PG_MEMORY_OVERCOMMIT</c> and <c>PG_HOST_MEMORY_PRESSURE</c> (#3691), judged against this host. Peak backends come from
    /// <see cref="PgTargetNumbackendsPeakSql"/>.
    /// No <c>pg_cpu_utilization</c> row (stock target): ONE <c>unavailable</c> pressure fact (<c>reason_no_host_memory_source</c>) and no
    /// composition fact, the configured sum riding its metadata. Too few rows with <c>memory_total_bytes</c>: the same with
    /// <c>reason_memory_columns_sparse</c>.
    /// The composition fact needs <c>shared_buffers</c>, <c>work_mem</c> and <c>max_connections</c> (a partial sum understates). It is the
    /// worst case at the peak backends over the window's minimum total (<c>overcommit_basis = 1</c>), with
    /// <c>configured_overcommit_ratio</c> beside it.
    /// With no sampled level the configured ratio is the value and the basis is 0 (<see cref="EmitMemoryFacts"/>).
    /// An optional term missing from the fact was absent or did not normalise.
    /// The denominator is the minimum reported total, not <c>configured_memory_bytes</c>, because a Serverless instance is most exposed at
    /// its smallest. The configured minimum rides beside it (<c>is_serverless = 1</c>).
    /// </summary>
    private async partial Task CollectMemoryFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        MemoryTerms? terms = null;
        double? snapshotAgeSeconds = null;
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            var settings = new Dictionary<string, (string? Setting, string? Unit)>(StringComparer.Ordinal);
            DateTime? snapshotTime = null;

            /* #3928: the day first, and every retained snapshot only when that found nothing. */
            foreach (var lowerBound in ConfigSnapshotLowerBounds(context.TimeRangeEnd))
            {
                using (var cmd = new NpgsqlCommand(PgTargetMemoryConfigSql, connection) { CommandTimeout = FactCommandTimeoutSeconds })
                {
                    cmd.Parameters.AddWithValue(context.ServerId);
                    cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                    cmd.Parameters.AddWithValue(lowerBound);
                    using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                    while (await reader.ReadAsync(context.CancellationToken))
                    {
                        if (reader.IsDBNull(0)) continue;
                        settings[reader.GetString(0)] = (reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2));
                        snapshotTime ??= reader.IsDBNull(3) ? null : reader.GetDateTime(3);
                    }
                }

                if (snapshotTime is not null) break;
            }

            if (snapshotTime is { } at)
            {
                snapshotAgeSeconds = Math.Max(0, (AsNaive(context.TimeRangeEnd) - AsNaive(at)).TotalSeconds);
                terms = ReadTerms(settings);
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_server_config arrived in V102; a pre-migration store raises 42P01, which the reporter classifies quiet.
               The host read below still runs — a pressure reading needs no snapshot. An abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            var samples = new List<HostMemorySample>();
            /* #12100: the Aurora source first; a window with no pg_cpu_utilization row (a self-hosted target) falls back to pg_host_stats. */
            var fromHostStats = false;
            foreach (var sql in new[] { PgTargetMemoryHostSql, PgTargetHostStatsMemorySql })
            {
                using var cmd = new NpgsqlCommand(sql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    samples.Add(new HostMemorySample(
                        TotalBytes: reader.IsDBNull(1) ? null : reader.GetInt64(1),
                        FreeBytes: reader.IsDBNull(2) ? null : reader.GetInt64(2),
                        CachedBytes: reader.IsDBNull(3) ? null : reader.GetInt64(3),
                        ActiveBytes: reader.IsDBNull(4) ? null : reader.GetInt64(4),
                        ConfiguredBytes: reader.IsDBNull(5) ? null : reader.GetInt64(5),
                        BuffersBytes: reader.IsDBNull(6) ? null : reader.GetInt64(6),
                        MemoryPercent: reader.IsDBNull(7) ? null : Convert.ToDouble(reader.GetValue(7)),
                        At: reader.GetDateTime(0)));
                }

                if (samples.Count > 0) break;
                fromHostStats = true;
            }

            fromHostStats = fromHostStats && samples.Count > 0;

            var maxGap = HostMemoryRunGap(samples.Count == 0
                ? 0
                : await ReadCollectorIntervalMinutesAsync(fromHostStats ? "pg_host_stats" : "pg_cpu_utilization", context, connection));

            /* Engine off the registry fact emitted first in the pass (emission order: Metadata before everything), through
               MonitoredEngineKind — never a column's presence (#2530). Null when the registry fact is absent: unknown. */
            var registry = facts.Find(f => f.Key == PgTargetFactKeys.ServerMajorVersion);
            bool? isAurora = registry is null ? null : registry.Metadata.GetValueOrDefault("is_aurora") > 0;

            /* ── The concurrency the window actually reached (#3691 lane 47, Erik's ruling on the D2 read): the SAME
               statement PG_SESSION_SATURATION divides by (lane 25), so the two facts cannot disagree about the peak. Read
               only when there is a composition to form — a window with no terms costs no extra query. Its own degrade:
               a pre-V133 store raises 42703 on numbackends, which must not cost the pressure fact the host read already
               earned; the reporter classifies it quiet and the composition falls back to the configured ratio (basis 0).
               An abandonment is NOT swallowed (#2443). ── */
            if (terms is { } configured && samples.Count > 0)
            {
                try
                {
                    var level = await ReadNumbackendsPeakAsync(connection, context);
                    terms = configured with
                    {
                        PeakBackends = level.NumbackendsSamples > 0 ? level.PeakNumbackends : null,
                        PeakBackendsSamples = level.PeakNumbackends is null ? 0 : level.NumbackendsSamples,
                    };
                }
                catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
                {
                    ReportCollectionFailure(ex, context);
                }
            }

            bool Says(string key) => registry is not null && registry.Metadata.GetValueOrDefault(key) > 0;
            var azureMonitor = Says(PgTargetScorer.AzureMonitorKey);
            var googleReason = !Says(PgTargetScorer.GoogleMonitorKey) ? null
                : Says(PgTargetScorer.IsAlloyDbKey) ? PgTargetScorer.HostMemoryReasonAlloyDbKey : PgTargetScorer.HostMemoryReasonGoogleNoRowsKey;
            EmitMemoryFacts(context, facts, SummariseHostMemory(samples, PgTargetScorer.HostMemoryPressureSustainSamples, maxGap), terms, snapshotAgeSeconds, isAurora, azureMonitor, googleReason, Says(PgTargetScorer.IsGoogleKey));
            if (fromHostStats)
                foreach (var f in facts)
                    if (f.Key == PgTargetFactKeys.HostMemoryPressure) f.Metadata[PgTargetScorer.HostSourceKey] = 1;
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_cpu_utilization arrived at V106 and its memory columns at V136; a pre-migration store raises 42P01 /
               42703 here, which the reporter classifies quiet. Degrades to "no fact" — the D6 disclosure then says the
               family was not collected, and WHY is reported, not assumed (#2826). An abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>The snapshot's rows → the terms, or null when a mandatory term is missing or did not normalise. Every
    /// unit goes through <see cref="PgSettingValue"/>; a <c>-1</c> sentinel on <c>autovacuum_work_mem</c> means "inherit"
    /// and is read as absent (so <c>maintenance_work_mem</c> stands in — PostgreSQL's rule); a negative <c>wal_buffers</c>
    /// (the unresolved auto value, which a running server never reports) is read as absent rather than as a negative term.</summary>
    internal static MemoryTerms? ReadTerms(IReadOnlyDictionary<string, (string? Setting, string? Unit)> settings)
    {
        var sharedBuffers = Bytes(settings, "shared_buffers");
        var workMem = Bytes(settings, "work_mem");
        var maxConnections = Number(settings, "max_connections");
        if (sharedBuffers is not { } sb || sb < 0 || workMem is not { } wm || wm < 0 || maxConnections is not { } mc || mc < 0)
            return null;

        var autovacuumWorkMem = Bytes(settings, "autovacuum_work_mem");
        var walBuffers = Bytes(settings, "wal_buffers");
        return new MemoryTerms(
            SharedBuffersBytes: sb,
            WorkMemBytes: wm,
            MaxConnections: mc,
            ParallelWorkersPerGather: Number(settings, "max_parallel_workers_per_gather"),
            MaintWorkMemBytes: Bytes(settings, "maintenance_work_mem") is { } mwm && mwm >= 0 ? mwm : null,
            AutovacuumWorkMemBytes: autovacuumWorkMem is { } avwm && avwm >= 0 ? avwm : null,
            AutovacuumMaxWorkers: Number(settings, "autovacuum_max_workers"),
            WalBuffersBytes: walBuffers is { } wb && wb >= 0 ? wb : null,
            EffectiveCacheSizeBytes: Bytes(settings, "effective_cache_size") is { } ecs && ecs >= 0 ? ecs : null);

        static long? Bytes(IReadOnlyDictionary<string, (string? Setting, string? Unit)> s, string name)
        {
            return s.TryGetValue(name, out var row) ? PgSettingValue.ToBytes(row.Setting, row.Unit) : null;
        }

        static double? Number(IReadOnlyDictionary<string, (string? Setting, string? Unit)> s, string name)
        {
            return s.TryGetValue(name, out var row) ? PgSettingValue.ToNumber(row.Setting) : null;
        }
    }

    /// <summary>
    /// The pure emission step, separate from the reads. Sparse is <c>2 × samples_with_memory &lt; samples</c>.
    /// Zero rows on a target the registry stamps stock is known absence (<c>PgCpuUtilizationCollector.AppliesTo</c> gates the only writer to Aurora), so the
    /// <c>unavailable</c> fact with <c>reason_no_host_memory_source</c> is emitted. On Aurora zero rows is unknown (collector not yet run, or Performance
    /// Insights off) and nothing is emitted, since "unavailable" might mean "not yet". A missing registry fact is unknown too.
    /// </summary>
    internal static void EmitMemoryFacts(AnalysisContext context, List<Fact> facts, HostMemorySummary host, MemoryTerms? terms, double? snapshotAgeSeconds, bool? isAurora, bool azureMonitor = false, string? googleReason = null, bool isGoogle = false)
    {
        if (host.Samples == 0 && isAurora != false) return;

        var pressure = new Fact
        {
            Source = PgTargetSources.MemorySource,
            Key = PgTargetFactKeys.HostMemoryPressure,
            Value = 0,
            ServerId = context.ServerId,
            Metadata =
            {
                [PgTargetScorer.MemorySamplesKey] = host.Samples,
                [PgTargetScorer.MemorySamplesWithMemoryKey] = host.SamplesWithMemory,
                ["observed_ms"] = context.ObservedDurationMs,
            },
        };

        var unavailable = host.Samples == 0 || 2 * host.SamplesWithMemory < host.Samples || (host.TotalMinBytes is null && host.SamplesWithPercent == 0);
        if (unavailable)
        {
            pressure.Metadata["unavailable"] = 1;
            /* #12299: an Azure server with a stored resource id has a source, so zero rows is the source giving nothing. */
            pressure.Metadata[googleReason == PgTargetScorer.HostMemoryReasonAlloyDbKey ? googleReason
                : host.Samples == 0
                ? (azureMonitor ? PgTargetScorer.HostMemoryReasonAzureNoRowsKey : googleReason ?? PgTargetScorer.HostMemoryReasonNoSourceKey)
                : PgTargetScorer.HostMemoryReasonSparseKey] = 1;
            /* The configured sum rides the unavailable fact so the advice can state it beside "no host memory to compare
               against" — the terms are true even when the denominator is not collected. */
            if (terms is { } t) WriteTerms(pressure, t, snapshotAgeSeconds);
            facts.Add(pressure);
            return;
        }

        pressure.Value = host.MinReclaimableShare ?? 0;
        pressure.Metadata[PgTargetScorer.HostMemoryMinReclaimableShareKey] = host.MinReclaimableShare ?? 0;
        pressure.Metadata[PgTargetScorer.HostMemoryMeanReclaimableShareKey] = host.MeanReclaimableShare ?? 0;
        pressure.Metadata[PgTargetScorer.HostMemorySustainSamplesKey] = PgTargetScorer.HostMemoryPressureSustainSamples;
        /* #12299: a window from Azure Monitor has a percent and no byte total, and none is made from the percent. */
        if (host.TotalMinBytes is { } totalMinBytes)
        {
            pressure.Metadata[PgTargetScorer.MemoryTotalMinBytesKey] = totalMinBytes;
            pressure.Metadata[PgTargetScorer.MemoryTotalMaxBytesKey] = host.TotalMaxBytes ?? totalMinBytes;
        }

        if (host.SamplesWithPercent > 0)
        {
            pressure.Metadata[PgTargetScorer.HostMemoryPercentSourceKey] = 1;
            if (isGoogle) pressure.Metadata[PgTargetScorer.IsGoogleKey] = 1;
        }

        if (host.SustainedMinReclaimableShare is { } sustained) pressure.Metadata[PgTargetScorer.HostMemorySustainedMinReclaimableShareKey] = sustained;
        if (host.PeakActiveShare is { } active) pressure.Metadata[PgTargetScorer.HostMemoryPeakActiveShareKey] = active;
        if (host.PeakBuffersShare is { } buffers) pressure.Metadata[PgTargetScorer.HostMemoryPeakBuffersShareKey] = buffers;
        pressure.Metadata[PgTargetScorer.MemoryIsServerlessKey] = host.ConfiguredMinBytes is null ? 0 : 1;
        if (host.ConfiguredMinBytes is { } configured) pressure.Metadata[PgTargetScorer.MemoryConfiguredMinBytesKey] = configured;
        facts.Add(pressure);

        if (terms is not { } composed || host.TotalMinBytes is null) return;

        /* ── Which worst case is graded (#3691 lane 47 — Erik's ruling on the D2 read of 2026-09-22). ──
           On the measured population (50 Aurora clusters) 24 of 50 scored the CONFIGURED ratio at or past 1.0, and 87 %
           of that worst case was the backend term — max_connections × work_mem × (1 + parallel) — while the same
           clusters' peak sessions never exceeded ~10 % of max_connections and numbackends tracked the capture peak within
           10 %. A card that fires on half a fleet for connections that never arrive is a statement about a permission,
           not about this server. So the ratio under overcommit_ratio (the key the scorer grades, unchanged) is the worst
           case at the window's PEAK numbackends (basis 1) whenever an instant sampled the level; the configured worst
           case survives as configured_overcommit_ratio, stated beside it and never graded. With no sampled instant — a
           pre-V133 store, an empty pg_database_stats window, a failed level read — there is no evidence of concurrency,
           the permission is the only statement the store supports, and it is graded as before (basis 0; the advice says
           which). The denominator is unchanged by the ruling. */
        var denominator = (double)host.TotalMinBytes.Value;
        var configuredRatio = composed.WorstCaseBytes / denominator;
        var observedWorst = composed.ObservedWorstCaseBytes;
        var graded = observedWorst is { } ow ? ow / denominator : configuredRatio;
        var overcommit = new Fact
        {
            Source = PgTargetSources.MemorySource,
            Key = PgTargetFactKeys.ConfigMemoryOvercommit,
            Value = graded,
            ServerId = context.ServerId,
            Metadata =
            {
                [PgTargetScorer.MemoryOvercommitRatioKey] = graded,
                [PgTargetScorer.MemoryOvercommitBasisKey] = observedWorst is null ? 0 : 1,
                [PgTargetScorer.MemoryConfiguredOvercommitRatioKey] = configuredRatio,
                [PgTargetScorer.MemoryPeakBackendsSamplesKey] = composed.PeakBackendsSamples,
                [PgTargetScorer.MemoryTotalMinBytesKey] = host.TotalMinBytes.Value,
                [PgTargetScorer.MemoryTotalMaxBytesKey] = host.TotalMaxBytes ?? host.TotalMinBytes.Value,
                [PgTargetScorer.MemoryIsServerlessKey] = host.ConfiguredMinBytes is null ? 0 : 1,
                [PgTargetScorer.MemorySamplesKey] = host.Samples,
                [PgTargetScorer.MemorySamplesWithMemoryKey] = host.SamplesWithMemory,
                ["observed_ms"] = context.ObservedDurationMs,
            },
        };
        if (host.ConfiguredMinBytes is { } configuredMin) overcommit.Metadata[PgTargetScorer.MemoryConfiguredMinBytesKey] = configuredMin;
        /* The raw peak rides as read (the clamp lives in the term, so a peak above max_connections stays visible);
           absent, never 0, when no instant sampled it. */
        if (composed.PeakBackendsSamples > 0 && composed.PeakBackends is { } peak) overcommit.Metadata[PgTargetScorer.MemoryPeakBackendsKey] = peak;
        if (composed.ObservedBackendTermBytes is { } observedBackend) overcommit.Metadata[PgTargetScorer.MemoryObservedBackendTermBytesKey] = observedBackend;
        if (observedWorst is { } observedWorstBytes) overcommit.Metadata[PgTargetScorer.MemoryObservedWorstCaseBytesKey] = observedWorstBytes;
        WriteTerms(overcommit, composed, snapshotAgeSeconds);
        /* engine-defined plausibility line, stated not graded: a planner assumption larger than the smallest box the
           window saw is a lie to the planner. Read against the MINIMUM total for the same reason the ratio is. */
        if (composed.EffectiveCacheSizeBytes is { } ecs)
            overcommit.Metadata[PgTargetScorer.MemoryEffectiveCacheExceedsTotalKey] = ecs > host.TotalMinBytes.Value ? 1 : 0;
        facts.Add(overcommit);
    }

    private static void WriteTerms(Fact fact, MemoryTerms terms, double? snapshotAgeSeconds)
    {
        fact.Metadata[PgTargetScorer.MemorySharedBuffersBytesKey] = terms.SharedBuffersBytes;
        fact.Metadata[PgTargetScorer.MemoryWorkMemBytesKey] = terms.WorkMemBytes;
        fact.Metadata[PgTargetScorer.MemoryMaxConnectionsKey] = terms.MaxConnections;
        if (terms.ParallelWorkersPerGather is { } parallel) fact.Metadata[PgTargetScorer.MemoryParallelWorkersPerGatherKey] = parallel;
        if (terms.MaintWorkMemBytes is { } maint) fact.Metadata[PgTargetScorer.MemoryMaintWorkMemBytesKey] = maint;
        if (terms.AutovacuumWorkMemBytes is { } avwm) fact.Metadata[PgTargetScorer.MemoryAutovacuumWorkMemBytesKey] = avwm;
        if (terms.AutovacuumMaxWorkers is { } workers) fact.Metadata[PgTargetScorer.MemoryAutovacuumMaxWorkersKey] = workers;
        if (terms.WalBuffersBytes is { } wal) fact.Metadata[PgTargetScorer.MemoryWalBuffersBytesKey] = wal;
        if (terms.EffectiveCacheSizeBytes is { } ecs) fact.Metadata[PgTargetScorer.MemoryEffectiveCacheSizeBytesKey] = ecs;
        fact.Metadata[PgTargetScorer.MemoryBackendTermBytesKey] = terms.BackendTermBytes;
        fact.Metadata[PgTargetScorer.MemoryAutovacuumTermBytesKey] = terms.AutovacuumTermBytes;
        fact.Metadata[PgTargetScorer.MemoryWorstCaseBytesKey] = terms.WorstCaseBytes;
        if (snapshotAgeSeconds is { } age) fact.Metadata[PgTargetScorer.MemorySnapshotAgeSecondsKey] = age;
    }
}
