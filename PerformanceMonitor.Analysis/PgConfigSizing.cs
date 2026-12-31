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

namespace PerformanceMonitor.Analysis;

/// <summary>One setting's sizing answer. <see cref="Text"/> and <see cref="Value"/> (MB for memory and WAL settings) are null
/// when there is nothing to suggest; <see cref="Missing"/> then names the absent input, if one was absent.</summary>
public sealed record PgSizingSuggestion(string? Text, double? Value, string Why, bool OutOfRange, string? Missing = null);

/// <summary>Suggested PostgreSQL setting values from the host's memory and the measured workload. Reads only the facts in
/// hand and never guesses.</summary>
public static class PgConfigSizing
{
    public const double MinLatencyReads = 10_000;
    public const double SsdReadLatencyMs = 2.0;

    private const double Mb = 1024.0 * 1024.0;

    public static IReadOnlyDictionary<string, PgSizingSuggestion> Suggest(IReadOnlyDictionary<string, Fact> facts)
    {
        ArgumentNullException.ThrowIfNull(facts);
        var host = new Host(facts);
        var result = new Dictionary<string, PgSizingSuggestion>(StringComparer.Ordinal);

        Add(PgTargetFactKeys.ConfigSharedBuffers, SharedBuffers);
        Add(PgTargetFactKeys.ConfigEffectiveCacheSize, EffectiveCacheSize);
        Add(PgTargetFactKeys.ConfigMaintWorkMem, MaintenanceWorkMem);
        Add(PgTargetFactKeys.ConfigRandomPageCost, RandomPageCost);
        Add(PgTargetFactKeys.ConfigMaxWalSize, MaxWalSize);
        Add(PgTargetFactKeys.ConfigWalCompression, WalCompression);
        Add(PgTargetFactKeys.ConfigWorkMem, WorkMem);
        return result;

        void Add(string key, Func<Fact, Host, PgSizingSuggestion?> rule)
        {
            /* The collector stamps the settings that get no suggestion on Aurora. */
            if (!facts.TryGetValue(key, out var fact) || fact.Metadata.GetValueOrDefault("not_applicable_on_aurora") > 0) return;
            if (rule(fact, host) is { } suggestion) result[key] = suggestion;
        }
    }

    private sealed class Host
    {
        public Host(IReadOnlyDictionary<string, Fact> facts)
        {
            Facts = facts;
            var registry = Find(PgTargetFactKeys.ServerMajorVersion);
            Major = registry is null ? 0 : (int)registry.Value;
            IsAurora = Meta(registry, "is_aurora") > 0;
            IsAzure = Meta(registry, PgTargetScorer.IsAzureKey) > 0;
            IsGoogle = Meta(registry, PgTargetScorer.IsGoogleKey) > 0;
            IsAlloyDb = Meta(registry, PgTargetScorer.IsAlloyDbKey) > 0;
            IsGoogleRead = Meta(registry, PgTargetScorer.GoogleMonitorKey) > 0;
            Overcommit = Find(PgTargetFactKeys.ConfigMemoryOvercommit);
            /* Both facts carry the smallest total in the window. */
            Terms = Overcommit ?? Find(PgTargetFactKeys.HostMemoryPressure);
            var total = Meta(Find(PgTargetFactKeys.HostMemoryPressure), PgTargetScorer.MemoryTotalMinBytesKey)
                        ?? Meta(Overcommit, PgTargetScorer.MemoryTotalMinBytesKey);
            MemoryMb = total > 0 ? total / Mb : null;
        }

        public IReadOnlyDictionary<string, Fact> Facts { get; }
        public int Major { get; }
        public bool IsAurora { get; }
        public bool IsAzure { get; }
        public bool IsGoogle { get; }
        public bool IsAlloyDb { get; }
        public bool IsGoogleRead { get; }
        public Fact? Overcommit { get; }
        public Fact? Terms { get; }
        public double? MemoryMb { get; }

        public Fact? Find(string key) => Facts.TryGetValue(key, out var fact) ? fact : null;
    }

    private static double? Meta(Fact? fact, string key) =>
        fact is not null && fact.Metadata.TryGetValue(key, out var value) ? value : null;

    /* The facts do not tell an RDS instance from a self-hosted server, and RDS cannot install system_stats: the second text names both ways. */
    private static PgSizingSuggestion NoMemory(Host host) => new(null, null,
        host.IsAzure ? "Azure Monitor gives host memory as a percent only, so no value can be sized from it."
            : host.IsAlloyDb ? "Google Cloud Monitoring gives no memory size for an AlloyDB instance, so no value can be sized."
            : host.IsGoogleRead ? "No memory size from Google Cloud Monitoring is stored for this window, so no value can be sized."
            : host.IsGoogle ? "No memory size is stored for this server, so no value can be sized. Set the server's googleResourceName to read it from Google Cloud Monitoring."
            : host.IsAurora ? "No host memory is stored for this server. Set up the cloud provider's metrics read to size it."
            : "No host memory is stored for this server. To size it, install the system_stats extension, or on a managed service set up the cloud provider's metrics read.",
        false, "host memory");

    private static PgSizingSuggestion Fine() => new(null, null, "The current value is in the suggested range.", false);

    private static PgSizingSuggestion Missing(string what) => new(null, null, $"No value is suggested without {what}.", false, what);

    private static PgSizingSuggestion Memory(double mb, string why, Host host)
    {
        var text = Size(mb);
        var group = host.IsAurora ? " On Aurora, set it in the parameter group."
            : host.IsAzure ? " On Azure, set it in the server parameters."
            : host.IsGoogle ? " On Google Cloud, set it as a database flag." : string.Empty;
        return new(text, mb, why + group, true);
    }

    /* A sum graded at the sessions seen counts fewer than max_connections, so a lower max_connections need not change it. */
    private static string LowerFirst(Host host) =>
        Meta(host.Overcommit, PgTargetScorer.MemoryOvercommitBasisKey) > 0
        && !(Meta(host.Overcommit, PgTargetScorer.MemoryPeakBackendsKey) >= Meta(host.Overcommit, PgTargetScorer.MemoryMaxConnectionsKey))
            ? "Lower work_mem first."
            : "Lower work_mem or max_connections first.";

    private static PgSizingSuggestion? SharedBuffers(Fact fact, Host host)
    {
        if (host.IsAurora) return null;
        if (host.MemoryMb is not { } memory) return NoMemory(host);
        var current = fact.Value;
        if (current >= memory * 0.15 && current <= memory * 0.40) return Fine();

        var target = Round(memory * 0.25);
        var why = $"Set shared_buffers to {Size(target)}, 25 percent of the host's {HostSize(memory)} of memory.";
        if (target > current)
        {
            /* The overcommit check's own arithmetic: each byte added here adds a byte to its worst case. */
            if (Meta(host.Overcommit, PgTargetScorer.MemoryOvercommitRatioKey) is not { } ratio)
                return Missing("the connection and memory settings");
            var limit = current + (PgTargetScorer.OvercommitRatioLine - ratio) * memory;
            if (target >= limit)
            {
                target = RoundDown(limit - 1);
                if (target <= current)
                    return new(null, null, $"shared_buffers is low for {HostSize(memory)} of memory, but raising it would let the worst-case memory pass the host's total. {LowerFirst(host)}", true);
                why = $"Set shared_buffers to {Size(target)}. 25 percent of the host's {HostSize(memory)} would let the worst-case memory pass the total, so this is the most that fits.";
            }
        }

        return Memory(target, why, host);
    }

    private static PgSizingSuggestion EffectiveCacheSize(Fact fact, Host host)
    {
        if (host.MemoryMb is not { } memory) return NoMemory(host);
        if (host.IsGoogle)
        {
            /* Google documents 10 to 70 percent for this flag and starts a server at about 40: https://docs.cloud.google.com/sql/docs/postgres/flags */
            if (fact.Value >= memory * 0.35 && fact.Value <= memory * 0.70) return Fine();
            var step = memory * 0.70 >= 8192 ? 1024 : memory * 0.70 >= 1024 ? 256 : 64;
            var most = Math.Floor(memory * 0.70 / step) * step;
            return Memory(most, $"Set effective_cache_size to {Size(most)}. Google documents at most 70 percent of the instance's {HostSize(memory)} of memory for it.", host);
        }

        if (fact.Value >= memory * 0.50 && fact.Value <= memory * 0.90) return Fine();
        var target = Round(memory * 0.75);
        return Memory(target, $"Set effective_cache_size to {Size(target)}, 75 percent of the host's {HostSize(memory)} of memory.", host);
    }

    private static PgSizingSuggestion MaintenanceWorkMem(Fact fact, Host host)
    {
        if (host.MemoryMb is not { } memory) return NoMemory(host);
        if (Meta(host.Terms, PgTargetScorer.MemoryAutovacuumMaxWorkersKey) is not { } workers) return Missing("the autovacuum settings");
        /* autovacuum_work_mem has no stored term when it is -1, so each worker takes maintenance_work_mem. */
        var workersTakeIt = Meta(host.Terms, PgTargetScorer.MemoryAutovacuumWorkMemBytesKey) is null;
        var share = Round(memory / 16);
        var held = workersTakeIt && workers > 3 && share > 1024;
        var target = Math.Min(share, held ? 1024 : 2048);
        if (fact.Value >= target / 4) return Fine();

        var why = $"Set maintenance_work_mem to {Size(target)}, sized from the host's {HostSize(memory)} of memory" +
            (held ? $" and held at 1 GB because {N(workers)} autovacuum workers can each take it." : ".");
        if (workersTakeIt)
        {
            /* Each byte added here adds one byte per autovacuum worker to the overcommit check's worst case. */
            if (Meta(host.Overcommit, PgTargetScorer.MemoryOvercommitRatioKey) is not { } ratio)
                return Missing("the connection and memory settings");
            var limit = fact.Value + (PgTargetScorer.OvercommitRatioLine - ratio) * memory / Math.Max(1, workers);
            if (target >= limit)
            {
                target = RoundDown(limit - 1);
                if (target <= fact.Value)
                    return new(null, null, $"Raising maintenance_work_mem would let the worst-case memory pass the host's {HostSize(memory)}, because {N(workers)} autovacuum workers can each take it. {LowerFirst(host)}", true);
                why = $"Set maintenance_work_mem to {Size(target)}. {N(workers)} autovacuum workers can each take it, so this is the most that fits in the host's {HostSize(memory)} of memory.";
            }
        }

        return Memory(target, why, host);
    }

    private static PgSizingSuggestion RandomPageCost(Fact fact, Host host)
    {
        if (fact.Value < 2) return Fine();
        if (host.IsAurora)
            return new("1.1", 1.1, "Set random_page_cost to 1.1, because this service runs on SSD storage.", true);

        var latency = host.Find(PgTargetFactKeys.IoReadLatencyMs);
        var reads = latency is null ? 0 : PgTargetScorer.IoTimedOps(latency);
        if (latency is null || Meta(latency, PgTargetScorer.IoLatencyMeasuredKey) is not > 0 || reads < MinLatencyReads)
            return Missing("a measured read latency over at least 10,000 reads (needs track_io_timing and PostgreSQL 16)");
        if (latency.Value >= SsdReadLatencyMs)
            return new(null, null, $"Reads averaged {latency.Value.ToString("0.0", CultureInfo.InvariantCulture)} ms, so a random read costs more than a sequential one and no value is suggested.", false);
        return new("1.1", 1.1,
            $"Set random_page_cost to 1.1: {N(reads)} reads averaged {latency.Value.ToString("0.0#", CultureInfo.InvariantCulture)} ms, so a random read costs about the same as a sequential one.", true);
    }

    /// <summary>The max_wal_size, in MB rounded up to a whole GB, that holds the WAL written between checkpoints.</summary>
    private static double WalNeedMb(double rate, double timeout, double completion) =>
        Math.Ceiling(rate * timeout * (1 + completion) * 1.2 / (1024 * Mb)) * 1024;

    /// <summary>Whether max_wal_size holds the measured WAL. Null when the WAL rate, checkpoint_timeout or
    /// checkpoint_completion_target was not measured, or when no WAL was written.</summary>
    public static bool? MaxWalSizeHoldsMeasuredWal(Fact? knob, Fact? pressure) =>
        knob is not null
        && Meta(pressure, "wal_bytes_per_sec") is { } rate && rate > 0
        && Meta(knob, "checkpoint_timeout_s") is { } timeout && timeout > 0
        && Meta(knob, "checkpoint_completion_target") is { } completion
            ? WalNeedMb(rate, timeout, completion) <= knob.Value
            : null;

    private static PgSizingSuggestion MaxWalSize(Fact fact, Host host)
    {
        var pressure = host.Find(PgTargetFactKeys.CheckpointPressure);
        if (pressure is null) return Missing("checkpoint counters");
        if ((Meta(pressure, "requested_share") ?? 0) <= 0.5) return Fine();
        if (Meta(pressure, "wal_bytes_per_sec") is not { } rate
            || Meta(fact, "checkpoint_timeout_s") is not { } timeout
            || Meta(fact, "checkpoint_completion_target") is not { } completion)
            return Missing("the measured WAL rate and checkpoint settings");

        var target = WalNeedMb(rate, timeout, completion);
        if (target <= fact.Value) return Fine();
        return new(Size(target), target,
            $"Set max_wal_size to {Size(target)}: the server wrote {Size(Math.Max(1, Math.Round(rate * timeout / Mb)))} of WAL per {N(timeout / 60)} minute checkpoint interval, and most checkpoints were forced early.",
            true);
    }

    private static PgSizingSuggestion WalCompression(Fact fact, Host host)
    {
        if (fact.Value != 0) return Fine();
        var pressure = host.Find(PgTargetFactKeys.CheckpointPressure);
        if (Meta(pressure, "wal_fpi") is not { } pages || Meta(pressure, "wal_bytes") is not { } bytes || bytes <= 0)
            return Missing("the measured WAL full-page images");
        /* wal_fpi counts pages, so the share is an estimate at 8 kB a page. */
        var share = Math.Min(1, pages * 8192 / bytes);
        if (share < 0.5) return Fine();
        var value = host.Major >= 15 ? "lz4" : "on";
        return new(value, 1, $"Set wal_compression to {value}: full-page images were about {N(share * 100)} percent of the WAL." +
            (value == "lz4" ? " Use on when the server refuses lz4, because PostgreSQL accepts it only when built with LZ4." : string.Empty), true);
    }

    private static PgSizingSuggestion WorkMem(Fact fact, Host host)
    {
        var spill = host.Find(PgTargetFactKeys.TempSpill);
        if (spill is null || spill.BaseSeverity <= 0) return Fine();
        if (host.MemoryMb is not { } memory) return NoMemory(host);
        if (Meta(host.Overcommit, PgTargetScorer.MemoryPeakBackendsKey) is not { } peak || peak <= 0
            || Meta(host.Overcommit, PgTargetScorer.MemoryParallelWorkersPerGatherKey) is not { } parallel
            || Meta(host.Overcommit, PgTargetScorer.MemorySharedBuffersBytesKey) is not { } buffers)
            return Missing("the peak connection count");

        /* The fixed terms of the overcommit check. An absent term counts as 0 there too. */
        var workers = Meta(host.Overcommit, PgTargetScorer.MemoryAutovacuumMaxWorkersKey) ?? 0;
        var perWorker = Meta(host.Overcommit, PgTargetScorer.MemoryAutovacuumWorkMemBytesKey)
            ?? Meta(host.Overcommit, PgTargetScorer.MemoryMaintWorkMemBytesKey) ?? 0;
        var wal = Meta(host.Overcommit, PgTargetScorer.MemoryWalBuffersBytesKey) ?? 0;
        var taken = (buffers + Math.Max(0, workers) * perWorker + Math.Max(0, wal)) / Mb;
        var cap = (memory * 0.75 - taken) / (peak * (1 + parallel));
        var target = Math.Floor(Math.Min(fact.Value * 2, cap));
        if (target >= 1024) target = RoundDown(target);
        if (target <= fact.Value)
            return new(null, null, $"Sorts spill to disk, but {N(peak)} connections leave no memory to raise work_mem. Raise it only for the query that spills.", false);
        return Memory(target, $"Set work_mem to {Size(target)}: sorts spilled to disk, and {N(peak)} connections at their peak still fit in {HostSize(memory)} of memory.", host);
    }

    private static double Round(double mb) =>
        mb >= 8192 ? Math.Round(mb / 1024) * 1024 : mb >= 1024 ? Math.Round(mb / 256) * 256 : Math.Max(1, Math.Round(mb / 64)) * 64;

    private static string HostSize(double mb) =>
        mb >= 1024 ? (mb / 1024).ToString("0.#", CultureInfo.InvariantCulture) + " GB" : $"{N(mb)} MB";

    private static double RoundDown(double mb) =>
        mb >= 1024 ? Math.Floor(mb / 1024) * 1024 : Math.Floor(mb / 64) * 64;

    private static string Size(double mb) =>
        mb >= 1024 && mb % 1024 == 0 ? $"{N(mb / 1024)} GB" : $"{N(mb)} MB";

    private static string N(double value) => Math.Round(value).ToString("0", CultureInfo.InvariantCulture);
}
