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
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using WindowsVacuumTick = PerformanceMonitor.Common.WindowsVacuumTick;

namespace PerformanceMonitor.Darling.Service;

public sealed partial class DarlingManagedPostgres
{
    /// <summary>
    /// The block appended once (marker-guarded) to a fresh cluster's postgresql.conf: TimescaleDB preloaded (the extension refuses to CREATE
    /// without it), the port and loopback-only listening. The service passes -o "-p &lt;port&gt;", so a darling.json port change wins without editing the conf.
    /// </summary>
    public static string BuildConfAppend(int port)
    {
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarker).Append('\n');
        builder.Append("shared_preload_libraries = 'timescaledb'\n");
        builder.Append("port = ").Append(port).Append('\n');
        builder.Append("listen_addresses = '127.0.0.1'\n");
        // timescaledb.enable_job_execution_logging lives in the v11 block, not here (#3175): this block's marker is already present on pre-existing
        // clusters, so an append carrying it is skipped. See ConfMarkerV11.
        // LZ4 TOAST (PG14+) compresses large text/XML values (query text, plans, deadlock XML) on write faster than pglz at about the same size,
        // shrinking the hot window before TimescaleDB's columnar compression takes over. Managed mode only: a BYO store keeps its server default.
        builder.Append("default_toast_compression = lz4\n");
        return builder.ToString();
    }

    /// <summary>
    /// The v2 worker-sizing block. PostgreSQL's default <c>max_worker_processes = 8</c> cannot launch TimescaleDB's per-hypertable
    /// compression policy jobs ("failed to start a background worker" storms). It keeps the floor, hypertables + 2
    /// (<see cref="DeriveWorkerFloor"/>), and the v8 block raises it by host RAM (#5633 item 14, <see cref="DeriveWorkerSettings(int, long)"/>).
    /// Both settings are restart-only: an existing cluster picks this up on its next service-owned start.
    /// </summary>
    public static string BuildWorkerSizingConfAppend()
    {
        var workers = DeriveWorkerFloor(TimescaleSupport.HypertableCount);
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV2).Append('\n');
        builder.Append("timescaledb.max_background_workers = ").Append(workers.MaxBackgroundWorkers).Append('\n');
        builder.Append("max_worker_processes = ").Append(workers.MaxWorkerProcesses).Append('\n');
        return builder.ToString();
    }

    /// <summary>The two worker settings, both restart-only.</summary>
    internal readonly record struct WorkerSettings(int MaxBackgroundWorkers, int MaxWorkerProcesses);

    /// <summary>
    /// The floor of the worker sizing: <c>hypertables + 2</c> background workers and <c>3 + workers + 8</c> worker processes (#5633 item 14).
    /// 3 = launcher, logical-replication launcher and slack, 8 = the PostgreSQL default <c>max_parallel_workers</c>, which this class does not set.
    /// </summary>
    internal static WorkerSettings DeriveWorkerFloor(int hypertableCount)
        => WithWorkerProcesses(hypertableCount + 2);

    /// <summary>
    /// Derives the v8 worker sizing from host RAM (#5633 item 14) for every caller (<see cref="BuildWorkerSizingConfAppend"/>, #2845):
    /// <c>workers = clamp(WorkerSlotsPerGb x RAM GB, floor, ceiling)</c>, <c>max_worker_processes = 3 + workers + 8</c>.
    ///
    /// <para>RAM bounds it because after downtime every overdue policy job asks for its own background worker at once, and every slot a
    /// restart fills is a backend. Too few slots fail with "out of background workers" and retry later. Unlike the marker-keyed v2, v8
    /// re-derives whenever the hypertable count changes.</para>
    /// </summary>
    /// <param name="quantizedRamBytes">The whole-GB RAM figure the v8 fingerprint records (<see cref="QuantizeRam"/>).</param>
    internal static WorkerSettings DeriveWorkerSettings(int hypertableCount, long quantizedRamBytes)
        => DeriveWorkerSettings(hypertableCount, TimescaleSupport.ContinuousAggregateCount, quantizedRamBytes);

    /// <inheritdoc cref="DeriveWorkerSettings(int, long)"/>
    internal static WorkerSettings DeriveWorkerSettings(int hypertableCount, int continuousAggregateCount, long quantizedRamBytes)
    {
        var ramGb = quantizedRamBytes / (1024L * 1024L * 1024L);
        var floor = hypertableCount + 2;
        var ceiling = Math.Max(floor, DeriveWorkerCeiling(hypertableCount, continuousAggregateCount));
        var byRam = (int)Math.Min(ceiling, ramGb * WorkerSlotsPerGb);
        return WithWorkerProcesses(Math.Clamp(byRam, floor, ceiling));
    }

    /// <summary>
    /// The most background workers worth granting: the policy jobs the schema can create (compression per hypertable,
    /// <see cref="PolicyJobsPerContinuousAggregate"/> per continuous aggregate, <see cref="NonObjectPolicyJobs"/> store-wide) plus
    /// <see cref="WorkerSlotHeadroom"/>. Keying on hypertables alone undercounted the jobs (#5633 item 14).
    /// </summary>
    internal static int DeriveWorkerCeiling(int hypertableCount, int continuousAggregateCount)
        => hypertableCount + PolicyJobsPerContinuousAggregate * continuousAggregateCount + NonObjectPolicyJobs + WorkerSlotHeadroom;

    private static WorkerSettings WithWorkerProcesses(int maxBackgroundWorkers)
        => new(maxBackgroundWorkers, 3 + maxBackgroundWorkers + 8);

    /// <summary>
    /// Background-worker slots granted per GB of host RAM (#5633 item 14). A job backend costs about 4-6 MB private on an empty store, so
    /// 16 per GB stays under a quarter of RAM even at 15 MB per backend.
    /// </summary>
    internal const int WorkerSlotsPerGb = 16;

    /// <summary>The most policy jobs one continuous aggregate carries: compression, refresh and retention
    /// (the six frozen rollups carry fewer). Measured 3 x 29 aggregates = 87, 70 of the 142 jobs of a migrated
    /// store of 72 hypertables (#5633 item 14).</summary>
    internal const int PolicyJobsPerContinuousAggregate = 3;

    /// <summary>Policy jobs that belong to no hypertable or aggregate: the job-history retention policy and
    /// the telemetry policy (#5633 item 14).</summary>
    internal const int NonObjectPolicyJobs = 2;

    /// <summary>
    /// Worker slots beyond the policy jobs: the one scheduler per database, and slack for a manual job or retention purge started while policies
    /// run. An unused slot costs about 25-40 KB of shared memory and no process, but a filled one is a backend (#5633 item 14).
    /// </summary>
    internal const int WorkerSlotHeadroom = 16;

    /// <summary>
    /// The v4 write-throughput block: <c>max_connections = 200</c> leaves headroom for the service pool, viewer seats, MCP and psql, and
    /// <c>max_wal_size = 4GB</c> stops the 1GB default forcing back-to-back checkpoints in a first-bootstrap burst. Both are restart-only.
    /// </summary>
    public static string BuildWriteThroughputConfAppend()
    {
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV4).Append('\n');
        builder.Append("max_connections = ").Append(TargetMaxConnections).Append('\n');
        builder.Append("max_wal_size = 4GB\n");
        return builder.ToString();
    }

    /// <summary>
    /// The fixed <c>max_connections</c> the v4 block writes (#4214). It is a fixed headroom figure, not derived like
    /// <see cref="DeriveMemorySettings"/>, so this constant is the shared source for the append and the host-profile check's "value derived for this host".
    /// </summary>
    internal const int TargetMaxConnections = 200;

    /// <summary>
    /// The v5 co-located-sizing override (#1559): restates <c>shared_buffers</c> at the capped derivation (<see cref="DeriveMemorySettings"/>)
    /// so a cluster provisioned under the old min(25%, 8 GB) rule heals down. The last occurrence wins, so v3 is never edited.
    /// </summary>
    public static string BuildColocatedSizingConfAppend(long totalPhysicalMemoryBytes)
    {
        var settings = DeriveMemorySettings(totalPhysicalMemoryBytes);
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV5).Append('\n');
        builder.Append("shared_buffers = ").Append(settings.SharedBuffersMb).Append("MB\n");
        return builder.ToString();
    }

    /// <summary>
    /// The v6 log-rotation block (#1652): a self-capping weekday ring (<c>log_filename = 'postgresql-%a.log'</c>, daily roll, truncate on
    /// rotation) is the retention policy. <c>log_rotation_size = 0</c> on purpose: a size roll appends, and truncation applies only to
    /// age-based rotation. <c>pg.log</c> (the pg_ctl <c>-l</c> file) keeps the startup-failure window before the collector starts.
    /// </summary>
    public static string BuildLogRotationConfAppend()
    {
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV6).Append('\n');
        builder.Append("logging_collector = on\n");
        builder.Append("log_directory = 'log'\n");
        builder.Append("log_filename = 'postgresql-%a.log'\n");
        builder.Append("log_rotation_age = 1d\n");
        builder.Append("log_rotation_size = 0\n");
        builder.Append("log_truncate_on_rotation = on\n");
        return builder.ToString();
    }

    /* ===================== v3 memory sizing (derived from host RAM) ===================== */

    /// <summary>4 GB — the conservative fallback used only when the runtime RAM query fails, so sizing
    /// never divides a zero/garbage reading (yields shared_buffers 1 GB, work_mem 16 MB).</summary>
    private const long MemoryFallbackRamBytes = 4L * 1024 * 1024 * 1024;

    /// <summary>The four PostgreSQL memory settings derived from total physical RAM, all in whole MB.</summary>
    internal readonly record struct MemorySettings(
        int SharedBuffersMb,
        int EffectiveCacheSizeMb,
        int MaintenanceWorkMemMb,
        int WorkMemMb);

    /// <summary>
    /// Derives the four memory settings from total physical RAM, pure through an injected byte count.
    /// <list type="bullet">
    /// <item><b>shared_buffers</b> = min(25% RAM, 1 GB). The store is co-located with the service and viewer, so a large pool double-caches
    ///   against the OS. The cap also mitigates Windows error 487 (#1559): every backend must re-reserve the shared memory region at the
    ///   postmaster's base address (pgsql-bugs BUG #14050 / #18954). Restart-only.</item>
    /// <item><b>effective_cache_size</b> = 75% RAM, a planner hint with no allocation.</item>
    /// <item><b>maintenance_work_mem</b> = min(max(5% RAM, 1.5 GB), 25% RAM, 2 GB) (#1777). TimescaleDB's compression sort runs on it and
    ///   throughput plateaus past 1.5 GB. It is a per-operation ceiling, not a reservation.</item>
    /// <item><b>work_mem</b> = clamp(RAM/512, 16 MB, 64 MB). Modest because it applies per sort and per connection.</item>
    /// </list>
    /// </summary>
    internal static MemorySettings DeriveMemorySettings(long totalPhysicalMemoryBytes)
    {
        var ram = totalPhysicalMemoryBytes > 0 ? totalPhysicalMemoryBytes : MemoryFallbackRamBytes;

        const long oneMb = 1024L * 1024L;
        const long oneGb = 1024L * oneMb;

        var sharedBuffers = Math.Min(ram / 4, oneGb);              /* 25% RAM, capped at 1 GB (co-located store + Windows 487 mitigation, #1559) — restart-only */
        var effectiveCache = ram / 4 * 3;                          /* 75% RAM — planner hint, not an allocation */
        // #1777: 5% RAM with a 1.5 GB floor (compression throughput plateaus there), guarded by 25% of RAM so a small host is not overcommitted.
        // The cap is 2047 MB, not 2048 (#3909): PostgreSQL 17 on Windows accepts at most 2097151 kB and a larger conf line is FATAL at startup.
        // ConfMarkerV14 heals a 17 conf already carrying 2048 MB.
        var maintenanceWorkMem = Math.Min(
            Math.Min(Math.Max(ram / 20, 1536 * oneMb), ram / 4),
            MaintenanceWorkMemCapMb * oneMb);
        var workMem = Math.Clamp(ram / 512, 16 * oneMb, 64 * oneMb);

        return new MemorySettings(
            (int)(sharedBuffers / oneMb),
            (int)(effectiveCache / oneMb),
            (int)(maintenanceWorkMem / oneMb),
            (int)(workMem / oneMb));
    }

    /// <summary>
    /// The v3 memory-sizing block, appended by <see cref="EnsureConfAppended"/> on every start. Takes the RAM byte count so it is
    /// unit-testable (<see cref="GetTotalPhysicalMemoryBytes"/> supplies the live value). shared_buffers needs a restart.
    /// </summary>
    public static string BuildMemorySizingConfAppend(long totalPhysicalMemoryBytes)
    {
        var settings = DeriveMemorySettings(totalPhysicalMemoryBytes);
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV3).Append('\n');
        builder.Append("shared_buffers = ").Append(settings.SharedBuffersMb).Append("MB\n");
        builder.Append("effective_cache_size = ").Append(settings.EffectiveCacheSizeMb).Append("MB\n");
        builder.Append("maintenance_work_mem = ").Append(settings.MaintenanceWorkMemMb).Append("MB\n");
        builder.Append("work_mem = ").Append(settings.WorkMemMb).Append("MB\n");
        return builder.ToString();
    }

    /// <summary>
    /// The v7 compression-memory override (#1777): restates <c>maintenance_work_mem</c> so a store whose v3 block used the old
    /// <c>min(5% RAM, 1 GB)</c> rule heals by last-occurrence-wins, without rewriting v3. SIGHUP-reloadable, appended before <c>pg_ctl start</c>.
    /// </summary>
    public static string BuildCompressionMemoryConfAppend(long totalPhysicalMemoryBytes)
    {
        var settings = DeriveMemorySettings(totalPhysicalMemoryBytes);
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV7).Append('\n');
        builder.Append("maintenance_work_mem = ").Append(settings.MaintenanceWorkMemMb).Append("MB\n");
        return builder.ToString();
    }

    /// <summary>The derived <c>maintenance_work_mem</c> cap in MB (#1777's 2 GB, less 1 MB for #3909).</summary>
    internal const int MaintenanceWorkMemCapMb = 2047;

    /// <summary>
    /// The largest <c>maintenance_work_mem</c> PostgreSQL 17 accepts on Windows, in kB (#3909), one kB under 2 GB. Measured on 17.10, where
    /// <c>2048MB</c> is FATAL ("2097152 kB is outside the valid range"). PostgreSQL 18 accepts 2048 MB.
    /// </summary>
    internal const long LegacyMaintenanceWorkMemMaxKb = 2097151;

    /// <summary>The setting the v14 block (#3909) caps.</summary>
    internal const string MaintenanceWorkMemSetting = "maintenance_work_mem";

    /// <summary>
    /// A <c>maintenance_work_mem</c> value as <see cref="ReadConfAssignments"/> returns it (quotes and comment stripped), in kB: <c>2048MB</c>,
    /// <c>2GB</c>, <c>65536</c> (no unit means kB), with or without a space before the unit. Null for anything else, which the caller leaves alone. Pure.
    /// </summary>
    internal static long? ParseMaintenanceWorkMemKb(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return null;
        }

        var text = value.Trim();
        var digits = 0;
        while (digits < text.Length && char.IsAsciiDigit(text[digits]))
        {
            digits++;
        }

        if (digits == 0 || !long.TryParse(text[..digits], NumberStyles.None, CultureInfo.InvariantCulture, out var number))
        {
            return null;
        }

        return text[digits..].Trim().ToUpperInvariant() switch
        {
            "" or "KB" => number,
            "B" => number / 1024,
            "MB" => number * 1024,
            "GB" => number * 1024 * 1024,
            "TB" => number * 1024 * 1024 * 1024,
            _ => null,
        };
    }

    /// <summary>
    /// Whether the value in force would stop PostgreSQL 17 or earlier from starting (#3909): the major is known and at most 17, and the value is
    /// over <see cref="LegacyMaintenanceWorkMemMaxKb"/>. An unknown major or unparsable value is left alone. Pure.
    /// </summary>
    internal static bool NeedsLegacyMaintenanceWorkMemCap(int? dataMajor, string? effectiveValue)
    {
        if (dataMajor is not (> 0 and <= 17))
        {
            return false;
        }

        /* A null (unparsable) value compares false, so it is left alone. */
        return ParseMaintenanceWorkMemKb(effectiveValue) > LegacyMaintenanceWorkMemMaxKb;
    }

    /// <summary>
    /// The <c>maintenance_work_mem</c> assignment a v14 block has to follow in this data directory, or null when none is needed (#3909),
    /// read as PostgreSQL reads it (postgresql.conf with includes, then postgresql.auto.conf). An over-limit <c>ALTER SYSTEM</c> value cannot
    /// be overridden by an appended block, so that case is logged at Critical with the fix and returns null.
    /// </summary>
    [SupportedOSPlatform("windows")]
    private ConfAssignment? FindLegacyMaintenanceWorkMemOverLimit(string dataDirectory)
    {
        var major = DarlingStoreUpgrade.TryReadDataDirectoryMajor(dataDirectory);
        if (major is not (> 0 and <= 17))
        {
            return null;
        }

        var autoConfPath = Path.GetFullPath(Path.Combine(dataDirectory, "postgresql.auto.conf"));
        var chain = ReadConfAssignments(Path.Combine(dataDirectory, "postgresql.conf"), MaintenanceWorkMemSetting);
        chain.AddRange(ReadConfAssignments(autoConfPath, MaintenanceWorkMemSetting));
        if (chain.Count == 0 || !NeedsLegacyMaintenanceWorkMemCap(major, chain[^1].Value))
        {
            return null;
        }

        var inForce = chain[^1];
        if (string.Equals(inForce.File, autoConfPath, StringComparison.OrdinalIgnoreCase))
        {
            _logger.LogCritical(
                "maintenance_work_mem = {Value} in {File} (line {Line}) is over PostgreSQL {Major}'s limit of {LimitKb} kB, so the server will not start. It was set by ALTER SYSTEM, which is read after postgresql.conf, so the service cannot override it: delete that line (the server is not running to take ALTER SYSTEM RESET) and restart the service.",
                inForce.Value, inForce.File, inForce.Line, major, LegacyMaintenanceWorkMemMaxKb);
            return null;
        }

        return inForce;
    }

    private void LogLegacyMaintenanceWorkMemCap(ConfAssignment overLimit)
        => _logger.LogWarning(
            "maintenance_work_mem = {Value} ({File}, line {Line}) is over PostgreSQL 17's limit of {LimitKb} kB, which stops the server from starting. Appended maintenance_work_mem = {CapMb}MB after it (#3909).",
            overLimit.Value, overLimit.File, overLimit.Line, LegacyMaintenanceWorkMemMaxKb, MaintenanceWorkMemCapMb);

    /// <summary>
    /// The v14 block (#3909): one <c>maintenance_work_mem</c> line at the cap, appended after the over-limit assignment so it becomes the last
    /// occurrence. See <see cref="ConfMarkerV14"/> for when it is written.
    /// </summary>
    internal static string BuildLegacyMaintenanceWorkMemCapConfAppend()
    {
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV14).Append('\n');
        builder.Append("maintenance_work_mem = ").Append(MaintenanceWorkMemCapMb).Append("MB\n");
        return builder.ToString();
    }

    /// <summary>
    /// Makes a PostgreSQL 17 (or earlier) data directory's conf one its server will open (#3909), before anything starts that server: the
    /// v3/v7/v8 blocks derived 2048 MB on hosts with 40 GB or more, which 17 refuses, and the upgrade's first step starts the old cluster.
    ///
    /// <para>The fix has to be in the file: a <c>-c maintenance_work_mem=...</c> on the command line does not help (17.10 still validates
    /// the file's value), a later assignment does. Never throws: an I/O failure leaves the store failing as before, with a warning.</para>
    /// </summary>
    [SupportedOSPlatform("windows")]
    internal void HealLegacyMaintenanceWorkMem(string dataDirectory)
    {
        try
        {
            if (FindLegacyMaintenanceWorkMemOverLimit(dataDirectory) is { } overLimit)
            {
                File.AppendAllText(Path.Combine(dataDirectory, "postgresql.conf"), BuildLegacyMaintenanceWorkMemCapConfAppend());
                LogLegacyMaintenanceWorkMemCap(overLimit);
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger.LogWarning(
                "Could not check or fix maintenance_work_mem in {DataDirectory} ({Message}). On PostgreSQL 17, a value over {LimitKb} kB stops the server from starting.",
                dataDirectory, ex.Message, LegacyMaintenanceWorkMemMaxKb);
        }
    }

    /// <summary>
    /// The v8 fingerprint line (#2845): RAM and the hypertable count, which every setting in the block is a function of. Invariant formatting
    /// makes the comparison an ordinal match under any locale.
    ///
    /// <para>A failed RAM read stays stable because <see cref="ShouldAppendHardwareSizing"/> refuses to act without an authoritative reading.
    /// The <see cref="DeriveMemorySettings"/> fallback cannot do it, since <see cref="GetTotalPhysicalMemoryBytes"/> falls back to a varying
    /// live GC figure first.</para>
    /// </summary>
    internal static string BuildHardwareFingerprint(long totalPhysicalMemoryBytes, int hypertableCount)
        => FormattableString.Invariant(
            $"{ConfHardwareFingerprintPrefix}ram_mb={QuantizeRam(totalPhysicalMemoryBytes) / (1024L * 1024L)} hypertables={hypertableCount}");

    /// <summary>
    /// Rounds a raw RAM reading to the nearest GB for the v8 path (#2845), for both the fingerprint and the derivation so a block is
    /// reproducible from its fingerprint. The fingerprint is an exact comparison run on every start, so jitter in the reported total
    /// (ballooning guests, firmware reservation) would append a block per restart. v3/v5/v7 derive from the raw reading.
    /// </summary>
    internal static long QuantizeRam(long totalPhysicalMemoryBytes)
    {
        const long oneGb = 1024L * 1024L * 1024L;
        var ram = totalPhysicalMemoryBytes > 0 ? totalPhysicalMemoryBytes : MemoryFallbackRamBytes;
        return (ram + oneGb / 2) / oneGb * oneGb;
    }

    /// <summary>
    /// #5716: the lowest and highest raw readings (bytes, inclusive) that <see cref="QuantizeRam"/> maps to the same size as
    /// <paramref name="totalPhysicalMemoryBytes"/>, which is "no hardware change" for the v8 fingerprint. The lowest end is 1 at the bottom.
    /// </summary>
    internal static (long LowestBytes, long HighestBytes) QuantizedRamBucket(long totalPhysicalMemoryBytes)
    {
        const long halfGb = 1024L * 1024L * 1024L / 2;
        var quantized = QuantizeRam(totalPhysicalMemoryBytes);
        return (Math.Max(quantized - halfGb, 1), quantized + halfGb - 1);
    }

    /// <summary>
    /// True when the most recent fingerprint in the conf matches the current hardware (#2845). Not <c>conf.Contains(fingerprint)</c>:
    /// postgresql.conf takes the last occurrence, so a host resized 16 to 32 to 16 GB would find its original fingerprint and keep the
    /// 32 GB block in force.
    /// </summary>
    internal static bool ConfHasCurrentHardwareFingerprint(string conf, string expectedFingerprint)
        => LastLineWithPrefixEquals(conf, ConfHardwareFingerprintPrefix, expectedFingerprint);

    /// <summary>
    /// Whether the last line in <paramref name="conf"/> starting with <paramref name="prefix"/> is exactly <paramref name="expectedLine"/>, the
    /// comparison v8's fingerprint and v12's stamp share (#3802). Last, not any: see <see cref="ConfHasCurrentHardwareFingerprint"/>.
    /// </summary>
    private static bool LastLineWithPrefixEquals(string conf, string prefix, string expectedLine)
    {
        var lastIndex = conf.LastIndexOf(prefix, StringComparison.Ordinal);
        if (lastIndex < 0)
        {
            return false;
        }

        var lineEnd = conf.IndexOf('\n', lastIndex);
        var line = lineEnd < 0 ? conf[lastIndex..] : conf[lastIndex..lineEnd];
        return string.Equals(line.TrimEnd('\r'), expectedLine, StringComparison.Ordinal);
    }

    /// <summary>
    /// Whether the v8 block should be appended on this start (#2845, #4207), pure so it can be pinned without a data directory.
    ///
    /// <para>The RAM reading must be authoritative, checked first: a flapping Win32 call would otherwise mint a new fingerprint on every blip.
    /// Given one, a heal is triggered by:</para>
    /// <list type="bullet">
    /// <item>the newest fingerprint not matching today's inputs.</item>
    /// <item>more than one v8 block (<see cref="FindHardwareSizingBlockSpans"/>), since an existing duplicate has a matching newest fingerprint (#4225).</item>
    /// <item>the newest block differing from what this build would write (<see cref="NewestHardwareSizingBlockIsCurrent"/>), since the
    /// fingerprint never holds the formula version (#4207).</item>
    /// </list>
    /// </summary>
    internal static bool ShouldAppendHardwareSizing(
        string conf, bool ramReadingIsAuthoritative, string expectedFingerprint, string expectedBlockAppend)
        => ramReadingIsAuthoritative
            && (!ConfHasCurrentHardwareFingerprint(conf, expectedFingerprint)
                || FindHardwareSizingBlockSpans(conf).Count > 1
                || !NewestHardwareSizingBlockIsCurrent(conf, expectedBlockAppend));

    /// <summary>
    /// True when the last v8 block in <paramref name="conf"/> is, line for line, the text <see cref="BuildHardwareSizingConfAppend"/> would
    /// write for the current inputs (#4207), checked even when the fingerprint matches. False when there is no v8 block. Line endings are
    /// normalised first: <paramref name="conf"/> can be CRLF while every <c>Build*ConfAppend</c> emits LF.
    /// </summary>
    internal static bool NewestHardwareSizingBlockIsCurrent(string conf, string expectedBlockAppend)
    {
        var spans = FindHardwareSizingBlockSpans(conf);
        if (spans.Count == 0)
        {
            return false;
        }

        var (start, end) = spans[^1];
        var actual = conf[start..end];

        /* expectedBlockAppend carries the same leading blank-line separator BuildHardwareSizingConfAppend
           always does; a block SPAN never includes that separator (see FindHardwareSizingBlockEnd), so it
           is stripped here to compare like with like. */
        var expected = expectedBlockAppend.StartsWith('\n') ? expectedBlockAppend[1..] : expectedBlockAppend;

        return string.Equals(
            actual.Replace("\r\n", "\n", StringComparison.Ordinal),
            expected.Replace("\r\n", "\n", StringComparison.Ordinal),
            StringComparison.Ordinal);
    }

    /// <summary>
    /// The v8 hardware-sizing block (#2845): restates the settings that are a pure function of the host and records the inputs so the next
    /// start can tell whether they still hold. It emits <c>effective_cache_size</c>, <c>maintenance_work_mem</c>, <c>work_mem</c> and the two
    /// worker settings (restart-only, applied on that start because the append runs before <c>pg_ctl start</c>).
    ///
    /// <para>work_mem is included because the original #2845 test used 512 MB, 8x the 64 MB ceiling, so it never covered the derived value
    /// (#4207). Hosts reporting 33,788,809,216 bytes round to 31 GB through <see cref="QuantizeRam"/>.</para>
    ///
    /// <para>Deliberately not emitted:</para>
    /// <list type="bullet">
    /// <item><b>shared_buffers</b>: the 1 GB cap is the Windows error-487 mitigation (#1559), and a resize cannot move it on any host above
    ///   4 GB. Raising it is a formula change for a version-keyed block.</item>
    /// <item><b>max_parallel_workers</b>: this class never set it, and each parallel worker gets its own work_mem. That is also why the
    ///   fingerprint holds RAM and hypertables, not cores.</item>
    /// </list>
    /// </summary>
    internal static string BuildHardwareSizingConfAppend(long totalPhysicalMemoryBytes, int hypertableCount)
    {
        /* The SAME quantized value the fingerprint records, so the block is exactly reproducible from it. */
        var settings = DeriveMemorySettings(QuantizeRam(totalPhysicalMemoryBytes));
        var workers = DeriveWorkerSettings(hypertableCount, QuantizeRam(totalPhysicalMemoryBytes));
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV8).Append('\n');
        builder.Append(BuildHardwareFingerprint(totalPhysicalMemoryBytes, hypertableCount)).Append('\n');
        builder.Append("effective_cache_size = ").Append(settings.EffectiveCacheSizeMb).Append("MB\n");
        builder.Append("maintenance_work_mem = ").Append(settings.MaintenanceWorkMemMb).Append("MB\n");
        builder.Append("work_mem = ").Append(settings.WorkMemMb).Append("MB\n");
        builder.Append("timescaledb.max_background_workers = ").Append(workers.MaxBackgroundWorkers).Append('\n');
        builder.Append("max_worker_processes = ").Append(workers.MaxWorkerProcesses).Append('\n');
        return builder.ToString();
    }

    /// <summary>
    /// The [start, end) span of the v8 block whose marker begins at <paramref name="markerStart"/>: from the marker line through the last content
    /// line before the next blank line, or end of file (#4207). The marker has no end sentinel: every <c>Build*ConfAppend</c> writes one
    /// leading blank line, then marker and content lines with no blank line between. An operator line spliced directly after the block's
    /// last setting reads as part of the block.
    /// </summary>
    /// <remarks>Internal (#4214): the host-profile check's managed-block scan reuses this walk for every marker.</remarks>
    internal static int FindHardwareSizingBlockEnd(string conf, int markerStart)
    {
        var cursor = conf.IndexOf('\n', markerStart);
        if (cursor < 0)
        {
            return conf.Length;
        }

        cursor++;
        while (cursor < conf.Length)
        {
            var lineEnd = conf.IndexOf('\n', cursor);
            var line = lineEnd < 0 ? conf[cursor..] : conf[cursor..lineEnd];
            if (line.TrimEnd('\r').Length == 0)
            {
                return cursor;
            }

            if (lineEnd < 0)
            {
                return conf.Length;
            }

            cursor = lineEnd + 1;
        }

        return cursor;
    }

    /// <summary>
    /// Every v8 block's [start, end) span in <paramref name="conf"/>, in file order, which is append order (#4207). Stores that appended on every
    /// fingerprint change hold several. <see cref="ReplaceOrAppendHardwareSizingBlock"/> collapses them.
    /// </summary>
    internal static List<(int Start, int End)> FindHardwareSizingBlockSpans(string conf)
    {
        var spans = new List<(int Start, int End)>();
        var searchFrom = 0;
        while (true)
        {
            var markerStart = conf.IndexOf(ConfMarkerV8, searchFrom, StringComparison.Ordinal);
            if (markerStart < 0)
            {
                break;
            }

            /* Defensive: the marker only means "a v8 block starts here" at the start of a line — it is
               never written any other way — so a match that is not line-initial (impossible today, but
               cheap to rule out) is skipped rather than treated as a block. */
            if (markerStart > 0 && conf[markerStart - 1] != '\n')
            {
                searchFrom = markerStart + ConfMarkerV8.Length;
                continue;
            }

            var end = FindHardwareSizingBlockEnd(conf, markerStart);
            spans.Add((markerStart, end));
            searchFrom = end;
        }

        return spans;
    }

    /// <summary>
    /// Collapses the v8 blocks in <paramref name="conf"/> into exactly one, at the position of the first (#4207), rewritten with
    /// <paramref name="newBlockAppend"/> (what <see cref="BuildHardwareSizingConfAppend"/> returns, leading blank line included). With no v8
    /// block it plain-appends.
    ///
    /// <para>Nothing outside a v8 span is touched (the pin
    /// <c>ReplaceOrAppendHardwareSizingBlock_LinesOutsideBlocks_AreByteIdenticalAfterRewrite</c>), so a removed duplicate can leave a doubled
    /// blank line. Keeping the first position preserves manual overrides, since postgresql.conf takes the last occurrence.</para>
    /// </summary>
    internal static string ReplaceOrAppendHardwareSizingBlock(string conf, string newBlockAppend)
    {
        var spans = FindHardwareSizingBlockSpans(conf);
        if (spans.Count == 0)
        {
            return conf + newBlockAppend;
        }

        /* newBlockAppend carries the same leading blank line every Build*ConfAppend does; splicing it in at
           an existing marker's position would double that separator, since the blank line already there
           (untouched, being outside the span by definition) still precedes it. */
        var content = newBlockAppend.StartsWith('\n') ? newBlockAppend[1..] : newBlockAppend;

        var builder = new StringBuilder(conf.Length + content.Length);
        var cursor = 0;
        for (var i = 0; i < spans.Count; i++)
        {
            var (start, end) = spans[i];
            builder.Append(conf, cursor, start - cursor);
            if (i == 0)
            {
                builder.Append(content);
            }

            cursor = end;
        }

        builder.Append(conf, cursor, conf.Length - cursor);
        return builder.ToString();
    }

    /* ===================== v12 wal sizing (derived from data-volume headroom, #3802) ===================== */

    /// <summary>1 GB — the floor under the derived <c>max_wal_size</c>, and PostgreSQL's own default for it:
    /// a volume that cannot afford more WAL than the server would have used anyway gets exactly that, and the
    /// start's log line says so (see <see cref="ConfMarkerV12"/>).</summary>
    internal const long WalSizingFloorBytes = 1L * 1024 * 1024 * 1024;

    /// <summary>16 GB — the maintainer's chosen ceiling from #3802 (the figure applied out of band to the store
    /// that exhibited the mechanism), NOT a measured optimum. Also where the crash-recovery price of a larger
    /// WAL stops being worth paying for this write shape; see <see cref="ConfMarkerV12"/>.</summary>
    internal const long WalSizingCeilingBytes = 16L * 1024 * 1024 * 1024;

    /// <summary>80 MB — PostgreSQL's <c>min_wal_size</c> default, the floor under the quarter rule. Never the
    /// binding term on the power-of-two ladder (the 1 GB rung yields 256 MB), coded so the formula is true of
    /// itself rather than of the ladder.</summary>
    internal const long MinWalSizeFloorBytes = 80L * 1024 * 1024;

    /// <summary>The share of the data volume's free space the WAL ceiling may claim: one eighth, leaving seven
    /// for the soft limit's overshoot, the store's own growth, and the disk-pressure self-alert.</summary>
    internal const int WalSizingFreeDiskDivisor = 8;

    /// <summary>The verdict's drift tolerance on the WAL ladder (#5459): the share of the data volume's free
    /// space (one eighth) the reading may have moved since the block was written before the stored
    /// <c>max_wal_size</c> reads as stale. See <see cref="IsWalSizeWithinDriftOf"/>.</summary>
    internal const int WalSizingVerdictToleranceDivisor = 8;

    /// <summary>
    /// Whether <paramref name="currentMaxWalSizeMb"/> is a rung the ladder would pick for ANY free-space reading within one eighth of
    /// <paramref name="freeDiskBytesOnDataVolume"/> either way (#5459). The host profile and stored verdicts re-derive from a LATER reading of
    /// a volume that other work keeps filling, so a volume near a rung edge (16, 32, 64 or 128 GB free) would read "stale after a hardware
    /// change" on an untouched store. The ladder is monotonic, so the two ends bound every rung between.
    /// </summary>
    internal static bool IsWalSizeWithinDriftOf(long freeDiskBytesOnDataVolume, long currentMaxWalSizeMb)
    {
        var free = Math.Max(0L, freeDiskBytesOnDataVolume);
        var slack = free / WalSizingVerdictToleranceDivisor;
        var low = DeriveWalSettings(free - slack).MaxWalSizeMb;
        var high = DeriveWalSettings(free + slack).MaxWalSizeMb;
        return currentMaxWalSizeMb >= low && currentMaxWalSizeMb <= high;
    }

    /// <summary>
    /// The PostgreSQL major whose release notes moved <c>checkpoint_completion_target</c>'s default from 0.5 to 0.9 (14, E.25.3.1.9). The v12
    /// block pins 0.9 only on majors BELOW this one.
    /// </summary>
    internal const int CheckpointCompletionTargetDefaultChangedMajor = 14;

    /// <summary>The value the v12 block pins on pre-14 majors — the default every later major ships with.</summary>
    internal const string CheckpointCompletionTargetPin = "0.9";

    /// <summary>The two WAL sizes the v12 block derives from data-volume headroom, in whole MB.</summary>
    internal readonly record struct WalSettings(int MaxWalSizeMb, int MinWalSizeMb);

    /// <summary>
    /// Derives the WAL sizing from the free space on the data volume, pure through an injected byte count (#3802).
    ///
    /// <para><c>max_wal_size</c> = <c>free / 8</c>, clamped to [1 GB, 16 GB], then FLOORED to the power-of-two ladder 1, 2, 4, 8, 16 GB, so a
    /// check that runs on every start converges (see <see cref="ConfMarkerV12"/>). <c>min_wal_size</c> = <c>max(80 MB, max_wal_size / 4)</c>.</para>
    ///
    /// <para>A non-positive reading derives as ZERO free, the floor. The caller never passes one: <see cref="EnsureConfAppended"/> skips
    /// the v12 check without an authoritative disk reading.</para>
    /// </summary>
    internal static WalSettings DeriveWalSettings(long freeDiskBytesOnDataVolume)
    {
        const long oneMb = 1024L * 1024L;

        var free = Math.Max(0L, freeDiskBytesOnDataVolume);
        var target = Math.Clamp(free / WalSizingFreeDiskDivisor, WalSizingFloorBytes, WalSizingCeilingBytes);

        /* Floor to the ladder: the largest power-of-two multiple of the floor that does not exceed the clamped
           target. Bounded by the ceiling, so this is at most four doublings. */
        var maxWal = WalSizingFloorBytes;
        while (maxWal * 2 <= target)
        {
            maxWal *= 2;
        }

        var minWal = Math.Max(MinWalSizeFloorBytes, maxWal / 4);

        return new WalSettings((int)(maxWal / oneMb), (int)(minWal / oneMb));
    }

    /// <summary>
    /// <see cref="DeriveWalSettings(long)"/> for the managed file's render (#5459), which re-derives at every service start from a volume that
    /// keeps filling and emptying. When <paramref name="inForceMaxWalSizeMb"/> is a rung <see cref="IsWalSizeWithinDriftOf"/> accepts for this
    /// reading, the answer is that rung's settings. Anything else (null, off the ladder, a rung one eighth of the free space away or more)
    /// derives plainly.
    /// </summary>
    internal static WalSettings DeriveWalSettings(long freeDiskBytesOnDataVolume, long? inForceMaxWalSizeMb)
    {
        const long oneMb = 1024L * 1024L;

        if (inForceMaxWalSizeMb is > 0 and var inForce && inForce <= WalSizingCeilingBytes / oneMb
            && IsWalSizeWithinDriftOf(freeDiskBytesOnDataVolume, inForce))
        {
            /* The free space that derives exactly this rung: <c>rung * divisor</c>. A value that is not a rung
               derives to a different one, which the equality below turns away. */
            var atRung = DeriveWalSettings(inForce * oneMb * WalSizingFreeDiskDivisor);
            if (atRung.MaxWalSizeMb == inForce)
            {
                return atRung;
            }
        }

        return DeriveWalSettings(freeDiskBytesOnDataVolume);
    }

    /// <summary>
    /// Whether the v12 block emits <c>checkpoint_completion_target = 0.9</c>: only BELOW 14, where the default was 0.5
    /// (<see cref="CheckpointCompletionTargetDefaultChangedMajor"/>). An unknown major (0, from an unreadable <c>PG_VERSION</c>) pins it,
    /// which is a no-op where the default is already 0.9.
    /// </summary>
    internal static bool PinsCheckpointCompletionTarget(int postgresMajor)
        => postgresMajor < CheckpointCompletionTargetDefaultChangedMajor;

    /// <summary>
    /// The <c>checkpoint_completion_target</c> clause of the v12 start line: pinned on a known pre-14 major, pinned on an unreadable major
    /// (harmless on 14+), or left at the major's own 0.9 default. Pure so the wording is pinned with the decision.
    /// </summary>
    internal static string DescribeCheckpointCompletionTarget(int postgresMajor)
    {
        if (!PinsCheckpointCompletionTarget(postgresMajor))
        {
            return FormattableString.Invariant($"left at PostgreSQL {postgresMajor}'s default {CheckpointCompletionTargetPin}");
        }

        return postgresMajor > 0
            ? FormattableString.Invariant($"pinned at {CheckpointCompletionTargetPin} (PostgreSQL {postgresMajor} defaulted to 0.5; 14 raised the default)")
            : FormattableString.Invariant($"pinned at {CheckpointCompletionTargetPin} (PG_VERSION unreadable, so the pre-14 pin is emitted: a no-op on 14+, the fix before it)");
    }

    /// <summary>
    /// The v12 stamp line for a derived sizing on a given major (#3802), formatted invariantly for an ordinal match. Every input the block's
    /// content depends on is in it, so "the last stamp equals this one" means "the block in force is the block we would write". The raw
    /// free-disk figure is not (see <see cref="ConfWalSizingStampPrefix"/>).
    /// </summary>
    internal static string BuildWalSizingStamp(WalSettings settings, int postgresMajor)
        => FormattableString.Invariant(
            $"{ConfWalSizingStampPrefix}max_wal_size_mb={settings.MaxWalSizeMb} min_wal_size_mb={settings.MinWalSizeMb} pg_major={postgresMajor}");

    /// <summary>
    /// True when the MOST RECENT v12 stamp in the conf equals <paramref name="expectedStamp"/>, deciding whether
    /// <see cref="BuildWalSizingConfAppend"/> runs (#3802). Last, not any (see <see cref="ConfHasCurrentHardwareFingerprint"/>).
    /// </summary>
    internal static bool ConfHasCurrentWalSizingStamp(string conf, string expectedStamp)
        => LastLineWithPrefixEquals(conf, ConfWalSizingStampPrefix, expectedStamp);

    /// <summary>
    /// True when the MOST RECENT v12 stamp names the same PostgreSQL major as <paramref name="postgresMajor"/> and a <c>max_wal_size</c> that
    /// <see cref="IsWalSizeWithinDriftOf"/> accepts for <paramref name="freeDiskBytesOnDataVolume"/> (#5459), the same function as the
    /// verdict tolerance so the two cannot disagree. A different major, halved or doubled headroom, an unparseable stamp or none is not
    /// "within drift".
    /// </summary>
    internal static bool ConfHasWalSizingStampWithinDrift(string conf, long freeDiskBytesOnDataVolume, int postgresMajor)
        => ConfHasWalSizingStampWithinDrift(conf, freeDiskBytesOnDataVolume, postgresMajor, out _, out _);

    /// <summary>
    /// The same test, handing back the <c>max_wal_size</c> and <c>min_wal_size</c> (MB) the stamp names (#5459), because the caller's "kept"
    /// log line names the values IN FORCE. Both are 0 when the stamp is absent or does not parse.
    /// </summary>
    internal static bool ConfHasWalSizingStampWithinDrift(
        string conf, long freeDiskBytesOnDataVolume, int postgresMajor, out long stampMaxWalMb, out long stampMinWalMb)
    {
        stampMaxWalMb = 0;
        stampMinWalMb = 0;
        var lastIndex = conf.LastIndexOf(ConfWalSizingStampPrefix, StringComparison.Ordinal);
        if (lastIndex < 0)
        {
            return false;
        }

        var lineEnd = conf.IndexOf('\n', lastIndex);
        var line = (lineEnd < 0 ? conf[lastIndex..] : conf[lastIndex..lineEnd]).TrimEnd('\r');
        var match = System.Text.RegularExpressions.Regex.Match(
            line, @"max_wal_size_mb=(\d+) min_wal_size_mb=(\d+) pg_major=(\d+)$",
            System.Text.RegularExpressions.RegexOptions.CultureInvariant);
        if (!match.Success
            || !int.TryParse(match.Groups[3].Value, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var stampMajor)
            || !long.TryParse(match.Groups[1].Value, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out stampMaxWalMb)
            || !long.TryParse(match.Groups[2].Value, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out stampMinWalMb))
        {
            stampMaxWalMb = 0;
            stampMinWalMb = 0;
            return false;
        }

        return stampMajor == postgresMajor && IsWalSizeWithinDriftOf(freeDiskBytesOnDataVolume, stampMaxWalMb);
    }

    /// <summary>
    /// The v12 block (#3802): the marker, the stamp, one comment line recording the headroom it was derived from, then <c>max_wal_size</c>
    /// and <c>min_wal_size</c> in whole MB, and <c>checkpoint_completion_target = 0.9</c> only on a pre-14 major. Pure, so the same inputs
    /// write the same bytes, which lets the stamp stand for the block. The total-disk figure feeds the comment only. It writes no
    /// <see cref="ConfHardwareFingerprintPrefix"/> line, so the v8 staleness check is untouched.
    /// </summary>
    internal static string BuildWalSizingConfAppend(
        long freeDiskBytesOnDataVolume, long totalDiskBytesOnDataVolume, int postgresMajor, long? inForceMaxWalSizeMb = null)
    {
        var settings = DeriveWalSettings(freeDiskBytesOnDataVolume, inForceMaxWalSizeMb);
        var builder = new StringBuilder();
        builder.Append('\n');
        builder.Append(ConfMarkerV12).Append('\n');
        builder.Append(BuildWalSizingStamp(settings, postgresMajor)).Append('\n');
        builder.Append("# derived from ").Append(FormatGb(freeDiskBytesOnDataVolume)).Append(" GB free of ")
            .Append(FormatGb(totalDiskBytesOnDataVolume)).Append(" GB on the data volume: free / ")
            .Append(WalSizingFreeDiskDivisor).Append(", floored to a power of two, clamped to ")
            .Append(WalSizingFloorBytes / (1024L * 1024L)).Append("MB..").Append(WalSizingCeilingBytes / (1024L * 1024L)).Append("MB\n");
        builder.Append("max_wal_size = ").Append(settings.MaxWalSizeMb).Append("MB\n");
        builder.Append("min_wal_size = ").Append(settings.MinWalSizeMb).Append("MB\n");
        if (PinsCheckpointCompletionTarget(postgresMajor))
        {
            builder.Append("checkpoint_completion_target = ").Append(CheckpointCompletionTargetPin).Append('\n');
        }

        return builder.ToString();
    }

    /// <summary>
    /// The WAL keys <c>postgresql.auto.conf</c> assigns, with their values (#3802). The LAST assignment per key is taken, since that is what
    /// PostgreSQL honours. Comments and other settings are ignored. Values come back as written, quotes included.
    /// </summary>
    internal static IReadOnlyList<(string Name, string Value)> FindWalSizingAutoConfOverrides(string? autoConfText)
    {
        var overrides = new List<(string Name, string Value)>();
        if (string.IsNullOrWhiteSpace(autoConfText))
        {
            return overrides;
        }

        foreach (var raw in autoConfText.Split('\n'))
        {
            var line = raw.Trim();
            if (line.Length == 0 || line.StartsWith('#'))
            {
                continue;
            }

            var separator = line.IndexOf('=', StringComparison.Ordinal);
            if (separator <= 0)
            {
                continue;
            }

            var name = line[..separator].Trim();
            var matched = Array.Find(WalSizingSettingNames, n => string.Equals(n, name, StringComparison.OrdinalIgnoreCase));
            if (matched is null)
            {
                continue;
            }

            var assignment = line[(separator + 1)..];
            var comment = assignment.IndexOf('#', StringComparison.Ordinal);
            var value = (comment >= 0 ? assignment[..comment] : assignment).Trim();

            /* Last assignment wins, so replace an earlier one for the same key rather than adding a second. */
            overrides.RemoveAll(o => string.Equals(o.Name, matched, StringComparison.Ordinal));
            overrides.Add((matched, value));
        }

        return overrides;
    }

    /// <summary>Bytes as whole-and-tenth gigabytes, invariant — the figure the v12 block's comment line and
    /// the start's log line both carry, so they cannot disagree about what the block was derived from.</summary>
    internal static string FormatGb(long bytes)
        => (Math.Max(0L, bytes) / (1024d * 1024d * 1024d)).ToString("F1", CultureInfo.InvariantCulture);
}
