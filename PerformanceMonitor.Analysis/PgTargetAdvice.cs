/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Advice for the PostgreSQL-target facts (<see cref="PgTargetFactKeys"/>), the <c>pg_</c> arm <see cref="FactAdvice"/>
/// delegates to (#3542). <see cref="Compose"/> builds value-stated text from the full scored fact set at analysis time, and
/// <see cref="Static"/> is the read-time fallback for a finding with no frozen story text.
/// </summary>
/// <remarks>
/// A sampled wait fact says "estimated from sampling", never that the server "spent" time waiting. A posture block never
/// argues a durability setting as a speed trade, pinned by <c>PgTargetPostureIsolationTests</c>.
/// </remarks>
public static partial class PgTargetAdvice
{
    /// <summary>Where a managed service changes a setting, in each provider's own word (#13195). It completes "change it ...".</summary>
    public const string ManagedSettings =
        "in the service's own settings (a parameter group on AWS, a server parameter on Azure, a database flag on Google Cloud)";

    /// <summary>Whether <paramref name="rootFactKey"/> belongs to the PostgreSQL-target vocabulary.</summary>
    public static bool IsPgKey(string? rootFactKey) => PgTargetFactKeys.IsPgKey(rootFactKey);

    /// <summary>
    /// Value-stated advice for a PostgreSQL-target root key from the full scored fact set, or <c>null</c>
    /// when no family claims the key (the shared caller then falls back to <see cref="Static"/>).
    /// </summary>
    public static AdviceBlock? Compose(string rootFactKey, IReadOnlyDictionary<string, Fact> factsByKey)
    {
        ArgumentNullException.ThrowIfNull(rootFactKey);
        ArgumentNullException.ThrowIfNull(factsByKey);

        var block = ComposeByKey(rootFactKey, factsByKey);
        /* shared_buffers, effective_cache_size and maintenance_work_mem place the sizing sentence inside their own block. The
           spill and checkpoint cards carry the remediation of the setting they lead to. */
        var sized = rootFactKey switch
        {
            PgTargetFactKeys.TempSpill => PgTargetFactKeys.ConfigWorkMem,
            PgTargetFactKeys.CheckpointPressure => PgTargetFactKeys.ConfigMaxWalSize,
            PgTargetFactKeys.ConfigRandomPageCost or PgTargetFactKeys.ConfigMaxWalSize or PgTargetFactKeys.ConfigWalCompression
                or PgTargetFactKeys.ConfigWorkMem => rootFactKey,
            _ => null,
        };
        if (block is null || sized is null) return block;
        /* Appended, so a block's own opening stays first for the audit row's restated-value trim. */
        return SizingSentence(factsByKey, sized) is { } why ? block with { Remediation = block.Remediation + " " + why } : block;
    }

    /// <summary>The sizing sentence for a setting that has a value to suggest or sits outside its range.</summary>
    private static string? SizingSentence(IReadOnlyDictionary<string, Fact> facts, string key) =>
        PgConfigSizing.Suggest(facts).TryGetValue(key, out var s) && (s.Text is not null || s.OutOfRange)
            ? s.Why
            : null;

    /// <summary>The sentence for a setting whose current value the sizing accepts.</summary>
    private static string? InRangeSentence(IReadOnlyDictionary<string, Fact> facts, string key) =>
        PgConfigSizing.Suggest(facts).TryGetValue(key, out var s) && s is { Text: null, OutOfRange: false, Missing: null } ? s.Why : null;

    /// <summary>The missing host memory sentence, for the settings sized from memory alone.</summary>
    private static string? NoMemorySentence(IReadOnlyDictionary<string, Fact> facts, string key) =>
        PgConfigSizing.Suggest(facts).TryGetValue(key, out var s) && s.Missing == "host memory" ? s.Why : null;

    private static AdviceBlock? ComposeByKey(string rootFactKey, IReadOnlyDictionary<string, Fact> factsByKey)
    {
        if (PgTargetFactKeys.IsPgAnomalyKey(rootFactKey))
            return ComposeAnomaly(rootFactKey, factsByKey);
        if (rootFactKey.StartsWith(PgTargetFactKeys.WaitKeyPrefix, StringComparison.Ordinal))
            return ComposeWait(rootFactKey, factsByKey);
        if (rootFactKey.StartsWith(PgTargetFactKeys.BadActorKeyPrefix, StringComparison.Ordinal))
            return ComposeQueries(rootFactKey, factsByKey);

        return rootFactKey switch
        {
            PgTargetFactKeys.PostureFsync or PgTargetFactKeys.PostureFullPageWrites or PgTargetFactKeys.PostureSynchronousCommit
                or PgTargetFactKeys.PostureDataChecksums
                => ComposePosture(rootFactKey, factsByKey),
            PgTargetFactKeys.CheckpointPressure or PgTargetFactKeys.WalVolumeShift or PgTargetFactKeys.ConfigMaxWalSize
                or PgTargetFactKeys.WalBuffersFull or PgTargetFactKeys.BackendFsync or PgTargetFactKeys.SlruMiss
                => ComposeWrite(rootFactKey, factsByKey),
            PgTargetFactKeys.BufferCachePressure or PgTargetFactKeys.ConfigSharedBuffers
                => ComposeBuffer(rootFactKey, factsByKey),
            PgTargetFactKeys.ConnectionSaturation or PgTargetFactKeys.MonitoringPermissions or PgTargetFactKeys.IdleInTransaction
                or PgTargetFactKeys.SessionsDropped
                => ComposeSessions(rootFactKey, factsByKey),
            PgTargetFactKeys.AutovacuumBacklog or PgTargetFactKeys.WraparoundTrend or PgTargetFactKeys.XminHold
                or PgTargetFactKeys.ConfigAutovacuumOff or PgTargetFactKeys.ConfigMaintWorkMem
                or PgTargetFactKeys.ConfigAutovacuumDisabled   /* #3691 step 22: pg_vacuum-sourced; the prefix arm below would compose null */
                or PgTargetFactKeys.StaleStatistics or PgTargetFactKeys.StalePartitionedStatistics
                or PgTargetFactKeys.AutovacuumWorkersSaturated or PgTargetFactKeys.AutovacuumLongRun   /* #12132 */
                => ComposeVacuum(rootFactKey, factsByKey),
            PgTargetFactKeys.TempSpill or PgTargetFactKeys.ConfigWorkMem or PgTargetFactKeys.LocalStorageLow
                => ComposeTemp(rootFactKey, factsByKey),
            PgTargetFactKeys.DeadlockRate or PgTargetFactKeys.Tps or PgTargetFactKeys.HitRatio or PgTargetFactKeys.ChecksumFailures
                or PgTargetFactKeys.CorruptionLogEvents or PgTargetFactKeys.ParallelWorkerStarvation
                or PgTargetFactKeys.PgLogDiskFull or PgTargetFactKeys.PgLogOutOfMemory or PgTargetFactKeys.PgLogTooManyConnections
                or PgTargetFactKeys.PgLogForkFailed or PgTargetFactKeys.PgLogAuthBurst
                => ComposeDatabase(rootFactKey, factsByKey),
            PgTargetFactKeys.CpuPercent
                => ComposeCpu(rootFactKey, factsByKey),
            /* v2 (#3691): the measured keys of the three new families, one arm each. Their anomalies
               (ANOMALY_PG_IO_LATENCY, ANOMALY_PG_REPLICATION_LAG, ANOMALY_PG_WAL_VOLUME) take the ANOMALY_PG_
               prefix arm above into ComposeAnomaly, as every PostgreSQL anomaly does. */
            PgTargetFactKeys.IoReadLatencyMs or PgTargetFactKeys.IoWriteLatencyMs
                => ComposeIo(rootFactKey, factsByKey),
            PgTargetFactKeys.ReplicationLag or PgTargetFactKeys.SlotRetention or PgTargetFactKeys.SlotXmin or PgTargetFactKeys.SlotDecodingSpill
                => ComposeReplication(rootFactKey, factsByKey),
            PgTargetFactKeys.BloatTrend or PgTargetFactKeys.IndexBloatTrend
                => ComposeBloat(rootFactKey, factsByKey),
            /* wave 3 (#3691, between waves): the blocking family's three measured keys; its anomaly takes the prefix
               arm above into ComposeAnomaly, whose ANOMALY_PG_BLOCKING case delegates to ComposeBlockingAnomaly. */
            PgTargetFactKeys.BlockingChain or PgTargetFactKeys.LockWaitEvents or PgTargetFactKeys.LongRunningQuery
                => ComposeBlocking(rootFactKey, factsByKey),
            /* v3 (#3691 plumbing): the three new families' measured keys, one arm each; their anomalies take the
               ANOMALY_PG_ prefix arm above into ComposeAnomaly, whose per-key cases delegate back to the family files.
               CONFIG_PG_MEMORY_OVERCOMMIT is pg_memory-sourced and named here ahead of the config prefix arm, which
               would compose null for it (the ConfigAutovacuumDisabled precedent above). */
            PgTargetFactKeys.PlanRegression or PgTargetFactKeys.ParameterSensitivity or PgTargetFactKeys.SeqScanAdvisory or PgTargetFactKeys.TableScans
                => ComposePlan(rootFactKey, factsByKey),
            PgTargetFactKeys.CpuBurnCores or PgTargetFactKeys.CpuDecomposition or PgTargetFactKeys.HostDiskLow or PgTargetFactKeys.TlsCertificateExpiry or PgTargetFactKeys.HostMountLow or PgTargetFactKeys.DiskFullForecast
                => ComposeKernel(rootFactKey, factsByKey),
            PgTargetFactKeys.ConfigMemoryOvercommit or PgTargetFactKeys.HostMemoryPressure
                => ComposeMemory(rootFactKey, factsByKey),
            /* lane 38 (#3691): the object-growth family's measured key; its anomaly takes the ANOMALY_PG_ prefix arm
               above into ComposeAnomaly, whose ANOMALY_PG_DATABASE_GROWTH case delegates to ComposeGrowthAnomaly. */
            PgTargetFactKeys.DatabaseGrowth
                => ComposeGrowth(rootFactKey, factsByKey),
            /* #12050: a measured symptom of statement timing on the queries source, so it has its own composer and not the config one. */
            PgTargetFactKeys.SlowerDatabase
                => ComposeSlowerDatabase(factsByKey),
            /* #12052, #12054, #12101, #12097, #12134, #12131, #12099: sequence headroom, the JIT share, a stalled subscription, the WAL directory growth, the WAL sender and replication slot headroom, an invalid index and a stalled standby are PG_ keys on the config source (no CONFIG_PG_ prefix, so audit_config lists no setting row for them), composed beside the eviction card. The pending-restart key is CONFIG_PG_ and reaches ComposeConfig through the prefix arm below (#12094). */
            PgTargetFactKeys.SequenceHeadroom or PgTargetFactKeys.JitShare or PgTargetFactKeys.SubscriptionStalled or PgTargetFactKeys.WalDirectoryGrowth
                or PgTargetFactKeys.WalSenderHeadroom or PgTargetFactKeys.ReplicationSlotHeadroom or PgTargetFactKeys.InvalidIndex or PgTargetFactKeys.StandbyStalled
                or PgTargetFactKeys.StandbyConflicts or PgTargetFactKeys.SyncStandbyMissing
                or PgTargetFactKeys.DuplicateIndex or PgTargetFactKeys.FkWithoutIndex
                or PgTargetFactKeys.LockTableHeadroom or PgTargetFactKeys.BackgroundWorkerHeadroom or PgTargetFactKeys.PreparedTransactionHeadroom or PgTargetFactKeys.PreparedTransactionAge
                or PgTargetFactKeys.SecurityHbaNoPassword or PgTargetFactKeys.SecurityHbaClearPassword or PgTargetFactKeys.SecurityPasswordEncryption
                or PgTargetFactKeys.SecurityUnencryptedSessions or PgTargetFactKeys.SecurityPublicSchemaCreate
                => ComposeConfig(rootFactKey, factsByKey),
            _ when rootFactKey.StartsWith(PgTargetFactKeys.ConfigPrefix, StringComparison.Ordinal)
                => ComposeConfig(rootFactKey, factsByKey),
            _ => null,
        };
    }

    /// <summary>
    /// The static (value-free) block for a PostgreSQL-target key, or <c>null</c>: the read-time fallback for a finding
    /// row with no frozen advice. It is the family composer over an EMPTY fact set, so a family keeps one composer.
    /// </summary>
    public static AdviceBlock? Static(string? key)
    {
        if (string.IsNullOrEmpty(key) || !IsPgKey(key))
            return null;
        return Compose(key, s_noFacts);
    }

    private static readonly IReadOnlyDictionary<string, Fact> s_noFacts = new Dictionary<string, Fact>(0, StringComparer.Ordinal);

    /* ── Family partials, one per file, each stubbed to null here and filled by the lane named in its file. ── */

    private static partial AdviceBlock? ComposeConfig(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposePosture(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeWrite(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeBuffer(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeSessions(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeVacuum(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeWait(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeTemp(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeQueries(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeDatabase(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeCpu(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeAnomaly(string key, IReadOnlyDictionary<string, Fact> factsByKey);

    /* v2 (#3691) families — stubbed to null in their own files, filled by lanes 11 / 12 / 13. */
    private static partial AdviceBlock? ComposeIo(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeReplication(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeBloat(string key, IReadOnlyDictionary<string, Fact> factsByKey);

    /* wave 3 (#3691) — stubbed to null in PgTargetAdvice.Blocking.cs, filled by lane 17. The anomaly composer is
       declared here too so ComposeAnomaly's arm exists before the family does (lanes 12 and 15 each had to add their
       own arm to the anomaly partial; lane 17 does not). */
    private static partial AdviceBlock? ComposeBlocking(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeBlockingAnomaly(IReadOnlyDictionary<string, Fact> factsByKey);

    /* v3 (#3691) — stubbed to null in PgTargetAdvice.Plans.cs / .Kernel.cs / .Memory.cs, filled by lanes 27 / 28 / 32.
       The two anomaly composers are declared here too, so ComposeAnomaly's arms exist before the families do (the
       #3737 shape for lane 17; lanes 12 and 15 each had to add their own arm to the anomaly partial). */
    private static partial AdviceBlock? ComposePlan(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposePlanRegressionAnomaly(IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeKernel(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeCpuBurnAnomaly(IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeMemory(string key, IReadOnlyDictionary<string, Fact> factsByKey);

    /* lane 38 (#3691) — PgTargetAdvice.Growth.cs, declared and filled by the content lane (no stub existed); the anomaly
       composer is declared here so ComposeAnomaly's arm lives beside its siblings (the #3737 hook shape). */
    private static partial AdviceBlock? ComposeGrowth(string key, IReadOnlyDictionary<string, Fact> factsByKey);
    private static partial AdviceBlock? ComposeGrowthAnomaly(IReadOnlyDictionary<string, Fact> factsByKey);
}
