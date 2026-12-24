/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Typed remediation payload persisted beside the preview SQL, so Apply runs from typed parameters and never parses
/// preview text. <see cref="FactRemediation.BuildAction"/> builds it, and it round-trips through the alert context.
/// <para>Data only, no execution authority: the Dashboard re-checks permission, freshness and database before each
/// mutation and treats these values as typed inputs only.</para>
/// </summary>
public sealed record RemediationAction(
    string FactKey,                              // "PLAN_REGRESSION" | "DB_CONFIG" | "RCSI" | "FILE_AUTOGROWTH_PERCENT" — handler-registry key
    string Action,                              // "force" (plan regression) | "set" (db config / file autogrowth). Un-apply derives "unforce".
    IReadOnlyList<ForcePlanTarget> Targets,      // force-plan targets (empty list for DB_CONFIG)
    IReadOnlyList<DbConfigTarget>? DbConfigTargets = null,  // DB-config targets (null for force-plan)
    RcsiInactionFigures? RcsiFigures = null,     // B3 Phase 3: RCSI risk-of-not-changing figures carried on the persisted action
    IReadOnlyList<FileGrowthTarget>? FileGrowthTargets = null, // WS3: percent-autogrowth files — Apply-able (FileAutogrowthHandler: MODIFY FILE FILEGROWTH) + copy-paste
    IReadOnlyList<RcsiTarget>? RcsiTargets = null, // per-DB RCSI targets CARRIED on a DB_CONFIG action so the reader can fan per-db RCSI cards on read — NEVER executed from here (see RcsiTarget)
    IReadOnlyList<MissingIndexTarget>? MissingIndexTargets = null); // WS4: missing-index CREATE statements — COPY-PASTE ONLY (no handler -> never Apply); carried so the reader can render the CREATE on read (the drill-down is ephemeral)

/// <summary>
/// One per-database RCSI target on <see cref="RemediationAction.RcsiTargets"/>, so the Recommendations reader can fan one
/// card per database (the <c>config_issues</c> drill-down is not in the store read-back).
/// <para>Never executed from the DB_CONFIG action, whose handler runs only <see cref="RemediationAction.DbConfigTargets"/>.
/// The reader rebuilds an <c>RCSI</c> action per target (<see cref="DbConfigSetting.ReadCommittedSnapshotOn"/> plus
/// <see cref="Figures"/>) that runs through <c>RcsiHandler</c> (IsDestructive) behind the informed-consent gate.</para>
/// </summary>
public sealed record RcsiTarget(string Database, RcsiInactionFigures Figures);

/// <summary>
/// Risk-of-not-changing figures for the destructive RCSI action, captured at <see cref="FactRemediation.BuildRcsiAction"/>
/// time and persisted, as only the action survives to apply time. <see cref="FactRiskDisclosure.GetForAction"/> prefers
/// these to the finding and falls back to the weak-case baseline only when absent. Display only, never an execution
/// input: blocked-process events, deadlocks and reader/writer share per database (0-100, null when none captured).
/// </summary>
public sealed record RcsiInactionFigures(
    int BlockingEvents,
    int Deadlocks,
    int? ReaderWriterPct);

/// <summary>
/// The fixed set of database settings that can be applied. This enum, not any operator-supplied string, selects the SET clause
/// literal in the executor (DatabaseService.Remediation DB-config arm). The first three are always-safe online metadata changes.
/// <see cref="ReadCommittedSnapshotOn"/> is destructive and routes through the "RCSI" fact key and RcsiHandler behind the
/// informed-consent gate, never through the always-safe DbConfigHandler.
/// </summary>
public enum DbConfigSetting
{
    /// <summary>ALTER DATABASE [db] SET AUTO_SHRINK OFF;</summary>
    AutoShrinkOff,

    /// <summary>ALTER DATABASE [db] SET AUTO_CLOSE OFF;</summary>
    AutoCloseOff,

    /// <summary>ALTER DATABASE [db] SET PAGE_VERIFY CHECKSUM;</summary>
    PageVerifyChecksum,

    /// <summary>
    /// ALTER DATABASE [db] SET READ_COMMITTED_SNAPSHOT ON; destructive: takes a brief exclusive DB lock, adds tempdb version-store
    /// load, and changes reader/writer concurrency semantics. Routed only through the "RCSI" fact key and RcsiHandler behind the
    /// informed-consent gate.
    /// </summary>
    ReadCommittedSnapshotOn
}

/// <summary>
/// One always-safe database setting change, each its own ALTER DATABASE, audit row and confirm row.
/// <see cref="Database"/> is re-validated against sys.databases at apply time. <see cref="Setting"/> is a hardcoded
/// selector, not free text. <see cref="CurrentValue"/> is a possibly stale display value, never an execution input.
/// </summary>
public sealed record DbConfigTarget(
    string Database,
    DbConfigSetting Setting,
    string? CurrentValue = null);

/// <summary>
/// A large file growing by percent, whose single huge allocations stall writes (WS3). Apply (FileAutogrowthHandler,
/// <c>ALTER DATABASE ... MODIFY FILE (FILEGROWTH = N MB)</c>, online metadata only) or copy-paste.
/// <see cref="Database"/> and <see cref="LogicalFileName"/> are execution inputs, re-validated and bracketed at apply.
/// <see cref="RecommendedGrowthMb"/> is used verbatim. <see cref="CurrentSizeMb"/> and
/// <see cref="CurrentGrowthPercent"/> are display only.
/// </summary>
public sealed record FileGrowthTarget(
    string Database,                            // user DB name (validated + bracketed at apply)
    string LogicalFileName,                     // sys.database_files.name (validated + bracketed at apply)
    double CurrentSizeMb,                       // total_size_mb — display only
    int CurrentGrowthPercent,                   // growth_pct — display only
    int RecommendedGrowthMb);                   // already-computed fixed-MB FILEGROWTH (by file size and type)

/// <summary>
/// SQL Server's missing-index <c>CREATE INDEX</c> for a plan (WS4). Copy-paste only, never Apply-able, as indexing is a
/// judgement call. It rides the persisted action (FactKey "MISSING_INDEX") because the drill-down is ephemeral, and the
/// reader leaves the card's <c>Remediation</c> null so no Apply button appears. <see cref="Table"/> and
/// <see cref="Impact"/> are display only.
/// </summary>
public sealed record MissingIndexTarget(
    string Table,                               // "schema.table" (display)
    double Impact,                             // estimated % improvement (display)
    string CreateStatement);                    // the SQL Server-suggested CREATE INDEX — the copy-paste payload

/// <summary>
/// One force-plan target. <see cref="Database"/>, <see cref="QueryId"/> and <see cref="PlanId"/> are the only execution inputs
/// (database is applied solely as the connection's InitialCatalog, the IDs are passed as typed BigInt parameters to
/// sys.sp_query_store_force_plan). The rest is for the freshness re-check and display.
/// </summary>
public sealed record ForcePlanTarget(
    string Database,                            // user DB name (validated non-empty by the extractor)
    long QueryId,                              // > 0
    long PlanId,                               // > 0  (== best_plan_id from the finding)
    string? BestPlanHash = null,               // display / freshness only
    string? LatestPlanHash = null,             // display / freshness only
    double LatestCpuPerExecUs = 0,             // display only (renders the preview comment)
    double BestCpuPerExecUs = 0,               // display only (renders the preview comment)
    double RegressionFactor = 0,               // display only (surfaced in the confirm modal)

    /* #1882: WHICH REPLICA'S workload this regression was measured on — sys.query_store_replicas'
       replica_name, verbatim from the collector: "Primary", "Secondary", "Geo Secondary",
       "Geo HA Secondary", or empty/null when the server did not attribute the row (anything below
       SQL Server 2022, a non-AG standalone, or Managed Instance). Display + disclosure only, never
       an execution input — see FactRemediation.ExtractPlanRegressionTargets for why naming a replica
       is not the same as being able to TARGET one. Appended last with a default so the positional
       construction sites and the persisted-action JSON round-trip stay source- and wire-compatible. */
    string? ReplicaRole = null,

    /* #2138 gap 3: this query's hash ALSO carried the PARAMETER_SENSITIVITY detector's plan-cache
       signature in the same analysis window (computed with the detector's own thresholds inside the
       regressed_queries drill-down, so the flag can never disagree with the fact). Steers the caution
       block in the force-plan preview — forcing the "best" plan on a parameter-sensitive query pins
       one shape for ALL parameter values — and is the standing gate for the future auto-force bot:
       a flagged target is never auto-forced, it gets an investigate verdict. Display + disclosure
       only. Appended with a default for the same wire-compatibility reasons as ReplicaRole. */
    bool ParameterSensitivityCoFired = false,

    /* #3953: when the best plan last ran, from the drill-down's best_plan_last_seen (naive UTC). Null on a
       finding written before the column existed, when raw's 4-day retention already capped the age. The
       unattended bot's age gate reads it (ForcePlanBotPolicy.MaxBestPlanAgeDays). Display and gating only,
       never an execution input; appended with a default for the same wire-compatibility reasons. */
    System.DateTime? BestPlanLastSeenUtc = null,

    /* #4736: how old the best plan was when the finding was built, in days from BestPlanLastSeenUtc to the
       analysis window's end. That is the reference the advice's "it last ran N days ago" uses
       (best_plan_age_days), so every target says about itself what the prose says about the worst offender.
       Null when BestPlanLastSeenUtc is null or the finding carries no window end. Display only: never an
       execution input and never a blocker (age narrows only the unattended bot, which reads
       BestPlanLastSeenUtc against its own clock). Appended with a default for the same wire-compatibility
       reasons. Mirrored, with BestPlanLastSeenUtc, on ForcePlanTargetDto (PerformanceMonitor.Notifications),
       so a persisted action reads back with both. */
    double? BestPlanAgeDays = null);
