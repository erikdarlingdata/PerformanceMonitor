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
/// Structured, typed remediation payload persisted alongside the rendered preview SQL so an Apply action executes from typed
/// parameters, never by parsing the preview text. Built by <see cref="FactRemediation.BuildAction"/> from the same drill-down
/// extraction that renders the preview, and round-trips through the alert context (PerformanceMonitor.Notifications).
/// <para>Data only, no execution authority: the privileged execution path (Dashboard) re-derives its own gate (permission,
/// freshness, correct-database) before each mutation and treats these values as typed inputs only.</para>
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
/// One per-database RCSI target: a (database, inaction-figures) pair carried on the DB_CONFIG <see cref="RemediationAction.RcsiTargets"/>
/// list so the Recommendations reader can fan one RCSI card per database on read (the <c>config_issues</c> drill-down is
/// ephemeral and not returned by the store read-back).
/// <para>Never executed from the DB_CONFIG action: <c>DbConfigHandler</c> executes only <see cref="RemediationAction.DbConfigTargets"/>.
/// For each target the reader rebuilds a distinct <c>FactKey="RCSI"</c> <see cref="RemediationAction"/> (one
/// <see cref="DbConfigSetting.ReadCommittedSnapshotOn"/> target plus these <see cref="Figures"/>) that runs through
/// <c>RcsiHandler</c> (IsDestructive == true) behind the informed-consent gate, like the action
/// <see cref="FactRemediation.BuildRcsiAction"/> produces for the alert path. Figures is carried so that dialog shows the real
/// numbers.</para>
/// </summary>
public sealed record RcsiTarget(string Database, RcsiInactionFigures Figures);

/// <summary>
/// The risk-of-not-changing figures for a destructive RCSI action, captured at <see cref="FactRemediation.BuildRcsiAction"/> time
/// when the finding and its drill-down enrichment are available, and carried on the persisted <see cref="RemediationAction"/> so
/// the informed-consent dialog shows real figures at apply time, when only the persisted action survives.
/// <see cref="FactRiskDisclosure.GetForAction"/> reads these in preference to the finding, falling back to the weak-case baseline
/// only when they are absent.
/// <para>Display values only, never an execution input. They mirror the drill-down enrichment fields: per-database
/// blocked-process event count, deadlock count, and reader-vs-writer share (0-100, null when no reader/writer blocked-process
/// rows were captured).</para>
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
/// One always-safe database-config target: a (database, setting) pair. Each maps 1:1 onto an independent ALTER DATABASE
/// statement, an audit row and a confirm row. <see cref="Database"/> is validated non-empty by the extractor and re-validated
/// against sys.databases at apply time. <see cref="Setting"/> is the hardcoded-literal selector, not free text.
/// <see cref="CurrentValue"/> is a possibly-stale display/audit snapshot only, never an execution input (the live
/// sys.databases read at apply time drives the skip).
/// </summary>
public sealed record DbConfigTarget(
    string Database,
    DbConfigSetting Setting,
    string? CurrentValue = null);

/// <summary>
/// One percent-autogrowth file target (WS3): a large data/log file set to grow in percentage steps, which on a big file is a
/// single huge allocation that stalls writes. Apply-able (FileAutogrowthHandler runs one
/// <c>ALTER DATABASE [db] MODIFY FILE (NAME = [logical], FILEGROWTH = N MB)</c> per target, a metadata-only, online,
/// non-destructive change) and copy-paste (the reader renders the same statement). <see cref="Database"/> and
/// <see cref="LogicalFileName"/> are the execution inputs, each re-validated against sys.databases / sys.master_files at apply
/// time and bracketed. <see cref="RecommendedGrowthMb"/> is the precomputed fixed-MB step (FactRemediation.RecommendedGrowthMbFor)
/// used verbatim as the FILEGROWTH literal. <see cref="CurrentSizeMb"/> / <see cref="CurrentGrowthPercent"/> are display only.
/// </summary>
public sealed record FileGrowthTarget(
    string Database,                            // user DB name (validated + bracketed at apply)
    string LogicalFileName,                     // sys.database_files.name (validated + bracketed at apply)
    double CurrentSizeMb,                       // total_size_mb — display only
    int CurrentGrowthPercent,                   // growth_pct — display only
    int RecommendedGrowthMb);                   // already-computed fixed-MB FILEGROWTH (by file size and type)

/// <summary>
/// One missing-index suggestion (WS4): the SQL Server-generated <c>CREATE INDEX</c> statement for a plan's missing-index
/// request, copy-paste only. Unlike <see cref="FileGrowthTarget"/> it has no handler and is never Apply-able, because creating
/// an index is a judgement call (over-indexing, write/storage cost). It rides the persisted <see cref="RemediationAction"/>
/// (FactKey "MISSING_INDEX") so the Recommendations reader can render <see cref="CreateStatement"/> on read, since the
/// <c>missing_indexes</c> drill-down is ephemeral. The reader leaves the card's <c>Remediation</c> null so no Apply button
/// appears. <see cref="Table"/> and <see cref="Impact"/> are display only.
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
