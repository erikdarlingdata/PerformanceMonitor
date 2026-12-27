/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// #12133: the relation that holds a database's wraparound floor, as the newest <c>pg_wraparound_tables</c> capture ranked it by the counter the alert is about
/// (the XID age or the MultiXact age, not the older of the two raw ages). <paramref name="OwnerSchema"/> and <paramref name="OwnerTable"/> name the table a TOAST relation belongs to.
/// </summary>
public sealed record PostgresWraparoundTopTable(
    string? SchemaName,
    string RelationName,
    long? XidAge,
    long? MultiXactAge,
    bool IsTemp,
    string? OwnerSchema,
    string? OwnerTable,
    DateTime CapturedAtUtc);

/// <summary>Freeze headroom for one database. The server's own setting travels with the row as the threshold.</summary>
/// <param name="DatabaseName">The database.</param>
/// <param name="XidAge">Age of datfrozenxid.</param>
/// <param name="MultiXactAge">Age of datminmxid.</param>
/// <param name="AutovacuumFreezeMaxAge">Age at which autovacuum force-starts a wraparound vacuum.</param>
/// <param name="WindowPeakXidAge">Window's highest XID age. 0 means no data, read as not recovering (#2689).</param>
/// <param name="WindowPeakMultiXactAge">The same for MultiXact age.</param>
/// <param name="NewestSampleUtc">Row collection time (UTC), or null (#5642).</param>
/// <param name="XidOverLineSinceUtc">Start of the XID's current over-setting run. Null never counts as sustained.</param>
/// <param name="MultiXactOverLineSinceUtc">The same for MultiXact.</param>
/// <param name="TopTable">Relation with the oldest unfrozen id of <c>WorstCounter</c>, or null. Never changes whether
/// the alert fires (#12133).</param>
public sealed record PostgresWraparoundAlertInfo(
    string DatabaseName,
    long XidAge,
    long MultiXactAge,
    long AutovacuumFreezeMaxAge,
    long AutovacuumMultixactFreezeMaxAge,
    long WindowPeakXidAge = 0,
    long WindowPeakMultiXactAge = 0,
    DateTime? NewestSampleUtc = null,
    DateTime? XidOverLineSinceUtc = null,
    DateTime? MultiXactOverLineSinceUtc = null,
    PostgresWraparoundTopTable? TopTable = null)
{
    /* WorstAge/WorstCounter used to pick by raw age and the evaluator graded the winner against
       autovacuum_freeze_max_age whichever counter it was. That is wrong: the two counters have DIFFERENT
       governing settings — 200,000,000 versus 400,000,000 by default — so a MultiXact age was graded against
       a threshold half the size of its own and warned 2.2x premature, while the alert body printed
       "autovacuum_freeze_max_age N" next to a WorstCounter saying MultiXact. Each counter is now graded
       against its own setting and the worse RELATIVE breach wins, which is the only comparison that means
       anything when the denominators differ. */

    /// <summary>How far this database's XID age has gone toward its own freeze threshold, as a fraction.</summary>
    public double XidFractionOfSetting =>
        AutovacuumFreezeMaxAge > 0 ? (double)XidAge / AutovacuumFreezeMaxAge : 0;

    /// <summary>The same for MultiXacts, against <c>autovacuum_multixact_freeze_max_age</c>.</summary>
    public double MultiXactFractionOfSetting =>
        AutovacuumMultixactFreezeMaxAge > 0 ? (double)MultiXactAge / AutovacuumMultixactFreezeMaxAge : 0;

    /// <summary>Which counter is in the worse position RELATIVE to its own governing setting.</summary>
    public bool MultiXactIsWorse => MultiXactFractionOfSetting > XidFractionOfSetting;

    /// <summary>The age of whichever counter is relatively worse.</summary>
    public long WorstAge => MultiXactIsWorse ? MultiXactAge : XidAge;

    /// <summary>Which counter that is, so the message names the right remedy.</summary>
    public string WorstCounter => MultiXactIsWorse ? "MultiXact" : "XID";

    /// <summary>The setting that governs the relatively-worse counter — the one the message must quote.</summary>
    public long WorstSetting => MultiXactIsWorse ? AutovacuumMultixactFreezeMaxAge : AutovacuumFreezeMaxAge;

    /// <summary>The name of that setting, so the body cannot contradict itself.</summary>
    public string WorstSettingName =>
        MultiXactIsWorse ? "autovacuum_multixact_freeze_max_age" : "autovacuum_freeze_max_age";

    /* #2689: whether autovacuum has actually brought the age back down from its own recent peak, the
       signal that separates a healthy sawtooth (routine, resets every cycle) from a stuck climb (autovacuum
       losing the race). Mirrors DarlingMcpPgWraparoundTools' own derivation (r.FrozenXidAge <
       r.WindowPeakFrozenXidAge) so the alert and the read tool can never disagree about what "keeping up"
       means. A peak of 0 (no window supplied) makes this false — conservative, not optimistic. */

    /// <summary>Whether the XID age has come down from its own peak within the window.</summary>
    public bool XidFreezingIsKeepingUp => XidAge < WindowPeakXidAge;

    /// <summary>The same for MultiXact age.</summary>
    public bool MultiXactFreezingIsKeepingUp => MultiXactAge < WindowPeakMultiXactAge;

    /* #10136: the routine forced vacuum starts when the age reaches the setting, so the first sample over the
       line is normal work. The relative Warning waits for the counter to stay over the line for the shared
       sustained time, measured on the collector's own clock from the first sample of the current run to the
       newest sample. No run start or no newest sample reads as not sustained, the quiet direction. */

    /// <summary>How long the XID counter has been at or over its setting, or null when it is not in a run.</summary>
    public TimeSpan? XidOverLineFor => OverLineFor(XidOverLineSinceUtc);

    /// <summary>The same for the MultiXact counter.</summary>
    public TimeSpan? MultiXactOverLineFor => OverLineFor(MultiXactOverLineSinceUtc);

    /// <summary>Whether the XID counter has stayed over its setting for the shared sustained time.</summary>
    public bool XidOverLineIsSustained => IsSustained(XidOverLineFor);

    /// <summary>The same for the MultiXact counter.</summary>
    public bool MultiXactOverLineIsSustained => IsSustained(MultiXactOverLineFor);

    /// <summary>Whether a run of this length is long enough for the relative Warning.</summary>
    public static bool IsSustained(TimeSpan? overLineFor) =>
        overLineFor is { } run
        && run >= TimeSpan.FromMinutes(PostgresAlertEvaluator.WraparoundWarningSustainedMinutes);

    private TimeSpan? OverLineFor(DateTime? since) =>
        since is { } start && NewestSampleUtc is { } newest && newest >= start ? newest - start : null;
}

/// <summary>The current xmin-horizon holder and how persistent it has been.</summary>
/// <param name="Source">Winning cause: session, replication_slot, replication_slot_catalog, standby_feedback or
/// prepared_transaction.</param>
/// <param name="Identifier">The holder (pid, slot name, gid, replica).</param>
/// <param name="XminAge">How far behind this holder holds the horizon, in transactions.</param>
/// <param name="ObservationsHeld">Collections in the window where this source won.</param>
/// <param name="ObservationsTotal">Collections that recorded ANY holder. An unheld horizon emits no row (#3537).</param>
/// <param name="Detail">Free-text state.</param>
/// <param name="ObservationsAboveThreshold">Collections at or above the warning threshold. 0 is quiet (#3537).</param>
/// <param name="CapturesInWindow">Collector runs from the collection log, zero-row ones included. 0 floors the arm
/// out (#3537).</param>
/// <param name="NewestSampleUtc">Collection time (UTC) of the winning row (#5642).</param>
public sealed record PostgresXminHorizonAlertInfo(
    string Source,
    string? Identifier,
    long XminAge,
    int ObservationsHeld,
    int ObservationsTotal,
    string? Detail,
    int ObservationsAboveThreshold = 0,
    int CapturesInWindow = 0,
    DateTime? NewestSampleUtc = null);

/// <summary>One poison wait event over the window, summed from interval deltas (#2711).</summary>
/// <param name="WaitType">Wait class in the server's casing (e.g. "IPC").</param>
/// <param name="WaitEvent">Wait event in that class (e.g. "BtreePage").</param>
/// <param name="AccumulatedWaitMs">Sum of <c>delta_wait_time_us</c>. First sightings and resets give 0.</param>
/// <param name="AccumulatedWaits">Completed waits. Context only.</param>
/// <param name="NewestCollectionTime">Newest contributing row, so the host does not re-fire on it (#2704).</param>
/// <param name="PriorWindowAccumulatedWaitMs">The ten minutes before this window. A Warning pages only if it also
/// averages at least the bar. 0 never confirms (#7082).</param>
public sealed record PostgresPoisonWaitAlertInfo(
    string WaitType,
    string WaitEvent,
    long AccumulatedWaitMs,
    long AccumulatedWaits,
    DateTime NewestCollectionTime,
    long PriorWindowAccumulatedWaitMs = 0);

/// <summary>One wait event in the Poison Wait detail text: its average waiting backends over the window (#7082).</summary>
public sealed record PostgresPoisonWaitTopEvent(string WaitType, string WaitEvent, double AvgWaiters);

/// <summary>
/// One statement seen waiting on the alerting event (#7082). <paramref name="QueryText"/> is already at the
/// <c>mcp.dataDetail</c> level, so it may be null.
/// </summary>
/// <param name="Source">Where the count came from: <c>pg_wait_sampling</c> (samples) or
/// <c>pg_session_states</c> (captures).</param>
public sealed record PostgresPoisonWaitStatement(long QueryId, string? QueryText, long Count, string Source);

/// <summary>What the Poison Wait detail text is built from: the top events and the statements for the finding's event.</summary>
public sealed record PostgresPoisonWaitDetail(
    IReadOnlyList<PostgresPoisonWaitTopEvent> TopEvents,
    IReadOnlyList<PostgresPoisonWaitStatement> Statements);

/// <summary>
/// Poison waits plus a witness that the window was observed (#3593, #3653). The collector skips zero deltas (#2694),
/// so quiet and stopped look alike. An undercounted witness only holds a clear once more.
/// </summary>
/// <param name="Waits">One per poison event with a row. Empty is healthy, and the only read off Aurora.</param>
/// <param name="CapturesInWindow">SUCCESS runs of <c>pg_wait_stats</c>. 0 with no rows is unobserved, so standing
/// alerts hold.</param>
public sealed record PostgresPoisonWaitWindow(
    IReadOnlyList<PostgresPoisonWaitAlertInfo> Waits,
    int CapturesInWindow)
{
    /// <summary>The read nothing came back from — what a fake or a failed adapter hands the host.</summary>
    public static PostgresPoisonWaitWindow Unobserved { get; } = new(Array.Empty<PostgresPoisonWaitAlertInfo>(), 0);

    /// <summary>
    /// True when the collector demonstrably ran inside the window (it logged a run or stored a row). False is
    /// collector silence, which must not fire the clear arm (#3282, #3593).
    /// </summary>
    public bool Observed => CapturesInWindow > 0 || Waits.Count > 0;
}

/// <summary>One replication slot's retention risk.</summary>
/// <param name="SlotName">The slot.</param>
/// <param name="WalStatus">reserved / extended / unreserved / lost.</param>
/// <param name="IsActive">Whether anything is consuming it.</param>
/// <param name="RetainedWalBytes">WAL held because of this slot.</param>
/// <param name="RetainedWalGrowthBytes">Change across the window.</param>
/// <param name="InactiveSince">When it went quiet, if reported (PG17+).</param>
/// <param name="NewestSampleUtc">Collection time (UTC) of the latest row (#5642).</param>
public sealed record PostgresSlotAlertInfo(
    string SlotName,
    string? WalStatus,
    bool IsActive,
    long RetainedWalBytes,
    long RetainedWalGrowthBytes,
    DateTime? InactiveSince,
    DateTime? NewestSampleUtc = null);

/// <summary>A sequence graded by the headroom bands. Cycling, unreadable or unbounded ones have no band (#12052).</summary>
/// <param name="DatabaseName">The database.</param>
/// <param name="SchemaName">The schema.</param>
/// <param name="SequenceName">The sequence.</param>
/// <param name="OwnerTable">Schema-qualified table it feeds, or null if unowned.</param>
/// <param name="OwnerColumn">Owning column, or null.</param>
/// <param name="Band"><c>warning</c> or <c>critical</c>, from <c>PgSequenceHeadroom.Evaluate</c>.</param>
/// <param name="PercentUsed">Percent used against the nearer end of the sequence and column type.</param>
/// <param name="DaysToExhaustion">Days left at the recent rate, or null.</param>
/// <param name="LimitedBy"><c>sequence</c> or <c>column</c>.</param>
/// <param name="NewestSampleUtc">Collection time (UTC) of the capture judged.</param>
public sealed record PostgresSequenceAlertInfo(
    string DatabaseName,
    string SchemaName,
    string SequenceName,
    string? OwnerTable,
    string? OwnerColumn,
    string Band,
    double PercentUsed,
    double? DaysToExhaustion,
    string? LimitedBy,
    DateTime? NewestSampleUtc = null);

/// <summary>A pg_cron job with a failed run in the lookback. Job ids are unique only per cron database (#12103).</summary>
/// <param name="JobId"><c>cron.job.jobid</c>.</param>
/// <param name="DatabaseName">The cron database the job is scheduled in.</param>
/// <param name="JobName">Null if unnamed or pg_cron is older than 1.3.</param>
/// <param name="Failures">Failed runs ending inside the lookback.</param>
/// <param name="LastFailureEndUtc">Newest failure end (UTC). A page is keyed on a newer one.</param>
/// <param name="LastMessage">First line of the newest return message.</param>
public sealed record PostgresCronFailureAlertInfo(
    long JobId,
    string? DatabaseName,
    string? JobName,
    long Failures,
    DateTime LastFailureEndUtc,
    string? LastMessage)
{
    /// <summary>The job as the alert names it: the database and the job id (unique together), with the name when it has one. Also the alert's dedup subject and the key the host finds the sample time by.</summary>
    public string Subject => string.Create(System.Globalization.CultureInfo.InvariantCulture,
        $"{DatabaseName ?? "cron"} job {JobId}{(string.IsNullOrEmpty(JobName) ? "" : $" ({JobName})")}");

    /// <summary>The time the host ages the sample from. Same value as <see cref="LastFailureEndUtc"/>, as the nullable the other Tier 0 infos carry.</summary>
    public DateTime? NewestSampleUtc => LastFailureEndUtc;
}

/// <summary>The WAL archiver when <c>archive_mode</c> is on or always, from the newest two snapshots (#12096).</summary>
/// <param name="FailuresSinceLast"><c>failed_count</c> delta, zero after a reset or with no earlier snapshot.</param>
/// <param name="ReadyFiles">Waiting <c>.ready</c> files, null if the login cannot list <c>archive_status</c>.</param>
/// <param name="LastFailedWal">Segment the archiver last failed on.</param>
/// <param name="LastFailedTime">When that failure was recorded (UTC).</param>
/// <param name="LastArchivedTime">Last success (UTC), null if none since the statistics reset.</param>
/// <param name="NewestSampleUtc">Collection time (UTC) of the snapshot judged.</param>
/// <param name="PreviousReadyFiles">Previous <c>.ready</c> count or null. A backlog pages only if both are at the
/// line.</param>
public sealed record PostgresArchiverAlertInfo(
    long FailuresSinceLast,
    long? ReadyFiles,
    string? LastFailedWal,
    DateTime? LastFailedTime,
    DateTime? LastArchivedTime,
    DateTime? NewestSampleUtc = null,
    long? PreviousReadyFiles = null);

/// <summary>
/// #12274: whether a stored read answered. Only <see cref="Ok"/> can fire or clear an alert. <see cref="NoSample"/> means
/// nothing was stored inside the freshness window, so a standing alert stays standing (#3653).
/// </summary>
public enum PostgresReadStatus
{
    Ok,
    NoSample,

    /// <summary>#12274: the source the read needs is not set up on the monitored server (the <c>system_stats</c> extension is not created, or its grant is missing), so the collector stores nothing and cannot say the server is healthy. Frozen like <see cref="NoSample"/>.</summary>
    Precondition,
}

/// <summary>Connections against the usable ceiling at the newest sample, not the window peak (#12274).</summary>
/// <param name="Status">Whether the read answered.</param>
/// <param name="NewestSampleUtc">The <c>pg_database_stats</c> instant summed (UTC).</param>
/// <param name="Backends">Sum of <c>numbackends</c> at that instant.</param>
/// <param name="UsableCeiling"><c>max_connections</c> less <c>superuser_reserved_connections</c> and (PG16+)
/// <c>reserved_connections</c>.</param>
/// <param name="Percent">Backends over the usable ceiling, as a percent.</param>
/// <param name="CeilingSource">Which settings were subtracted.</param>
public sealed record PostgresConnectionSaturationRead(
    PostgresReadStatus Status,
    DateTime? NewestSampleUtc = null,
    long Backends = 0,
    long UsableCeiling = 0,
    double Percent = 0,
    string CeilingSource = "");

/// <summary>A database's idle-in-transaction sessions holding back the vacuum horizon, named by the worst (#12274).</summary>
/// <param name="Database">The alert's subject.</param>
/// <param name="Pid">Worst holder's backend pid.</param>
/// <param name="User">Its login.</param>
/// <param name="App">Its application name.</param>
/// <param name="IdleMinutes">How long it has been idle in its transaction.</param>
/// <param name="HorizonAge">Its horizon age in transactions, always positive (-1 holds nothing).</param>
/// <param name="HolderCount">Sessions past the line that hold back the horizon.</param>
public sealed record PostgresIdleInTransactionHolder(
    string Database,
    int Pid,
    string? User,
    string? App,
    long IdleMinutes,
    long HorizonAge,
    int HolderCount);

/// <summary>
/// #12274: the newest <c>pg_session_states</c> capture's idle-in-transaction holders, worst database first. An empty list on an <see cref="PostgresReadStatus.Ok"/> read is the
/// healthy case: the capture was looked at and nothing held the horizon.
/// </summary>
public sealed record PostgresIdleInTransactionRead(
    PostgresReadStatus Status,
    DateTime? NewestSampleUtc,
    IReadOnlyList<PostgresIdleInTransactionHolder> Holders);

/// <summary>One standby's lag at the newest sample. <c>AlertPersistenceGate</c> counts samples so a blip does not
/// page (#12274).</summary>
/// <param name="Standby"><c>application_name</c> (with address), CloudWatch instance id, or standby name.</param>
/// <param name="Bytes">WAL bytes behind, or null. No bytes never fires (an idle primary produces age alone), except
/// Aurora (#12303).</param>
/// <param name="Seconds">Replay age in seconds, or null.</param>
/// <param name="Source"><see cref="PostgresReplicationLagSources"/>: <c>primary</c>, <c>standby</c>, <c>cloudwatch</c>, <c>aurora</c> or
/// <c>aurora-cluster</c>.</param>
/// <param name="Missing">Seen in the lookback, absent from the newest samples, and not replaced by another standby of its instance.</param>
/// <param name="ApplyDelaySeconds"><c>recovery_min_apply_delay</c>, added to the age bar.</param>
public sealed record PostgresReplicationLagStandby(
    string Standby,
    long? Bytes,
    double? Seconds,
    string Source,
    bool Missing = false,
    double ApplyDelaySeconds = 0);

/// <summary>#12274: the source names of <see cref="PostgresReplicationLagStandby.Source"/>.</summary>
public static class PostgresReplicationLagSources
{
    public const string Primary = "primary";
    public const string Standby = "standby";
    public const string CloudWatch = "cloudwatch";

    /// <summary>#12303: an Aurora reader's own <c>AuroraReplicaLag</c>, judged on its age alone (<see cref="PostgresAlertEvaluator.AuroraReplicaLagSeconds"/>).</summary>
    public const string Aurora = "aurora";

    /// <summary>#12303: an Aurora cluster's <c>AuroraReplicaLagMaximum</c>, the lag of its most-lagged reader, judged on its age alone like <see cref="Aurora"/>.</summary>
    public const string AuroraCluster = "aurora-cluster";
}

/// <summary>#12274: the replication lag read. An empty <see cref="Standbys"/> on an <see cref="PostgresReadStatus.Ok"/> read is the healthy case.</summary>
public sealed record PostgresReplicationLagRead(
    PostgresReadStatus Status,
    DateTime? NewestSampleUtc,
    IReadOnlyList<PostgresReplicationLagStandby> Standbys)
{
    /// <summary>#13387: per standby read from another collector than <c>pg_replication_stats</c>, the time of its own newest sample, healthy or not.</summary>
    public IReadOnlyDictionary<string, DateTime> SampledAtUtc { get; init; } = new Dictionary<string, DateTime>();

    /// <summary>The sample a standby was judged on, so one sample counts once. Null when <see cref="NewestSampleUtc"/> is its time.</summary>
    public DateTime? SampleOf(string standby) => SampledAtUtc.TryGetValue(standby, out var at) ? at : null;
}

/// <summary>#12875: one Patroni member. <paramref name="Gone"/> marks a member listed in the last 24 hours and not in the newest snapshot.</summary>
public sealed record PostgresPatroniMember(string Name, string? Role, string? State, bool Gone = false);

/// <summary>#12875: the newest Patroni snapshot of a server. <see cref="PostgresReadStatus.NoSample"/> when there is none, it is stale, or another server raises this cluster's alerts. <paramref name="RaisedElsewhere"/> marks the last case.</summary>
public sealed record PostgresPatroniRead(
    PostgresReadStatus Status,
    DateTime? NewestSampleUtc,
    string Scope,
    bool Paused,
    IReadOnlyList<PostgresPatroniMember> Members,
    bool RaisedElsewhere = false);

/// <summary>#12844: one PgBouncer pool from the newest run in which its address answered. With <paramref name="SharesPort"/> its figures are of one of
/// several PgBouncer processes (so_reuseport).</summary>
public sealed record PostgresPgBouncerPool(
    string Address,
    string Database,
    string User,
    long? ClientsWaiting,
    long? MaxWaitUs,
    long? ServersInUse,
    long? PoolSize,
    bool? Paused,
    bool SharesPort = false);

/// <summary>#12844: the waiting pools of a server's PgBouncer addresses. <paramref name="JudgedAtUtc"/> is, per address, the run its pools were judged on.</summary>
public sealed record PostgresPgBouncerRead(
    PostgresReadStatus Status,
    DateTime? NewestSampleUtc,
    bool ManyAddresses,
    IReadOnlyList<PostgresPgBouncerPool> Pools,
    IReadOnlyDictionary<string, DateTime> JudgedAtUtc)
{
    /// <summary>The run a subject was judged on, so a run its address did not answer is not counted as a new sample. Null when the address is not read.</summary>
    public DateTime? SampleOf(string subject)
    {
        foreach (var (address, at) in JudgedAtUtc)
        {
            if (!ManyAddresses || subject.EndsWith(" on " + address, StringComparison.Ordinal))
            {
                return at;
            }
        }

        return null;
    }
}

/// <summary>One volume of the storage alert. Total and percent are null when no honest percent exists: RDS
/// autoscaling or no allocated size, Aurora local storage, and an Azure or Cloud SQL server with no matching used reading (#12274).</summary>
/// <param name="Volume">Mount point, <c>RDS storage</c>, <c>Aurora local storage</c>, <c>Azure storage</c> or <c>Cloud SQL storage</c>.</param>
/// <param name="FreeBytes">Free bytes at the newest sample.</param>
/// <param name="TotalBytes">Volume size, or null when not fixed.</param>
/// <param name="FreePercent">Percent free of <paramref name="TotalBytes"/>, or null with it.</param>
/// <param name="Source"><see cref="PostgresStorageSources"/>.</param>
public sealed record PostgresStorageVolume(string Volume, long FreeBytes, long? TotalBytes, double? FreePercent, string Source);

/// <summary>#12274: the source names of <see cref="PostgresStorageVolume.Source"/>.</summary>
public static class PostgresStorageSources
{
    /// <summary>A mount of a self-hosted server, from <c>pg_host_stats</c> (the <c>system_stats</c> extension).</summary>
    public const string HostStats = "host";

    /// <summary>A plain RDS instance's <c>FreeStorageSpace</c>.</summary>
    public const string Rds = "rds";

    /// <summary>An Aurora instance's <c>FreeLocalStorage</c>: its local temp space, not the cluster volume, which grows by itself.</summary>
    public const string AuroraLocal = "aurora-local";

    /// <summary>An Azure Database for PostgreSQL server's <c>storage_free</c>.</summary>
    public const string Azure = "azure";

    /// <summary>A Cloud SQL instance's <c>storage_free</c> (#13213).</summary>
    public const string CloudSql = "cloudsql";
}

/// <summary>#12274: the storage read. It answers <see cref="PostgresReadStatus.Ok"/> only when at least one volume was read inside the freshness window, so its volumes are never empty.</summary>
public sealed record PostgresStorageRead(
    PostgresReadStatus Status,
    DateTime? NewestSampleUtc,
    IReadOnlyList<PostgresStorageVolume> Volumes)
{
    /// <summary>#13387: per managed volume, the time of its own free-space signal: after a failover one target has signals of two instances.</summary>
    public IReadOnlyDictionary<string, DateTime> SampledAtUtc { get; init; } = new Dictionary<string, DateTime>();

    /// <summary>The sample a volume was judged on, so one sample counts once. Null when <see cref="NewestSampleUtc"/> is its time.</summary>
    public DateTime? SampleOf(string volume) => SampledAtUtc.TryGetValue(volume, out var at) ? at : null;
}

/// <summary>#12274: the Low Disk bars the storage alert judges against: the shared knobs (<c>lowDiskThresholdPercent</c>, <c>lowDiskThresholdGb</c>, <c>diskCriticalFreePercent</c>, <c>diskCriticalFreeGb</c>) as resolved for the server, and the shared excluded-volumes list.</summary>
public sealed record PostgresStorageBars(
    int WarningPercent, int WarningGb, int CriticalPercent, int CriticalGb, IReadOnlyList<string>? ExcludedVolumes);
