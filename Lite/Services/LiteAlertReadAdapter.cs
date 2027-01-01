/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Lite's <see cref="IAlertReadAdapter"/>: the alert loop's collected-store reads over <see cref="LocalDataService"/>,
/// plus client-side filters. Every method keeps the <c>Task.Run</c> wrap so DuckDB.NET's synchronous I/O stays off the
/// WPF dispatcher (#1202).
/// <para><c>serverKey</c> is Lite's storage-name hash as a string, parsed back to the DuckDB <c>server_id</c> here.</para>
/// </summary>
public sealed class LiteAlertReadAdapter : IAlertReadAdapter
{
    private readonly LocalDataService _dataService;
    private readonly Func<int, int>? _runningJobsCadenceMinutes;
    private readonly Func<int, int>? _blockingSnapshotCadenceMinutes;
    private readonly Func<int, string, int>? _collectorCadenceMinutes;

    /// <param name="runningJobsCadenceMinutes">
    /// Resolves a server's effective running_jobs cadence (minutes) for the #1812 snapshot-freshness bound. Null or a
    /// non-positive answer falls back to the <see cref="CollectorScheduleDefaults"/> cadence.
    /// </param>
    /// <param name="blockingSnapshotCadenceMinutes">
    /// The same resolver for the dmv_blocking_snapshot cadence (#1839).
    /// </param>
    public LiteAlertReadAdapter(
        LocalDataService dataService,
        Func<int, int>? runningJobsCadenceMinutes = null,
        Func<int, int>? blockingSnapshotCadenceMinutes = null,
        Func<int, string, int>? collectorCadenceMinutes = null)
    {
        _collectorCadenceMinutes = collectorCadenceMinutes;
        _dataService = dataService ?? throw new ArgumentNullException(nameof(dataService));
        _runningJobsCadenceMinutes = runningJobsCadenceMinutes;
        _blockingSnapshotCadenceMinutes = blockingSnapshotCadenceMinutes;
    }

    /// <summary>Tells the store reads that the next round over the servers starts (<see cref="LocalDataService.BeginDatabaseStateRound"/>).</summary>
    internal void BeginRound() => _dataService.BeginDatabaseStateRound();

    /// <summary>
    /// XE blocked-process reports with the DMV snapshot fallback merged in by <see cref="BlockedProcessReportMerge"/>.
    /// </summary>
    public async Task<List<BlockedProcessAlertRow>> GetRecentBlockedProcessReportsAsync(
        string serverKey, int hoursBack, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        /* On collection_time, unlike the grids: the alert read is a delivery cursor ("rows collected since the
           last sweep"), so a report collected late still alerts once it lands. */
        return await Task.Run(() => _dataService.GetBlockingAlertWaitsAsync(serverId, hoursBack), cancellationToken);
    }

    /// <summary>
    /// #1839: the latest blocking snapshot's summed wait time, with the #1812 freshness verdict
    /// attached at the server's effective dmv_blocking_snapshot cadence.
    /// </summary>
    public async Task<CurrentBlockingWaitResult?> GetCurrentBlockingWaitAsync(
        string serverKey, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        var snapshot = await Task.Run(() => _dataService.GetCurrentBlockingWaitAsync(serverId), cancellationToken);
        if (snapshot is null)
        {
            return null;
        }

        var cadence = ResolveCadence(_blockingSnapshotCadenceMinutes, serverId, "dmv_blocking_snapshot");
        bool isFresh = DateTime.UtcNow - snapshot.Value.SnapshotTime <= CurrentBlockingWaitResult.MaxSnapshotAge(cadence);
        /* #3653 (A5): the cadence rides along so the engine's persistence gate can tell a skipped quiet
           collection from an adjacent one — the same resolved number the freshness bound was taken at. */
        return new CurrentBlockingWaitResult(
            snapshot.Value.SnapshotTime, snapshot.Value.TotalWaitMs, snapshot.Value.BlockedSessionCount, isFresh, cadence)
        {
            BlockedDatabases = snapshot.Value.BlockedDatabases
        };
    }

    /// <summary>#13784: from the record the collectors' runs keep in this process.</summary>
    public IReadOnlyList<CollectorReads> GetCollectorReads(string serverKey, IReadOnlyList<string> collectors) =>
        CollectorReads.Of(ParseServerKey(serverKey), collectors,
            (serverId, name) => ResolveCadence(_collectorCadenceMinutes is null ? null : id => _collectorCadenceMinutes(id, name), serverId, name));

    public async Task<List<DeadlockAlertRow>> GetRecentDeadlocksAsync(
        string serverKey, int hoursBack, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        /* On collection_time, as the blocked-process read above: a delivery cursor, so a late-collected deadlock
           still alerts. */
        /* #12630: the alert counts these rows, so the limit is a memory guard and not the grid's page. */
        var rows = await Task.Run(() => _dataService.GetRecentDeadlocksAsync(serverId, hoursBack, windowOnCollectionTime: true, limit: 5000, graphRows: DeadlockAlertRow.AlertGraphRows), cancellationToken);
        /* #5642: the row's own collection_time (a naive-UTC store stamp) is the newest-sample instant the alert's age
           line reads. The DeadlockRow grid type carries it already; the shared DTO had no place for it. */
        foreach (var row in rows)
        {
            row.NewestSampleUtc = DateTime.SpecifyKind(row.CollectionTime, DateTimeKind.Utc);
        }

        return new List<DeadlockAlertRow>(rows);
    }

    /// <summary>#3539 A4: the accumulation read, delegated like every other member so the engine stays free
    /// of DuckDB. No client-side threshold — the contract is a dumb sum; the engine grades it.</summary>
    public async Task<List<PoisonWaitAccumulation>> GetPoisonWaitAccumulationAsync(
        string serverKey, int windowMinutes, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetPoisonWaitAccumulationAsync(serverId, windowMinutes), cancellationToken);
    }

    /// <summary>#5641: the Runnable Queue samples (one per collection), delegated like every other member so the engine stays free of DuckDB.</summary>
    public async Task<IReadOnlyList<RunnableQueueSample>> GetRunnableQueueSamplesAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetRunnableQueueSamplesAsync(serverId, lookbackMinutes), cancellationToken);
    }

    /// <summary>#5640: the Client Timeouts window (runs, count rows, sample groups, top lists), delegated like every other member so the engine stays free of DuckDB.</summary>
    public async Task<AttentionWindow> GetAttentionWindowAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetAttentionWindowAsync(serverId, lookbackMinutes), cancellationToken);
    }

    /// <summary>#5736: the server's Client Timeouts baseline, delegated like every other member.</summary>
    public async Task<AttentionBaseline?> GetAttentionBaselineAsync(
        string serverKey, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetAttentionBaselineAsync(serverId, nowUtc), cancellationToken);
    }

    public async Task<LongRunningQueryReadResult> GetLongRunningQueriesAsync(
        string serverKey,
        int thresholdMinutes,
        int maxResults,
        bool excludeSpServerDiagnostics,
        bool excludeWaitFor,
        bool excludeBackups,
        bool excludeMiscWaits,
        bool excludeCdc,
        IReadOnlyList<string> excludedDatabases,
        LongRunningQueryExclusions exclusions,
        bool orderByCpu = false,
        CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        /* #3653 (A5, Q5): the opt-out knob goes INTO the DuckDB read, ahead of its LIMIT — see
           LongRunningQueryExclusions for why a client-side drop would let the excluded sessions fill the cap.
           #3742: excludedDatabases goes in the same way. This adapter used to drop the excluded databases'
           rows HERE, after the read's LIMIT had already been spent on them, so a page of five could be five
           excluded rows and the alert came back empty while matches existed. The read now applies the list
           as its third CTE flag and counts what it removed; nothing is filtered on this side of the seam. */
        return await Task.Run(() => _dataService.GetLongRunningQueriesAsync(
            serverId, thresholdMinutes, maxResults, excludeSpServerDiagnostics, excludeWaitFor,
            excludeBackups, excludeMiscWaits, excludeCdc, exclusions, excludedDatabases, orderByCpu), cancellationToken);
    }

    public async Task<LongRunningQueryLastCaptures> GetLongRunningQueryLastCapturesAsync(
        string serverKey,
        DateTime openSince,
        DateTime now,
        int thresholdMinutes,
        bool excludeSpServerDiagnostics,
        bool excludeWaitFor,
        bool excludeBackups,
        bool excludeMiscWaits,
        bool excludeCdc,
        IReadOnlyList<string> excludedDatabases,
        LongRunningQueryExclusions exclusions,
        CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetLongRunningQueryLastCapturesAsync(
            serverId, openSince, now, thresholdMinutes, excludeSpServerDiagnostics, excludeWaitFor,
            excludeBackups, excludeMiscWaits, excludeCdc, exclusions, excludedDatabases), cancellationToken);
    }

    public async Task<List<VolumeFreeSpaceInfo>> GetVolumeFreeSpaceAsync(
        string serverKey, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetVolumeFreeSpaceAsync(serverId), cancellationToken);
    }

    /// <summary>#2349: the file-growth read, delegated like every other adapter member so the alert engine
    /// stays free of DuckDB.</summary>
    public async Task<List<DatabaseFileGrowthInfo>> GetDatabaseFileGrowthAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetDatabaseFileGrowthAsync(serverId, lookbackMinutes), cancellationToken);
    }

    public async Task<List<PvsPressureInfo>> GetPvsPressureAsync(
        string serverKey, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetPvsPressureAsync(serverId), cancellationToken);
    }

    /// <summary>#8882: the newest tempdb file collection, for the TempDB Growth Won't Fit alert.</summary>
    public async Task<List<TempDbFileInfo>> GetTempDbFilesAsync(
        string serverKey, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetTempDbFilesAsync(serverId), cancellationToken);
    }

    public async Task<TempDbSpaceInfo?> GetTempDbSpaceAsync(
        string serverKey, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetLatestTempDbSpaceAsync(serverId), cancellationToken);
    }

    public async Task<AnomalousJobsResult> GetAnomalousJobsAsync(
        string serverKey, int multiplier, int maxMinutes = 0, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);

        /* #1812: the latest snapshot is only evidence when fresh. A stopped collector, missed cycles,
           lost msdb access, or the 512 MB reset (with parquet still serving the newest rows through
           v_running_jobs) all leave a stale "latest" that would otherwise read as NOW — and the engine's
           per-run cooldown key expires each pass, so a stale snapshot re-fires the same historical run
           every cooldown, forever. Stale => no evidence: skip the row read entirely. */
        var snapshotTime = await Task.Run(() => _dataService.GetLatestRunningJobsSnapshotTimeAsync(serverId), cancellationToken);
        var oldestCurrent = DateTime.UtcNow - AnomalousJobsResult.MaxSnapshotAge(ResolveRunningJobsCadence(serverId));
        var since = snapshotTime > oldestCurrent ? snapshotTime.Value : oldestCurrent;
        if (await Task.Run(() => _dataService.FoundNoRunningJobSinceAsync(serverId, since), cancellationToken))
        {
            return new AnomalousJobsResult(SnapshotIsFresh: true, []);
        }

        if (snapshotTime is null || snapshotTime < oldestCurrent)
        {
            return AnomalousJobsResult.Stale;
        }

        var jobs = await Task.Run(() => _dataService.GetAnomalousJobsAsync(serverId, multiplier, maxMinutes), cancellationToken);
        /* #5642: the snapshot time read above is the newest collection_time this check reads; the rows come from that
           same newest snapshot, so it is each row's newest-sample instant for the alert's age line. */
        foreach (var job in jobs)
        {
            job.NewestSampleUtc = DateTime.SpecifyKind(snapshotTime.Value, DateTimeKind.Utc);
        }

        return new AnomalousJobsResult(SnapshotIsFresh: true, jobs);
    }

    /// <summary>
    /// Databases deviating from their expected state, via <see cref="LocalDataService.GetDatabaseStateDeviationsAsync"/>
    /// (which also auto-seeds the first-observation baseline). Null means "no verdict this pass" (see
    /// <see cref="IAlertReadAdapter.GetDatabaseStatesAsync"/>).
    /// </summary>
    public async Task<List<DatabaseStateInfo>?> GetDatabaseStatesAsync(
        string serverKey, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetDatabaseStateDeviationsAsync(serverId), cancellationToken);
    }

    /// <summary>#8884: the restart and memory dump rise the store holds, from <c>collector_state</c>.</summary>
    public async Task<InstanceEventInfo> GetInstanceEventsAsync(
        string serverKey, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetInstanceEventsAsync(serverId), cancellationToken);
    }

    /// <summary>#8890: the severe errors the system_health collector stored since <paramref name="collectedSinceUtc"/>. Off the WPF dispatcher like its siblings (#1202).</summary>
    public async Task<List<SevereErrorEventInfo>> GetSevereErrorsAsync(
        string serverKey, DateTime collectedSinceUtc, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetSevereErrorAlertEventsAsync(serverId, collectedSinceUtc), cancellationToken);
    }

    /// <summary>#14009: the severity 19 errors the default trace collector stored since <paramref name="collectedSinceUtc"/>. Off the WPF dispatcher like its siblings (#1202).</summary>
    public async Task<List<SevereErrorEventInfo>> GetSevereTraceErrorsAsync(
        string serverKey, DateTime collectedSinceUtc, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetSevereTraceErrorsAsync(serverId, collectedSinceUtc), cancellationToken);
    }

    /// <summary>#10153: the Wait Pile-up window (successful snapshot runs and per-collection wait counts). Off the WPF dispatcher like its siblings (#1202).</summary>
    public async Task<WaitPileupWindow> GetWaitPileupWindowAsync(
        string serverKey, int lookbackMinutes, DateTime now, int windowMinutes, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetWaitPileupWindowAsync(serverId, lookbackMinutes, now, windowMinutes), cancellationToken);
    }

    /// <summary>#10153: the requests of one snapshot collection on the firing wait types, for the alert's card.</summary>
    public async Task<IReadOnlyList<WaitPileupRequest>> GetWaitPileupRequestsAsync(
        string serverKey, DateTime collectionTimeUtc, IReadOnlyList<string> waitTypes, IReadOnlyList<string> excludedDatabases, int maxRows,
        CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetWaitPileupRequestsAsync(serverId, collectionTimeUtc, waitTypes, excludedDatabases, maxRows), cancellationToken);
    }

    /// <summary>#13775: the requests an older collection adds to the card, for the counted wait type and database pairs.</summary>
    public async Task<IReadOnlyList<WaitPileupRequest>> GetWaitPileupCaptureRequestsAsync(
        string serverKey, DateTime collectionTimeUtc, IReadOnlyList<WaitPileupPair> pairs, int maxRows, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        return await Task.Run(() => _dataService.GetWaitPileupCaptureRequestsAsync(serverId, collectionTimeUtc, pairs, maxRows), cancellationToken);
    }

    /// <summary>
    /// #2157. Off the WPF dispatcher via Task.Run for the same reason as its siblings here (#1202).
    /// </summary>
    public async Task<List<ForcePlanFailureInfo>> GetForcePlanFailuresAsync(
        string serverKey, CancellationToken cancellationToken = default)
    {
        var serverId = ParseServerKey(serverKey);
        /* #5377: the token reaches the read too, because it waits for a slot of the archive-read limiter (the alert one, #11847)
           and a cancelled alert pass must leave that queue, not wait out its turn. */
        return await Task.Run(() => _dataService.GetForcePlanFailuresAsync(serverId, cancellationToken), cancellationToken);
    }

    private int ResolveRunningJobsCadence(int serverId) =>
        ResolveCadence(_runningJobsCadenceMinutes, serverId, "running_jobs");

    /// <summary>
    /// A server's effective cadence for one collector: the host's resolver when it answers usefully,
    /// otherwise the shipped default, otherwise 2 minutes (an unregistered collector name).
    /// </summary>
    private static int ResolveCadence(Func<int, int>? resolver, int serverId, string collectorName)
    {
        var resolved = resolver?.Invoke(serverId) ?? 0;
        if (resolved > 0)
        {
            return resolved;
        }

        return PerformanceMonitor.Collectors.CollectorScheduleDefaults.All.TryGetValue(collectorName, out var schedule)
            ? schedule.FrequencyMinutes
            : 2;
    }

    private static int ParseServerKey(string serverKey) =>
        int.Parse(serverKey, CultureInfo.InvariantCulture);
}
