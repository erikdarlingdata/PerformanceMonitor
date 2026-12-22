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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The lightweight store reads behind the shell chrome ported from Lite's MainWindow: the sidebar status dot (one <c>v_collection_log</c>
/// freshness query for every server) and the status bar's database-size field (<c>pg_database_size</c>). Both are single round trips for the refresh timers.
/// The SQL is in public constants so tests can pin the load-bearing clauses without a live Postgres.
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>
    /// Newest successful collection time per server, naive UTC, for the sidebar dots and status bar. They read the same
    /// <c>collection_time</c> as the Overview cards, so a dot and its card agree. Only a <c>SUCCESS</c> row counts (#8464,
    /// <see cref="CollectionRunSql.SuccessfulCollectorRun"/>). A connect failure is banded by <c>connect_down_since</c> (#7590), a
    /// collector failing after a good connect by the age of its last success. Excludes <c>server_id = 0</c>
    /// (<c>DarlingObservability.FleetServerId</c>).
    /// <para>One <c>LIMIT 1</c> probe per registry row, not a <c>GROUP BY</c> over <c>collection_log</c> (#3895). Disabled servers are
    /// included and the probe is unbounded: Manage Servers shows a "last collected" that may be weeks old.</para>
    /// </summary>
    public const string ServerFreshnessSql = $@"
SELECT
    s.server_id,
    latest.collection_time,
    {CollectionAttemptSql.Attempted} AS attempted
FROM servers AS s
LEFT JOIN LATERAL
(
    SELECT collection_time
    FROM v_collection_log
    WHERE server_id = s.server_id
    AND   {CollectionRunSql.SuccessfulCollectorRun}
    ORDER BY collection_time DESC
    LIMIT 1
) AS latest ON TRUE
WHERE s.server_id <> 0";

    /// <summary>The servers whose last connect failed (#7590): <c>connect_down_since</c>, the last connect error and the next retry time, from the registry the
    /// service writes on every connect attempt. Only servers with a failed connect are returned, and a flag a newer collector row has proved stale
    /// (<see cref="ConnectDownSinceSql.Healed"/>, #8464) does not count as one. A store older than the rung that adds the
    /// columns (the undefined column error) answers an empty map, so the dots band as they did before it.</summary>
    public const string ServerConnectDownSql =
        "SELECT x.server_id, x.connect_down_since, x.last_connect_error, x.next_connect_attempt FROM (SELECT s.server_id, "
        + ConnectDownSinceSql.Healed + " AS connect_down_since, s.last_connect_error, s.next_connect_attempt FROM servers s"
        + " WHERE s.connect_down_since IS NOT NULL AND s.server_id <> 0) AS x WHERE x.connect_down_since IS NOT NULL";

    /// <summary>Reads <see cref="ServerConnectDownSql"/>, keyed by server_id.</summary>
    public async Task<Dictionary<int, (DateTime SinceUtc, string? Error, DateTime? NextAttemptUtc)>> GetServerConnectDownAsync(CancellationToken cancellationToken = default)
    {
        var result = new Dictionary<int, (DateTime SinceUtc, string? Error, DateTime? NextAttemptUtc)>();
        try
        {
            await using var command = _dataSource.CreateCommand(ServerConnectDownSql);
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            while (await reader.ReadAsync(cancellationToken))
            {
                result[reader.GetInt32(0)] = (DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc), reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.IsDBNull(3) ? null : DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc));
            }
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedColumn)
        {
            result.Clear();
        }

        return result;
    }

    /// <summary>The store's on-disk size in bytes, measured live. No parameters.
    /// <para><c>pg_database_size</c> walks every database file, so it scales with the store (#4477). The status bar reads the size the
    /// self-metrics sweep records (<see cref="StoreSelfMetrics.LatestStoreSizeSql"/>) and runs this walk only when none is recorded
    /// or that read fails other than by timeout (#5555). See <see cref="StoreSizeCacheLifetime"/>.</para></summary>
    public const string StoreSizeSql = "SELECT pg_database_size(current_database())";

    /// <summary>How long <see cref="GetStoreSizeBytesAsync"/> serves its cached reading (#4477). Its own lifetime, not the refresh timer's <c>NocRefreshIntervalSeconds</c>:
    /// the field is a coarse operator signal, never a threshold or a stored value.
    /// <para>#5555: the figure is only as fresh as the service's last self-metrics sweep. This lifetime bounds store round trips and
    /// does not freshen the figure.</para></summary>
    public static readonly TimeSpan StoreSizeCacheLifetime = TimeSpan.FromMinutes(5);

    /// <summary>#4477: single-flighted and TTL-memoized as <see cref="GetFleetCollectionHealthByServerAsync"/> is, so two refreshes racing a cold cache
    /// share one <see cref="StoreSizeSql"/> round trip. A null reading (a transient read failure) is never cached, so the next call retries.</summary>
    private readonly SingleFlightTtlCache<long?> _storeSizeCache = new(StoreSizeCacheLifetime);



    /// <summary>
    /// Each service host's recorded product version (#5655), from <c>config.service_version</c>. No rows when the table is empty
    /// (the service has not started since the upgrade) or missing (an older service's store): <see cref="ServiceVersionTable.ReadAsync"/>
    /// answers only the undefined-table error (42P01) that way.
    /// </summary>
    public Task<IReadOnlyList<ServiceVersionRow>> GetServiceVersionsAsync(CancellationToken cancellationToken = default) =>
        ServiceVersionTable.ReadAsync(_dataSource, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    /// <summary>
    /// When the newest collecting service process started (#6932): the latest start any service host recorded in <c>config.service_version</c>,
    /// or null when none has. A collector added by an upgrade counts its first cadence from this instant, as the MCP service reads it.
    /// </summary>
    public async Task<DateTime?> GetServiceStartedAsync(CancellationToken cancellationToken = default)
    {
        var rows = await GetServiceVersionsAsync(cancellationToken);

        return rows.Count == 0 ? null : DateTime.SpecifyKind(rows.Max(r => r.ProcessStartedUtc), DateTimeKind.Utc);
    }

    /// <summary>
    /// Reads MAX(collection_time) for every server in a single query, keyed by server_id. A server with no
    /// collection rows simply isn't in the dictionary (the caller treats a miss as "no collection" → Offline).
    /// </summary>
    public async Task<Dictionary<int, DateTime>> GetServerFreshnessAsync(CancellationToken cancellationToken = default)
    {
        var result = new Dictionary<int, DateTime>();
        foreach (var (serverId, state) in await GetServerCollectionStateAsync(cancellationToken))
        {
            if (state.LastCollectionUtc is { } last)
            {
                result[serverId] = last;
            }
        }

        return result;
    }

    /// <summary>#8464: <see cref="GetServerFreshnessAsync"/>'s read with its second fact: every registered server's newest successful
    /// collection (null when the retained log holds none) and whether any collector has run against it, a failed attempt included.
    /// The sidebar dot and the server tab's header band from the pair, so a server tried and refused on every attempt reads Offline
    /// and one no collector has reached reads as awaiting its first collection.</summary>
    public async Task<Dictionary<int, (DateTime? LastCollectionUtc, bool Attempted)>> GetServerCollectionStateAsync(CancellationToken cancellationToken = default)
    {
        var result = new Dictionary<int, (DateTime? LastCollectionUtc, bool Attempted)>();

        await using var command = _dataSource.CreateCommand(ServerFreshnessSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            result[reader.GetInt32(0)] = (reader.IsDBNull(1) ? null : reader.GetDateTime(1), reader.GetBoolean(2));
        }

        return result;
    }

    /// <summary>The store database's size in bytes, or null when it can't be read. Cached for <see cref="StoreSizeCacheLifetime"/> (#4477),
    /// so a call inside the window makes no store round trip. A cold read takes the size the service recorded on its last self-metrics sweep
    /// and walks the live directory (<see cref="StoreSizeSql"/>) only when none is recorded or the recorded read fails.
    /// A recorded read that times out keeps the last size shown (<see cref="ResolveStoreSizeAsync"/>).</summary>
    public Task<long?> GetStoreSizeBytesAsync(CancellationToken cancellationToken = default)
        => _storeSizeCache.GetOrStartAsync(FetchStoreSizeBytesAsync, shouldCache: static bytes => bytes is not null, cancellationToken);

    /// <summary>The actual read behind <see cref="GetStoreSizeBytesAsync"/>'s single-flight gate. Runs with
    /// <see cref="CancellationToken.None"/> (via <see cref="SingleFlightTtlCache{T}"/>): shared work, not any
    /// one caller's.</summary>
    private Task<long?> FetchStoreSizeBytesAsync()
    {
        /* #9194: shared work, so it does not take the ambient token of whichever tab load started it. */
        ViewerReadScope.Clear();
        return ResolveStoreSizeAsync(ReadRecordedStoreSizeAsync, ReadLiveStoreSizeAsync, StoreSizeWarn ?? ViewerLogger.Warn);
    }

    /// <summary>Test hook: where the fallback WARN goes (the log source and the message), <see cref="ViewerLogger.Warn"/> when null.</summary>
    internal Action<string, string>? StoreSizeWarn { get; set; }

    /// <summary>The last size the status-bar field read, kept so a recorded read that times out can leave it showing (#5555).
    /// Guarded by <see cref="_storeSizeStateGate"/>.</summary>
    private long? _lastStoreSizeBytes;

    /// <summary>The cause of the last recorded-size failure that was logged, so the same cause is logged once per session
    /// and a different one again (#5555). Guarded by <see cref="_storeSizeStateGate"/>.</summary>
    private string? _loggedRecordedSizeFailure;

    private readonly object _storeSizeStateGate = new();

    /// <summary>A command deadline, detected structurally (Npgsql's own <see cref="TimeoutException"/> in the chain, or the
    /// server's 57014 cancel), never by message text.</summary>
    internal static bool IsCommandTimeout(Exception ex) =>
        (ex is PostgresException pg && pg.SqlState == "57014")
        || ex is TimeoutException
        || ex.InnerException is TimeoutException;

    /// <summary>
    /// #5555: the recorded size first, the live directory walk only when needed.
    /// <list type="bullet">
    /// <item>No recorded row (a store that has not swept yet) walks.</item>
    /// <item>A recorded read that fails (no SELECT on <c>collect.store_metrics</c>, no such relation) WARNs once per session per cause,
    /// then walks.</item>
    /// <item>A recorded read that times out does not walk, as the walk would be slower. It keeps the last size shown (null when none) and
    /// WARNs.</item>
    /// </list>
    /// </summary>
    internal async Task<long?> ResolveStoreSizeAsync(Func<Task<long?>> readRecorded, Func<Task<long?>> readLive, Action<string, string> warn)
    {
        try
        {
            var recorded = await readRecorded();
            if (recorded is not null)
            {
                RememberStoreSize(recorded);
                return recorded;
            }
        }
        catch (Exception ex)
        {
            var timedOut = IsCommandTimeout(ex);
            WarnRecordedSizeFailureOnce(ex, timedOut, warn);
            if (timedOut)
            {
                lock (_storeSizeStateGate)
                {
                    return _lastStoreSizeBytes;
                }
            }
        }

        var live = await readLive();
        RememberStoreSize(live);
        return live;
    }

    private void RememberStoreSize(long? bytes)
    {
        if (bytes is null)
        {
            return;
        }

        lock (_storeSizeStateGate)
        {
            _lastStoreSizeBytes = bytes;
        }
    }

    private void WarnRecordedSizeFailureOnce(Exception ex, bool timedOut, Action<string, string> warn)
    {
        var cause = $"{ex.GetType().Name}: {ex.Message}";
        lock (_storeSizeStateGate)
        {
            if (string.Equals(_loggedRecordedSizeFailure, cause, StringComparison.Ordinal))
            {
                return;
            }

            _loggedRecordedSizeFailure = cause;
        }

        warn(
            "ViewerDataService",
            timedOut
                ? $"The recorded store size read timed out, so the status bar keeps the last size it showed (or none) and does not walk the live directory | {cause}"
                : $"The recorded store size could not be read (collect.store_metrics), so the status bar walks the live directory instead; a store that never reads the recorded row pays that walk every {StoreSizeCacheLifetime.TotalMinutes:0} minutes | {cause}");
    }

    private async Task<long?> ReadRecordedStoreSizeAsync()
    {
        /* Walk finding D15: the status-bar field is display only, so it reads the size the service already records on its
           hourly self-metrics sweep (the #3209 shape the service's own disk check reads) and measures the live directory
           only for a store that has not swept yet. pg_database_size took a mean of 4.4 s (worst 39.9 s) on a large store,
           every five minutes, for a number the field rounds to a whole MB or one GB decimal. The recorded row is an
           optimisation: ResolveStoreSizeAsync keeps the live answer when it cannot be read. */
        await using var recorded = _dataSource.CreateCommand(StoreSelfMetrics.LatestStoreSizeSql);
        recorded.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        var recordedBytes = await recorded.ExecuteScalarAsync(CancellationToken.None);
        if (recordedBytes is null || recordedBytes == DBNull.Value)
        {
            return null;
        }

        /* #6245: the hourly sweep records a catalog estimate and one sweep a day the exact size, so say which this is. */
        await using var estimated = _dataSource.CreateCommand(StoreSelfMetrics.LatestStoreSizeEstimatedSql);
        estimated.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        StoreSizeIsEstimate = await estimated.ExecuteScalarAsync(CancellationToken.None) is true;
        return Convert.ToInt64(recordedBytes);
    }

    private async Task<long?> ReadLiveStoreSizeAsync()
    {
        await using var command = _dataSource.CreateCommand(StoreSizeSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        var result = await command.ExecuteScalarAsync(CancellationToken.None);
        StoreSizeIsEstimate = false;
        return result is null || result == DBNull.Value ? (long?)null : Convert.ToInt64(result);
    }

    /// <summary>True when the size <see cref="GetStoreSizeBytesAsync"/> last returned is the hourly catalog estimate
    /// (#6245) rather than the exact size: the status bar says so.</summary>
    public bool StoreSizeIsEstimate { get; private set; }
}
