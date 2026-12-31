/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.CloudWatch;
using Amazon.RDS;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Stores CloudWatch signals of an Aurora or RDS PostgreSQL target (#12056) into <c>collect.pg_instance_metrics</c> via
/// <see cref="RdsCloudWatchReader"/>. A datapoint is stored once, also one that CloudWatch
/// publishes after a newer one of its metric (<see cref="NotStoredAsync"/>).
///
/// <para>A refused call raises <see cref="RdsControlPlaneUnavailableException"/> with its authorization flag set and the worker
/// stores PERMISSIONS naming <c>cloudwatch:GetMetricData</c>. The RDS ownership check is wrapped the same way, naming its own
/// actions.</para>
/// </summary>
public sealed class RdsInstanceMetricsIngestor
{
    private static readonly IReadOnlyList<string> s_endpointCheckActions = RdsControlPlaneUnavailableException.Actions(
        "rds:DescribeDBInstances", "rds:DescribeDBClusters");

    private readonly NpgsqlDataSource _postgres;
    private readonly Func<string, AwsRoleKey?, IAmazonRDS> _rdsClientFactory;
    private readonly Func<string, AwsRoleKey?, IAmazonCloudWatch> _cloudWatchClientFactory;
    private readonly ILogger? _logger;
    private readonly RdsEndpointVerifier _verifier;

    /// <summary>The tick source for the store time reported on <see cref="RdsIngestOutcome.StoreMs"/>. Null is the process stopwatch.</summary>
    internal Func<long>? StoreClock { get; init; }

    /// <summary>#12274: how old a stored size row gets before the next one is written. The size changes only when the instance is resized, so one row per interval keeps the signal fresh without a row on every cycle, and a resize shows within it.</summary>
    internal static readonly TimeSpan SizeRowRefresh = TimeSpan.FromHours(6);

    /// <summary>The clock the read's window ends at. Null is the process clock. A test sets it so a window is a stated time.</summary>
    internal Func<DateTime>? UtcNow { get; init; }

    /// <summary>#13302: how long after a stored CloudWatch answer a SQL Server's next one is asked for. It is 15 minutes less half of the
    /// collector's 5, so the third run after it asks even when it starts early.</summary>
    internal static readonly TimeSpan SqlServerAskAgainAfter = TimeSpan.FromMinutes(12.5);

    /// <summary>#13302: how many runs in a row may leave the read out. Three runs without a row read as a collector that stopped
    /// (<see cref="PerformanceMonitor.Common.CollectorHealthClassifier.ProductiveZeroRunStreak"/>), which matters on a shorter schedule.</summary>
    private const int MaxLeftOut = 2;

    /// <summary>When CloudWatch last answered for each SQL Server and its points were stored, and the runs left out since. Empty after a start, so the first run asks.</summary>
    private readonly ConcurrentDictionary<(int ServerId, string Host), (DateTime At, int LeftOut)> _sqlServerReads = new();

    public RdsInstanceMetricsIngestor(
        NpgsqlDataSource postgres,
        Func<string, IAmazonCloudWatch>? cloudWatchClientFactory = null,
        Func<string, IAmazonRDS>? rdsClientFactory = null,
        ILogger? logger = null,
        RdsEndpointVerifier? verifier = null,
        AwsRoleCredentialCache? roles = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _verifier = verifier ?? new RdsEndpointVerifier();
        _rdsClientFactory = AwsRoleClients.Rds(rdsClientFactory, roles);
        _cloudWatchClientFactory = AwsRoleClients.CloudWatch(cloudWatchClientFactory, roles);
        _logger = logger;
    }

    /// <param name="host">The target's connection host. A non-RDS host means CloudWatch was never asked, and the outcome says so.</param>
    /// <param name="into">The collector whose table takes the rows. A SQL Server one (#13242) also decides which metrics and limits are read.</param>
    public async Task<RdsIngestOutcome> IngestAsync(
        int serverId,
        string storageName,
        string host,
        string? loginConnectionString = null,
        AwsRoleKey? role = null,
        CollectorDefinitionBase<PgInstanceMetricsCollector.Row>? into = null,
        RdsStorePhase? store = null,
        CancellationToken cancellationToken = default)
    {
        into ??= PgInstanceMetricsCollector.Instance;
        var isSqlServer = into.TargetEngine == CollectorTargetEngine.SqlServer;
        var endpoint = RdsEndpoint.TryParse(host);

        if (endpoint is null)
        {
            return RdsIngestOutcome.NotReached;
        }

        var parsed = endpoint.Value;

        if (parsed.Kind is RdsEndpointKind.ClusterReader or RdsEndpointKind.ClusterCustom)
        {
            /* Same refusal as the events, log and Performance Insights readers: a round-robin endpoint does not name one instance. */
            throw new InvalidOperationException(
                $"'{host}' is an Aurora {(parsed.Kind == RdsEndpointKind.ClusterReader ? "reader" : "custom")} "
                + "endpoint, which does not resolve to a stable instance. Point the target at the cluster writer endpoint or at a "
                + "specific instance so signals belong to a server that can be named.");
        }

        store ??= new RdsStorePhase(StoreClock);

        try
        {
            using var rds = _rdsClientFactory(parsed.Region, role);

            try
            {
                await _verifier.EnsureAsync(
                    rds, parsed, host, serverId, cancellationToken, loginConnectionString, AwsRoleKey.ScopeOf(role));
            }
            catch (Exception ex) when (ex is not (RdsEndpointMismatchException or RdsControlPlaneUnavailableException or OperationCanceledException)
                && AwsRoleAssumeException.Find(ex) is null)
            {
                /* The ownership check failed for a reason of its own (a refused describe call, a throttle): its own actions are named,
                   not CloudWatch's. */
                throw new RdsControlPlaneUnavailableException(
                    RdsControlPlaneUnavailableException.TextOf(ex), RdsControlPlaneUnavailableException.IsRefusal(ex), s_endpointCheckActions, ex);
            }
        }
        catch (Exception ex) when (AwsRoleAssumeException.Find(ex) is { } assume)
        {
            /* The server's AWS role could not be used: the worker's role arm records it. First, because a credential refresh that fails inside
               an AWS call comes back wrapped as RdsControlPlaneUnavailableException and would read as a missing grant (#12056). */
            throw assume;
        }
        catch (Exception ex) when (ex is RdsEndpointMismatchException or RdsControlPlaneUnavailableException or OperationCanceledException)
        {
            throw;
        }

        var now = (UtcNow ?? (() => DateTime.UtcNow))();

        /* The volume window of a cluster and the window of a SQL Server start at the newest stored point, so it is read before CloudWatch. Any other
           instance needs it only after. A SQL Server's read goes an hour further back than CloudWatch's, so every point meets its stored twin. */
        var stored = isSqlServer
            ? await store.TimeAsync(() => GetNewestStoredAsync(
                _postgres, into, serverId, cancellationToken, now - RdsCloudWatchReader.BackfillLimit - TimeSpan.FromHours(1)))
            : parsed.Kind == RdsEndpointKind.ClusterWriter
            ? await store.TimeAsync(() => GetNewestStoredAsync(_postgres, into, serverId, cancellationToken))
            : null;

        /* A SQL Server's read returns every point since the newest stored one, so two of three runs leave it out (#13302). A last read in the
           future is a clock that was set back, so it does not count. */
        var leaveOut = _sqlServerReads.TryGetValue((serverId, host), out var last)
            && last.LeftOut < MaxLeftOut && now >= last.At && now - last.At < SqlServerAskAgainAfter;
        store.AskedCloudWatch = !leaveOut;

        if (leaveOut)
        {
            _sqlServerReads[(serverId, host)] = last with { LeftOut = last.LeftOut + 1 };
        }

        IReadOnlyList<RdsMetricPoint> points;

        try
        {
            using var cloudWatch = _cloudWatchClientFactory(parsed.Region, role);

            var isCluster = parsed.Kind == RdsEndpointKind.ClusterWriter;

            /* The members are what the ownership check already received, so they cost no AWS call (#12119). */
            IReadOnlyList<RdsMemberShape> shapes = isCluster
                ? _verifier.ShapeOf(parsed, host, serverId, AwsRoleKey.ScopeOf(role))?.Members ?? []
                : [];
            var members = shapes.Select(m => m.MemberId).ToList();
            var readers = shapes.Where(m => m.Role == "reader").Select(m => m.MemberId).ToList();

            /* The older of the two volume series, or null when either has nothing stored. */
            var volumeStoredUntil = RdsCloudWatchReader.BackfilledMetrics
                .Select(name => stored?.TryGetValue((parsed.Identifier, name), out var at) == true ? at : (DateTime?)null)
                .Aggregate((a, b) => a is null || b is null ? null : a < b ? a : b);

            points = leaveOut
                ? []
                : isSqlServer
                ? await RdsCloudWatchReader.ReadSqlServerAsync(cloudWatch, parsed.Identifier, now, cancellationToken, RdsCloudWatchReader.SqlServerStart(stored!, now))
                : await RdsCloudWatchReader.ReadNewestAsync(
                    cloudWatch, isCluster, parsed.Identifier, now, cancellationToken, members, readers, volumeStoredUntil);
        }
        catch (Exception ex) when (AwsRoleAssumeException.Find(ex) is { } assume)
        {
            throw assume;
        }
        catch (Exception ex) when (ex is RdsControlPlaneUnavailableException or OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            var refused = RdsControlPlaneUnavailableException.IsRefusal(ex);

            /* A refusal is in the run log on every run, so it is no warning here (#13302). */
            if (!refused)
            {
                _logger?.LogWarning(
                    "CloudWatch signals unavailable for {Server}: {Message} - signal capture is skipped for this target this cycle, every other collector is unaffected.",
                    storageName, RdsControlPlaneUnavailableException.TextOf(ex));
            }

            throw new RdsControlPlaneUnavailableException(RdsControlPlaneUnavailableException.TextOf(ex), refused, RdsCloudWatchReader.RequiredActions, ex);
        }

        stored ??= await store.TimeAsync(() => GetNewestStoredAsync(_postgres, into, serverId, cancellationToken));

        /* #12274: the allocated size the endpoint check already received is stored as synthetic rows, so a percent free exists for RDS storage. No extra AWS call is made, and a check that was switched off
           or did not describe a stand-alone instance leaves the GB floor as the only bar. The row is stamped with the time AWS was asked, so a cached answer is written once. */
        var sizeRows = new List<PgInstanceMetricsCollector.Row>();

        if (parsed.Kind == RdsEndpointKind.Instance
            && _verifier.ShapeOf(parsed, host, serverId, AwsRoleKey.ScopeOf(role)) is { Members: [{ AllocatedStorageGb: > 0 } member] } shape)
        {
            const double BytesPerGb = 1024.0 * 1024.0 * 1024.0;
            sizeRows.Add(new PgInstanceMetricsCollector.Row(shape.ObservedUtc, parsed.Identifier, "AllocatedStorage", member.AllocatedStorageGb!.Value * BytesPerGb, "bytes"));

            if (member.MaxAllocatedStorageGb is > 0)
            {
                sizeRows.Add(new PgInstanceMetricsCollector.Row(shape.ObservedUtc, parsed.Identifier, "MaxAllocatedStorage", member.MaxAllocatedStorageGb.Value * BytesPerGb, "bytes"));
            }

            if (isSqlServer)
            {
                sizeRows.AddRange(SpeedLimitRows(shape.ObservedUtc, parsed.Identifier, member));
            }
        }

        /* A SQL Server's shape is read again every 15 minutes, and each new answer is stored, so a resize does not leave free space above the size. */
        var sizeRefresh = isSqlServer ? TimeSpan.FromSeconds(1) : SizeRowRefresh;

        var signalRows = points
            .Select(p => new PgInstanceMetricsCollector.Row(p.TimestampUtc, p.MemberId ?? parsed.Identifier, p.MetricName, p.Value, p.Unit))
            .ToList();
        var rows = (await store.TimeAsync(() => NotStoredAsync(
                _postgres, into, serverId, signalRows, stored, TimeSpan.FromSeconds(RdsCloudWatchReader.PeriodSeconds), cancellationToken)))
            .Concat(sizeRows.Where(r => !stored.TryGetValue((r.SourceId, r.MetricName), out var at) || r.MetricTime - at >= sizeRefresh))
            .ToList();

        var written = rows.Count == 0 ? 0 : await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
            into, _postgres, _logger, serverId, storageName, rows, "instance signal(s)", "CloudWatch GetMetricData",
            cancellationToken));

        /* Only after the points are stored, so a failed write is asked for again on the next run. */
        if (isSqlServer && !leaveOut)
        {
            _sqlServerReads[(serverId, host)] = (now, 0);
        }

        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs, ReadGapNote = leaveOut ? NotAskedNote : null };
    }

    /// <summary>The run log's sentence for a run that left the CloudWatch read out (#13302). It is no did-not-look note: nothing is missing.</summary>
    internal const string NotAskedNote =
        "CloudWatch was not asked this cycle: it is asked on every third run or after about 15 minutes, whichever is first, and each read returns every point since the last one";

    /// <summary>
    /// What the volume is allowed to do (#13242), in the units of the metrics beside it. The gp2 reply has no IOPS, so its baseline is
    /// computed: 3 per GiB, at least 100 and at most 16,000.
    /// </summary>
    internal static IEnumerable<PgInstanceMetricsCollector.Row> SpeedLimitRows(DateTime observedUtc, string identifier, RdsMemberShape member)
    {
        if (string.Equals(member.StorageType, "gp2", StringComparison.OrdinalIgnoreCase) && member.AllocatedStorageGb is { } gib)
        {
            yield return new PgInstanceMetricsCollector.Row(observedUtc, identifier, "BaselineIOPS", Math.Clamp(3 * gib, 100, 16000), "count");
        }
        else if (member.Iops is { } iops)
        {
            yield return new PgInstanceMetricsCollector.Row(observedUtc, identifier, "ProvisionedIOPS", iops, "count");
        }

        if (member.ThroughputMib is { } mib)
        {
            yield return new PgInstanceMetricsCollector.Row(observedUtc, identifier, "ProvisionedThroughput", mib * 1024.0 * 1024.0, "bytes_per_second");
        }
    }

    /// <summary>
    /// The rows that the store does not have: each one newer than its series' newest stored point, and each older one with no stored point
    /// less than one <paramref name="period"/> away (#13409). The distance matters because a series can hold points of a window that did not
    /// start on a period boundary, and such a point covers the same time as the one a few minutes beside it.
    /// </summary>
    internal static async Task<List<PgInstanceMetricsCollector.Row>> NotStoredAsync(
        NpgsqlDataSource postgres, ICollectorSchemaInfo collector, int serverId, IReadOnlyList<PgInstanceMetricsCollector.Row> rows,
        IReadOnlyDictionary<(string SourceId, string MetricName), DateTime> newest, TimeSpan period, CancellationToken cancellationToken)
    {
        bool IsOlder(PgInstanceMetricsCollector.Row row) => newest.TryGetValue((row.SourceId, row.MetricName), out var at) && row.MetricTime < at;
        bool IsNewest(PgInstanceMetricsCollector.Row row) => newest.TryGetValue((row.SourceId, row.MetricName), out var at) && row.MetricTime == at;

        var older = rows.Where(IsOlder).Select(r => r.MetricTime).ToList();
        var bySeries = new Dictionary<(string, string), List<DateTime>>();

        if (older.Count > 0)
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RdsIntake, cancellationToken);
            await using var command = new NpgsqlCommand(
                $"SELECT source_id, metric_name, metric_time FROM collect.{collector.TargetTable} WHERE server_id = $1"
                + " AND metric_time > $2 AND metric_time < $3 AND collection_time > $2", connection);
            command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(older.Min() - period, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(older.Max() + period, DateTimeKind.Unspecified));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);

            while (await reader.ReadAsync(cancellationToken))
            {
                var key = (reader.IsDBNull(0) ? string.Empty : reader.GetString(0), reader.GetString(1));
                if (!bySeries.TryGetValue(key, out var series))
                {
                    bySeries[key] = series = [];
                }

                series.Add(reader.GetDateTime(2));
            }
        }

        return rows.Where(row => !IsNewest(row)
            && (!IsOlder(row) || !bySeries.TryGetValue((row.SourceId, row.MetricName), out var series)
                || !series.Any(at => (at - row.MetricTime).Duration() < period))).ToList();
    }

    /// <summary>The newest stored datapoint time of each metric of each source of this server (#12119: a cluster member is its own source).
    /// With <paramref name="sinceUtc"/> older points are not read (#13242).</summary>
    internal static async Task<Dictionary<(string SourceId, string MetricName), DateTime>> GetNewestStoredAsync(
        NpgsqlDataSource postgres, ICollectorSchemaInfo collector, int serverId, CancellationToken cancellationToken, DateTime? sinceUtc = null)
    {
        var newest = new Dictionary<(string, string), DateTime>();

        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RdsIntake, cancellationToken);
        await using var command = new NpgsqlCommand(
            $"SELECT source_id, metric_name, MAX(metric_time) FROM collect.{collector.TargetTable} WHERE server_id = $1"
            + (sinceUtc is null ? "" : " AND metric_time >= $2 AND collection_time >= $2") + " GROUP BY source_id, metric_name", connection);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        if (sinceUtc is { } since)
        {
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(since, DateTimeKind.Unspecified));
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            newest[(reader.IsDBNull(0) ? string.Empty : reader.GetString(0), reader.GetString(1))] = DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc);
        }

        return newest;
    }
}
