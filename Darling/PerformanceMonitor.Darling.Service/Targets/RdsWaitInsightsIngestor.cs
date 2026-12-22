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
using Amazon.PI;
using Amazon.PI.Model;
using Amazon.RDS;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Aurora PostgreSQL waits by statement from AWS Performance Insights (#12055): one <c>DescribeDimensionKeys</c> call per
/// cycle for <c>db.load.avg</c> grouped by <c>db.sql_tokenized</c> (the busiest statements of the window) and partitioned by
/// <c>db.wait_event</c>, stored in <c>collect.pg_wait_insights</c>.
///
/// <para><c>GetResourceMetrics</c> groups by one dimension group, so it gives load by statement or by wait but never both,
/// and <c>PartitionBy</c> is the only way to ask for both. It needs <c>pi:DescribeDimensionKeys</c> beside the
/// <c>pi:GetResourceMetrics</c> the CPU collector holds. A login without it is a PERMISSIONS outcome naming the grant (the
/// worker's <see cref="PiMetricsUnavailableException"/> arm), and <c>get_pg_wait_sampling</c> keeps answering from the sampler.</para>
///
/// <para>The writer, <c>DbiResourceId</c>, endpoint check, Performance Insights off as a setup state
/// (<see cref="PerformanceInsightsOffException"/>) and authorization classification are <see cref="RdsCpuIngestor"/>'s.</para>
///
/// <para>A run reads from the stored <c>window_end</c> (at most <see cref="MaxBackfill"/> back) to <see cref="SettleMargin"/>
/// behind now, in joined windows of at most fifteen minutes, oldest first, each stored as it is read. The stored start and end are
/// the REQUESTED ones, never the aligned times Performance Insights returns, so the next window starts where the last ended and
/// no second is skipped (#12179). A window read late is stamped with the collection time it would have had, because every read
/// of the table selects by <c>collection_time</c> (#12678).</para>
/// </summary>
public sealed class RdsWaitInsightsIngestor
{
    /// <summary>The most statements asked for per window (the service's own ceiling for a group limit).</summary>
    internal const int TopStatements = 25;

    /// <summary>The most wait events asked for per window.</summary>
    internal const int TopWaits = 25;

    internal const string Metric = "db.load.avg";
    internal const string SqlGroup = "db.sql_tokenized";
    internal const string SqlIdDimension = "db.sql_tokenized.id";
    internal const string SqlTextDimension = "db.sql_tokenized.statement";
    /* #12055: the engine's own statement id (or a synthetic pi- id when it has none), kept as text beside Performance Insights' id so a later read can join to pg_stat_statements. */
    internal const string SqlDbIdDimension = "db.sql_tokenized.db_id";
    internal const string WaitGroup = "db.wait_event";
    internal const string WaitNameDimension = "db.wait_event.name";
    internal const string WaitTypeDimension = "db.wait_event.type";

    /// <summary>The longest window one request asks for, and how far back the first run of a server reads.</summary>
    private static readonly TimeSpan LookbackWindow = TimeSpan.FromMinutes(15);

    /// <summary>The furthest back a run reads, however long ago the last window was stored.</summary>
    internal static readonly TimeSpan MaxBackfill = TimeSpan.FromHours(24);

    /// <summary>The windows a run may ask for beyond those its own schedule spans.</summary>
    internal const int CatchUpWindows = 11;

    /// <summary>The run's note when the last stored window is older than <see cref="MaxBackfill"/>.</summary>
    internal const string ReadGapNote =
        "Performance Insights waits were read for the last 24 hours only: the time between the last stored window and that "
        + "was not read";

    /// <summary>
    /// #12179: each window ends this far behind now. Performance Insights has not ingested the last minutes when the request is
    /// made, and the next window resumes at the stored end, so what it had not ingested would never be read.
    /// </summary>
    internal static readonly TimeSpan SettleMargin = TimeSpan.FromMinutes(5);

    /// <summary>
    /// The granularity the request names (#12179). The read multiplies each average by the seconds between <c>window_start</c>
    /// and <c>window_end</c>, and Performance Insights aligns a request to this period. It is named because an unset period
    /// lets the service pick one that returns 100 to 200 data points, a coarser alignment than <see cref="MinimumWindow"/> assumes.
    /// </summary>
    internal const int PeriodInSeconds = 60;

    /// <summary>A window shorter than this is not asked for: one cycle after another cannot ask for an empty range.</summary>
    private static readonly TimeSpan MinimumWindow = TimeSpan.FromSeconds(60);

    private readonly NpgsqlDataSource _postgres;
    private readonly Func<string, AwsRoleKey?, IAmazonRDS> _rdsClientFactory;
    private readonly Func<string, AwsRoleKey?, IAmazonPI> _piClientFactory;
    private readonly ILogger? _logger;
    private readonly RdsEndpointVerifier _verifier;
    private readonly RdsLookupCache? _lookups;

    /// <summary>The end of the last window read per server. An idle window stores no row, so the stored end alone would not move past it.</summary>
    private readonly ConcurrentDictionary<int, DateTime> _readThrough = new();

    /// <summary>The servers with a <see cref="ReadGapNote"/> no run has returned yet.</summary>
    private readonly ConcurrentDictionary<int, bool> _gapUnreported = new();

    /// <summary>The tick source for the store time reported on <see cref="RdsIngestOutcome.StoreMs"/>. Null is the process stopwatch.</summary>
    internal Func<long>? StoreClock { get; init; }

    /// <summary>The clock the window ends at. Null is the process clock. A test sets it so a window is a stated time.</summary>
    internal Func<DateTime>? UtcNow { get; init; }

    public RdsWaitInsightsIngestor(
        NpgsqlDataSource postgres,
        Func<string, IAmazonRDS>? rdsClientFactory = null,
        Func<string, IAmazonPI>? piClientFactory = null,
        ILogger? logger = null,
        RdsEndpointVerifier? verifier = null,
        AwsRoleCredentialCache? roles = null,
        Func<string, AwsRoleKey?, IAmazonRDS>? roleRdsClientFactory = null,
        Func<string, AwsRoleKey?, IAmazonPI>? rolePiClientFactory = null,
        RdsLookupCache? lookups = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _verifier = verifier ?? new RdsEndpointVerifier();
        _rdsClientFactory = roleRdsClientFactory ?? AwsRoleClients.Rds(rdsClientFactory, roles);
        _piClientFactory = rolePiClientFactory ?? AwsRoleClients.Pi(piClientFactory, roles);
        _lookups = lookups;
        _logger = logger;
    }

    public async Task<RdsIngestOutcome> IngestAsync(
        int serverId,
        string storageName,
        string host,
        string? loginConnectionString = null,
        AwsRoleKey? role = null,
        int scheduleMinutes = 5,
        CancellationToken cancellationToken = default)
    {
        var endpoint = RdsEndpoint.TryParse(host);

        if (endpoint is null)
        {
            return RdsIngestOutcome.NotReached;
        }

        var parsed = endpoint.Value;

        if (parsed.Kind is RdsEndpointKind.ClusterReader or RdsEndpointKind.ClusterCustom)
        {
            /* Same refusal as the CPU reader: a round-robin endpoint does not name one instance, so waits pulled through it would belong to whichever replica answered. */
            throw new InvalidOperationException(
                $"'{host}' is an Aurora {(parsed.Kind == RdsEndpointKind.ClusterReader ? "reader" : "custom")} "
                + "endpoint, which does not resolve to a stable instance. Point the target at the cluster writer endpoint or at a "
                + "specific instance so waits belong to a server that can be named.");
        }

        var store = new RdsStorePhase(StoreClock);
        var described = new RdsCpuIngestor.DescribedPerformanceInsights();
        var written = 0;
        var ownStatementsLeftOut = 0;
        /* A fault of the store write is not one of Performance Insights: the handlers below let it through as it is. */
        var storing = false;

        try
        {
            using var rds = _rdsClientFactory(parsed.Region, role);

            await _verifier.EnsureAsync(
                rds, parsed, host, serverId, cancellationToken, loginConnectionString, AwsRoleKey.ScopeOf(role));

            var isCluster = parsed.Kind == RdsEndpointKind.ClusterWriter;

            var instanceId = !isCluster
                ? parsed.Identifier
                : _lookups is null
                    ? await RdsCpuIngestor.ResolveWriterAsync(rds, parsed.Identifier, cancellationToken)
                    : await _lookups.WriterAsync(
                        role, parsed.Region, parsed.Identifier,
                        () => RdsCpuIngestor.ResolveWriterAsync(rds, parsed.Identifier, cancellationToken), cancellationToken);

            try
            {
                var dbiResourceId = _lookups is null
                    ? await RdsCpuIngestor.ResolveDbiResourceIdAsync(rds, instanceId, described, cancellationToken)
                    : await _lookups.ResourceIdAsync(
                        role, parsed.Region, instanceId,
                        () => RdsCpuIngestor.ResolveDbiResourceIdAsync(rds, instanceId, described, cancellationToken), cancellationToken);

                var watermark = await store.TimeAsync(() => GetWatermarkAsync(serverId, cancellationToken));
                var end = (UtcNow ?? (() => DateTime.UtcNow))() - SettleMargin;
                var last = _readThrough.TryGetValue(serverId, out var through) && !(watermark > through) ? through : watermark;
                var oldest = end - MaxBackfill;
                var start = last is not { } from ? end - LookbackWindow : from > oldest ? from : oldest;

                if (end - start < MinimumWindow)
                {
                    return RdsIngestOutcome.Read(0) with { StoreMs = store.ElapsedMs };
                }

                if (last < oldest)
                {
                    _gapUnreported[serverId] = true;
                }

                using var pi = _piClientFactory(parsed.Region, role);
                var limit = WindowLimit(scheduleMinutes);

                for (var asked = 0; asked < limit && end - start >= MinimumWindow; asked++)
                {
                    var stop = end - start > LookbackWindow ? start + LookbackWindow : end;
                    var response = await pi.DescribeDimensionKeysAsync(BuildRequest(dbiResourceId, start, stop), cancellationToken);
                    var rows = BuildRows(response, start, stop, out var own);
                    ownStatementsLeftOut += own;

                    if (rows.Count > 0)
                    {
                        storing = true;
                        written += await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
                            PgWaitInsightsCollector.Instance, _postgres, _logger, serverId, storageName, rows, "wait row(s)", "Performance Insights",
                            cancellationToken, collectionTime: stop < end ? stop + SettleMargin : null));
                        storing = false;
                    }

                    _readThrough[serverId] = stop;
                    start = stop;
                }
            }
            catch (Exception ex) when (!storing && _lookups is not null && ex is not (OperationCanceledException or NpgsqlException))
            {
                /* The same two drops as the CPU ingestor (#11768, #9522): an instance that has Performance Insights off keeps its writer and loses its resource id, and any
                   other failure of a call addressed to the instance drops what named it. */
                if (ex is PerformanceInsightsOffException
                    || (PerformanceInsightsOffException.IsOffAnswer(ex) && described.Enabled != true))
                {
                    _lookups.ForgetResourceId(role, parsed.Region, instanceId);
                    throw;
                }

                _lookups.ForgetInstance(role, parsed.Region, instanceId);

                if (isCluster)
                {
                    _lookups.ForgetWriter(role, parsed.Region, parsed.Identifier);
                }

                throw;
            }
        }
        catch (RdsEndpointMismatchException)
        {
            throw;
        }
        catch (Exception ex) when (AwsRoleAssumeException.Find(ex) is { } assume)
        {
            throw assume;
        }
        catch (PerformanceInsightsOffException ex)
        {
            /* #12300: the shared resource id lookup raises the CPU sentence, so the run stores the waits sentence whichever route raised it. */
            throw new PerformanceInsightsOffException(PerformanceInsightsOffException.WaitsSentence, ex);
        }
        catch (Exception ex) when (PerformanceInsightsOffException.IsOffAnswer(ex) && described.Enabled != true)
        {
            throw new PerformanceInsightsOffException(PerformanceInsightsOffException.WaitsSentence, ex);
        }
        catch (Exception ex) when (!storing && ex is not OperationCanceledException)
        {
            _logger?.LogWarning(
                "Performance Insights waits unavailable for {Server}: {Message} - waits by statement are skipped for this target this cycle, every other collector is unaffected.",
                storageName, ex.Message);

            throw new PiMetricsUnavailableException(
                ex.Message, RdsLogUnavailableException.IsAuthorizationRefusal(ex), ex);
        }

        if (ownStatementsLeftOut > 0)
        {
            _logger?.LogDebug("Performance Insights waits for {Server}: {Count} of the service's own statement(s) left out of the stored rows.", storageName, ownStatementsLeftOut);
        }

        var gapNote = _gapUnreported.TryRemove(serverId, out _) ? ReadGapNote : null;

        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs, ReadGapNote = gapNote };
    }

    /// <summary>
    /// The most requests of one run, one request a window, made one after another: the windows the schedule itself spans plus
    /// <see cref="CatchUpWindows"/>, so a run always gains on the clock, and never more than <see cref="MaxBackfill"/> holds.
    /// </summary>
    internal static int WindowLimit(int scheduleMinutes)
    {
        var spanned = Math.Ceiling(CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(scheduleMinutes) / LookbackWindow.TotalMinutes);
        return (int)Math.Min(spanned + CatchUpWindows, MaxBackfill / LookbackWindow);
    }

    /// <summary>The request: <c>db.load.avg</c> grouped by tokenized statement (id, text and the engine's db_id, the 25 busiest) and partitioned by wait event (name and type).</summary>
    internal static DescribeDimensionKeysRequest BuildRequest(string dbiResourceId, DateTime start, DateTime end) => new()
    {
        ServiceType = ServiceType.RDS,
        Identifier = dbiResourceId,
        Metric = Metric,
        StartTime = start,
        EndTime = end,
        PeriodInSeconds = PeriodInSeconds,
        GroupBy = new DimensionGroup { Group = SqlGroup, Dimensions = new List<string> { SqlIdDimension, SqlTextDimension, SqlDbIdDimension }, Limit = TopStatements },
        PartitionBy = new DimensionGroup { Group = WaitGroup, Dimensions = new List<string> { WaitNameDimension, WaitTypeDimension }, Limit = TopWaits },
    };

    /// <summary>
    /// One row per statement and wait event with load. Each key's <c>Partitions</c> line up by position with the response's
    /// <c>PartitionKeys</c>, so a partition with no load or no key stores nothing. The window stored is the REQUESTED one:
    /// the aligned end is at or after the requested end (AWS's documented contract), so storing it would start the next
    /// window past seconds this one never asked for (#12179). The average is read as the load over the requested window.
    /// </summary>
    internal static List<PgWaitInsightsCollector.Row> BuildRows(DescribeDimensionKeysResponse response, DateTime requestedStart, DateTime requestedEnd) =>
        BuildRows(response, requestedStart, requestedEnd, out _);

    /// <summary>
    /// The rows of <see cref="BuildRows(DescribeDimensionKeysResponse, DateTime, DateTime)"/>, and in
    /// <paramref name="ownStatementsLeftOut"/> how many of the answer's statements were the service's own (#12293): the wait
    /// sampler's sleep is Performance Insights load but not the application's, so no row is stored for it. A key with no text,
    /// or an application's own <c>pg_sleep</c>, is kept. The service's ceiling of 25 statements is asked for, so a window
    /// holding one of the service's own stores at most 24.
    /// </summary>
    internal static List<PgWaitInsightsCollector.Row> BuildRows(
        DescribeDimensionKeysResponse response, DateTime requestedStart, DateTime requestedEnd, out int ownStatementsLeftOut)
    {
        ownStatementsLeftOut = 0;
        var rows = new List<PgWaitInsightsCollector.Row>();
        var start = requestedStart;
        var end = requestedEnd;
        var partitionKeys = response.PartitionKeys ?? [];

        foreach (var key in response.Keys ?? [])
        {
            var dimensions = key.Dimensions ?? new Dictionary<string, string>();

            if (!dimensions.TryGetValue(SqlIdDimension, out var sqlId) || string.IsNullOrEmpty(sqlId))
            {
                continue;
            }

            dimensions.TryGetValue(SqlTextDimension, out var sqlText);

            /* #12293: the service's own statement (marker last, trailing white space ignored) is no row. The read applies the same test, in SQL, to rows already stored. */
            if (PgOwnStatement.IsOwnTrimmed(sqlText))
            {
                ownStatementsLeftOut++;
                continue;
            }

            /* Verbatim, null when absent: a synthetic pi- value is stored as it came and simply never matches a queryid. An empty answer is the same as none. */
            dimensions.TryGetValue(SqlDbIdDimension, out var sqlDbId);
            if (string.IsNullOrEmpty(sqlDbId))
            {
                sqlDbId = null;
            }
            var partitions = key.Partitions ?? [];

            for (var i = 0; i < partitions.Count && i < partitionKeys.Count; i++)
            {
                if (!(partitions[i] > 0))
                {
                    continue;
                }

                var wait = partitionKeys[i].Dimensions ?? new Dictionary<string, string>();
                wait.TryGetValue(WaitNameDimension, out var name);
                wait.TryGetValue(WaitTypeDimension, out var type);

                rows.Add(new PgWaitInsightsCollector.Row(start, end, sqlId, sqlText ?? string.Empty, type ?? string.Empty, name ?? string.Empty, partitions[i], sqlDbId));
            }
        }

        return rows;
    }

    private async Task<DateTime?> GetWatermarkAsync(int serverId, CancellationToken cancellationToken)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.RdsIntake, cancellationToken);
        await using var command = new NpgsqlCommand(
            "SELECT MAX(window_end) FROM collect.pg_wait_insights WHERE server_id = $1", connection);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);

        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is DateTime dt ? DateTime.SpecifyKind(dt, DateTimeKind.Utc) : null;
    }
}
