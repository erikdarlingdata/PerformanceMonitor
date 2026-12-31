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
/// Aurora PostgreSQL waits by statement from AWS Performance Insights (#12055), stored in <c>collect.pg_wait_insights</c>.
///
/// <para>It uses <c>DescribeDimensionKeys</c> with <c>PartitionBy</c>, the only way to get load by statement and wait together.
/// It needs <c>pi:DescribeDimensionKeys</c> beside <c>pi:GetResourceMetrics</c>. A login without it is a PERMISSIONS outcome
/// naming the grant, and <c>get_pg_wait_sampling</c> keeps answering from the sampler.</para>
///
/// <para>The writer, <c>DbiResourceId</c>, endpoint check, Performance Insights off as a setup state
/// (<see cref="PerformanceInsightsOffException"/>) and authorization classification are <see cref="RdsCpuIngestor"/>'s.</para>
///
/// <para>A run reads from the stored <c>window_end</c> (at most <see cref="MaxBackfill"/> back) to <see cref="SettleMargin"/>
/// behind now, in joined windows of at most fifteen minutes, oldest first. The stored start and end are the REQUESTED ones,
/// not the aligned times Performance Insights returns, so no second is skipped (#12179). A late window is stamped with
/// the collection time it would have had, because reads select by <c>collection_time</c> (#12678).</para>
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

    /// <summary>The note of a server's failover gap that no run has returned yet (#13408).</summary>
    private readonly ConcurrentDictionary<int, string> _failoverGapUnreported = new();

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
        RdsStorePhase? store = null,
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

        store ??= new RdsStorePhase(StoreClock);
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

            Task<string> ResourceIdAsync(string id, RdsCpuIngestor.DescribedPerformanceInsights state) => _lookups is null
                ? RdsCpuIngestor.ResolveDbiResourceIdAsync(rds, id, state, cancellationToken)
                : _lookups.ResourceIdAsync(
                    role, parsed.Region, id, () => RdsCpuIngestor.ResolveDbiResourceIdAsync(rds, id, state, cancellationToken), cancellationToken);

            try
            {
                var watermark = await store.TimeAsync(() => GetWatermarkAsync(serverId, cancellationToken));
                var now = (UtcNow ?? (() => DateTime.UtcNow))();
                var end = now - SettleMargin;
                var last = _readThrough.TryGetValue(serverId, out var through) && !(watermark > through) ? through : watermark;
                var oldest = end - MaxBackfill;
                var start = last is not { } from ? end - LookbackWindow : from > oldest ? from : oldest;

                WriterSpan? span = null;

                if (isCluster)
                {
                    var stored = await store.TimeAsync(() => GetWriterSpanAsync(_postgres, serverId, PgWaitInsightsCollector.Instance.Name, cancellationToken));
                    span = await FollowWriterAsync(rds, parsed.Identifier, instanceId, stored, now, _lookups is not null, _logger, cancellationToken);

                    if (span.FromUtc > start)
                    {
                        start = span.FromUtc;
                    }

                    await store.TimeAsync(() => SaveWriterSpanAsync(_postgres, serverId, PgWaitInsightsCollector.Instance.Name, span, cancellationToken));
                }

                if (end - start < MinimumWindow && !(span?.Next is not null && span.UntilUtc <= end))
                {
                    return RdsIngestOutcome.Read(0) with { StoreMs = store.ElapsedMs };
                }

                if (last < oldest)
                {
                    _gapUnreported[serverId] = true;
                }

                using var pi = _piClientFactory(parsed.Region, role);
                var limit = WindowLimit(scheduleMinutes);

                string? oldResourceId = null;
                string? dbiResourceId = null;
                var oldUnreadable = false;

                for (var asked = 0; asked < limit; asked++)
                {
                    if (oldUnreadable && span is { Pending: true })
                    {
                        break;
                    }

                    if (span is { Next: { } next, Pending: false } && (oldUnreadable || (span.UntilUtc <= end && span.UntilUtc - start < MinimumWindow)))
                    {
                        var ownerless = oldUnreadable || span.UntilUtc < start ? start : span.UntilUtc;

                        if (oldUnreadable || span.NextFromUtc > ownerless)
                        {
                            _failoverGapUnreported[serverId] = FailoverGapNote("waits", span.Writer, next, ownerless, span.NextFromUtc);
                        }

                        /* The new writer is never read for a time before it was the writer. */
                        start = span.NextFromUtc > start ? span.NextFromUtc : start;
                        span = new WriterSpan(next, span.NextFromUtc, now);
                        oldUnreadable = false;
                        await store.TimeAsync(() => SaveWriterSpanAsync(_postgres, serverId, PgWaitInsightsCollector.Instance.Name, span, cancellationToken));
                    }

                    var onOldWriter = span?.Next is not null;
                    var ownedEnd = onOldWriter && span!.UntilUtc < end ? span.UntilUtc : end;

                    if (ownedEnd - start < MinimumWindow)
                    {
                        break;
                    }

                    var stop = ownedEnd - start > LookbackWindow ? start + LookbackWindow : ownedEnd;
                    DescribeDimensionKeysResponse response;

                    try
                    {
                        var resourceId = onOldWriter
                            ? oldResourceId ??= await ResourceIdAsync(span!.Writer, new RdsCpuIngestor.DescribedPerformanceInsights())
                            : dbiResourceId ??= await ResourceIdAsync(instanceId, described);
                        response = await pi.DescribeDimensionKeysAsync(BuildRequest(resourceId, start, stop), cancellationToken);
                    }
                    catch (Exception ex) when (onOldWriter && ex is not OperationCanceledException && !IsPassing(ex))
                    {
                        _logger?.LogWarning("Performance Insights waits of {Instance}, the writer of {Server} before the failover, could not be read: {Message}", span!.Writer, storageName, RdsControlPlaneUnavailableException.TextOf(ex));

                        oldUnreadable = true;
                        continue;
                    }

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
        catch (Exception ex) when (!storing && ex is not (OperationCanceledException or NpgsqlException))
        {
            _logger?.LogWarning(
                "Performance Insights waits unavailable for {Server}: {Message} - waits by statement are skipped for this target this cycle, every other collector is unaffected.",
                storageName, RdsControlPlaneUnavailableException.TextOf(ex));

            throw new PiMetricsUnavailableException(
                RdsControlPlaneUnavailableException.TextOf(ex), RdsLogUnavailableException.IsAuthorizationRefusal(ex), ex);
        }

        if (ownStatementsLeftOut > 0)
        {
            _logger?.LogDebug("Performance Insights waits for {Server}: {Count} of the service's own statement(s) left out of the stored rows.", storageName, ownStatementsLeftOut);
        }

        var gapNote = _gapUnreported.TryRemove(serverId, out _) ? ReadGapNote : null;

        if (_failoverGapUnreported.TryRemove(serverId, out var failoverGap))
        {
            gapNote = gapNote is null ? failoverGap : gapNote + ". " + failoverGap;
        }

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
    /// <see cref="BuildRows(DescribeDimensionKeysResponse, DateTime, DateTime)"/>'s rows.
    /// <paramref name="ownStatementsLeftOut"/> counts the service's own statements dropped (#12293): the wait sampler's sleep
    /// is load but not the application's. A key with no text, or an application's own <c>pg_sleep</c>, is kept.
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

    /// <summary>
    /// Which instance the Performance Insights readings of a cluster belong to (#13408). <paramref name="Writer"/> owns the time from <paramref name="FromUtc"/>,
    /// and was last seen as the writer at <paramref name="SeenUtc"/>. While a failover is being read, it owns the time up to
    /// <paramref name="UntilUtc"/> and <paramref name="Next"/> the time from <paramref name="NextFromUtc"/>. What lies between has no
    /// known owner. <paramref name="Timed"/> says that AWS reported the time of the failover. <paramref name="Pending"/> says that only its
    /// start can be known yet, so the new writer is not read until a later run asked again. <paramref name="Earlier"/> holds the writers before
    /// this one whose last minutes can still arrive. State saved without it reads as none.
    /// </summary>
    internal sealed record WriterSpan(
        string Writer, DateTime FromUtc, DateTime SeenUtc, string? Next = null, DateTime UntilUtc = default, DateTime NextFromUtc = default, bool Timed = false, bool Pending = false,
        IReadOnlyList<OwnedTime>? Earlier = null);

    /// <summary>The time in which an instance was the writer.</summary>
    internal sealed record OwnedTime(string Writer, DateTime FromUtc, DateTime UntilUtc);

    private const string WriterStateKey = "writer";

    internal static string FailoverGapNote(string what, string oldWriter, string newWriter, DateTime from, DateTime to) => FormattableString.Invariant(
        $"Performance Insights {what} from {from:yyyy-MM-dd HH:mm:ss} to {to:yyyy-MM-dd HH:mm:ss} UTC were not read: the writer moved from {oldWriter} to {newWriter} in that time");

    /// <summary>How long after a failover its end can still be missing from the events of AWS.</summary>
    private static readonly TimeSpan FailoverEventDelay = TimeSpan.FromMinutes(10);

    /// <summary>
    /// A failure that says nothing about the instance, so the next run asks the same window again: no answer, a throttled call, a fault inside
    /// AWS, or credentials that failed. Access denied is an answer, or one refused instance would stop the collector for a day.
    /// </summary>
    internal static bool IsPassing(Exception ex)
    {
        if (RdsControlPlaneUnavailableException.RejectedCredentialCode(ex) is not null)
        {
            return true;
        }

        for (Exception? current = ex; current is not null; current = current.InnerException)
        {
            switch (current)
            {
                case AwsRoleAssumeException:
                    return true;
                case Amazon.Runtime.AmazonServiceException aws:
                    return (int)aws.StatusCode is 0 or 429 or >= 500
                        || aws.ErrorCode?.Contains("Throttl", StringComparison.OrdinalIgnoreCase) == true;
                case Amazon.Runtime.AmazonClientException or System.Net.Http.HttpRequestException or System.IO.IOException or TimeoutException:
                    return true;
            }
        }

        return false;
    }

    /// <summary>
    /// The stored span brought up to <paramref name="writer"/>, the writer AWS names at <paramref name="now"/>. Without a time from AWS the
    /// old writer owns the time up to when it was last seen, and the new one the time from when it was first seen.
    /// </summary>
    internal static async Task<WriterSpan> FollowWriterAsync(
        IAmazonRDS rds, string clusterId, string writer, WriterSpan? stored, DateTime now, bool sharedLookups, ILogger? logger,
        CancellationToken cancellationToken)
    {
        /* A shared answer about the writer can be this old. */
        var seen = sharedLookups ? now - RdsLookupCache.WriterLifetime : now;

        if (stored is null)
        {
            return new WriterSpan(writer, DateTime.MinValue, seen);
        }

        if (stored.Next is null && string.Equals(stored.Writer, writer, StringComparison.Ordinal))
        {
            return stored with { SeenUtc = seen };
        }

        var span = string.Equals(stored.Next, writer, StringComparison.Ordinal)
            ? stored
            : stored with { Next = writer, UntilUtc = stored.Next is null ? stored.SeenUtc : stored.UntilUtc, NextFromUtc = now, Timed = false, Pending = false };

        if (span.Timed)
        {
            return span;
        }

        /* While the end is awaited, NextFromUtc is the start of the failover, and its end is reported after that. */
        var newest = span.Pending ? now : span.NextFromUtc;

        try
        {
            var events = await RdsEventsReader.ReadAsync(rds, isCluster: true, clusterId, span.SeenUtc, now, cancellationToken);
            var failovers = events
                .Where(e => e.Kind == RdsEventKind.Failover && e.EventTimeUtc >= span.SeenUtc && e.EventTimeUtc <= newest)
                .Select(e => e.EventTimeUtc)
                .ToList();

            /* A failover reports its start and its end. No instance is the writer for sure between the two. */
            if (failovers.Count == 0)
            {
                return Waited(span);
            }

            var timed = failovers.Count > 1 || now - failovers.Max() > FailoverEventDelay;

            return span with
            {
                UntilUtc = stored.Next is null || stored.Next == writer ? failovers.Min() : span.UntilUtc,
                NextFromUtc = failovers.Max(),
                Timed = timed,
                Pending = !timed,
            };
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug("The time of the failover of {Cluster} could not be read: {Message}", clusterId, RdsControlPlaneUnavailableException.TextOf(ex));
            return Waited(span);
        }

        WriterSpan Waited(WriterSpan waiting) => waiting with { Pending = waiting.Pending && now - waiting.NextFromUtc <= FailoverEventDelay };
    }

    internal static async Task<WriterSpan?> GetWriterSpanAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RdsIntake, cancellationToken);
        await using var command = new NpgsqlCommand(
            "SELECT state_value FROM collect.collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3", connection);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(collectorName);
        command.Parameters.AddWithValue(WriterStateKey);

        return await command.ExecuteScalarAsync(cancellationToken) is string json
            ? System.Text.Json.JsonSerializer.Deserialize<WriterSpan>(json)
            : null;
    }

    internal static async Task<int> SaveWriterSpanAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, WriterSpan span, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RdsIntake, cancellationToken);
        await using var command = new NpgsqlCommand(
            "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1, $2, $3, $4, $5) "
            + "ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at",
            connection);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(collectorName);
        command.Parameters.AddWithValue(WriterStateKey);
        command.Parameters.AddWithValue(System.Text.Json.JsonSerializer.Serialize(span));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
        return await command.ExecuteNonQueryAsync(cancellationToken);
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
