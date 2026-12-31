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
using Amazon;
using Amazon.PI;
using Amazon.PI.Model;
using Amazon.RDS;
using Amazon.RDS.Model;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Instance CPU for Aurora and RDS Postgres targets from AWS Performance Insights (#2719), chosen over CloudWatch
/// (see <see cref="PgCpuUtilizationCollector"/>).
/// <para>The resume watermark is <c>MAX(sample_time)</c> read from the store each cycle: readings have no identity to dedup on, and an
/// in-memory watermark would reset on restart and re-store points.</para>
/// <para>One <see cref="GetResourceMetricsRequest"/> also fetches capacity headroom (on Serverless v2, CPU percent of current capacity
/// is not saturation, #3281) and host memory (#3691, <see cref="HostMemoryMetrics"/>, <see cref="WithCapacityFallbackAsync{T}"/>).</para>
/// </summary>
public sealed class RdsCpuIngestor
{
    /// <summary>How far back to ask Performance Insights when this server has no watermark yet.</summary>
    private static readonly TimeSpan LookbackWindow = TimeSpan.FromMinutes(15);

    /// <summary>The furthest back a run reads from an old watermark, whatever the schedule or however long the service was stopped.</summary>
    internal static readonly TimeSpan MaxReadWindow = PerformanceMonitor.Darling.Storage.DarlingPgCpuUtilizationReader.LongestCatchup;

    /// <summary>How far before the newest stored sample a read starts, so a minute that is published after a newer one is still stored (#13409).</summary>
    internal static readonly TimeSpan LateWindow = TimeSpan.FromMinutes(10);

    /// <summary>The run's note when the watermark is older than <see cref="MaxReadWindow"/>.</summary>
    internal const string ReadGapNote =
        "Performance Insights CPU was read for the last 24 hours only: the minutes between the last stored sample and that window "
        + "were not read";

    /// <summary>Percent of the capacity CURRENTLY ALLOCATED that is not idle. Real, and not a saturation
    /// signal on a serverless instance class — see <see cref="PgCpuUtilizationCollector"/>.</summary>
    private const string CpuMetric = "os.cpuUtilization.total.avg";

    /// <summary>Percent of the CONFIGURED ACU ceiling in use (#3281) — the capacity-headroom gauge every
    /// band reads, because 100% of it means the ceiling really is reached.</summary>
    private const string AcuUtilizationMetric = "os.general.acuUtilization.avg";

    /// <summary>ACU allocated at this minute — <see cref="AcuUtilizationMetric"/>'s numerator.</summary>
    private const string ServerlessCapacityMetric = "os.general.serverlessDatabaseCapacity.avg";

    /// <summary>The configured ACU ceiling — <see cref="AcuUtilizationMetric"/>'s denominator.</summary>
    private const string MaxConfiguredAcuMetric = "os.general.maxConfiguredAcu.avg";

    /* The five host-memory counters (#3691, V136), in KILOBYTES per Performance Insights' counter list —
       every os.memory.* name below is documented there with the unit "Kilobytes", which is why
       BuildSamples multiplies by 1,024 and the store's columns say _bytes. The names were taken
       from the published Aurora PostgreSQL counter list rather than guessed from the CPU metric's shape,
       for #3281's reason: an unknown name fails the whole call. */

    /// <summary>The host's total memory.</summary>
    private const string MemoryTotalMetric = "os.memory.total.avg";

    /// <summary>Unassigned memory.</summary>
    private const string MemoryFreeMetric = "os.memory.free.avg";

    /// <summary>The file-system cache — PostgreSQL's second buffer tier.</summary>
    private const string MemoryCachedMetric = "os.memory.cached.avg";

    /// <summary>I/O buffering ahead of the storage device.</summary>
    private const string MemoryBuffersMetric = "os.memory.buffers.avg";

    /// <summary>Assigned memory.</summary>
    private const string MemoryActiveMetric = "os.memory.active.avg";

    /// <summary>
    /// Every metric name asked for in one <c>GetResourceMetrics</c> call, covered by the <c>pi:GetResourceMetrics</c> grant.
    /// <para>The <c>os.general.</c> prefix is exact: an unknown name (such as <c>os.acuUtilization.avg</c>) fails the whole call and
    /// cycle.</para>
    /// <para>Internal so a test asserts every requested name is stored and the reverse. A dropped name leaves a column never
    /// populated.</para>
    /// </summary>
    internal static readonly IReadOnlyList<string> RequestedMetrics = new[]
    {
        CpuMetric,
        AcuUtilizationMetric,
        ServerlessCapacityMetric,
        MaxConfiguredAcuMetric,
    };

    /// <summary>
    /// The host-memory names (#3691), stored by the six <c>memory_*_bytes</c> / <c>configured_memory_bytes</c> columns. A list of their own
    /// because the fallback ladder retries without them first (<see cref="WithCapacityFallbackAsync{T}"/>), so a rejected memory name costs the
    /// memory columns and nothing the CPU table had. Internal so a test holds every name to a stored column and the reverse.
    /// </summary>
    internal static readonly IReadOnlyList<string> HostMemoryMetrics = new[]
    {
        MemoryTotalMetric,
        MemoryFreeMetric,
        MemoryCachedMetric,
        MemoryBuffersMetric,
        MemoryActiveMetric,
    };

    /// <summary>Every name asked for on the first attempt: the CPU and capacity four, then the memory five.
    /// One <c>GetResourceMetrics</c> call, nine metric queries, the same IAM grant.</summary>
    internal static readonly IReadOnlyList<string> AllMetrics =
        RequestedMetrics.Concat(HostMemoryMetrics).ToArray();

    /// <summary>
    /// What is asked for when Performance Insights rejects the request shape: the CPU metric alone, which every instance class this ingestor
    /// reaches publishes. See <see cref="WithCapacityFallbackAsync{T}"/>.
    /// </summary>
    internal static readonly IReadOnlyList<string> CpuOnlyMetrics = new[] { CpuMetric };

    /// <summary>
    /// When Performance Insights rejects the request shape, retries down a ladder: <see cref="AllMetrics"/>, then
    /// <see cref="RequestedMetrics"/> (#3691, so a rejected memory name keeps the capacity series), then <see cref="CpuOnlyMetrics"/>.
    /// <para>Capacity metrics may not apply to provisioned RDS and Aurora, which arrive here too: losing those columns is acceptable,
    /// losing <c>cpu_percent</c> is not.</para>
    /// <para>Keyed on the exception type, as PI's message does not name the metric. Only <see cref="InvalidArgumentException"/>:
    /// authorization and transient errors reach the runner's classification unchanged, with no second call.</para>
    /// </summary>
    internal static async Task<T> WithCapacityFallbackAsync<T>(
        Func<IReadOnlyList<string>, Task<T>> request)
    {
        ArgumentNullException.ThrowIfNull(request);

        try
        {
            return await request(AllMetrics);
        }
        catch (InvalidArgumentException)
        {
            /* The memory names cost nothing the CPU table had — see the type doc: this step IS the pre-V136
               request, so a target that rejects os.memory.* behaves exactly as it did before. */
        }

        try
        {
            return await request(RequestedMetrics);
        }
        catch (InvalidArgumentException)
        {
            return await request(CpuOnlyMetrics);
        }
    }

    private readonly NpgsqlDataSource _postgres;
    private readonly Func<string, AwsRoleKey?, IAmazonRDS> _rdsClientFactory;
    private readonly Func<string, AwsRoleKey?, IAmazonPI> _piClientFactory;
    private readonly ILogger? _logger;
    private readonly RdsEndpointVerifier _verifier;

    /// <summary>
    /// #9522: the writer and the <c>DbiResourceId</c> this ingestor shares with the runner's log readers, or null
    /// for an ingestor that resolves both on every run (one built on its own, as a test builds one).
    /// </summary>
    private readonly RdsLookupCache? _lookups;

    /// <summary>
    /// The tick source for the store time this ingestor reports on <see cref="RdsIngestOutcome.StoreMs"/> (#9523): null
    /// is the process stopwatch. A test sets it so a duration is a stated number. Nothing in the service sets it.
    /// </summary>
    internal Func<long>? StoreClock { get; init; }

    public RdsCpuIngestor(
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
        _lookups = lookups;
        _verifier = verifier ?? new RdsEndpointVerifier();
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _rdsClientFactory = roleRdsClientFactory ?? AwsRoleClients.Rds(rdsClientFactory, roles);
        _piClientFactory = rolePiClientFactory ?? AwsRoleClients.Pi(piClientFactory, roles);
        _logger = logger;
    }

    /// <param name="host">The target's connection host. A non-RDS host means Performance Insights was never queried (self-hosted PostgreSQL has
    /// no CPU route, see <see cref="PgCpuUtilizationCollector"/>), and the outcome says so rather than reporting an empty sample window (#3017).</param>
    /// <returns>Rows stored and whether Performance Insights was reached at all. The dispatch is unconditional, so every cycle of every
    /// self-hosted PostgreSQL target lands here and no-ops, which is also the host-memory series' "no row" arm (#3691).</returns>
    public async Task<RdsIngestOutcome> IngestAsync(
        int serverId,
        string storageName,
        string host,
        string? loginConnectionString = null,
        AwsRoleKey? role = null,
        RdsStorePhase? store = null,
        CancellationToken cancellationToken = default)
    {
        var endpoint = RdsEndpoint.TryParse(host);

        if (endpoint is null)
        {
            /* #3017: NOT_REACHED, not zero rows. No AWS call has been made at this point — nothing is known
               about this instance's CPU, which is a different fact from PI answering with no samples, and
               the runner's note now says which one it was. This branch is reached on every cycle of every
               self-hosted PostgreSQL target, because the dispatch above it is unconditional. */
            return RdsIngestOutcome.NotReached;
        }

        var parsed = endpoint.Value;

        if (parsed.Kind is RdsEndpointKind.ClusterReader or RdsEndpointKind.ClusterCustom)
        {
            /* Same refusal as RdsLogSource, for the same reason: a round-robin endpoint does not resolve to
               one stable instance between calls, so CPU readings pulled through it would be attributed to
               whichever replica happened to answer this cycle — not a coherent series for any one instance. */
            throw new InvalidOperationException(
                $"'{host}' is an Aurora {(parsed.Kind == RdsEndpointKind.ClusterReader ? "reader" : "custom")} "
                + "endpoint, which does not resolve to a stable instance. It moves between replicas call to "
                + "call. Point the target at the cluster writer endpoint or at a specific instance so CPU "
                + "readings belong to a server that can be named.");
        }

        List<PgCpuUtilizationCollector.Row> samples;
        string? gapNote;
        RdsWaitInsightsIngestor.WriterSpan? followed = null;

        /* #9523: the watermark read and the COPY are this cycle's store time. The AWS calls around them are not. */
        store ??= new RdsStorePhase(StoreClock);

        /* #11778: what this run's DescribeDBInstances said about Performance Insights, read by both catches below. */
        var described = new DescribedPerformanceInsights();

        try
        {
            /* #5452: a server with its own role reads under it from here on, host check included; a server with no role
               gets the process credentials exactly as before. */
            using var rds = _rdsClientFactory(parsed.Region, role);

            /* The host must be the endpoint AWS reports for the id parsed from it before any RDS or Performance
               Insights read is made. */
            await _verifier.EnsureAsync(
                rds, parsed, host, serverId, cancellationToken, loginConnectionString, AwsRoleKey.ScopeOf(role));

            var isCluster = parsed.Kind == RdsEndpointKind.ClusterWriter;

            /* #9522: the writer is the one the log readers of this cycle resolved, when they share a cache, and the
               resource id is asked for once an hour rather than once a run: AWS never changes it for an instance. */
            var instanceId = !isCluster
                ? parsed.Identifier
                : _lookups is null
                    ? await ResolveWriterAsync(rds, parsed.Identifier, cancellationToken)
                    : await _lookups.WriterAsync(
                        role, parsed.Region, parsed.Identifier,
                        () => ResolveWriterAsync(rds, parsed.Identifier, cancellationToken), cancellationToken);

            try
            {
                (samples, gapNote, followed) = await ReadInstanceSamplesAsync(
                    rds, role, parsed.Region, isCluster ? parsed.Identifier : null, instanceId, serverId, storageName, store, described, cancellationToken);
            }
            catch (Exception ex) when (_lookups is not null && ex is not (OperationCanceledException or NpgsqlException))
            {
                /* #11768: Performance Insights is off on the instance. The answer is clean and names the instance
                   correctly, so the writer and what the log readers share for it stay held. Only the resource id is
                   dropped: the next run asks DescribeDBInstances again, skips the Performance Insights call while it
                   still reports the instance off, and reads CPU on the first run after it is turned on. #11778: an answer that
                   follows a describe which said Performance Insights is ON is not that state, whatever its message looks like
                   (a KMS key, a cross-account resource), so it takes the #9522 arm below and keeps its AWS text. */
                if (ex is PerformanceInsightsOffException
                    || (PerformanceInsightsOffException.IsOffAnswer(ex) && described.Enabled != true))
                {
                    _lookups.ForgetResourceId(role, parsed.Region, instanceId);
                    throw;
                }

                /* #9522: a call addressed to this instance failed, so the writer that named it and its resource id
                   are dropped, and the next run resolves both again. A failover that removes or renames the old
                   writer costs one failed run, the same as a run that resolves both itself. A failed watermark
                   read (an NpgsqlException) says nothing about the instance, so it drops nothing. */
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
            /* Propagated UNWRAPPED so DarlingWorker records the PERMISSIONS outcome with this message, not the IAM
               text the wrapped type carries. */
            throw;
        }
        catch (Exception ex) when (AwsRoleAssumeException.Find(ex) is { } assume)
        {
            /* #5452: the server's AWS role could not be used. Propagated as the role exception itself, not wrapped in the
               unavailable type: DarlingWorker's role arm records its message (PERMISSIONS for a configuration refusal,
               ERROR for the rest), and the wrapper's text scan for an authorization refusal must not reclassify it. */
            throw assume;
        }
        catch (PerformanceInsightsOffException)
        {
            /* #11768: DescribeDBInstances reported Performance Insights off, so the call was skipped. Propagated as it is, and
               logged by the worker once per state and not here on every cycle. */
            throw;
        }
        catch (Exception ex) when (PerformanceInsightsOffException.IsOffAnswer(ex) && described.Enabled != true)
        {
            /* #11768: Performance Insights answered NotAuthorizedException with a message that is no IAM refusal: the instance
               has it turned off. A named setup state for the worker to record, not a failure, so no per-cycle warning. An IAM
               refusal and every other fault do not match and take the arm below, as they always did. #11778: so does an
               answer after a describe in this run that reported Performance Insights on, which keeps the AWS text. */
            throw new PerformanceInsightsOffException(ex);
        }
        catch (Exception ex) when (ex is not (OperationCanceledException or NpgsqlException))
        {
            /* #2633's fix, shared shape: rethrown so the runner degrades an authorization refusal to
               PERMISSIONS, naming which kind of nothing was found, instead of a SUCCESS row claiming CPU was
               read and simply had nothing new — the same trap #2633 fixed for the log-download route. */
            _logger?.LogWarning(
                "PI/RDS CPU metrics unavailable for {Server}: {Message} — CPU capture is skipped for this "
                + "target this cycle; every other collector is unaffected.",
                storageName, RdsControlPlaneUnavailableException.TextOf(ex));

            throw new PiMetricsUnavailableException(
                RdsControlPlaneUnavailableException.TextOf(ex), RdsLogUnavailableException.IsAuthorizationRefusal(ex), ex);
        }

        async Task SaveFollowedAsync()
        {
            if (followed is not null)
            {
                await store.TimeAsync(() => RdsWaitInsightsIngestor.SaveWriterSpanAsync(
                    _postgres, serverId, PgCpuUtilizationCollector.Instance.Name, followed, cancellationToken));
            }
        }

        if (samples.Count == 0)
        {
            await SaveFollowedAsync();

            /* READ, and it held nothing new. PI answered — the caller's "no new Performance Insights CPU
               samples this cycle" is a true statement here, which is exactly why the not-reached branch
               above must not share it. */
            return RdsIngestOutcome.Read(0) with { StoreMs = store.ElapsedMs, ReadGapNote = gapNote };
        }

        var written = await store.TimeAsync(() => WriteAsync(serverId, storageName, samples, cancellationToken));
        /* After the write: a run whose write failed reads the old writer's minutes again. */
        await SaveFollowedAsync();

        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs, ReadGapNote = gapNote };
    }

    /// <summary>
    /// One stored row per minute with a CPU sample, with that minute's capacity and memory metrics attached (#3281). Keyed by metric
    /// name, as the data points of the <c>MetricList</c> entries carry none.
    /// <para>The row's identity is the CPU sample: a capacity-only row would advance the <c>MAX(sample_time)</c> watermark past a CPU point
    /// arriving later. A missing capacity sample stays NULL, which bands Unknown, never Healthy.</para>
    /// <para>PI memory is kilobytes (possibly fractional), stored as bytes. ACU to bytes uses the same capacity sample as
    /// <c>serverless_capacity_acu</c>, so the two agree, and is NULL for a provisioned class.</para>
    /// </summary>
    internal static List<PgCpuUtilizationCollector.Row> BuildSamples(
        IEnumerable<MetricKeyDataPoints>? metricList, DateTime? watermark, IReadOnlySet<DateTime>? stored = null)
    {
        /* PI returns a data point with a null Value for a period it has no sample for. IndexByMetric records
           nothing for it, so the column stays NULL — never a 0, which for a capacity ratio would read as
           measured headroom. */
        var byMetric = IndexByMetric(metricList);

        if (!byMetric.TryGetValue(CpuMetric, out var cpu))
        {
            return [];
        }

        return cpu
            .Where(p => !watermark.HasValue || p.Key > watermark.Value || (stored is not null && !stored.Contains(p.Key)))
            .OrderBy(p => p.Key)
            .Select(p => new PgCpuUtilizationCollector.Row(
                DateTime.SpecifyKind(p.Key, DateTimeKind.Utc),
                p.Value,
                ValueAt(byMetric, AcuUtilizationMetric, p.Key),
                ValueAt(byMetric, ServerlessCapacityMetric, p.Key),
                ValueAt(byMetric, MaxConfiguredAcuMetric, p.Key),
                KilobytesToBytes(ValueAt(byMetric, MemoryTotalMetric, p.Key)),
                KilobytesToBytes(ValueAt(byMetric, MemoryFreeMetric, p.Key)),
                KilobytesToBytes(ValueAt(byMetric, MemoryCachedMetric, p.Key)),
                KilobytesToBytes(ValueAt(byMetric, MemoryBuffersMetric, p.Key)),
                KilobytesToBytes(ValueAt(byMetric, MemoryActiveMetric, p.Key)),
                AcuToBytes(ValueAt(byMetric, ServerlessCapacityMetric, p.Key))))
            .ToList();
    }

    /// <summary>One metric's value at one minute, or null where PI had no sample for that pairing. Null
    /// rather than 0 for <see cref="BuildSamples"/>'s reason.</summary>
    private static double? ValueAt(
        Dictionary<string, Dictionary<DateTime, double>> byMetric, string metric, DateTime timestamp) =>
        byMetric.TryGetValue(metric, out var points) && points.TryGetValue(timestamp, out var value)
            ? value
            : null;

    /// <summary>PI's kilobyte counter as whole bytes; null stays null.</summary>
    internal static long? KilobytesToBytes(double? kilobytes) =>
        kilobytes.HasValue ? (long)Math.Round(kilobytes.Value * 1024d) : null;

    /// <summary>The Serverless v2 capacity sample as the bytes it entitles the instance to; null stays null.
    /// A fractional ACU (the capacity metric is a minute's average) rounds to whole bytes.</summary>
    internal static long? AcuToBytes(double? acu) =>
        acu.HasValue ? (long)Math.Round(acu.Value * PgCpuUtilizationCollector.BytesPerAcu) : null;

    /// <summary>The response keyed by metric name, then by minute — <see cref="BuildSamples"/>'s walk, hoisted
    /// so the null-value rule is stated once: a data point PI returned with a
    /// null value is not recorded, so the column stays NULL rather than becoming 0.</summary>
    private static Dictionary<string, Dictionary<DateTime, double>> IndexByMetric(
        IEnumerable<MetricKeyDataPoints>? metricList)
    {
        var byMetric = new Dictionary<string, Dictionary<DateTime, double>>(StringComparer.Ordinal);

        foreach (var metric in metricList ?? [])
        {
            var name = metric?.Key?.Metric;

            if (name is null)
            {
                continue;
            }

            if (!byMetric.TryGetValue(name, out var points))
            {
                points = new Dictionary<DateTime, double>();
                byMetric[name] = points;
            }

            foreach (var point in metric!.DataPoints ?? [])
            {
                if (point.Timestamp.HasValue && point.Value.HasValue)
                {
                    points[point.Timestamp.Value] = point.Value.Value;
                }
            }
        }

        return byMetric;
    }

    /// <summary>
    /// The Performance Insights read of one instance: its resource id, the watermark, then the samples since
    /// <see cref="LateWindow"/> before it that are not stored. The caller drops what is held for the instance when this throws (#9522).
    /// <para>For a cluster (<paramref name="clusterId"/>) the minutes before a failover come from the old writer, and the new one is never
    /// read for a time before it was the writer (#13408). The caller stores the returned span once the samples are written.</para>
    /// </summary>
    private async Task<(List<PgCpuUtilizationCollector.Row> Samples, string? GapNote, RdsWaitInsightsIngestor.WriterSpan? Followed)> ReadInstanceSamplesAsync(
        IAmazonRDS rds, AwsRoleKey? role, string region, string? clusterId, string instanceId, int serverId, string storageName,
        RdsStorePhase store, DescribedPerformanceInsights described, CancellationToken cancellationToken)
    {
        Task<string> ResourceIdAsync(string id, DescribedPerformanceInsights state) => _lookups is null
            ? ResolveDbiResourceIdAsync(rds, id, state, cancellationToken)
            : _lookups.ResourceIdAsync(
                role, region, id, () => ResolveDbiResourceIdAsync(rds, id, state, cancellationToken), cancellationToken);

        var dbiResourceId = await ResourceIdAsync(instanceId, described);

        var watermark = await store.TimeAsync(() => GetWatermarkAsync(serverId, cancellationToken));
        var now = DateTime.UtcNow;
        var startTime = watermark is not { } last
            ? now - LookbackWindow
            : last - LateWindow > now - MaxReadWindow ? last - LateWindow : now - MaxReadWindow;
        var storedMinutes = watermark is null ? null : await store.TimeAsync(() => GetStoredMinutesAsync(serverId, startTime, cancellationToken));
        var gapNote = watermark.HasValue && watermark.Value <= now - MaxReadWindow ? ReadGapNote : null;

        using var pi = _piClientFactory(region, role);

        if (clusterId is null)
        {
            return (BuildSamples(await ReadMetricsAsync(pi, dbiResourceId, startTime, now, cancellationToken), watermark, storedMinutes), gapNote, null);
        }

        var storedSpan = await store.TimeAsync(() => RdsWaitInsightsIngestor.GetWriterSpanAsync(
            _postgres, serverId, PgCpuUtilizationCollector.Instance.Name, cancellationToken));
        var span = await RdsWaitInsightsIngestor.FollowWriterAsync(
            rds, clusterId, instanceId, storedSpan, now, _lookups is not null, _logger, cancellationToken);
        var samples = new List<PgCpuUtilizationCollector.Row>();

        async Task ReadOwnedAsync(RdsWaitInsightsIngestor.OwnedTime owned)
        {
            var from = startTime > owned.FromUtc ? startTime : owned.FromUtc;

            if (from < owned.UntilUtc)
            {
                var resourceId = await ResourceIdAsync(owned.Writer, new DescribedPerformanceInsights());
                var read = await ReadMetricsAsync(pi, resourceId, from, owned.UntilUtc, cancellationToken);
                samples.AddRange(BuildSamples(read, watermark, storedMinutes)
                    .Where(row => row.SampleTime >= owned.FromUtc && row.SampleTime < owned.UntilUtc));
            }
        }

        /* The last minutes of an earlier writer can be published after the failover was read. */
        var earlier = new List<RdsWaitInsightsIngestor.OwnedTime>();

        foreach (var owned in (span.Earlier ?? []).Where(owned => owned.UntilUtc > startTime))
        {
            try
            {
                await ReadOwnedAsync(owned);
                earlier.Add(owned);
            }
            catch (Exception ex) when (ex is not OperationCanceledException && !RdsWaitInsightsIngestor.IsPassing(ex))
            {
                _logger?.LogDebug(
                    "The last CPU minutes of {Instance}, an earlier writer of {Server}, could not be read: {Message}",
                    owned.Writer, storageName, RdsControlPlaneUnavailableException.TextOf(ex));
            }
        }

        span = span with { Earlier = earlier };

        if (span.Next is { } next)
        {
            var old = new RdsWaitInsightsIngestor.OwnedTime(span.Writer, span.FromUtc, span.UntilUtc);
            var oldAnswered = false;
            var ownedStart = startTime > old.FromUtc ? startTime : old.FromUtc;
            var unreadStart = watermark > ownedStart ? watermark.Value : ownedStart;
            var unreadFrom = span.UntilUtc > unreadStart ? span.UntilUtc : unreadStart;

            try
            {
                await ReadOwnedAsync(old);
                oldAnswered = true;
            }
            catch (Exception ex) when (ex is not OperationCanceledException && !RdsWaitInsightsIngestor.IsPassing(ex))
            {
                _logger?.LogWarning(
                    "Performance Insights CPU of {Instance}, the writer of {Server} before the failover, could not be read: {Message}",
                    span.Writer, storageName, RdsControlPlaneUnavailableException.TextOf(ex));
                unreadFrom = unreadStart;
            }

            if (span.Pending)
            {
                /* The start of the new writer's time is not known yet, so a later run reads it. */
                return (samples, gapNote, span);
            }

            if (span.NextFromUtc > unreadFrom)
            {
                var failoverGap = RdsWaitInsightsIngestor.FailoverGapNote("CPU", span.Writer, next, unreadFrom, span.NextFromUtc);
                gapNote = gapNote is null ? failoverGap : gapNote + ". " + failoverGap;
            }

            if (oldAnswered)
            {
                earlier.Add(old);
            }

            span = new RdsWaitInsightsIngestor.WriterSpan(next, span.NextFromUtc, now, Earlier: earlier);
        }

        var ownedFrom = startTime > span.FromUtc ? startTime : span.FromUtc;

        if (ownedFrom < now)
        {
            var own = await ReadMetricsAsync(pi, dbiResourceId, ownedFrom, now, cancellationToken);
            samples.AddRange(BuildSamples(own, watermark, storedMinutes).Where(row => row.SampleTime >= span.FromUtc));
        }

        return (samples, gapNote, span);
    }

    /// <summary>Every page of the CPU, capacity and memory metrics of one instance, one point a minute.</summary>
    private static Task<List<MetricKeyDataPoints>> ReadMetricsAsync(
        IAmazonPI pi, string dbiResourceId, DateTime startTime, DateTime endTime, CancellationToken cancellationToken)
    {
        /* All nine names in one call — see RequestedMetrics for why that is the whole cost of #3281's
           fix, HostMemoryMetrics for V136's five, and for why neither prefix can be paraphrased —
           degrading first to the pre-V136 four and then to the CPU metric alone if the service rejects
           the shape, per WithCapacityFallbackAsync. */
        return WithCapacityFallbackAsync(async metrics =>
        {
            /* A long window comes back in pages. */
            var all = new List<MetricKeyDataPoints>();
            string? nextToken = null;

            do
            {
                var page = await pi.GetResourceMetricsAsync(
                    new GetResourceMetricsRequest
                    {
                        ServiceType = ServiceType.RDS,
                        Identifier = dbiResourceId,
                        MetricQueries = metrics
                            .Select(metric => new Amazon.PI.Model.MetricQuery { Metric = metric })
                            .ToList(),
                        StartTime = startTime,
                        EndTime = endTime,
                        PeriodInSeconds = 60,
                        NextToken = nextToken,
                    },
                    cancellationToken);

                all.AddRange(page.MetricList ?? []);
                nextToken = page.NextToken;
            }
            while (!string.IsNullOrEmpty(nextToken));

            return all;
        });
    }

    /// <summary>Identical resolution to <see cref="RdsLogSource"/>'s own, kept as a separate copy because each RDS-API ingestor owns its AWS
    /// calls end to end (see <see cref="RdsDeadlockIngestor"/> on why it holds its own <see cref="RdsLogSource"/>). That includes the null
    /// tests: an omitted response collection arrives as null, and LINQ over one raises an ArgumentNullException naming only "source", so each
    /// null goes into the message describing its own branch.</summary>
    internal static async Task<string> ResolveWriterAsync(
        IAmazonRDS client, string clusterId, CancellationToken cancellationToken)
    {
        var clusters = await client.DescribeDBClustersAsync(
            new DescribeDBClustersRequest { DBClusterIdentifier = clusterId }, cancellationToken);

        var cluster = clusters.DBClusters?.FirstOrDefault()
            ?? throw new InvalidOperationException(
                $"Aurora cluster '{clusterId}' was not found: DescribeDBClusters returned no cluster for it.");

        var writer = cluster.DBClusterMembers?.FirstOrDefault(m => m.IsClusterWriter == true)
            ?? throw new InvalidOperationException(
                $"Aurora cluster '{clusterId}' reports no writer among its members. That is a real state "
                + "during a failover, so this is worth retrying rather than treating as a configuration "
                + "error.");

        return writer.DBInstanceIdentifier;
    }

    /// <summary>
    /// Performance Insights identifies an instance by its <c>DbiResourceId</c> (a stable, opaque id), not the <c>DBInstanceIdentifier</c> RDS log
    /// capture uses, so this needs a second API call.
    /// </summary>
    internal static async Task<string> ResolveDbiResourceIdAsync(
        IAmazonRDS client, string instanceId, DescribedPerformanceInsights described, CancellationToken cancellationToken)
    {
        var instances = await client.DescribeDBInstancesAsync(
            new DescribeDBInstancesRequest { DBInstanceIdentifier = instanceId }, cancellationToken);

        var instance = instances.DBInstances?.FirstOrDefault()
            ?? throw new InvalidOperationException(
                $"RDS/Aurora instance '{instanceId}' was not found: DescribeDBInstances returned no "
                + "instance for it.");

        described.Enabled = instance.PerformanceInsightsEnabled;

        /* #11768: the answer that names the resource id also says whether Performance Insights is on. Only a reported FALSE
           stands the run down: a missing field is not a claim that it is off, and the call below decides. Raised here, inside
           the resolution, so an instance that reports it off is never held in the shared cache and the next run asks again. */
        if (instance.PerformanceInsightsEnabled == false)
        {
            throw new PerformanceInsightsOffException();
        }

        return instance.DbiResourceId
            ?? throw new InvalidOperationException($"RDS/Aurora instance '{instanceId}' reports no DbiResourceId.");
    }

    /// <summary>
    /// #11778: the <c>PerformanceInsightsEnabled</c> value this run's <c>DescribeDBInstances</c> reported. Null when no describe ran (the id
    /// came from the shared cache) or the field was absent. Only an explicit true keeps a later NotAuthorizedException from being read as
    /// Performance Insights off.
    /// </summary>
    internal sealed class DescribedPerformanceInsights
    {
        public bool? Enabled { get; set; }
    }

    /// <summary>The sample times stored since the start of a read.</summary>
    private async Task<HashSet<DateTime>> GetStoredMinutesAsync(int serverId, DateTime since, CancellationToken cancellationToken)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.RdsIntake, cancellationToken);
        await using var command = new NpgsqlCommand(
            "SELECT sample_time FROM collect.pg_cpu_utilization WHERE server_id = $1 AND sample_time >= $2 AND collection_time >= $2", connection);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);
        /* A whole minute earlier: the service can answer with the minute that the read starts in. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(since.AddMinutes(-1), DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var minutes = new HashSet<DateTime>();

        while (await reader.ReadAsync(cancellationToken))
        {
            minutes.Add(reader.GetDateTime(0));
        }

        return minutes;
    }

    private async Task<DateTime?> GetWatermarkAsync(int serverId, CancellationToken cancellationToken)
    {
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.RdsIntake, cancellationToken);
        await using var command = new NpgsqlCommand(
            "SELECT MAX(sample_time) FROM collect.pg_cpu_utilization WHERE server_id = $1", connection);
        command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
        command.Parameters.AddWithValue(serverId);

        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is DateTime dt ? DateTime.SpecifyKind(dt, DateTimeKind.Utc) : null;
    }

    /// <summary>
    /// The same binary COPY the collector runner uses, driven by the collector's own definition, through the
    /// write the RDS ingestors share (<see cref="RdsCopyWriter"/>).
    /// </summary>
    private Task<int> WriteAsync(
        int serverId,
        string storageName,
        IReadOnlyList<PgCpuUtilizationCollector.Row> samples,
        CancellationToken cancellationToken)
    {
        return RdsCopyWriter.WriteAsync(
            PgCpuUtilizationCollector.Instance,
            _postgres,
            _logger,
            serverId,
            storageName,
            samples,
            "CPU reading(s)",
            "Performance Insights",
            cancellationToken);
    }
}
