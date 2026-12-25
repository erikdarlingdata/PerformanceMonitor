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
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Google.Apis.Auth.OAuth2;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Storage, IOPS, connection, memory and replication lag figures of a Cloud SQL or AlloyDB instance from Google Cloud Monitoring into
/// <c>collect.pg_instance_metrics</c> (#13213), or <c>collect.instance_cloud_metrics</c> for a SQL Server. Each run stores the newest point of each, under the name the Azure twin uses where both have it.
/// A figure that Google has no point for, such as a lag without a replica, has no row.
/// </summary>
internal sealed class GoogleMonitorMetricsIngestor
{
    private const string Sql = "cloudsql.googleapis.com/database/";
    private const string Alloy = "alloydb.googleapis.com/";

    private readonly NpgsqlDataSource _postgres;
    private readonly HttpClient _http;
    private readonly Func<Task<ITokenAccess>> _credential;
    private readonly ILogger? _logger;

    /// <summary>The clock, replaced by a test. Nothing in the service sets it.</summary>
    internal Func<DateTime> UtcNow { get; init; } = () => DateTime.UtcNow;

    public GoogleMonitorMetricsIngestor(NpgsqlDataSource postgres, HttpClient http, Func<Task<ITokenAccess>> credential, ILogger? logger = null)
    {
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _http = http ?? throw new ArgumentNullException(nameof(http));
        _credential = credential ?? throw new ArgumentNullException(nameof(credential));
        _logger = logger;
    }

    public async Task<RdsIngestOutcome> IngestAsync(
        int serverId, string storageName, string? resourceName, bool isAlloyDb, CancellationToken cancellationToken,
        CollectorDefinitionBase<PgInstanceMetricsCollector.Row>? into = null)
    {
        into ??= PgInstanceMetricsCollector.Instance;
        if (GoogleCloudClient.Recheck(resourceName, isAlloyDb) is { } refusal)
        {
            throw new GoogleCloudPreconditionException(refusal);
        }

        var name = GoogleResourceSettings.Parse(resourceName)!;
        var now = UtcNow();
        /* A rate covers whole minutes counted back from the end asked for, and Google's points end on the minute. */
        var wholeMinute = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Utc);
        var client = new GoogleCloudClient(_http, _credential, GoogleCloudClient.RequestTimeout);
        var token = await client.GetTokenAsync(cancellationToken);
        var rows = new List<PgInstanceMetricsCollector.Row>();

        /* Points by time. A metric split by a label, such as connections by database, is summed over its series,
           and the lag, which has a series for each replica instance, takes the largest. A negative value means "none". */
        async Task<SortedDictionary<DateTime, double>> ReadAsync(string metric, bool ofCluster = false, bool perSecond = false, bool largest = false)
        {
            var until = perSecond ? wholeMinute : now;
            var series = await client.GetSeriesAsync(token, name.Project, GoogleCloudClient.FilterOf(name, metric, ofCluster),
                until - AzureMonitorMetricsIngestor.ReadWindow, until, cancellationToken, perSecond);
            var byTime = new SortedDictionary<DateTime, double>();
            foreach (var point in series.SelectMany(points => points).Where(p => p.Value >= 0))
            {
                var before = byTime.GetValueOrDefault(point.Time);
                byTime[point.Time] = largest ? Math.Max(before, point.Value) : before + point.Value;
            }

            return byTime;
        }

        void Add(string metricName, string unit, SortedDictionary<DateTime, double> points)
        {
            if (points.Count > 0)
            {
                var (time, value) = points.Last();
                rows.Add(new PgInstanceMetricsCollector.Row(time, name.Instance, metricName, unit == "percent" ? Percent(value) : value, unit));
            }
        }

        if (isAlloyDb)
        {
            Add("memory_available", "bytes", await ReadAsync(Alloy + "instance/memory/min_available_memory"));
            Add("cluster_storage_used", "bytes", await ReadAsync(Alloy + "cluster/storage/usage", ofCluster: true));
            Add("active_connections", "count", await ReadAsync(Alloy + "instance/postgres/total_connections"));
            Add("connections_limit", "count", await ReadAsync(Alloy + "instance/postgres/connections_limit"));
            Add("replication_lag_maximum", "milliseconds", await ReadAsync(Alloy + "instance/postgres/replication/maximum_lag", largest: true));
        }
        else
        {
            var used = await ReadAsync(Sql + "disk/bytes_used");
            var quota = await ReadAsync(Sql + "disk/quota");
            Add("storage_used", "bytes", used);
            Add("storage_free", "bytes", new SortedDictionary<DateTime, double>(
                quota.Where(q => used.ContainsKey(q.Key)).ToDictionary(q => q.Key, q => Math.Max(0, q.Value - used[q.Key]))));
            Add("storage_percent", "percent", await ReadAsync(Sql + "disk/utilization"));
            Add("read_iops", "count", await ReadAsync(Sql + "disk/read_ops_count", perSecond: true));
            Add("write_iops", "count", await ReadAsync(Sql + "disk/write_ops_count", perSecond: true));
            if (into.TargetEngine == CollectorTargetEngine.SqlServer)
            {
                Add("memory_percent", "percent", await ReadAsync(Sql + "memory/utilization"));
                Add("memory_quota", "bytes", await ReadAsync(Sql + "memory/quota"));
                Add("read_throughput", "bytes_per_second", await ReadAsync(Sql + "disk/read_bytes_count", perSecond: true));
                Add("write_throughput", "bytes_per_second", await ReadAsync(Sql + "disk/write_bytes_count", perSecond: true));
            }
            else
            {
                Add("active_connections", "count", await ReadAsync(Sql + "postgresql/num_backends"));
            }

            Add("physical_replication_delay_in_seconds", "seconds", await ReadAsync(Sql + "replication/replica_lag"));
        }

        var store = new RdsStorePhase(null);
        var stored = await store.TimeAsync(() => RdsInstanceMetricsIngestor.GetNewestStoredAsync(_postgres, into, serverId, cancellationToken));
        rows.RemoveAll(r => stored.TryGetValue((r.SourceId, r.MetricName), out var at) && r.MetricTime <= at);
        if (rows.Count == 0)
        {
            return RdsIngestOutcome.Read(0) with { StoreMs = store.ElapsedMs };
        }

        var written = await store.TimeAsync(() => RdsCopyWriter.WriteAsync(
            into, _postgres, _logger, serverId, storageName, rows, "instance signal(s)", "Google Cloud Monitoring", cancellationToken));
        return RdsIngestOutcome.Read(written) with { StoreMs = store.ElapsedMs };
    }

    /// <summary>Google's 0 to 1 share as a percent. A small Cloud SQL machine can burst over its share, which reads as 100.</summary>
    internal static double Percent(double share) => Math.Min(100, share * 100);
}
