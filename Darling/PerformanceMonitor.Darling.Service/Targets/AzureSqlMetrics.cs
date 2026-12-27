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
using System.Runtime.ExceptionServices;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Row = PerformanceMonitor.Collectors.PgInstanceMetricsCollector.Row;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The Azure Monitor figures of an Azure SQL logical server's databases or of a managed instance (#13243). One instance serves every
/// run, because it keeps which metrics each resource offers.
/// </summary>
internal sealed class AzureSqlMetrics
{
    /// <summary>A metric's stored unit, the factor from Azure's unit to it, and whether Azure's number is a total for each minute.</summary>
    internal sealed record Metric(string Name, string Unit, bool IsTotal = false, double Factor = 1);

    private const double BytesPerMegabyte = 1024.0 * 1024.0;

    /// <summary>How many databases one run reads. The next run continues after the last one.</summary>
    internal const int MaxDatabases = DarlingPgInstanceEventsReader.AzureSqlDatabasesPerRun;

    /// <summary>Azure's limit on the metric names of one request.</summary>
    private const int MaxNamesPerRequest = 20;

    private const int ParallelReads = 8;

    private static readonly TimeSpan OfferedFor = TimeSpan.FromHours(1);

    /// <summary>A minute's total can still grow until it is this old.</summary>
    private static readonly TimeSpan TotalSettles = TimeSpan.FromMinutes(2);

    internal static readonly IReadOnlyList<Metric> DatabaseMetrics =
    [
        new("cpu_percent", "percent"),
        new("physical_data_read_percent", "percent"),
        new("log_write_percent", "percent"),
        new("dtu_consumption_percent", "percent"),
        new("workers_percent", "percent"),
        new("sessions_percent", "percent"),
        new("storage_percent", "percent"),
        new("availability", "percent"),
        new("sessions_count", "count"),
        new("storage", "bytes"),
        new("allocated_data_storage", "bytes"),
        new("replication_lag_seconds", "seconds"),
        new("connection_successful", "count", IsTotal: true),
        new("connection_failed", "count", IsTotal: true),
        new("connection_failed_user_error", "count", IsTotal: true),
        new("blocked_by_firewall", "count", IsTotal: true),
    ];

    internal static readonly IReadOnlyList<Metric> ManagedInstanceMetrics =
    [
        new("avg_cpu_percent", "percent"),
        new("virtual_core_count", "count"),
        new("reserved_storage_mb", "bytes", Factor: BytesPerMegabyte),
        new("storage_space_used_mb", "bytes", Factor: BytesPerMegabyte),
        new("io_requests", "count"),
        new("io_bytes_read", "bytes"),
        new("io_bytes_written", "bytes"),
    ];

    private readonly ConcurrentDictionary<string, (DateTime ReadAt, IReadOnlySet<string> Names)> _offered = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>The last database that a run of each monitored server read, when the run could not read them all. After a start the first name is next.</summary>
    private readonly ConcurrentDictionary<int, string> _lastRead = new();

    /// <summary>The rows of the span, and a note when a database was left out or could not be read. Throws when nothing could be read.</summary>
    internal async Task<(List<Row> Rows, string? Note)> ReadAsync(
        AzureMonitorClient client, string token, string id, string sourceId, string? onlyDatabase, DateTime from, DateTime now, CancellationToken cancellationToken,
        int serverId)
    {
        if (AzureResourceSettings.IsManagedInstanceId(id))
        {
            return (await ReadOneAsync(client, token, id, sourceId, ManagedInstanceMetrics, from, now, cancellationToken), null);
        }

        List<string> databases = onlyDatabase is not null
            ? [onlyDatabase]
            : AzureSqlInstancesIngestor.DatabaseRows(await client.GetSqlDatabasesAsync(token, id, cancellationToken), now).Select(r => r.ItemId).ToList();
        var asked = databases;
        if (databases.Count > MaxDatabases)
        {
            /* By name and not by position, because a database can be added or dropped between two runs. The list is in this order. */
            var next = _lastRead.TryGetValue(serverId, out var last)
                ? databases.FindIndex(d => StringComparer.OrdinalIgnoreCase.Compare(d, last) > 0) : 0;
            asked = Enumerable.Range(Math.Max(next, 0), MaxDatabases).Select(i => databases[i % databases.Count]).ToList();
            _lastRead[serverId] = asked[^1];
        }

        using var slots = new SemaphoreSlim(ParallelReads);
        var answers = await Task.WhenAll(asked.Select(async database =>
        {
            await slots.WaitAsync(cancellationToken);
            try
            {
                return (Database: database, Rows: await ReadOneAsync(
                    client, token, id + "/databases/" + Uri.EscapeDataString(database), database, DatabaseMetrics, from, now, cancellationToken), Fault: (Exception?)null);
            }
            catch (Exception ex) when (ex is InvalidOperationException or AzureMonitorPreconditionException or AzureMonitorTimeoutException)
            {
                return (Database: database, Rows: new List<Row>(), Fault: ex);
            }
            finally
            {
                slots.Release();
            }
        }));

        var failed = answers.Where(a => a.Fault is not null).ToList();
        if (failed.Count > 0 && failed.Count == asked.Count)
        {
            ExceptionDispatchInfo.Throw(failed[0].Fault!);
        }

        var notes = new List<string>();
        if (failed.Count > 0)
        {
            notes.Add($"{failed.Count} of {asked.Count} databases could not be read, the first is {failed[0].Database}: {failed[0].Fault!.Message}");
        }

        if (databases.Count > asked.Count)
        {
            notes.Add($"the server has {databases.Count} databases, and this run read {asked.Count} of them. The next run continues with the next names");
        }

        return (answers.SelectMany(a => a.Rows).ToList(), notes.Count == 0 ? null : string.Join("; ", notes));
    }

    private async Task<List<Row>> ReadOneAsync(
        AzureMonitorClient client, string token, string id, string sourceId, IReadOnlyList<Metric> known, DateTime from, DateTime now, CancellationToken cancellationToken)
    {
        if (!_offered.TryGetValue(id, out var offered) || now - offered.ReadAt >= OfferedFor)
        {
            offered = (now, NamesIn(await client.GetMetricDefinitionsAsync(token, id, cancellationToken)));
            _offered[id] = offered;
        }

        var asked = known.Where(m => offered.Names.Contains(m.Name)).ToList();
        var rows = new List<Row>();
        foreach (var part in asked.Chunk(MaxNamesPerRequest))
        {
            try
            {
                rows.AddRange(Parse(await client.GetMetricsAsync(
                    token, id, string.Join(",", part.Select(m => m.Name)), from, now, cancellationToken,
                    aggregation: part.Any(m => m.IsTotal) ? "Average,Total" : "Average"), sourceId, part, now));
            }
            catch (InvalidOperationException)
            {
                /* A tier change alters what is offered, and Azure then refuses the whole request. */
                _offered.TryRemove(id, out _);
                throw;
            }
        }

        return rows;
    }

    /// <summary>The newest point of each average, and every settled minute of each total.</summary>
    internal static List<Row> Parse(string json, string sourceId, IReadOnlyList<Metric> metrics, DateTime now)
    {
        var byName = metrics.ToDictionary(m => m.Name, StringComparer.Ordinal);
        var points = AzureMonitorMetricsIngestor.PointsOf(json, name => byName.TryGetValue(name, out var m) && m.IsTotal ? "total" : "average")
            .ToLookup(p => p.Name, StringComparer.Ordinal);
        var rows = new List<Row>();
        foreach (var metric in metrics)
        {
            var usable = points[metric.Name]
                .Where(p => p.Minute <= (metric.IsTotal ? now - TotalSettles : now) && (metric.Unit != "percent" || p.Value <= 100))
                .OrderBy(p => p.Minute).ToList();
            rows.AddRange((metric.IsTotal ? usable : usable.TakeLast(1))
                .Select(p => new Row(p.Minute, sourceId, metric.Name, p.Value * metric.Factor, metric.Unit)));
        }

        return rows;
    }

    private static HashSet<string> NamesIn(string json)
    {
        try
        {
            using var document = JsonDocument.Parse(json);
            return document.RootElement.GetProperty("value").EnumerateArray()
                .Select(m => m.GetProperty("name").GetProperty("value").GetString()).OfType<string>().ToHashSet(StringComparer.Ordinal);
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException or KeyNotFoundException)
        {
            /* No inner exception: its text can hold a piece of the answer. */
            throw new InvalidOperationException("Azure Monitor sent an answer that is not a list of metric definitions. The next run retries.");
        }
    }
}
