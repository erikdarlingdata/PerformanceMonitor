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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #12770: computes each PostgreSQL server's capacity forecast once per UTC day and stores it in <c>collect.capacity_forecast</c>, so the
/// daily report reads rows instead of computing. One server at a time. A failed server is retried with backoff, and only it.
/// Runs whether or not analysis or a web or MCP host is on, and idles while the service is paused.
/// </summary>
public sealed class PgCapacityForecastPass
{
    internal static readonly TimeSpan StartDelay = TimeSpan.FromMinutes(3);
    internal static readonly TimeSpan PassMargin = TimeSpan.FromMinutes(5);
    internal static readonly TimeSpan RetryDelay = TimeSpan.FromMinutes(15);
    internal static readonly TimeSpan MaxRetryDelay = TimeSpan.FromHours(2);
    internal static readonly TimeSpan DeferredRecheck = TimeSpan.FromMinutes(1);

    private readonly Func<IReadOnlyList<(int ServerId, string Name)>> _servers;
    private readonly Func<int, DateTime, CancellationToken, Task> _compute;
    private readonly Func<CancellationToken, Task> _prune;
    private readonly Func<bool> _enabled;
    private readonly ILogger _logger;
    private readonly Func<DateTime> _clock;
    private readonly Func<TimeSpan, CancellationToken, Task> _delay;
    private readonly HashSet<int> _done = new();
    private DateTime _doneDay;

    public PgCapacityForecastPass(
        Func<IReadOnlyList<(int ServerId, string Name)>> servers,
        Func<int, DateTime, CancellationToken, Task> compute,
        Func<CancellationToken, Task> prune,
        Func<bool> enabled,
        ILogger logger,
        Func<DateTime>? clock = null,
        Func<TimeSpan, CancellationToken, Task>? delay = null)
    {
        _servers = servers ?? throw new ArgumentNullException(nameof(servers));
        _compute = compute ?? throw new ArgumentNullException(nameof(compute));
        _prune = prune ?? throw new ArgumentNullException(nameof(prune));
        _enabled = enabled ?? throw new ArgumentNullException(nameof(enabled));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
        _clock = clock ?? (static () => DateTime.UtcNow);
        _delay = delay ?? (static (span, ct) => Task.Delay(span, ct));
    }

    /// <summary>
    /// The service's work for one server: read, build, replace its rows. A section that could not be read is stored with its
    /// <c>read_failed</c> reason and then thrown, so the server is retried.
    /// </summary>
    public static async Task ComputeAsync(NpgsqlDataSource postgres, int serverId, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var data = await DarlingPgCapacityForecastReader.ReadAsync(postgres, serverId, nowUtc, cancellationToken).ConfigureAwait(false);
        var rows = Rows(serverId, PgCapacityForecast.Build(data, nowUtc), nowUtc);
        await PgCapacityForecastStore.ReplaceAsync(postgres, serverId, rows, cancellationToken).ConfigureAwait(false);
        var failed = rows.Where(r => r.Reason == PgCapacityReasons.ReadFailed).Select(r => r.Resource).ToList();
        if (failed.Count > 0)
        {
            throw new InvalidOperationException("The capacity read failed for: " + string.Join(", ", failed));
        }
    }

    /// <summary>One row per resource: the soonest dated volume or sequence, or the resource's own reason when none has a date.</summary>
    internal static IReadOnlyList<PgCapacityForecastStore.Row> Rows(int serverId, PgCapacityForecastResult result, DateTime nowUtc)
    {
        PgCapacityForecastStore.Row Make(
            string resource, string? name, string reason, string sentence, DateTime? date, double? days, double? used, double? limit, double? growth) =>
            new(serverId, resource, name, reason, sentence, date, days, used, limit, growth, nowUtc);

        var volume = result.Disk.Volumes.Where(v => v.DateUtc is not null).OrderBy(v => v.DateUtc).ThenBy(v => v.DaysLeft).FirstOrDefault();
        var sequence = result.Sequences.Sequences.Where(s => s.DateUtc is not null).OrderBy(s => s.DateUtc).ThenBy(s => s.DaysLeft).FirstOrDefault();
        var connections = result.Connections;

        PgCapacityForecastStore.Row Wraparound(string resource, PgWraparoundForecast w) => Make(
            resource, w.OldestDatabase, w.Reason, w.Sentence, w.DateUtc, w.DaysLeft, w.OldestAge, w.OldestAge + w.IdsRemaining, w.BurnPerDay);

        return
        [
            volume is null
                ? Make("disk", null, result.Disk.Reason, result.Disk.Sentence, null, null, null, null, null)
                : Make("disk", volume.Name, volume.Reason, volume.Sentence, volume.DateUtc, volume.DaysLeft, volume.Used, volume.Limit, volume.GrowthPerDay),
            Wraparound("transaction_ids", result.TransactionIds),
            Wraparound("multixacts", result.MultiXacts),
            sequence is null
                ? Make("sequences", null, result.Sequences.Reason, result.Sequences.Sentence, null, null, null, null, null)
                : Make("sequences", $"{sequence.DatabaseName}.{sequence.SchemaName}.{sequence.SequenceName}", sequence.Reason,
                    result.Sequences.Sentence, sequence.DateUtc, sequence.DaysLeft, sequence.PercentUsed, 100, null),
            Make("connections", null, connections.Reason, connections.Sentence, connections.DateUtc, connections.DaysLeft,
                connections.Used, connections.Limit, connections.GrowthPerDay),
        ];
    }

    public async Task RunAsync(CancellationToken stoppingToken)
    {
        var delay = StartDelay;
        var failures = 0;
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await _delay(delay, stoppingToken).ConfigureAwait(false);
                if (stoppingToken.IsCancellationRequested)
                {
                    return;
                }

                if (!_enabled())
                {
                    delay = DeferredRecheck;
                    continue;
                }

                var complete = await RunPassAsync(stoppingToken).ConfigureAwait(false);
                var now = _clock();
                /* A pass that ran over midnight is followed by the new day's pass. */
                var due = now.Date > _doneDay ? now : now.Date.AddDays(1).Add(PassMargin);
                var untilDue = due - now;
                if (complete)
                {
                    failures = 0;
                    delay = untilDue;
                }
                else
                {
                    failures++;
                    var retry = TimeSpan.FromTicks(Math.Min(MaxRetryDelay.Ticks, RetryDelay.Ticks << Math.Min(failures - 1, 3)));
                    delay = retry < untilDue ? retry : untilDue;
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
        }
    }

    /// <summary>One pass over the servers not yet done this UTC day. False when a server failed.</summary>
    internal async Task<bool> RunPassAsync(CancellationToken cancellationToken)
    {
        var day = _clock().Date;
        if (day != _doneDay)
        {
            _doneDay = day;
            _done.Clear();
        }

        var complete = true;
        try
        {
            await _prune(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            complete = false;
            _logger.LogWarning(ex, "Capacity forecast: the rows of removed servers could not be dropped; it is tried again later");
        }

        foreach (var (serverId, name) in _servers())
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_done.Contains(serverId))
            {
                continue;
            }

            try
            {
                await _compute(serverId, _clock(), cancellationToken).ConfigureAwait(false);
                _done.Add(serverId);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                complete = false;
                _logger.LogWarning(ex, "Capacity forecast for {Server} failed; it is tried again later", name);
            }
        }

        return complete;
    }
}
