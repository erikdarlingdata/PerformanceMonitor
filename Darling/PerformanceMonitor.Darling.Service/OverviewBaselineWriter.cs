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
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #10435: the writer of <see cref="OverviewBaselineEntries.Table"/>, a tenant of the hourly store-maintenance tick. From the first tick
/// at or after <see cref="WriteMargin"/> past the UTC midnight, each tick writes the entries still missing for today's key day: the I/O
/// lane for every server with file I/O rows in the last day, then the CPU lane for every server with CPU rows in the last day, one serial
/// pass that skips the entries already written. A tick after a service restart catches up the same way, and a compute that failed or timed
/// out is not written, so the next tick computes it again.
///
/// <para>Each tick stops starting entries once <see cref="TickBudget"/> has passed and leaves the rest to the next tick, so a tick is held
/// for the budget plus the one compute under way at most (that compute's own limit is <see cref="PgBaselineProvider.SharedComputeTimeout"/>).
/// The pass holds one store connection for its candidate reads and upserts. A failed entry that leaves it closed is followed by a reopen
/// (the #10431 pattern), so the entries after it still run.</para>
/// </summary>
internal static class OverviewBaselineWriter
{
    /// <summary>
    /// How long after the UTC midnight the first write of the day waits, so the collection lag of the day's last rows has passed for an
    /// entry the writer computes itself. The compute goes through the service's shared baseline cache, so when the web Overview or the
    /// analysis pass computed today's key before the write, the writer stores that cached entry: the stored entry is the answer the service
    /// serves all day, not necessarily one computed after the margin.
    /// </summary>
    internal static readonly TimeSpan WriteMargin = TimeSpan.FromMinutes(15);

    /// <summary>How long one tick may start new entries for. The rest carry to the next tick.</summary>
    internal static readonly TimeSpan TickBudget = TimeSpan.FromSeconds(60);

    /// <summary>
    /// The writer's own statements (the candidate probes and the upsert) take an explicit deadline, never Npgsql's undocumented 30 s
    /// default (#2871). It is the analysis commands' deadline, the one the shared compute under each entry also runs on (#10435).
    /// </summary>
    internal const int CommandTimeoutSeconds = DarlingAnalysisService.AnalysisCommandTimeoutSeconds;

    /// <summary>The stored lanes and the raw relation whose rows in the last day make a server a candidate, in write order.</summary>
    internal static readonly IReadOnlyList<(string Metric, string Relation)> Lanes =
    [
        (MetricNames.IoLatencyChart, "collect.file_io_stats"),
        (MetricNames.Cpu, "collect.cpu_utilization_stats"),
    ];

    /// <summary>One tick: entries written, entries already written and skipped, entries whose compute or write failed, and entries left
    /// for the next tick by the budget. <c>Due</c> is false before <see cref="WriteMargin"/> past the midnight, when the tick does nothing.</summary>
    internal readonly record struct TickResult(bool Due, int Written, int Skipped, int Failed, int Deferred);

    /// <summary>Builds the entry for one server and lane at a compute time. Null when the compute timed out or threw.</summary>
    internal delegate Task<PgBaselineProvider.CachedBaseline?> EntryCompute(int serverId, string metricName, DateTime computeTime, CancellationToken cancellationToken);

    /// <summary>
    /// Runs one tick at <paramref name="nowUtc"/> (the key day is its UTC date). <paramref name="compute"/> builds one entry, which the
    /// service passes as <see cref="PgBaselineProvider.ComputeEntryToStoreAsync"/>. <paramref name="clock"/> measures the budget, so a
    /// test can run a tick on a clock it moves itself.
    /// </summary>
    internal static async Task<TickResult> RunTickAsync(
        NpgsqlDataSource postgres, EntryCompute compute, DateTime nowUtc, TimeSpan budget, TimeProvider clock, ILogger logger,
        CancellationToken cancellationToken)
    {
        var keyDay = PgBaselineProvider.RoundedDay(nowUtc);
        if (nowUtc < keyDay + WriteMargin)
        {
            return new TickResult(false, 0, 0, 0, 0);
        }

        var started = clock.GetTimestamp();
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.OverviewBaselines, cancellationToken);

        var pending = new List<(int ServerId, string Metric)>();
        var skipped = 0;
        var since = Naive(nowUtc.AddDays(-1));
        foreach (var (metric, relation) in Lanes)
        {
            var written = (await ReadServerIdsAsync(connection, OverviewBaselineEntries.WrittenServersSql, cancellationToken, metric, Naive(keyDay), OverviewBaselineEntries.ComputeVersion)).ToHashSet();
            foreach (var serverId in await ReadServerIdsAsync(connection, OverviewBaselineEntries.ServersWithRowsSql(relation), cancellationToken, since))
            {
                if (written.Contains(serverId))
                {
                    skipped++;
                }
                else
                {
                    pending.Add((serverId, metric));
                }
            }
        }

        var done = 0;
        var failed = 0;
        var next = 0;
        for (; next < pending.Count; next++)
        {
            if (clock.GetElapsedTime(started) >= budget)
            {
                break;
            }

            var (serverId, metric) = pending[next];
            try
            {
                var entry = await compute(serverId, metric, nowUtc, cancellationToken);
                if (entry is null || entry.Faulted)
                {
                    failed++;
                    continue;
                }

                await UpsertAsync(connection, serverId, metric, keyDay, entry, cancellationToken);
                done++;
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                failed++;
                logger.LogWarning(
                    "Overview baselines: the {Metric} entry for server {ServerId} could not be written; the next hourly tick tries it again: {Message}",
                    metric, serverId, ex.Message);

                /* #10521: a false reopen ends the pass, as it does for the function's other callers. Without the break every entry after
                   this one computed on its own pool connection, failed its upsert on the closed pass connection, and counted as failed
                   instead of deferred. The entry that broke the connection is the one failed, the rest carry to the next tick. */
                if (!await TimescaleSupport.ReopenBrokenConnectionAsync(
                        connection, logger, cancellationToken,
                        "Overview baselines: the store connection is closed and could not be reopened, so the rest of this tick is deferred; the next tick tries again: {Message}"))
                {
                    next++;
                    break;
                }
            }
        }

        return new TickResult(true, done, skipped, failed, pending.Count - next);
    }

    private static async Task<List<int>> ReadServerIdsAsync(NpgsqlConnection connection, string sql, CancellationToken cancellationToken, params object[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = CommandTimeoutSeconds };
        foreach (var parameter in parameters)
        {
            command.Parameters.AddWithValue(parameter);
        }

        var ids = new List<int>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            ids.Add(reader.GetInt32(0));
        }

        return ids;
    }

    private static async Task UpsertAsync(
        NpgsqlConnection connection, int serverId, string metric, DateTime keyDay, PgBaselineProvider.CachedBaseline entry, CancellationToken cancellationToken)
    {
        var tiers = (entry.Buckets?.Values ?? Enumerable.Empty<PerformanceMonitor.Analysis.Baselines.BaselineBucket>())
            .OrderBy(b => b.HourOfDay).ThenBy(b => b.DayOfWeek).ToArray();

        await using var command = new NpgsqlCommand(OverviewBaselineEntries.UpsertSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(metric);
        command.Parameters.AddWithValue(Naive(keyDay));
        command.Parameters.AddWithValue(OverviewBaselineEntries.ComputeVersion);
        command.Parameters.AddWithValue(Naive(keyDay.AddDays(-PerformanceMonitor.Analysis.Baselines.BaselineMath.BaselineWindowDays)));
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)entry.UtcOffsetMinutes ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer });
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)entry.TimeZoneId ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        command.Parameters.AddWithValue(tiers.Select(b => b.HourOfDay).ToArray());
        command.Parameters.AddWithValue(tiers.Select(b => b.DayOfWeek).ToArray());
        command.Parameters.AddWithValue(tiers.Select(b => b.Mean).ToArray());
        command.Parameters.AddWithValue(tiers.Select(b => b.StdDev).ToArray());
        command.Parameters.AddWithValue(tiers.Select(b => b.SampleCount).ToArray());
        command.Parameters.AddWithValue(tiers.Select(b => b.DistinctDays).ToArray());
        command.Parameters.AddWithValue(tiers.Select(b => b.Median).ToArray());
        command.Parameters.AddWithValue(tiers.Select(b => b.Mad).ToArray());
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);
}
