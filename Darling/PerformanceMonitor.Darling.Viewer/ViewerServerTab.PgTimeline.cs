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
using System.Threading.Tasks;

using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>The PostgreSQL Timeline tab's reads (#12805), the storage reads the web's Timeline asks through the MCP tools.</summary>
public partial class ViewerServerTab
{
    private async Task LoadPgTimelineAsync()
    {
        var (startUtc, endUtc) = GetWindowUtc();
        var serverId = _server.ServerId;
        var data = _dataService;
        var errorRank = PgLogEntry.RankOf("ERROR");

        /* The sentence for a read that came back empty: the collector's gap, else the judge's sentence, else the row's own quiet line. */
        async Task<PgTimelineModel.Read<T>> Answer<T>(IReadOnlyList<T> rows, string collector, string? quiet = null, bool truncated = false)
        {
            var status = rows.Count > 0 ? null : await WatchedPanelNoteAsync(collector, 0, quiet ?? PgTimelineModel.NoneReported, startUtc, endUtc, timer: null);
            return new(rows, string.IsNullOrEmpty(status) ? null : status, truncated);
        }

        /* One row past the cap tells "exactly full" from "more". */
        static (IReadOnlyList<T> Rows, bool Truncated) Cap<T>(IReadOnlyList<T> rows, int limit) =>
            (rows.Take(limit).ToList(), rows.Count > limit);

        async Task<PgTimelineModel.Read<DarlingPgLogEventReader.PgLogEventRow>> LogsAsync(string? family, int rank, int limit, string quiet)
        {
            var page = await data.GetPgTimelineLogEventsAsync(serverId, startUtc, endUtc, family, rank, limit + 1);
            var (rows, truncated) = Cap(page.Rows, limit);
            return await Answer(rows, "pg_log_events", quiet, truncated);
        }

        await PgTimelineContent.LoadTimelineAsync(new PgTimelineView.Source(
            async () =>
            {
                var (arm, rows) = await data.GetPgTimelineWaitLoadAsync(serverId, startUtc, endUtc);
                if (arm == DarlingPgTrendReader.PgWaitTrendArm.EngineCumulative)
                {
                    return await Answer(rows, "pg_wait_stats", PgTimelineModel.Quiet("wait load"));
                }

                var instrument = await data.GetPgWaitInstrumentAsync(serverId, startUtc, endUtc);
                return await Answer(rows, "pg_wait_sampling", PgTimelineModel.Quiet("wait load")) with { SamplerChangedAtUtc = instrument?.ChangedAtUtc, Sampled = rows.Count > 0 };
            },
            async () => await Answer(await data.GetPgCpuUtilizationAsync(serverId, startUtc, endUtc), "pg_cpu_utilization", PgTimelineModel.Quiet("instance CPU")),
            async () => await Answer(await data.GetPgTimelineServerTrendAsync(serverId, startUtc, endUtc), "pg_database_stats", PgTimelineModel.Quiet("server transactions")),
            async () => await Answer(await data.GetPgTimelineCheckpointTrendAsync(serverId, startUtc, endUtc), "pg_write_stats", PgTimelineModel.Quiet("checkpoints")),
            async () =>
            {
                var (rows, truncated) = Cap(
                    await data.GetPgTimelineBlockingRootsAsync(serverId, startUtc, endUtc, PgTimelineModel.BlockingLimit + 1), PgTimelineModel.BlockingLimit);
                return await Answer(rows, "pg_blocking", truncated: truncated);
            },
            async () =>
            {
                var (rows, truncated) = Cap(
                    await data.GetPgDeadlocksAsync(serverId, startUtc, endUtc, PgTimelineModel.DeadlockLimit + 1), PgTimelineModel.DeadlockLimit);
                return await Answer(rows, "pg_deadlocks", truncated: truncated);
            },
            async () =>
            {
                var (rows, truncated) = Cap(
                    await data.GetPgServerConfigChangesAsync(serverId, startUtc, endUtc, PgTimelineModel.ConfigLimit + 1), PgTimelineModel.ConfigLimit);
                return await Answer(rows, "pg_server_config", truncated: truncated);
            },
            async () =>
            {
                var (rows, truncated) = Cap(
                    await data.GetPgSchemaChangesAsync(serverId, startUtc, endUtc, PgTimelineModel.SchemaLimit + 1), PgTimelineModel.SchemaLimit);
                if (rows.Count == 0 && !PgCollectorIsGatedOff("pg_schema_changes"))
                {
                    var coverage = await data.GetPgSchemaChangesCoverageAsync(serverId, startUtc, endUtc);
                    if (!coverage.Captured || coverage.Unread.Count > 0)
                    {
                        return new(rows, SchemaChangesEmptyText(coverage, _server.DisplayName).Text);
                    }
                }

                return await Answer(rows, "pg_schema_changes", truncated: truncated);
            },
            () => LogsAsync(null, errorRank, PgTimelineModel.LogsLimit, PgTimelineModel.NoneReported),
            () => LogsAsync(PgLogFamilies.Autovacuum, 0, PgTimelineModel.VacuumLimit, PgTimelineModel.NoneLogged),
            async () =>
            {
                var page = await data.GetPgInstanceEventsAsync(serverId, startUtc, endUtc, PgTimelineModel.EventsLimit + 1);
                var (rows, truncated) = Cap(page.Rows, PgTimelineModel.EventsLimit);
                return await Answer(rows, "pg_instance_events", truncated: truncated);
            },
            async () =>
            {
                var (rows, truncated) = Cap(
                    await data.GetAlertHistoryWindowAsync(startUtc, endUtc.AddSeconds(1), serverId, PgTimelineModel.AlertsLimit + 1),
                    PgTimelineModel.AlertsLimit);
                return new PgTimelineModel.Read<ViewerAlertRow>(rows, null, truncated);
            }), startUtc, endUtc);
    }
}
