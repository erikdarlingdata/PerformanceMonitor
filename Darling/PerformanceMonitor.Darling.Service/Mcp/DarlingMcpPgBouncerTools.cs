/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>The MCP read of the PgBouncer in front of a PostgreSQL server (#12844).</summary>
[McpServerToolType]
public sealed class DarlingMcpPgBouncerTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_bouncer"), Description("Gets the PgBouncer in front of a PostgreSQL server over a window ending at as_of (default 24h): each console's status, clients waiting over time, the newest pools, traffic and latency per database, and who is connected. A server with no PgBouncer address is not_collected. A refused login or an address that is not PgBouncer's console is a precondition. <<GUIDE>> Reads what PgBouncer's admin console reported. All waits and times are in milliseconds. A waiting client has sent a query and has no server connection yet, so clients_waiting and max_wait_ms show a pool that is too small or a server that is slow. consoles has one entry per address of the newest run in the window, so an address that is no longer set is left out. waiting has at most 120 points, each the highest of the runs it covers, and a time with no answered run has no point. pools is the newest run, the most waiting first. When no console answered the newest run, newest_failure says why, and pools, collected_at and stale are of the newest run that was answered. traffic is the difference between neighbouring samples over the window per address and database, busiest first, with traffic_total when rows were cut: queries_per_second, transactions_per_second, avg_query_ms, avg_transaction_ms and avg_wait_ms (wait time per transaction). PgBouncer's totals restart at zero when it restarts, so a pair of samples where a total went down counts as nothing. A rate is null with one sample or when the PgBouncer version does not report the total. traffic_omitted names the addresses without traffic because several PgBouncer processes share their port (so_reuseport), and one_process_only names the same addresses because their consoles, waiting, pools and clients figures are of one of those processes. clients is the newest client run in the window, read at clients_collected_at (an empty list with a time means no client was connected), most clients first, with is_other for the rest of an address's groups and groups_total for the number of groups, clients_total for the number of rows when rows were cut, max_wait_ms only for clients that wait for a server connection (null in every other state), and clients_truncated true when PgBouncer listed more clients than one read holds, so the counts are too low. stale is true when as_of is not given and the newest pools run is over 5 minutes old, and last_error carries the newest failed run's text.")]
    public static async Task<string> GetPgBouncer(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24.")] int hours_back = 24,
        [Description("Maximum pools, traffic and client rows each. Default 25, at most 200.")] int limit = 25,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit, 200);
        if (validation != null) return validation;

        try
        {
            var gate = await DarlingEngineCapability.NotCollectedStatusAsync(
                postgres, resolved.ServerId, resolved.DisplayName, "pg_pgbouncer_pools", cancellationToken);
            if (gate is not null)
            {
                return gate;
            }

            var id = resolved.ServerId;
            var end = windowEnd;
            var start = end.AddHours(-hours_back);
            var newestTask = DarlingPgBouncerReader.GetPoolsViewAsync(postgres, id, resolved.DisplayName, start, end, cancellationToken);
            var consolesTask = DarlingPgBouncerReader.GetConsolesAsync(postgres, id, start, end, cancellationToken);
            var waitingTask = DarlingPgBouncerReader.GetWaitingAsync(postgres, id, start, end, cancellationToken);
            var trafficTask = DarlingPgBouncerReader.GetTrafficAsync(postgres, id, start, end, limit, cancellationToken);
            var clientsTask = DarlingPgBouncerReader.GetClientsAsync(postgres, id, start, end, limit, cancellationToken);
            /* The newest run only names the last error, so its failure never costs the pools (#13660). */
            var runTask = ExplainingRead.OrElseAsync(
                async ct => (Read: true, Run: await DarlingPgBouncerReader.GetNewestRunAsync(postgres, id, end, ct)),
                (Read: false, Run: null),
                ex => logger?.LogWarning(ex, "The newest PgBouncer run could not be read, so {Tool} answers without its error.", "get_pg_bouncer"), cancellationToken);
            await Task.WhenAll(newestTask, consolesTask, waitingTask, trafficTask, clientsTask, runTask);

            var (newest, failure) = await newestTask;
            var (runRead, run) = await runTask;
            var lastError = run is { } r && r.Status != "SUCCESS" ? r.Error : null;

            if (newest.Count == 0)
            {
                if (failure is not null)
                {
                    return McpHelpers.Status(FailureWord(failure), failure.Message);
                }

                if (!await DarlingPgBouncerReader.HasAddressAsync(postgres, id, cancellationToken))
                {
                    return McpHelpers.Status(
                        "not_collected",
                        $"No PgBouncer address is set for {resolved.DisplayName}. Set pgBouncer in darling.json if its clients connect through PgBouncer.");
                }

                return McpHelpers.Status(
                    "unavailable",
                    lastError ?? DarlingPgBouncerReader.NoSample(resolved.DisplayName)
                        + (runRead ? "" : " The newest run could not be read, so its error is not known."));
            }

            var collectedAt = newest[0].CollectionTimeUtc;
            var pools = DarlingPgBouncerReader.OrderPools(newest);
            var clients = await clientsTask;
            var traffic = await trafficTask;
            var consoles = await consolesTask;
            var shared = DarlingPgBouncerReader.SharedPorts(consoles);

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                collected_at = McpHelpers.FormatUtcInstant(collectedAt),
                stale = as_of is null && end - collectedAt > DarlingPgBouncerReader.StaleAfter,
                last_error = lastError,
                last_error_read_failed = !runRead,
                newest_failure = failure is null ? null : new
                {
                    status = FailureWord(failure),
                    note = failure.Line,
                    message = failure.Message,
                    failed_at = McpHelpers.FormatUtcInstant(failure.FailedAtUtc),
                },
                consoles = consoles.Select(c => new
                {
                    address = c.Address,
                    status = c.Status,
                    message = c.Message,
                    version = c.Version,
                    clients = c.Clients,
                    max_client_conn = c.MaxClientConn,
                    default_pool_size = c.DefaultPoolSize,
                    seen_at = McpHelpers.FormatUtcInstant(c.SeenAtUtc),
                }),
                one_process_only = shared is null ? null : new { addresses = shared.Addresses, note = shared.FiguresLine, message = shared.FiguresMessage },
                waiting = (await waitingTask).Select(w => new
                {
                    time = McpHelpers.FormatUtcInstant(w.TimeUtc),
                    clients_waiting = w.ClientsWaiting,
                    max_wait_ms = Ms(w.MaxWaitUs),
                }),
                pools_total = pools.Count > limit ? pools.Count : (int?)null,
                pools = pools.Take(limit).Select(p => new
                {
                    address = p.Address,
                    database = p.Database,
                    user_name = p.Username,
                    pool_mode = p.PoolMode,
                    clients_active = p.ClientsActive,
                    clients_waiting = p.ClientsWaiting,
                    max_wait_ms = Ms(p.MaxWaitUs),
                    servers_active = p.ServersActive,
                    servers_idle = p.ServersIdle,
                    servers_used = p.ServersUsed,
                    servers_tested = p.ServersTested,
                    servers_login = p.ServersLogin,
                    pool_size = p.PoolSize,
                    backend = DarlingPgBouncerReader.Backend(p.BackendHost, p.BackendPort),
                    paused = p.Paused,
                }),
                traffic_total = traffic.Total > traffic.Rows.Count ? traffic.Total : (long?)null,
                traffic_omitted = shared is null ? null : new { addresses = shared.Addresses, note = shared.Line, message = shared.Message },
                traffic = traffic.Rows.Select(t => new
                {
                    address = t.Address,
                    database = t.Database,
                    queries_per_second = Round(t.QueriesPerSecond, 2),
                    transactions_per_second = Round(t.TransactionsPerSecond, 2),
                    avg_query_ms = Ms(t.AvgQueryUs),
                    avg_transaction_ms = Ms(t.AvgTransactionUs),
                    avg_wait_ms = Ms(t.AvgWaitUs),
                    received_bytes = t.ReceivedBytes,
                    sent_bytes = t.SentBytes,
                    client_logins = t.ClientLogins,
                }),
                clients_collected_at = clients.CollectedAtUtc is { } clientsAt ? McpHelpers.FormatUtcInstant(clientsAt) : null,
                clients_truncated = clients.Truncated,
                clients_total = clients.RowsTotal > clients.Rows.Count ? clients.RowsTotal : (long?)null,
                groups_total = clients.GroupsTotal,
                clients = clients.Rows.Select(c => new
                {
                    address = c.Address,
                    state = c.State,
                    database = c.Database,
                    user_name = c.Username,
                    application = c.Application,
                    client_addr = c.ClientAddr,
                    clients = c.Clients,
                    max_wait_ms = Ms(c.MaxWaitUs),
                    is_other = c.IsOther,
                }),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_bouncer", ex);
        }
    }

    private static string FailureWord(DarlingPgBouncerReader.ConsoleFailure failure) =>
        failure.IsPrecondition ? CollectorRuntimePrecondition.StatusWord : "unavailable";

    private static double? Round(double? value, int digits) => value is { } v ? Math.Round(v, digits) : null;

    private static double? Ms(double? microseconds) => Round(microseconds / 1000.0, 1);

}
