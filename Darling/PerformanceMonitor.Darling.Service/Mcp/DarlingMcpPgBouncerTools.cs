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
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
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
    /// <summary>A newest run older than this is stale. The pools are read every minute.</summary>
    internal static readonly TimeSpan StaleAfter = TimeSpan.FromMinutes(5);

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_bouncer"), Description("Gets the PgBouncer in front of a PostgreSQL server over a window ending at as_of (default 24h): each console's status, clients waiting over time, the newest pools, traffic and latency per database, and who is connected. A server with no PgBouncer address is not_collected. A refused login or an address that is not PgBouncer's console is a precondition. <<GUIDE>> Reads what PgBouncer's admin console reported. All waits and times are in milliseconds. A waiting client has sent a query and has no server connection yet, so clients_waiting and max_wait_ms show a pool that is too small or a server that is slow. consoles has one entry per address (its newest run in the window). waiting has at most 120 points, each the highest of the runs it covers, and a time with no answered run has no point. pools is the newest run, the most waiting first. traffic is the difference between neighbouring samples over the window per address and database, busiest first: queries_per_second, transactions_per_second, avg_query_ms, avg_transaction_ms and avg_wait_ms (wait time per transaction). PgBouncer's totals restart at zero when it restarts, so a pair of samples where a total went down counts as nothing. A rate is null with one sample or when the PgBouncer version does not report the total. clients is the newest client run in the window, most clients first, with is_other for the rest of an address's groups and groups_total for the number of groups. stale is true when as_of is not given and the newest pools run is over 5 minutes old, and last_error carries the newest failed run's text.")]
    public static async Task<string> GetPgBouncer(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24.")] int hours_back = 24,
        [Description("Maximum pools, traffic and client rows each. Default 25, at most 200.")] int limit = 25,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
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
            var newestTask = DarlingPgBouncerReader.GetNewestPoolsAsync(postgres, id, start, end, cancellationToken);
            var consolesTask = DarlingPgBouncerReader.GetConsolesAsync(postgres, id, start, end, cancellationToken);
            var waitingTask = DarlingPgBouncerReader.GetWaitingAsync(postgres, id, start, end, cancellationToken);
            var trafficTask = DarlingPgBouncerReader.GetTrafficAsync(postgres, id, start, end, limit, cancellationToken);
            var clientsTask = DarlingPgBouncerReader.GetClientsAsync(postgres, id, start, end, limit, cancellationToken);
            var runTask = NewestRunAsync(postgres, id, end, cancellationToken);
            await Task.WhenAll(newestTask, consolesTask, waitingTask, trafficTask, clientsTask, runTask);

            var newest = await newestTask;
            var lastError = await runTask is { } r && r.Status != "SUCCESS" ? r.Error : null;

            if (newest.Count == 0)
            {
                if (!await HasAddressAsync(postgres, id, cancellationToken))
                {
                    return McpHelpers.Status(
                        "not_collected",
                        $"No PgBouncer address is set for {resolved.DisplayName}. Set pgbouncer_addresses in darling.json if its clients connect through PgBouncer.");
                }

                return McpHelpers.Status(
                    "unavailable",
                    lastError ?? $"No PgBouncer sample is stored for {resolved.DisplayName} in this window.");
            }

            if (NoConsoleAnswered(resolved.DisplayName, newest) is { } failed)
            {
                return failed;
            }

            var collectedAt = newest[0].CollectionTimeUtc;
            var pools = newest.Where(p => !p.IsTotal)
                .OrderByDescending(p => p.ClientsWaiting ?? 0)
                .ThenByDescending(p => p.ClientsActive ?? 0)
                .ThenBy(p => p.Address, StringComparer.Ordinal)
                .ThenBy(p => p.Database, StringComparer.Ordinal)
                .ThenBy(p => p.Username, StringComparer.Ordinal)
                .ToList();
            var clients = await clientsTask;

            return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                collected_at = McpHelpers.FormatUtcInstant(collectedAt),
                stale = as_of is null && end - collectedAt > StaleAfter,
                last_error = lastError,
                consoles = (await consolesTask).Select(c => new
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
                    user = p.Username,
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
                    backend = Backend(p.BackendHost, p.BackendPort),
                    paused = p.Paused,
                }),
                traffic = (await trafficTask).Select(t => new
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
                groups_total = clients.GroupsTotal,
                clients = clients.Rows.Select(c => new
                {
                    address = c.Address,
                    state = c.State,
                    database = c.Database,
                    user = c.Username,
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

    /// <summary>The status answer when no console of the newest run answered, or null when at least one did.</summary>
    private static string? NoConsoleAnswered(string server, IReadOnlyList<DarlingPgBouncerReader.PoolRow> newest)
    {
        var consoles = newest.Where(p => p.IsTotal).ToList();
        if (consoles.Count == 0 || consoles.Any(c => c.ConsoleStatus == "ok"))
        {
            return null;
        }

        var said = string.Join(" ", consoles.Select(c => c.ConsoleMessage).Where(m => !string.IsNullOrEmpty(m)).Distinct());

        /* A refused login is the one a person can fix, so it wins over a mix of failures, as the collector's run status does. */
        if (consoles.Any(c => c.ConsoleStatus == "refused_login"))
        {
            return McpHelpers.Status(
                CollectorRuntimePrecondition.StatusWord,
                $"PgBouncer refused the login for {server}. The login must be in stats_users or admin_users of pgbouncer.ini. {said}".TrimEnd());
        }

        if (consoles.All(c => c.ConsoleStatus == "no_console"))
        {
            return McpHelpers.Status(
                CollectorRuntimePrecondition.StatusWord,
                $"The PgBouncer address of {server} answered and is not PgBouncer's admin console. {said}".TrimEnd());
        }

        return McpHelpers.Status("unavailable", $"PgBouncer did not answer for {server}. {said}".TrimEnd());
    }

    private static double? Round(double? value, int digits) => value is { } v ? Math.Round(v, digits) : null;

    private static double? Ms(double? microseconds) => Round(microseconds / 1000.0, 1);

    private static string? Backend(string? host, int? port)
    {
        if (host is null) return null;
        var listed = host.Contains(':', StringComparison.Ordinal) ? "[" + host + "]" : host;
        return port is { } p ? listed + ":" + p.ToString(CultureInfo.InvariantCulture) : listed;
    }

    private static async Task<bool> HasAddressAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(
            "SELECT pgbouncer_addresses FROM config.config_monitored_servers WHERE server_id = $1");
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is string addresses && !string.IsNullOrWhiteSpace(addresses);
    }

    /// <summary>The status and text of the pools collector's newest run up to <paramref name="endUtc"/>, or null when none ran.</summary>
    private static async Task<(string Status, string? Error)?> NewestRunAsync(
        NpgsqlDataSource postgres, int serverId, DateTime endUtc, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(
            @"SELECT status, error_message
              FROM collection_log
              WHERE server_id = $1 AND collector_name = 'pg_pgbouncer_pools' AND collection_time <= $2
              ORDER BY collection_time DESC, log_id DESC
              LIMIT 1");
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return (reader.IsDBNull(0) ? string.Empty : reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1));
    }
}
