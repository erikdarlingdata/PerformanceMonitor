/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #7386: <c>GET /api/server-data-start?server=&lt;route key&gt;</c>, when one server was first collected, answered as
/// <c>{ "server": "...", "data_start_utc": "2026-11-03T08:56:24.123Z" }</c> (null when the server has no row yet). The server
/// page calls it once on open and keeps the answer ten minutes, so a chart over a range longer than the history starts its time
/// axis where the data starts.
///
/// <para>A separate route because the fleet read is a roll-up across servers. The statement is <see cref="ServerDataStart"/>,
/// shared with the desktop viewer: the oldest <c>wait_stats</c> row for SQL Server, the oldest <c>pg_database_stats</c> row for
/// PostgreSQL. It runs on the viewer-role pool. The answer carries no collected text. An unknown server gets the usual 400 and a
/// failed read the fixed failure body, which the page treats as "no claim".</para>
/// </summary>
internal static class DarlingServerDataStartEndpoint
{
    /// <summary>The route the server page calls.</summary>
    internal const string Route = "/api/server-data-start";

    /// <summary>The name the route is admitted and recorded under: it has no MCP twin.</summary>
    internal const string AdmissionRoute = "server_data_start";

    private const string EngineSql = "SELECT engine_kind FROM servers WHERE server_id = $1";

    /// <summary>Maps <see cref="Route"/>. Called once from <see cref="DarlingWebEndpoints.MapAll"/>.</summary>
    internal static void Map(WebApplication app, NpgsqlDataSource postgres, ILogger logger,
        ReadAdmission? readAdmission = null, ReadLatencyRecorder? readLatencyRecorder = null)
    {
        app.MapGet(Route, async (HttpContext context) =>
        {
            var stopwatch = Stopwatch.StartNew();
            var allowedTagIds = DarlingWebSeat.FromContext(context).AllowedTagIds;
            var authorized = allowedTagIds is null
                ? default
                : await DarlingWebEndpoints.AuthorizedWebServerRowAsync(postgres, context, allowedTagIds);
            if (allowedTagIds is not null && authorized.Refused)
            {
                return DarlingWebStatementSweep.JsonText("""{"error":"Server data is unavailable to this token."}""",
                    Route, logger, stopwatch.ElapsedMilliseconds, context.RequestAborted, StatusCodes.Status403Forbidden);
            }

            var serverName = DarlingWebEndpoints.First(context, "server") ?? DarlingWebEndpoints.First(context, "server_name");
            /* The authorized registry row is the resolution: the scoped form reads the registry once, in AuthorizedWebServerRowAsync, and
               a registry fault found there is the error the unscoped form's own resolution would hand back. */
            var (resolved, error) = authorized.Row is { } permitted
                ? (permitted, (string?)null)
                : authorized.StoreFault is { } registryFault
                    ? (default, registryFault)
                    : await DarlingServerResolver.ResolveOrErrorAsync(postgres, serverName, context.RequestAborted);

            if (error is not null)
            {
                return DarlingWebEndpoints.ToHttpResult(error, Route, logger, stopwatch.ElapsedMilliseconds, context.RequestAborted);
            }

            using var readScope = ReadScope.Open(logger);
            using var ticket = await DarlingWebEndpoints.AdmitWebRouteAsync(readAdmission, AdmissionRoute, ReadWindowBand.None, context, readLatencyRecorder, readScope.Scope);
            if (ticket.Refusal is { } busy)
            {
                return DarlingWebEndpoints.BusyResult(busy);
            }

            using var run = new DarlingWebEndpoints.WebRouteRun(readLatencyRecorder, AdmissionRoute, ReadWindowBand.None, context, readScope.Scope);
            try
            {
                var start = await ReadAsync(postgres, resolved.ServerId, context.RequestAborted);
                run.Complete(ReadOutcome.Ok);
                return Results.Text(Render(resolved.ServerName, start), "application/json");
            }
            catch (OperationCanceledException) when (context.RequestAborted.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                /* A connect timeout raised for an already-cancelled token is the browser leaving, not a fault (#5678). */
                context.RequestAborted.ThrowIfCancellationRequested();

                /* The real exception reaches the service log once; the body is the fixed message, never ex.Message. */
                DarlingWebFailureLog.Report(logger, Route, stopwatch.ElapsedMilliseconds, ex, context.RequestAborted);
                return Results.Json(DarlingWebFailureLog.Body(ex), statusCode: DarlingWebFailureLog.StatusCode(ex));
            }
        });
    }

    /// <summary>The first time the server was collected, as UTC, or null when it has no row yet (or no engine claim for it
    /// and no SQL Server row). The engine picks the statement: a PostgreSQL target reads <c>pg_database_stats</c>.</summary>
    internal static async Task<DateTime?> ReadAsync(NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken)
    {
        string? engineKind;
        await using (var engine = postgres.CreateCommand(EngineSql))
        {
            engine.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            engine.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            engineKind = await engine.ExecuteScalarAsync(cancellationToken) as string;
        }

        await using var command = postgres.CreateCommand(
            MonitoredEngineKind.IsPostgres(engineKind) ? ServerDataStart.PostgresSql : ServerDataStart.SqlServerSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is DateTime first ? DateTime.SpecifyKind(first, DateTimeKind.Utc) : null;
    }

    /// <summary>The route's JSON body: <c>{"server": "...", "data_start_utc": "...Z" or null}</c>.</summary>
    internal static string Render(string serverName, DateTime? dataStartUtc) =>
        JsonSerializer.Serialize(new
        {
            server = serverName,
            data_start_utc = dataStartUtc is DateTime first
                ? DateTime.SpecifyKind(first, DateTimeKind.Utc).ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture)
                : null,
        });
}
