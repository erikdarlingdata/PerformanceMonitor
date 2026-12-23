/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingWebEndpoints
{
    /// <summary>
    /// The Database States and Collector Schedules editors (#12805). Every write calls the method the MCP tool calls, so the two
    /// cannot differ. Writes need <c>application/json</c>, and a read-only seat is answered 403.
    /// </summary>
    internal static void MapScheduleAndStateEditors(WebApplication app, NpgsqlDataSource postgres, ILogger logger, WebAdminArm? adminArm = null)
    {
        app.MapGet("/api/database-states", async (HttpContext context) =>
        {
            return await AnswerEditorAsync(context, "/api/database-states", logger, async () =>
                ToolAnswer(await DarlingMcpDatabaseStateTools.GetDatabaseStateExpectations(
                    postgres, context.Request.Query["server_name"].ToString(), null, context.RequestAborted)));
        });

        app.MapPut("/api/database-states", async (HttpContext context) =>
        {
            return await WriteEditorAsync(context, "/api/database-states", logger, async body =>
            {
                var source = WebAdminArm.SourceFor(adminArm, context, postgres);
                var server = Text(body, "server_name") ?? string.Empty;
                var database = Text(body, "database_name") ?? string.Empty;
                if (body["reset"]?.GetValueKind() != JsonValueKind.True)
                {
                    return ToolAnswer(await DarlingMcpDatabaseStateTools.SetDatabaseStateExpected(
                        source, server, database, Text(body, "expected_state") ?? string.Empty, logger, context.RequestAborted));
                }

                /* The Viewer's "Reset Selected to Last Known State", which no MCP tool does: the store's one command for it. */
                var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(source, server, context.RequestAborted, NameClash.Refuse);
                if (error is not null)
                {
                    return ToolAnswer(error);
                }

                await using var command = DatabaseStateExpectedStore.CreateResetToCurrentCommand(source, resolved.ServerId, database, McpCommandDeadlines.ReadSeconds);
                await command.ExecuteNonQueryAsync(context.RequestAborted);
                return (StatusCodes.Status200OK, new JsonObject { ["status"] = "set" });
        });
        });

        app.MapGet("/api/collector-schedules", async (HttpContext context) =>
        {
            return await AnswerEditorAsync(context, "/api/collector-schedules", logger, async () =>
            {
                var server = context.Request.Query["server_name"].ToString();
                using var scopeError = new System.IO.StringWriter();
                var scope = await DarlingCliCommands.ResolveCollectorScopeAsync(postgres, string.IsNullOrWhiteSpace(server) ? null : server, scopeError);
                if (scope.FailureExitCode is not null)
                {
                    return (StatusCodes.Status400BadRequest, new JsonObject { ["error"] = scopeError.ToString().Trim() });
                }

                return (StatusCodes.Status200OK, EffectiveSchedules(
                    await DarlingCliCommands.ReadCollectorScheduleRowsAsync(postgres, null, context.RequestAborted),
                    await DarlingCliCommands.ReadCollectorRunTimeRowsAsync(postgres, null, context.RequestAborted),
                    scope.ServerId));
        });
        });

        app.MapPut("/api/collector-schedules", async (HttpContext context) =>
        {
            return await WriteEditorAsync(context, "/api/collector-schedules", logger, async body =>
                await ApplyScheduleChangesAsync(WebAdminArm.SourceFor(adminArm, context, postgres), body, logger, context.RequestAborted));
        });

        app.MapPost("/api/collector-schedules/reset", async (HttpContext context) =>
        {
            return await WriteEditorAsync(context, "/api/collector-schedules/reset", logger, async body =>
                ToolAnswer(await DarlingMcpCollectorScheduleTools.ResetCollectorSchedules(
                    WebAdminArm.SourceFor(adminArm, context, postgres), Text(body, "server_name"), logger, context.RequestAborted)));
        });

        app.MapPost("/api/collector-schedules/apply-default-to-all", async (HttpContext context) =>
        {
            return await WriteEditorAsync(context, "/api/collector-schedules/apply-default-to-all", logger, async _ =>
            {
                var source = WebAdminArm.SourceFor(adminArm, context, postgres);
                var rows = await DarlingCliCommands.ReadCollectorScheduleRowsAsync(source, null, context.RequestAborted);
                var times = await DarlingCliCommands.ReadCollectorRunTimeRowsAsync(source, null, context.RequestAborted);
                var (scheduleRows, runTimes) = (0, 0);
                foreach (var serverId in rows.Select(r => r.ServerId).Concat(times.Select(t => t.ServerId)).OfType<int>().Distinct())
                {
                    var removed = await CollectorScheduleSql.ResetScopeAsync(source, serverId, ServiceCommandDeadlines.CommandPlaneSeconds, context.RequestAborted);
                    (scheduleRows, runTimes) = (scheduleRows + removed.ScheduleRows, runTimes + removed.RunTimes);
                }

                logger.LogInformation("Web schedule write apply-default-to-all: removed {ScheduleRows} schedule rows and {RunTimes} run times, by {Editor}",
                    scheduleRows, runTimes, DarlingWebSeat.FromContext(context).EditorPrincipal);
                return (StatusCodes.Status200OK, new JsonObject { ["status"] = "changed", ["schedule_rows"] = scheduleRows, ["run_times"] = runTimes });
        });
        });
    }

    private static string? Text(JsonObject body, string name) =>
        body[name]?.GetValueKind() == JsonValueKind.String ? body[name]!.GetValue<string>() : null;

    /* A tool's answer as the route's: a refusal is 400 with the tool's own sentence, a failed call 500. */
    private static (int Status, JsonObject Body) ToolAnswer(string json)
    {
        var answer = JsonNode.Parse(json)!.AsObject();
        var status = answer["status"]?.GetValueKind() == JsonValueKind.String ? answer["status"]!.GetValue<string>() : null;
        if (status is "invalid" or "refused" or "error")
        {
            answer["error"] = answer["message"]?.DeepClone();
            return (status == "error" ? StatusCodes.Status500InternalServerError : StatusCodes.Status400BadRequest, answer);
        }

        return (StatusCodes.Status200OK, answer);
    }

    private static async Task<IResult> AnswerEditorAsync(HttpContext context, string route, ILogger logger, Func<Task<(int Status, JsonObject Body)>> answer)
    {
        var stopwatch = Stopwatch.StartNew();
        try
        {
            var (status, body) = await answer();
            return DarlingWebStatementSweep.JsonText(body, route, logger, stopwatch.ElapsedMilliseconds, context.RequestAborted, status);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            DarlingWebFailureLog.Report(logger, route, stopwatch.ElapsedMilliseconds, ex, context.RequestAborted);
            return Results.Json(DarlingWebFailureLog.Body(ex), statusCode: DarlingWebFailureLog.StatusCode(ex));
        }
    }

    private static async Task<IResult> WriteEditorAsync(HttpContext context, string route, ILogger logger, Func<JsonObject, Task<(int Status, JsonObject Body)>> write)
    {
        if (!DarlingWebSeat.FromContext(context).CanEdit)
        {
            return ErrorResult("This sign-in is read-only, so it cannot make this change.", StatusCodes.Status403Forbidden);
        }

        if (!IsJsonContentType(context.Request.ContentType))
        {
            return UnsupportedMediaTypeResult();
        }

        JsonObject? body;
        try
        {
            body = await JsonNode.ParseAsync(context.Request.Body, cancellationToken: context.RequestAborted) as JsonObject;
        }
        catch (JsonException)
        {
            body = null;
        }

        return body is null
            ? ErrorResult("The body must be a JSON object.", StatusCodes.Status400BadRequest)
            : await AnswerEditorAsync(context, route, logger, () => write(body));
    }

    /// <summary>Every collector as the scope runs it: this server's value, else the all-servers one, else the built-in default.
    /// Days kept are the all-servers value only, which is the one the purge reads.</summary>
    internal static JsonObject EffectiveSchedules(
        IReadOnlyList<DarlingCliCommands.CollectorScheduleReadbackRow> rows, IReadOnlyList<DarlingCliCommands.CollectorRunTimeReadbackRow> times, int? serverId)
    {
        var list = new JsonArray();
        foreach (var (name, def) in CollectorScheduleDefaults.All.OrderBy(p => p.Key, StringComparer.Ordinal))
        {
            var fleet = rows.FirstOrDefault(r => r.ServerId is null && string.Equals(r.CollectorName, name, StringComparison.OrdinalIgnoreCase));
            var own = serverId is null ? null : rows.FirstOrDefault(r => r.ServerId == serverId && string.Equals(r.CollectorName, name, StringComparison.OrdinalIgnoreCase));
            var fleetTime = times.FirstOrDefault(r => r.ServerId is null && string.Equals(r.CollectorName, name, StringComparison.OrdinalIgnoreCase));
            var ownTime = serverId is null ? null : times.FirstOrDefault(r => r.ServerId == serverId && string.Equals(r.CollectorName, name, StringComparison.OrdinalIgnoreCase));
            var minute = (ownTime ?? fleetTime)?.RunAtMinute;
            var databases = own?.Databases ?? fleet?.Databases;
            list.Add(new JsonObject
            {
                ["collector"] = name,
                ["enabled"] = own?.Enabled ?? fleet?.Enabled ?? def.DefaultEnabled,
                ["frequency_minutes"] = own?.FrequencyMinutes ?? fleet?.FrequencyMinutes ?? def.FrequencyMinutes,
                ["run_at"] = minute is int m and >= 0 ? CollectorRunTime.Format(m) : minute is null ? "" : "none",
                ["retention_days"] = fleet?.RetentionDays ?? def.RetentionDays,
                ["databases"] = databases is null ? "" : string.Join(", ", databases),
                ["source"] = own is not null || ownTime is not null ? "This server" : fleet is not null || fleetTime is not null ? "All servers" : "Default",
            });
        }

        return new JsonObject { ["collectors"] = list };
    }

    /* One tool call per changed cell, in order, stopping at the first refusal. The writes before it stand, and the answer says how many. */
    private static async Task<(int Status, JsonObject Body)> ApplyScheduleChangesAsync(
        NpgsqlDataSource source, JsonObject body, ILogger logger, CancellationToken ct)
    {
        var server = Text(body, "server_name");
        if (body["changes"] is not JsonArray changes)
        {
            return (StatusCodes.Status400BadRequest, new JsonObject { ["error"] = "changes is required: a list of collector edits." });
        }

        var saved = 0;
        foreach (var change in changes.OfType<JsonObject>())
        {
            var collector = Text(change, "collector") ?? string.Empty;
            var calls = new List<Func<Task<string>>>();
            if (change["enabled"]?.GetValueKind() == JsonValueKind.True)
            {
                calls.Add(() => DarlingMcpCollectorScheduleTools.EnableCollector(source, collector, server, false, logger, ct));
            }
            else if (change["enabled"]?.GetValueKind() == JsonValueKind.False)
            {
                calls.Add(() => DarlingMcpCollectorScheduleTools.DisableCollector(source, collector, server, false, logger, ct));
            }

            foreach (var column in new[] { "frequency_minutes", "retention_days" })
            {
                if (!change.ContainsKey(column))
                {
                    continue;
                }

                int? number = null;
                if (change[column] is JsonValue value)
                {
                    if (value.GetValueKind() != JsonValueKind.Number || !value.TryGetValue<int>(out var parsed))
                    {
                        return Refused($"{column} must be a whole number.");
                    }

                    number = parsed;
                }

                calls.Add(column == "frequency_minutes"
                    ? () => DarlingMcpCollectorScheduleTools.SetCollectorFrequency(source, collector, number, number is null, server, logger, ct)
                    /* Days kept are one value for every server, so a change from a server's page is refused by the tool. */
                    : () => DarlingMcpCollectorScheduleTools.SetCollectorRetention(source, collector, number, number is null, server, logger, ct));
            }

            if (Text(change, "run_at") is { } runAt)
            {
                calls.Add(() => DarlingMcpCollectorScheduleTools.SetCollectorRunAt(source, collector, runAt.Length == 0 ? "default" : runAt, server, logger, ct));
            }

            if (Text(change, "databases") is { } databases)
            {
                var clear = databases.Trim().Length == 0;
                calls.Add(() => DarlingMcpCollectorScheduleTools.SetCollectorDatabases(source, collector, clear ? null : databases, clear, server, logger, ct));
            }

            foreach (var call in calls)
            {
                var (status, answer) = ToolAnswer(await call());
                if (status != StatusCodes.Status200OK)
                {
                    answer["error"] = $"{collector}: {answer["error"]}" + (saved > 0 ? $" ({saved} earlier changes were saved.)" : "");
                    return (status, answer);
                }

                saved++;
            }
        }

        return (StatusCodes.Status200OK, new JsonObject { ["status"] = "changed", ["saved"] = saved });

        static (int, JsonObject) Refused(string message) => (StatusCodes.Status400BadRequest, new JsonObject { ["error"] = message });
    }
}
