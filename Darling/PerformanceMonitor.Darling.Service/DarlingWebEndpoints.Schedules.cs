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
using System.IO;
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
    /// cannot differ. Writes are Admin writes, as threshold overrides are: they need <c>application/json</c>, and a sign-in that
    /// cannot make them is answered 403 with a reason code.
    /// </summary>
    internal static void MapScheduleAndStateEditors(WebApplication app, NpgsqlDataSource postgres, ILogger logger, bool managedStore = false,
        WebAdminArm? adminArm = null)
    {
        var adminWritesOff = DarlingWebStoreWrites.AdminWritesOff(managedStore, adminArm);
        var refusedSentence = DarlingWebStoreWrites.Refused("change collector schedules or database states", managedStore, adminWritesOff: adminWritesOff);

        /* What this sign-in can write without asking the store: null when the store's grants decide. */
        (string Sentence, string Reason)? SeatRefusal(HttpContext context)
        {
            if (!DarlingWebSeat.FromContext(context).CanEdit)
            {
                return (ReadOnlyAccountText, DarlingWebStoreWrites.RefusalReason.ReadOnlySeat);
            }

            /* The managed web login holds a grant on the state table, so only the admin seat's pool may write here. */
            return adminWritesOff || (managedStore && !DarlingWebSeat.IsSignedInAdmin(context))
                ? (refusedSentence, DarlingWebStoreWrites.RefusalReason.ForStore(adminWritesOff))
                : null;
        }

        Task<bool> HoldsAsync(HttpContext context, string[] tables) =>
            HoldsEditorGrantsAsync(WebAdminArm.SourceFor(adminArm, context, postgres), tables, context.RequestAborted);

        /* A write that has started runs to its end when the caller leaves (each has its own deadline), so the log always names who made it. */
        var writeToEnd = CancellationToken.None;

        async Task<(int Status, JsonObject Body)> WithAccessAsync(HttpContext context, string[] tables, (int Status, JsonObject Body) answer)
        {
            if (answer.Status == StatusCodes.Status200OK)
            {
                var refusal = SeatRefusal(context)?.Sentence ?? (await HoldsAsync(context, tables) ? null : refusedSentence);
                answer.Body["can_edit"] = refusal is null;
                answer.Body["edit_note"] = refusal;
            }

            return answer;
        }

        Task<IResult> WriteAsync(HttpContext context, string route, string[] tables, string[] keys, Func<JsonObject, Task<(int Status, JsonObject Body)>> write) =>
            WriteEditorAsync(context, route, logger, SeatRefusal(context), refusedSentence, () => HoldsAsync(context, tables), keys, async body =>
                await PartialNameRefusalAsync(WebAdminArm.SourceFor(adminArm, context, postgres), Text(body, "server_name"), context.RequestAborted)
                    ?? await write(body));

        void LogWrite(HttpContext context, string route, string? server, string what, string columns) =>
            logger.LogInformation("Web editor write {Route}: {Server}, {What}, changed {Columns}, by {Editor}",
                route, string.IsNullOrWhiteSpace(server) ? "every server" : server, what, columns, DarlingWebSeat.FromContext(context).EditorPrincipal);

        app.MapGet("/api/database-states", async (HttpContext context) =>
        {
            return await AnswerEditorAsync(context, "/api/database-states", logger, async () =>
            {
                var server = context.Request.Query["server_name"].ToString();
                return await PartialNameRefusalAsync(postgres, server, context.RequestAborted)
                    ?? await WithAccessAsync(context, StateTables, ToolAnswer(await DarlingMcpDatabaseStateTools.ReadExpectationsAsync(
                        postgres, server, null, int.MaxValue, context.RequestAborted)));
            });
        });

        app.MapPut("/api/database-states", async (HttpContext context) =>
        {
            return await WriteAsync(context, "/api/database-states", StateTables, ["server_name", "database_name", "expected_state", "reset"], async body =>
            {
                var source = WebAdminArm.SourceFor(adminArm, context, postgres);
                var server = Text(body, "server_name") ?? string.Empty;
                var database = Text(body, "database_name") ?? string.Empty;
                if (body["reset"]?.GetValueKind() != JsonValueKind.True)
                {
                    var result = ToolAnswer(await DarlingMcpDatabaseStateTools.SetDatabaseStateExpected(
                        source, server, database, Text(body, "expected_state") ?? string.Empty, logger, writeToEnd));
                    if (result.Status == StatusCodes.Status200OK && Text(result.Body, "status") != "unchanged")
                    {
                        LogWrite(context, "/api/database-states", server, database, "expected_state");
                    }

                    return result;
                }

                /* The Viewer's "Reset Selected to Last Known State", which no MCP tool does: the store's one command for it. */
                var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(source, server, context.RequestAborted, NameClash.Refuse);
                if (error is not null)
                {
                    return ToolAnswer(error);
                }

                await using var command = DatabaseStateExpectedStore.CreateResetToCurrentCommand(source, resolved.ServerId, database, McpCommandDeadlines.ReadSeconds);
                if (await command.ExecuteNonQueryAsync(writeToEnd) == 0)
                {
                    return (StatusCodes.Status404NotFound, new JsonObject { ["error"] = $"{database} is not listed for {server}, so nothing was reset." });
                }

                LogWrite(context, "/api/database-states", server, database, "expected_state (reset)");
                return (StatusCodes.Status200OK, new JsonObject { ["status"] = "set" });
            });
        });

        app.MapGet("/api/collector-schedules", async (HttpContext context) =>
        {
            return await AnswerEditorAsync(context, "/api/collector-schedules", logger, async () =>
            {
                var server = context.Request.Query["server_name"].ToString();
                if (await PartialNameRefusalAsync(postgres, server, context.RequestAborted) is { } refusal)
                {
                    return refusal;
                }

                using var scopeError = new System.IO.StringWriter();
                var scope = await DarlingCliCommands.ResolveCollectorScopeAsync(postgres, string.IsNullOrWhiteSpace(server) ? null : server, scopeError);
                if (scope.FailureExitCode == DarlingCliCommands.CollectorToggleExitCode.StoreUnavailable)
                {
                    /* This text carries the driver's own message (the store's address), so it goes to the log only. */
                    throw new InvalidOperationException(scopeError.ToString().Trim());
                }

                if (scope.FailureExitCode is not null)
                {
                    return (StatusCodes.Status400BadRequest, new JsonObject { ["error"] = scopeError.ToString().Trim() });
                }

                return await WithAccessAsync(context, ScheduleTables, (StatusCodes.Status200OK, EffectiveSchedules(
                    await DarlingCliCommands.ReadCollectorScheduleRowsAsync(postgres, null, context.RequestAborted),
                    await DarlingCliCommands.ReadCollectorRunTimeRowsAsync(postgres, null, context.RequestAborted),
                    scope.ServerId)));
            });
        });

        app.MapPut("/api/collector-schedules", async (HttpContext context) =>
        {
            return await WriteAsync(context, "/api/collector-schedules", ScheduleTables, ["server_name", "changes"], async body =>
                await ApplyScheduleChangesAsync(WebAdminArm.SourceFor(adminArm, context, postgres), body, logger,
                    (collector, columns) => LogWrite(context, "/api/collector-schedules", Text(body, "server_name"), collector, columns),
                    context.RequestAborted));
        });

        app.MapPost("/api/collector-schedules/reset", async (HttpContext context) =>
        {
            return await WriteAsync(context, "/api/collector-schedules/reset", ScheduleTables, ["server_name"], async body =>
            {
                var result = ToolAnswer(await DarlingMcpCollectorScheduleTools.ResetCollectorSchedules(
                    WebAdminArm.SourceFor(adminArm, context, postgres), Text(body, "server_name"), logger, writeToEnd));
                if (result.Status == StatusCodes.Status200OK && Text(result.Body, "status") != "unchanged")
                {
                    LogWrite(context, "/api/collector-schedules/reset", Text(body, "server_name"), "every collector", "all schedule columns and run times");
                }

                return result;
            });
        });

        app.MapPost("/api/collector-schedules/apply-default-to-all", async (HttpContext context) =>
        {
            return await WriteAsync(context, "/api/collector-schedules/apply-default-to-all", ScheduleTables, [], async _ =>
            {
                var source = WebAdminArm.SourceFor(adminArm, context, postgres);
                var rows = await DarlingCliCommands.ReadCollectorScheduleRowsAsync(source, null, context.RequestAborted);
                var times = await DarlingCliCommands.ReadCollectorRunTimeRowsAsync(source, null, context.RequestAborted);
                var (scheduleRows, runTimes) = (0, 0);
                try
                {
                    foreach (var serverId in rows.Select(r => r.ServerId).Concat(times.Select(t => t.ServerId)).OfType<int>().Distinct())
                    {
                        context.RequestAborted.ThrowIfCancellationRequested();
                        var removed = await CollectorScheduleSql.ResetScopeAsync(source, serverId, ServiceCommandDeadlines.CommandPlaneSeconds, writeToEnd);
                        (scheduleRows, runTimes) = (scheduleRows + removed.ScheduleRows, runTimes + removed.RunTimes);
                    }
                }
                finally
                {
                    /* Each server's rows go in their own transaction, so a run that stops partway has still changed the servers before it. */
                    if (scheduleRows + runTimes > 0)
                    {
                        LogWrite(context, "/api/collector-schedules/apply-default-to-all", "every server with its own values", "every collector",
                            $"{scheduleRows} schedule rows and {runTimes} run times removed");
                    }
                }

                return (StatusCodes.Status200OK, new JsonObject { ["status"] = "changed", ["schedule_rows"] = scheduleRows, ["run_times"] = runTimes });
            });
        });
    }

    private const int MaxEditorBodyBytes = 64 * 1024;
    private const int MaxScheduleChanges = 1000;
    private static readonly string[] ScheduleTables = ["config.config_collector_schedules", "config.config_collector_run_times"];
    private static readonly string[] StateTables = ["config.database_state_expected"];

    /* The page sends full names. A part of one is refused, so the edits of a server that is gone cannot reach a server whose name contains it (#13423). */
    private static async Task<(int Status, JsonObject Body)?> PartialNameRefusalAsync(NpgsqlDataSource source, string? server, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(server))
        {
            return null;
        }

        var (_, error) = await DarlingServerResolver.ResolveLinkAsync(source, server, ct);
        return error is null ? null : ToolAnswer(error);
    }

    /* Whether the login can change every table: column grants count for INSERT and UPDATE. */
    private static async Task<bool> HoldsEditorGrantsAsync(NpgsqlDataSource postgres, string[] tables, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(
            "SELECT bool_and(COALESCE(has_any_column_privilege(current_user, to_regclass(t), 'INSERT') " +
            "AND has_any_column_privilege(current_user, to_regclass(t), 'UPDATE') " +
            "AND has_table_privilege(current_user, to_regclass(t), 'DELETE'), false)) FROM unnest($1::text[]) AS t");
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(tables);
        return await command.ExecuteScalarAsync(ct) is true;
    }

    private static string? Text(JsonObject body, string name) =>
        body[name]?.GetValueKind() == JsonValueKind.String ? body[name]!.GetValue<string>() : null;

    /* A tool's answer as the route's: a refusal is 400 with the tool's own sentence, a failed call throws. */
    private static (int Status, JsonObject Body) ToolAnswer(string json)
    {
        JsonObject answer;
        try
        {
            answer = JsonNode.Parse(json)!.AsObject();
        }
        catch (JsonException)
        {
            /* A registry read that failed answers in plain text: the log gets that text, not a parse error. */
            throw new InvalidOperationException(json);
        }

        var status = answer["status"]?.GetValueKind() == JsonValueKind.String ? answer["status"]!.GetValue<string>() : null;
        if (status == "error")
        {
            /* The tool's text is for the log only: AnswerEditorAsync reports it and answers as for any exception. */
            throw new InvalidOperationException(answer["message"]?.ToString());
        }

        if (status is "invalid" or "refused")
        {
            answer["error"] = answer["message"]?.DeepClone();
            return (StatusCodes.Status400BadRequest, answer);
        }

        return (StatusCodes.Status200OK, answer);
    }

    private static (int Status, JsonObject Body) EditorRefusal((string Sentence, string Reason) refusal) =>
        (StatusCodes.Status403Forbidden, new JsonObject { ["error"] = refusal.Sentence, ["reason"] = refusal.Reason });

    private static async Task<IResult> AnswerEditorAsync(HttpContext context, string route, ILogger logger, Func<Task<(int Status, JsonObject Body)>> answer,
        string? refusedSentence = null)
    {
        var stopwatch = Stopwatch.StartNew();
        try
        {
            var (status, body) = await answer();
            return DarlingWebStatementSweep.JsonText(body, route, logger, stopwatch.ElapsedMilliseconds, context.RequestAborted, status);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.InsufficientPrivilege && refusedSentence is not null)
        {
            var (status, body) = EditorRefusal((refusedSentence, DarlingWebStoreWrites.RefusalReason.StoreRefused));
            return Results.Json(body, statusCode: status);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            DarlingWebFailureLog.Report(logger, route, stopwatch.ElapsedMilliseconds, ex, context.RequestAborted);
            return Results.Json(DarlingWebFailureLog.Body(ex), statusCode: DarlingWebFailureLog.StatusCode(ex));
        }
    }

    /* Order: what needs no store (the seat, the content type, the body), then the store's grants, then the write. */
    private static async Task<IResult> WriteEditorAsync(HttpContext context, string route, ILogger logger, (string Sentence, string Reason)? seatRefusal,
        string refusedSentence, Func<Task<bool>> holdsGrants, string[] keys, Func<JsonObject, Task<(int Status, JsonObject Body)>> write)
    {
        if (seatRefusal is { } early)
        {
            var (status, refusal) = EditorRefusal(early);
            return Results.Json(refusal, statusCode: status);
        }

        if (!IsJsonContentType(context.Request.ContentType))
        {
            return UnsupportedMediaTypeResult();
        }

        JsonObject? body;
        try
        {
            body = JsonNode.Parse(await ReadBoundedBodyAsync(context, MaxEditorBodyBytes)) as JsonObject;
            /* Reading a property is what finds a duplicate key, so it is read here. */
            _ = body?.ContainsKey("server_name");
        }
        catch (InvalidDataException)
        {
            return ErrorResult(BodyTooLargeText(MaxEditorBodyBytes), StatusCodes.Status400BadRequest);
        }
        catch (Exception ex) when (ex is JsonException or ArgumentException)
        {
            body = null;
        }

        if (body is null)
        {
            return ErrorResult("The body must be a JSON object.", StatusCodes.Status400BadRequest);
        }

        var unknown = body.Select(p => p.Key).FirstOrDefault(k => !keys.Contains(k, StringComparer.Ordinal));
        if (unknown is not null)
        {
            return ErrorResult($"Unknown field: {unknown}.", StatusCodes.Status400BadRequest);
        }

        if (body["server_name"] is { } server && server.GetValueKind() != JsonValueKind.String)
        {
            return ErrorResult("server_name must be a string.", StatusCodes.Status400BadRequest);
        }

        if (body["changes"] is JsonArray changes && changes.Count > MaxScheduleChanges)
        {
            return ErrorResult($"changes holds more than {MaxScheduleChanges} entries. Send less data.", StatusCodes.Status400BadRequest);
        }

        return await AnswerEditorAsync(context, route, logger,
            async () => await holdsGrants()
                ? await write(body)
                : EditorRefusal((refusedSentence, DarlingWebStoreWrites.RefusalReason.StoreRefused)),
            refusedSentence);
    }

    /// <summary>Every collector as the scope runs it, by <see cref="CollectorScheduleResolver"/>, the service's own rule (#13424).
    /// Days kept are the all-servers value only, which is the one the purge reads. <c>databases_inherited</c> is false for a server
    /// with its own list, an empty one included, and <c>shared_databases</c> is the all-servers list.</summary>
    internal static JsonObject EffectiveSchedules(
        IReadOnlyList<DarlingCliCommands.CollectorScheduleReadbackRow> rows, IReadOnlyList<DarlingCliCommands.CollectorRunTimeReadbackRow> times, int? serverId)
    {
        /* The all-servers scope resolves over the all-servers rows alone, so the server id asked for matches no row. */
        var fleetRows = CollectorScheduleResolver.MergeRunTimes(
            rows.Where(r => r.ServerId is null).Select(ToOverride).ToList(),
            times.Where(t => t.ServerId is null).Select(ToRunTime).ToList());
        var scopeRows = serverId is null ? fleetRows : CollectorScheduleResolver.MergeRunTimes(
            rows.Select(ToOverride).ToList(), times.Select(ToRunTime).ToList());
        var list = new JsonArray();
        foreach (var (name, def) in CollectorScheduleDefaults.All.OrderBy(p => p.Key, StringComparer.Ordinal))
        {
            var fleet = rows.FirstOrDefault(r => r.ServerId is null && string.Equals(r.CollectorName, name, StringComparison.OrdinalIgnoreCase));
            var own = serverId is null ? null : rows.FirstOrDefault(r => r.ServerId == serverId && string.Equals(r.CollectorName, name, StringComparison.OrdinalIgnoreCase));
            var fleetTime = times.FirstOrDefault(r => r.ServerId is null && string.Equals(r.CollectorName, name, StringComparison.OrdinalIgnoreCase));
            var ownTime = serverId is null ? null : times.FirstOrDefault(r => r.ServerId == serverId && string.Equals(r.CollectorName, name, StringComparison.OrdinalIgnoreCase));
            var runs = CollectorScheduleResolver.ResolveSchedule(name, serverId ?? 0, scopeRows);
            var stored = CollectorScheduleResolver.ValidRunAt(ownTime?.RunAtMinute) ?? CollectorScheduleResolver.ValidRunAt(fleetTime?.RunAtMinute);
            var databases = own?.Databases ?? fleet?.Databases;
            list.Add(new JsonObject
            {
                ["collector"] = name,
                ["enabled"] = runs.Enabled,
                ["frequency_minutes"] = runs.FrequencyMinutes,
                ["run_at"] = runs.RunAtMinute is int m ? CollectorRunTime.Format(m) : stored < 0 ? "none" : "",
                ["retention_days"] = CollectorScheduleResolver.ResolveSchedule(name, serverId ?? 0, fleetRows).RetentionDays,
                ["default_retention_days"] = def.RetentionDays,
                ["databases"] = databases is null ? "" : string.Join(", ", databases),
                ["databases_inherited"] = serverId is not null && own?.Databases is null,
                ["shared_databases"] = fleet?.Databases is null ? "" : string.Join(", ", fleet.Databases),
                ["source"] = own is not null || ownTime is not null ? "This server" : fleet is not null || fleetTime is not null ? "All servers" : "Default",
            });
        }

        return new JsonObject { ["collectors"] = list };

        static ScheduleOverride ToOverride(DarlingCliCommands.CollectorScheduleReadbackRow r) =>
            new(r.ServerId, r.CollectorName, r.FrequencyMinutes, r.RetentionDays, r.Enabled, r.Databases);

        static RunTimeOverride ToRunTime(DarlingCliCommands.CollectorRunTimeReadbackRow r) => new(r.ServerId, r.CollectorName, r.RunAtMinute);
    }

    /* One tool call per changed cell, in order, stopping at the first refusal. The writes before it stand, and the answer says how many. */
    private static async Task<(int Status, JsonObject Body)> ApplyScheduleChangesAsync(
        NpgsqlDataSource source, JsonObject body, ILogger logger, Action<string, string> log, CancellationToken aborted)
    {
        /* A caller that leaves stops the save between two writes, never inside one: a write that is saved is also logged. */
        var ct = CancellationToken.None;
        var server = Text(body, "server_name");
        if (body["changes"] is not JsonArray changes)
        {
            return (StatusCodes.Status400BadRequest, new JsonObject { ["error"] = "changes is required: a list of collector edits." });
        }

        var saved = 0;
        foreach (var change in changes.OfType<JsonObject>())
        {
            var collector = Text(change, "collector") ?? string.Empty;
            var calls = new List<(string Column, Func<Task<string>> Run)>();
            if (change["enabled"]?.GetValueKind() == JsonValueKind.True)
            {
                calls.Add(("enabled", () => DarlingMcpCollectorScheduleTools.EnableCollector(source, collector, server, false, logger, ct)));
            }
            else if (change["enabled"]?.GetValueKind() == JsonValueKind.False)
            {
                calls.Add(("enabled", () => DarlingMcpCollectorScheduleTools.DisableCollector(source, collector, server, false, logger, ct)));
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

                calls.Add((column, column == "frequency_minutes"
                    ? () => DarlingMcpCollectorScheduleTools.SetCollectorFrequency(source, collector, number, number is null, server, logger, ct)
                    /* Days kept are one value for every server, so a change from a server's page is refused by the tool. */
                    : () => DarlingMcpCollectorScheduleTools.SetCollectorRetention(source, collector, number, number is null, server, logger, ct)));
            }

            if (Text(change, "run_at") is { } runAt)
            {
                calls.Add(("run_at", () => DarlingMcpCollectorScheduleTools.SetCollectorRunAt(source, collector, runAt.Length == 0 ? "default" : runAt, server, logger, ct)));
            }

            /* null clears the scope's own list. A blank text does so for all servers, and on one server it is stored as an empty list,
               which keeps the all-servers list out, as the Viewer stores it. */
            if (change.TryGetPropertyValue("databases", out var list) && (list is null || list.GetValueKind() == JsonValueKind.String))
            {
                var databases = list?.GetValue<string>();
                var clear = databases is null || (string.IsNullOrWhiteSpace(server) && databases.Trim().Length == 0);
                calls.Add(("databases", () => DarlingMcpCollectorScheduleTools.SetCollectorDatabases(source, collector, clear ? null : databases, clear, server, logger, ct)));
            }

            var changed = new List<string>();
            try
            {
                foreach (var (column, run) in calls)
                {
                    aborted.ThrowIfCancellationRequested();
                    var (status, answer) = ToolAnswer(await run());
                    if (status != StatusCodes.Status200OK)
                    {
                        answer["error"] = $"{collector}: {answer["error"]}" + (saved > 0 ? $" ({saved} earlier changes were saved.)" : "");
                        return (status, answer);
                    }

                    if (Text(answer, "status") != "unchanged")
                    {
                        changed.Add(column);
                    }

                    saved++;
                }
            }
            finally
            {
                if (changed.Count > 0)
                {
                    log(collector, string.Join(", ", changed));
                }
            }
        }

        return (StatusCodes.Status200OK, new JsonObject { ["status"] = "changed", ["saved"] = saved });

        static (int, JsonObject) Refused(string message) => (StatusCodes.Status400BadRequest, new JsonObject { ["error"] = message });
    }
}
