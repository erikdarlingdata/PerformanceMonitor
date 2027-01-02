/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.IO;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common.KnownPatterns;
using PerformanceMonitor.Darling.Service.Hosting;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The web known-pattern editor writes (#6334): <c>POST /api/known-patterns</c> (201), <c>PUT /api/known-patterns/{id}</c> and
/// <c>DELETE /api/known-patterns/{id}</c> (200). Like the mute-rule routes: <c>application/json</c> is required on every write (415, CSRF),
/// a bad body is a 400, an unknown id a 404. Writes go through <see cref="PgKnownPatternStore"/> on the viewer-role pool.
/// A server id must name a row in <c>config.config_monitored_servers</c>, the table the store functions check.
/// The refusal text is <see cref="KnownPatternInput.Validate"/>'s, the same in the Viewer.
/// </summary>
internal static class DarlingKnownPatternRoutes
{
    /// <summary>The most request-body bytes a write reads: a note is at most 500 characters, so a few KB is plenty.</summary>
    internal const int MaxBodyBytes = 16 * 1024;

    /// <summary>The answer when the store lacks a known-pattern function. A 400, because the page shows a 403 as a read-only session.</summary>
    internal const string StoreNeedsRolesText =
        "This store's roles predate this known pattern change, so nothing was saved. On your own PostgreSQL, run " + DarlingManagedRoles.ProvisionRolesScriptPath
        + " again on the store, then try again. On a managed or Compose store, restart the Darling service so it provisions the roles again.";

    private static readonly string[] BodyFields =
        ["server_id", "metric_name", "time_of_day", "time_zone", "window_minutes", "note", "expires_at_utc"];

    /// <summary>The PUT field that holds the list's <c>version</c> of the entry when its form opened. Left out, nothing is checked.</summary>
    private const string ExpectedVersionField = "expected_version";

    internal static void Map(WebApplication app, NpgsqlDataSource postgres, ILogger logger)
    {
        PgKnownPatternStore.UseSharedLogger(logger);
        var store = new PgKnownPatternStore(postgres, logger);
        Func<int, Task<string?>> serverLookup = id => PgKnownPatternStore.MonitoredServerNameAsync(postgres, id);

        app.MapPost("/api/known-patterns", async (HttpContext context) =>
        {
            if (!DarlingWebEndpoints.IsJsonContentType(context.Request.ContentType))
            {
                return UnsupportedMediaTypeResult();
            }

            var stopwatch = Stopwatch.StartNew();
            try
            {
                var (input, refusal) = await ReadInputAsync(context, serverLookup);
                if (input is null)
                {
                    return ErrorResult("invalid", StatusCodes.Status400BadRequest, refusal!);
                }

                var principal = DarlingWebSeat.FromContext(context).EditorPrincipal;
                var id = await store.InsertAsync(input, principal, context.RequestAborted);
                logger.LogInformation("Known pattern add by {Principal}: id {Id}", principal, id);
                return IdReceiptResult("created", id, StatusCodes.Status201Created);
            }
            catch (ArgumentException ex)
            {
                return ErrorResult("invalid", StatusCodes.Status400BadRequest, ex.Message);
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedFunction)
            {
                return ErrorResult("store_refused", StatusCodes.Status400BadRequest, StoreNeedsRolesText);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                DarlingWebFailureLog.Report(logger, "/api/known-patterns", stopwatch.ElapsedMilliseconds, ex, context.RequestAborted);
                return Results.Json(DarlingWebFailureLog.Body(ex), statusCode: DarlingWebFailureLog.StatusCode(ex));
            }
        });

        app.MapPut("/api/known-patterns/{id:long}", async (HttpContext context, long id) =>
        {
            if (!DarlingWebEndpoints.IsJsonContentType(context.Request.ContentType))
            {
                return UnsupportedMediaTypeResult();
            }

            var stopwatch = Stopwatch.StartNew();
            try
            {
                var (input, expectedVersion, refusal) = await ReadEditAsync(context, serverLookup);
                if (input is null)
                {
                    return ErrorResult("invalid", StatusCodes.Status400BadRequest, refusal!);
                }

                var editor = DarlingWebSeat.FromContext(context).EditorPrincipal;
                switch (await store.UpdateIfUnchangedAsync(id, input, editor, expectedVersion, context.RequestAborted))
                {
                    case KnownPatternEditResult.Gone:
                        return NotFoundResult();
                    case KnownPatternEditResult.Changed:
                        return ErrorResult("conflict", StatusCodes.Status409Conflict,
                            "Someone else changed this known pattern, so nothing was saved. Close and reopen it.");
                }

                logger.LogInformation("Known pattern edit by {Principal}: id {Id}", editor, id);
                return IdReceiptResult("updated", id);
            }
            catch (ArgumentException ex)
            {
                return ErrorResult("invalid", StatusCodes.Status400BadRequest, ex.Message);
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedFunction)
            {
                return ErrorResult("store_refused", StatusCodes.Status400BadRequest, StoreNeedsRolesText);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                DarlingWebFailureLog.Report(logger, "/api/known-patterns/{id}", stopwatch.ElapsedMilliseconds, ex, context.RequestAborted);
                return Results.Json(DarlingWebFailureLog.Body(ex), statusCode: DarlingWebFailureLog.StatusCode(ex));
            }
        });

        app.MapDelete("/api/known-patterns/{id:long}", async (HttpContext context, long id) =>
        {
            if (!DarlingWebEndpoints.IsJsonContentType(context.Request.ContentType))
            {
                return UnsupportedMediaTypeResult();
            }

            var stopwatch = Stopwatch.StartNew();
            try
            {
                if (!await store.DeleteAsync(id, context.RequestAborted))
                {
                    return NotFoundResult();
                }

                logger.LogInformation("Known pattern delete by {Principal}: id {Id}", DarlingWebSeat.FromContext(context).EditorPrincipal, id);
                return IdReceiptResult("deleted", id);
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedFunction)
            {
                return ErrorResult("store_refused", StatusCodes.Status400BadRequest, StoreNeedsRolesText);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                DarlingWebFailureLog.Report(logger, "/api/known-patterns/{id}", stopwatch.ElapsedMilliseconds, ex, context.RequestAborted);
                return Results.Json(DarlingWebFailureLog.Body(ex), statusCode: DarlingWebFailureLog.StatusCode(ex));
            }
        });
    }

    /// <summary>Reads the body into the store's input, or the reason it cannot be (a malformed body or a field of the wrong type).
    /// The store's own <see cref="KnownPatternInput.Validate"/> check still runs on the result, so its text is what a bad value reads.</summary>
    internal static async Task<(KnownPatternInput? Input, string? Refusal)> ReadInputAsync(HttpContext context, Func<int, Task<string?>> serverLookup)
    {
        var (body, refusal) = await ReadBodyAsync(context);
        return body is null ? (null, refusal) : await BuildInputAsync(body, serverLookup);
    }

    /// <summary>The same for an edit, whose body may also hold <see cref="ExpectedVersionField"/>.</summary>
    private static async Task<(KnownPatternInput? Input, DateTime? ExpectedVersion, string? Refusal)> ReadEditAsync(
        HttpContext context, Func<int, Task<string?>> serverLookup)
    {
        var (body, refusal) = await ReadBodyAsync(context);
        if (body is null)
        {
            return (null, null, refusal);
        }

        var (versionText, versionError) = Str(body, ExpectedVersionField);
        DateTime version = default;
        if (versionError is null && versionText is not null && !PgKnownPatternStore.TryParseVersion(versionText, out version))
        {
            versionError = $"{ExpectedVersionField} must be the version the list gave.";
        }

        if (versionError is not null)
        {
            return (null, null, versionError);
        }

        body.Remove(ExpectedVersionField);
        var (input, inputRefusal) = await BuildInputAsync(body, serverLookup);
        return (input, versionText is null ? null : (DateTime?)version, inputRefusal);
    }

    private static async Task<(JsonObject? Body, string? Refusal)> ReadBodyAsync(HttpContext context)
    {
        using var buffer = new MemoryStream();
        var chunk = new byte[4096];
        int read;
        while ((read = await context.Request.Body.ReadAsync(chunk, context.RequestAborted)) > 0)
        {
            if (buffer.Length + read > MaxBodyBytes)
            {
                return (null, DarlingWebEndpoints.BodyTooLargeText(MaxBodyBytes));
            }

            buffer.Write(chunk, 0, read);
        }

        var text = System.Text.Encoding.UTF8.GetString(buffer.GetBuffer(), 0, (int)buffer.Length);

        try
        {
            if (JsonNode.Parse(text) is not JsonObject parsed)
            {
                return (null, "Request body must be a JSON object.");
            }

            _ = parsed.Count;
            return (parsed, null);
        }
        catch (JsonException)
        {
            return (null, "Request body is not valid JSON.");
        }
        catch (ArgumentException)
        {
            return (null, "Request body has a duplicate field.");
        }
    }

    private static async Task<(KnownPatternInput? Input, string? Refusal)> BuildInputAsync(JsonObject body, Func<int, Task<string?>> serverLookup)
    {
        foreach (var pair in body)
        {
            if (Array.IndexOf(BodyFields, pair.Key) < 0)
            {
                return (null, $"'{pair.Key}' is not a known-pattern field. The fields are {string.Join(", ", BodyFields)}.");
            }
        }

        var (serverId, e1) = Number(body, "server_id");
        var (windowMinutes, e2) = Number(body, "window_minutes");
        var (metric, e3) = Str(body, "metric_name");
        var (timeOfDayText, e4) = Str(body, "time_of_day");
        var (zone, e5) = Str(body, "time_zone");
        var (note, e6) = Str(body, "note");
        var (expiresText, e7) = Str(body, "expires_at_utc");
        var error = e1 ?? e2 ?? e3 ?? e4 ?? e5 ?? e6 ?? e7;
        if (error is not null)
        {
            return (null, error);
        }

        return await PgKnownPatternStore.BuildInputAsync(serverId, metric, timeOfDayText, zone, windowMinutes, note, expiresText, serverLookup);
    }

    private static (int? Value, string? Error) Number(JsonObject body, string name)
    {
        if (body[name] is null)
        {
            return (null, null);
        }

        return body[name] is JsonValue value && value.TryGetValue<int>(out var number)
            ? (number, null)
            : (null, $"{name} must be a whole number or null.");
    }

    private static (string? Value, string? Error) Str(JsonObject body, string name)
    {
        if (body[name] is null)
        {
            return (null, null);
        }

        return body[name] is JsonValue value && value.TryGetValue<string>(out var text)
            ? (text, null)
            : (null, $"{name} must be text or null.");
    }

    /* The helpers' names are the ones WebRouteStatementCensusTests knows as fixed-text writers: an error here carries the store's refusal
       reason (KnownPatternInput.Validate) or a fixed sentence, a receipt carries a status word and an id, never collected text. */
    private static IResult ErrorResult(string status, int statusCode, string message) =>
        Results.Json(new JsonObject { ["status"] = status, ["error"] = message }, statusCode: statusCode);

    private static IResult IdReceiptResult(string status, long id, int statusCode = StatusCodes.Status200OK) =>
        Results.Json(new JsonObject { ["status"] = status, ["id"] = id }, statusCode: statusCode);

    private static IResult NotFoundResult() =>
        ErrorResult("not_found", StatusCodes.Status404NotFound, "Known pattern not found.");

    private static IResult UnsupportedMediaTypeResult() =>
        Results.Json(new JsonObject { ["error"] = "Content-Type must be application/json." }, statusCode: StatusCodes.Status415UnsupportedMediaType);
}
