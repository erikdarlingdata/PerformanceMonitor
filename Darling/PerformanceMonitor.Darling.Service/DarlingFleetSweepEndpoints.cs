/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Service.Hosting;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.Mcp;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The read-only <c>/api/sweeps</c> routes behind the dashboard's Fleet Sweeps page: sweep timeline, one sweep's
/// document, and the watch-item worklist (#3466). Dedicated endpoints like <c>/api/fleet</c>, not <c>/api/read/{tool}</c> mirrors,
/// so <see cref="DarlingWebEndpoints.ExcludedToolNames"/> is untouched.
/// <para>Every route is a GET, so both seats reach all of them and nothing consults <c>CanEdit</c>. Reads run on the viewer pool.</para>
/// <para>The timeline takes <c>hours</c> (default 1) and <c>as_of</c>, validated by <see cref="McpHelpers.ValidateWindow"/> like
/// every windowed MCP read (#2506). An out-of-range span is refused, not clamped, because a clamped answer reads as the asked window.</para>
/// <para>The cadence knob is only read, from <c>/api/read/get_alert_settings</c>. Writes belong to the Settings window and
/// <c>update_alert_settings</c>.</para>
/// </summary>
internal static class DarlingFleetSweepEndpoints
{
    /// <summary>The default timeline span: one hour — the owner's ruling ("configurable spans of
    /// time though, default hourly"), which at the shipped hourly cadence lands the page on the
    /// newest sweep with the span control as the way into history.</summary>
    internal const int DefaultSpanHours = 1;

    /// <summary>
    /// Watch-item states a caller may ask for, derived from <see cref="FleetSweepWatchStateMachine"/>. Absent <c>?state=</c>
    /// means open UNION carried in one read (<see cref="FleetSweepStore.GetOpenAndCarriedWatchItemsSql"/>), because the open state lasts one sweep.
    /// </summary>
    internal static readonly IReadOnlyList<string> KnownWatchStates = new[]
    {
        FleetSweepWatchStateMachine.Pending,
        FleetSweepWatchStateMachine.Open,
        FleetSweepWatchStateMachine.Carried,
        FleetSweepWatchStateMachine.Closed,
    };

    /// <summary>
    /// Binds and validates the timeline's span knobs, pure over the raw strings. An unreadable <c>hours</c> is refused,
    /// not defaulted (#3287). A readable one goes through <see cref="McpHelpers.ValidateWindow"/>. Returns null and the window,
    /// else the <c>invalid</c> envelope (<see cref="McpHelpers.Refusal"/>, #3739). Routes answer <c>{"error": sentence}</c>
    /// via <see cref="McpHelpers.ErrorMessageOf"/> (see <see cref="SweepError"/>).
    /// </summary>
    internal static string? ValidateSpan(string? rawHours, string? asOf, out int hours, out DateTime endUtc)
    {
        hours = DefaultSpanHours;
        endUtc = DateTime.UtcNow;

        if (rawHours is not null
            && !int.TryParse(rawHours, NumberStyles.Integer, CultureInfo.InvariantCulture, out hours))
        {
            return McpHelpers.Refusal("hours", $"Invalid hours value '{rawHours}'. Expected a whole number of hours (1-{WebReadReach.All["get_sweep_reports"].MaxHours}).");
        }

        /* The ceiling is get_sweep_reports' WebReadReach row, the number the sweeps page reads from the catalog, so the page and this
           endpoint share one source (#5562 review r1 L7). The row stays at the default, so this is not an opted-in validator. */
        return DarlingReadWindow.Validate(hours, asOf, WebReadReach.All["get_sweep_reports"].MaxHours, out endUtc);
    }

    /// <summary>
    /// Validates the watch-item <c>?state=</c> filter: null selects the default view, an unknown state is refused naming the legal values,
    /// since an empty answer to a typo reads as a clean worklist. The refusal is the <c>invalid</c> envelope (#3739), with
    /// <paramref name="parameterName"/> under <c>hints.parameter</c> because the web feed says <c>state</c> and <c>get_sweep_reports</c> says <c>watch_state</c>.
    /// </summary>
    internal static string? ValidateWatchState(string? state, string parameterName = "state")
    {
        if (state is null || KnownWatchStates.Contains(state, StringComparer.Ordinal))
        {
            return null;
        }

        return McpHelpers.Refusal(parameterName, $"Unknown state '{state}'. Legal values: {string.Join(", ", KnownWatchStates)}; omit for open + carried.");
    }

    /// <summary>
    /// The worklist's names map (#3482), read only when the worklist names a server. One read scans the retained verdict history
    /// (<see cref="FleetSweepStore.GetSweepServerNamesAsync"/>, see its SQL doc). Log-and-degrade: a failed read costs the names
    /// (the client falls back to the bare id), never the worklist. Shared with <c>get_sweep_reports</c> like <see cref="ValidateWatchState"/>.
    /// </summary>
    internal static async Task<Dictionary<int, string>> ReadWatchItemNamesAsync(
        NpgsqlDataSource postgres,
        IReadOnlyList<FleetSweepWatchItem> items,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        return await FleetSweepStore.GetWatchItemNamesAsync(postgres, items, logger, cancellationToken);
    }

    /// <summary>
    /// Maps the sweep feed's routes, called once from <see cref="DarlingWebEndpoints.MapAll"/> after the auth middleware.
    /// Refusals are 400 <c>{"error"}</c>, absence 404, a store fault 500 <c>{"error"}</c>. Nothing swallows a fault into an empty answer
    /// (#4315), and both routes reach the #4276 backstop with no local catch (#4293).
    /// <para><paramref name="logger"/> is the host service's logger, never <c>app.Logger</c>: the web host clears the app's logging
    /// providers, so <c>app.Logger</c> writes nowhere (#3473). Passed by parameter because these routes are mapped directly.</para>
    /// </summary>
    internal static void Map(WebApplication app, NpgsqlDataSource postgres, ILogger logger,
        ReadAdmission? readAdmission = null, ReadLatencyRecorder? readLatencyRecorder = null)
    {
        /* The timeline: runs inside the caller's span, newest first, each with its document embedded.
           Both bounds are computed HERE from the caller's knobs and handed to the store (#2506). */
        app.MapGet("/api/sweeps", async (HttpContext context) =>
        {
            var error = ValidateSpan(
                Query(context, "hours") ?? Query(context, "hours_back"),
                Query(context, "as_of"),
                out var hours, out var endUtc);
            if (error is not null)
            {
                return SweepError(error, StatusCodes.Status400BadRequest);
            }

            var startUtc = endUtc.AddHours(-hours);
            var sweepsBand = ReadWindowBand.Of(hours);
            /* #5506 part 3 (round 1, M3): admitted, and recorded, under the MCP twin get_sweep_reports and its window band, like /api/fleet (D8). */
            using var readScope = ReadScope.Open(logger);
            using var ticket = await DarlingWebEndpoints.AdmitWebRouteAsync(readAdmission, SweepReportsRoute, sweepsBand, context, readLatencyRecorder, readScope.Scope);
            if (ticket.Refusal is { } refusal)
            {
                return DarlingWebEndpoints.BusyResult(refusal);
            }

            using var run = new DarlingWebEndpoints.WebRouteRun(readLatencyRecorder, SweepReportsRoute, sweepsBand, context, readScope.Scope);
            var runs = await FleetSweepStore.GetSweepsBySpanAsync(
                postgres, startUtc, endUtc, context.RequestAborted);

            if (DarlingWebSeat.FromContext(context).AllowedTagIds is { } tags)
            {
                var ids = await DarlingWebEndpoints.AllowedWebServerIdsAsync(postgres, context, context.RequestAborted);
                runs = await DarlingWebEndpoints.ScopeSweepsAsync(postgres, runs, ids, context.RequestAborted);
            }

            run.Complete(ReadOutcome.Ok);
            return JsonResult(FleetSweepPresentation.BuildTimelineNode(runs, startUtc, endUtc));
        });

        /* The newest sweep in full — the page's landing document. 404 with the honest sentence when
           the store holds no sweep yet (a fresh install, or the engine disabled), which the page
           renders as its empty state rather than an error. */
        app.MapGet("/api/sweeps/latest", async (HttpContext context) =>
        {
            /* #4283: no local catch. A store-fault throw here used to answer 500 with ex.Message; the #4281
               top-of-pipeline backstop (MapAll wires this route after it) now answers it — the loud shape is
               still a 500 (503 for a caught statement_timeout) the page renders red, never a 404 that reads
               as "no sweeps", because a store fault is never the null BuildDetailAsync sees on a genuine miss. */
            /* #5506 part 3 (round 1, M3): admitted, and recorded, under the MCP twin get_sweep_reports and its window band, like /api/fleet (D8). */
            using var readScope = ReadScope.Open(logger);
            using var ticket = await DarlingWebEndpoints.AdmitWebRouteAsync(readAdmission, SweepReportsRoute, ReadWindowBand.None, context, readLatencyRecorder, readScope.Scope);
            if (ticket.Refusal is { } refusal)
            {
                return DarlingWebEndpoints.BusyResult(refusal);
            }

            using var routeRun = new DarlingWebEndpoints.WebRouteRun(readLatencyRecorder, SweepReportsRoute, ReadWindowBand.None, context, readScope.Scope);
            var run = await FleetSweepStore.GetLatestSweepAsync(postgres, context.RequestAborted);
            if (run is null)
            {
                routeRun.Complete(ReadOutcome.Ok);
                return SweepError("No sweep has been recorded yet.", StatusCodes.Status404NotFound);
            }

            var document = await BuildDetailAsync(postgres, run, context);
            routeRun.Complete(ReadOutcome.Ok);
            return JsonResult(document);
        });

        /* One sweep in full, by id — the timeline click-through. 404 means genuinely absent (pruned
           by retention, or never recorded); a store fault is the 500 arm, per the store read's doc. */
        app.MapGet("/api/sweeps/{id:long}", async (HttpContext context, long id) =>
        {
            /* #4283: no local catch — see /api/sweeps/latest's comment above. */
            /* #5506 part 3 (round 1, M3): admitted, and recorded, under the MCP twin get_sweep_reports and its window band, like /api/fleet (D8). */
            using var readScope = ReadScope.Open(logger);
            using var ticket = await DarlingWebEndpoints.AdmitWebRouteAsync(readAdmission, SweepReportsRoute, ReadWindowBand.None, context, readLatencyRecorder, readScope.Scope);
            if (ticket.Refusal is { } refusal)
            {
                return DarlingWebEndpoints.BusyResult(refusal);
            }

            using var routeRun = new DarlingWebEndpoints.WebRouteRun(readLatencyRecorder, SweepReportsRoute, ReadWindowBand.None, context, readScope.Scope);
            var run = await FleetSweepStore.GetSweepAsync(postgres, id, context.RequestAborted);
            if (run is null)
            {
                routeRun.Complete(ReadOutcome.Ok);
                return SweepError("Sweep not found.", StatusCodes.Status404NotFound);
            }

            var document = await BuildDetailAsync(postgres, run, context);
            routeRun.Complete(ReadOutcome.Ok);
            return JsonResult(document);
        });

        /* The watch-item worklist. Default = open + carried in ONE store read; ?state= narrows to a
           named state (closed is how the history is asked for); an unknown state is refused. */
        app.MapGet("/api/sweeps/watch-items", async (HttpContext context) =>
        {
            var state = Query(context, "state");
            var error = ValidateWatchState(state);
            if (error is not null)
            {
                return SweepError(error, StatusCodes.Status400BadRequest);
            }

            /* #5506 part 3 (round 1, M3): admitted, and recorded, under the MCP twin get_sweep_reports and its window band, like /api/fleet (D8). */
            using var readScope = ReadScope.Open(logger);
            using var ticket = await DarlingWebEndpoints.AdmitWebRouteAsync(readAdmission, SweepReportsRoute, ReadWindowBand.None, context, readLatencyRecorder, readScope.Scope);
            if (ticket.Refusal is { } refusal)
            {
                return DarlingWebEndpoints.BusyResult(refusal);
            }

            using var run = new DarlingWebEndpoints.WebRouteRun(readLatencyRecorder, SweepReportsRoute, ReadWindowBand.None, context, readScope.Scope);
            var items = state is null
                ? await FleetSweepStore.GetOpenAndCarriedWatchItemsAsync(postgres, context.RequestAborted)
                : await FleetSweepStore.GetWatchItemsByStateAsync(postgres, state, context.RequestAborted);

            if (DarlingWebSeat.FromContext(context).AllowedTagIds is { } tags)
            {
                var ids = await DarlingWebEndpoints.AllowedWebServerIdsAsync(postgres, context, context.RequestAborted);
                items = items.Where(item => ids.Contains(item.ServerId)).ToList();
            }

            var names = await ReadWatchItemNamesAsync(postgres, items, logger, context.RequestAborted);
            run.Complete(ReadOutcome.Ok);
            return JsonResult(FleetSweepPresentation.BuildWatchItemsNode(items, names));
        });
    }

    /// <summary>The name the sweep routes are admitted and recorded under (#5506 part 3, round 1 M3): their MCP twin's.</summary>
    internal const string SweepReportsRoute = "get_sweep_reports";

    /// <summary>One sweep's full document: the run, its verdicts and, under master-off, the would-have-paged ledger.
    /// THROWS on a store fault (#4315), so a failed child read fails the whole document through the #4276 backstop (see <see cref="Map"/>).</summary>
    private static async Task<JsonObject> BuildDetailAsync(
        NpgsqlDataSource postgres, FleetSweepRun run, HttpContext context)
    {
        var verdicts = await FleetSweepStore.GetServerVerdictsAsync(
            postgres, run.SweepId, context.RequestAborted);

        var ledger = run.AlertsEnabled
            ? new List<FleetSweepWouldHavePagedEntry>()
            : await FleetSweepStore.GetWouldHavePagedAsync(postgres, run.SweepId, context.RequestAborted);

        if (DarlingWebSeat.FromContext(context).AllowedTagIds is { } tags)
        {
            var ids = await DarlingWebEndpoints.AllowedWebServerIdsAsync(postgres, context, context.RequestAborted);
            run = await DarlingWebEndpoints.ScopeSweepAsync(postgres, run, ids, context.RequestAborted);
            verdicts = verdicts.Where(verdict => ids.Contains(verdict.ServerId)).ToList();
            ledger = ledger.Where(entry => ids.Contains(entry.ServerId)).ToList();
        }

        return FleetSweepPresentation.BuildSweepDetailNode(run, verdicts, ledger);
    }

    /// <summary>The first non-empty value for a query key, or null — the read surface's binding rule, which this
    /// calls rather than restates (#5245: a repeated key is its first value, not the values joined by a comma).</summary>
    internal static string? Query(HttpContext context, string key) =>
        DarlingWebEndpoints.First(context, key);

    /// <summary>JSON written verbatim, bypassing any serializer naming policy — the surface's rule.</summary>
    private static IResult JsonResult(JsonNode node) =>
        DarlingWebStatementSweep.JsonText(node, "/api/sweeps", null, 0, CancellationToken.None); // #4348: swept before it is written

    /// <summary>This surface's error body — <c>{"error": sentence}</c>, its own contract since #2506, kept
    /// rather than switched to the read surface's envelope pass-through: <paramref name="message"/> may be the
    /// <c>invalid</c> envelope the shared validators answer since #3739, so the sentence is read out of it
    /// and a web client that reads <c>.error</c> is not handed JSON inside a string.</summary>
    private static IResult SweepError(string message, int statusCode) =>
        DarlingWebStatementSweep.JsonText(new JsonObject { ["error"] = McpHelpers.ErrorMessageOf(message) }, "/api/sweeps", null, 0, CancellationToken.None, statusCode);
}
