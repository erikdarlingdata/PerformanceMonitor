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
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// <c>GET /api/alert-notebook</c> (#4222 slice C): the server half of the alert -&gt; notebook MVP. Turns an
/// alert link's <c>server</c> + <c>metric</c> + <c>at</c> + <c>dedup</c> into a bound, read-only notebook
/// definition — the mechanical conversion of <see cref="DarlingTriageEndpoint.SectionsFor"/>'s per-metric
/// reads into <c>{type:"read"}</c> cells, plus the alert this link is ABOUT (dedup-matched, not just
/// nearest-in-time) and a four-arm status answering whether the condition is still live.
///
/// <para><b>Reuses <see cref="DarlingTriageEndpoint"/>, never copies it.</b> The anchor math
/// (<see cref="DarlingTriageEndpoint.ResolveAnchor"/>), the resolution-title aliasing
/// (<see cref="DarlingTriageEndpoint.ResolutionAliases"/>) and the per-metric read list
/// (<see cref="DarlingTriageEndpoint.SectionsFor"/> / <see cref="DarlingTriageEndpoint.DefaultSections"/>) are
/// the SAME members that page already exposed as <c>internal</c>; this endpoint widens nothing new beyond the
/// two lookback constants below, both already declared on that type.</para>
///
/// <para><b>Templates are mechanical for every metric in this slice.</b> The authored blocking/deadlock
/// templates (forensic multi-read layouts) are a LATER slice; every metric here gets <c>mechanical/&lt;metric&gt;</c>
/// v1 — a header cell, a status cell, then one read cell per <see cref="DarlingTriageEndpoint.SectionsFor"/>
/// entry (or the fallback), each carrying <c>server</c>, <c>as_of</c> and an explicit <c>hours</c>/<c>limit</c>.
/// No composed cells are emitted here, so no cell carries an absolute <c>range</c> yet — that is this slice's
/// honest gap, not an oversight (composed panels aren't part of <see cref="DarlingTriageEndpoint.TriageSection"/>
/// at all).</para>
///
/// <para><b>Degrade, never error (#2710).</b> A stale or empty firing — no matching history row, no sections
/// with data — still answers 200 with honest empty cells and a note, exactly like the triage page it sits
/// beside.</para>
///
/// <para><b><c>scope_server</c> is the REGISTRY name, never a display name.</b> A chart (panel) cell names no
/// server, so the page scopes it by this field. The matched alert row's <c>server_name</c> is the display name
/// the snapshot stored, and the compose runner filters on the registry's <c>server_name</c>, so a chart scoped
/// by the display name returned nothing on every server whose two names differ. <see cref="ScopeServerOf"/>
/// resolves the row's <c>server_id</c> (else the link's <c>server</c>) to the registry key; when neither
/// resolves the field is left out and the page says the chart has no server to scope to.</para>
/// </summary>
internal static partial class AlertNotebookEndpoint
{
    /// <summary>The template id/version pair every mechanical conversion carries. Bumped only if the SHAPE of
    /// the mechanical conversion below changes; a new metric added to <see cref="DarlingTriageEndpoint.SectionsByMetric"/>
    /// does not bump it, because the conversion rule — not the per-metric read list — is what "mechanical/…"
    /// versions.</summary>
    internal const int MechanicalTemplateVersion = 2;

    /// <summary>Test-only seam (#4425): counts every call into <see cref="PrefetchAsync"/>, so a unit test can
    /// pin "a no-context family makes zero pre-fetch calls" against the SAME <see cref="ShouldPrefetch"/> gate
    /// <see cref="BuildCellsAsync"/> and <see cref="Map"/> use, instead of only asserting the gate function's
    /// return value in isolation. Never read or reset by production code; a test that reads it must snapshot
    /// the count before and after and diff, since the counter is process-wide and not reset between tests.</summary>
    internal static int s_prefetchCallsForTest;

    /// <summary>Maps <c>GET /api/alert-notebook</c>. Called once from <see cref="DarlingWebEndpoints.MapAll"/>,
    /// after the auth middleware like every sibling route.</summary>
    public static void Map(WebApplication app, NpgsqlDataSource postgres, DarlingAnalysisService analysis, ILogger logger)
        => Map(app, postgres, analysis, logger, null, null);

    /// <summary>The name the notebook is admitted and recorded under (#5506 part 3, round 1 M3): it has no MCP twin, so it
    /// takes its own, as <c>/api/triage</c> takes <c>triage</c>.</summary>
    internal const string NotebookRoute = "alert_notebook";

    internal static void Map(WebApplication app, NpgsqlDataSource postgres, DarlingAnalysisService analysis, ILogger logger,
        ReadAdmission? readAdmission, ReadLatencyRecorder? readLatencyRecorder)
    {
        app.MapGet("/api/alert-notebook", async (HttpContext context) =>
        {
            /* #5506 part 3 (round 1, M3): admitted, and recorded, under its own name (it has no MCP twin) and its window band, like /api/fleet (D8). */
            using var readScope = ReadScope.Open(logger);
            using var ticket = await DarlingWebEndpoints.AdmitWebRouteAsync(readAdmission, NotebookRoute, ReadWindowBand.OneDay, context, readLatencyRecorder, readScope.Scope);
            if (ticket.Refusal is { } refusal)
            {
                return DarlingWebEndpoints.BusyResult(refusal);
            }

            using var run = new DarlingWebEndpoints.WebRouteRun(readLatencyRecorder, NotebookRoute, ReadWindowBand.OneDay, context, readScope.Scope);
            var serverQuery = Query(context, "server");
            var metric = Query(context, "metric");
            var dedup = Query(context, "dedup");
            var now = DateTime.UtcNow;
            var (anchor, asOf) = DarlingTriageEndpoint.ResolveAnchor(Query(context, "at"), now);

            var notes = new JsonArray();

            var fleetLevelStore = DarlingTriageEndpoint.IsFleetLevelStoreServer(serverQuery)
                || DarlingTriageEndpoint.IsFleetLevelStoreMetric(metric);
            var isExternal = IsExternalMetric(metric);

            int? serverId = null;
            string? serverName = serverQuery;
            var unresolvedLink = false;
            var registryFaultReported = false;
            var externalNoServer = false;
            if (!fleetLevelStore && !string.IsNullOrWhiteSpace(serverQuery))
            {
                var resolveStopwatch = Stopwatch.StartNew();
                try
                {
                    var (resolved, error) = await DarlingServerResolver.ResolveLinkAsync(postgres, serverQuery, context.RequestAborted);
                    if (error is null)
                    {
                        serverId = resolved.ServerId;
                        serverName = resolved.ServerName;
                    }
                    else if (error.StartsWith(DarlingServerResolver.RegistryReadFaultPrefix, StringComparison.Ordinal))
                    {
                        DarlingWebFailureLog.Report(logger, "/api/alert-notebook:resolve-server", resolveStopwatch.ElapsedMilliseconds, error, context.RequestAborted);
                        notes.Add((JsonNode)(DarlingWebFailureLog.IsStatementTimeoutSentence(error)
                            ? DarlingWebFailureLog.TimeoutMessage
                            : DarlingWebFailureLog.GenericMessage));
                        unresolvedLink = true;
                        registryFaultReported = true;
                    }
                    else if (isExternal)
                    {
                        /* #8555: an External:<source>:<key> alert's server is whatever its submitter named. When that is not a monitored
                           server the row sits in the no-server bucket: no per-server cell can answer for it and the resolver's "Could not
                           resolve server" is no news, so the page keeps the alert's own card, the way a store self-alert does (#2768). */
                        fleetLevelStore = true;
                        externalNoServer = true;
                    }
                    else
                    {
                        notes.Add((JsonNode)McpHelpers.ErrorMessageOf(error));
                        unresolvedLink = true;
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    DarlingWebFailureLog.Report(logger, "/api/alert-notebook:resolve-server", resolveStopwatch.ElapsedMilliseconds, ex, context.RequestAborted);
                    notes.Add((JsonNode)"Server resolution failed. The service log names what failed.");
                    unresolvedLink = true;
                }
            }

            /* window_end = min(at + 15 min, now) (#4222's spec). The paired window_start = min(Incident
               Since, at) - family lookback only binds a composed cell's absolute range — #2735/#2788 — and
               this mechanical slice emits none (every cell here is a header, status, or read cell; read cells
               take server/as_of/hours, not a range). So window_start is not computed below; the anchor
               minus AlertMatchLookback already scopes the match query itself, same as the triage endpoint. */
            var windowEnd = anchor + DarlingTriageEndpoint.AnchorSlack;
            if (windowEnd > now)
            {
                windowEnd = now;
            }

            JsonNode? alertNode = null;
            AlertIncident? matchedIncident = null;
            DarlingAlertReader.AlertHistoryReadRow? matchedRow = null;
            var alertHistoryStopwatch = Stopwatch.StartNew();
            List<DarlingAlertReader.AlertHistoryReadRow> historyRows = new();
            var historyServerId = externalNoServer ? 0 : serverId;
            try
            {
                /* A disabled or removed server's rows still carry its name and id: an exact, unshared match scopes the reads. */
                if (unresolvedLink)
                {
                    serverId = await DarlingAlertReader.FindLinkedServerIdAsync(
                        postgres, serverQuery!, anchor - DarlingTriageEndpoint.AlertMatchLookback, windowEnd, context.RequestAborted);
                }

                /* An external alert with no server of its own reads the no-server bucket (id 0), never another server's rows. */
                historyServerId = externalNoServer
                    ? await DarlingAlertReader.FindLinkedServerIdAsync(
                        postgres, serverQuery!, anchor - DarlingTriageEndpoint.AlertMatchLookback, windowEnd, context.RequestAborted) ?? 0
                    : serverId;

                /* #7918: dismissed rows are in the match window. Dismissal is the operator's acknowledgement, not a
                   fact about whether the alert fired, and the link names a firing: with the dismissed row left out,
                   the dedup match finds nothing and the nearest-row fallback in MatchAlert shows a different firing
                   of the same metric as this one. The envelope carries the row's dismissed flag so the page can say so. */
                /* A link that names a server with no id reads nothing: a read over every server would show another's row. */
                if (serverId is not null || fleetLevelStore || string.IsNullOrWhiteSpace(serverQuery))
                {
                    /* The metric filters in SQL, so the row cap counts this metric only. */
                    historyRows = await DarlingAlertReader.GetAlertHistoryPageAsync(
                        postgres, anchor - DarlingTriageEndpoint.AlertMatchLookback, windowEnd, historyServerId, 200,
                        includeDismissed: true,
                        filter: new DarlingAlertReader.AlertHistoryFilter(string.IsNullOrWhiteSpace(metric) ? null : metric.Trim(), null),
                        cancellationToken: context.RequestAborted);
                }

                (matchedRow, matchedIncident) = MatchAlert(historyRows, metric, dedup, anchor);

                if (matchedRow is not null)
                {
                    alertNode = AlertRowNode(matchedRow, matchedIncident);
                }
                else
                {
                    notes.Add((JsonNode)(
                        "No matching alert-history row was found near this instant - the row may have aged " +
                        "past retention, or the link predates delivery logging. The cells below still cover " +
                        "the window."));
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                DarlingWebFailureLog.Report(logger, "/api/alert-notebook:alert-history", alertHistoryStopwatch.ElapsedMilliseconds, ex, context.RequestAborted);
                notes.Add((JsonNode)"Alert-history lookup failed. The service log names what failed.");
            }

            /* The registry name the page scopes the charts by. matchedRow.ServerName is the snapshot's display
               name, which the compose runner's server_name filter does not match; resolve the row's server_id
               (else the link's server) to servers.server_name here and send that. */
            var (scopeServer, scopeReadFailed) = await ResolveScopeServerAsync(
                postgres, matchedRow, fleetLevelStore ? null : serverQuery, unresolvedLink ? serverId : null,
                notes, logger, "/api/alert-notebook:scope-server", registryFaultReported, context.RequestAborted);

            /* #4755: status arms 1 and 2 read the FIRST resolution row and the FIRST later firing straight from
               the store -- two targeted reads with no window and no shared row cap (see ReadStatusRowsAsync) --
               instead of scanning the 24-hour, 200-row, newest-first window the match read above uses. That
               window missed a resolution that landed later than 24 hours and one that sat behind 200 newer rows
               (a fleet-level alert has no server id, so one cap covered every server). The match read above
               stays for the alert match. */
            List<DarlingAlertReader.AlertHistoryReadRow> statusHistoryRows = new();
            var statusHistoryStopwatch = Stopwatch.StartNew();
            try
            {
                statusHistoryRows = await ReadStatusRowsAsync(
                    postgres, historyServerId, fleetLevelStore, metric, anchor, now, matchedRow, context.RequestAborted);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                DarlingWebFailureLog.Report(logger, "/api/alert-notebook:status-history", statusHistoryStopwatch.ElapsedMilliseconds, ex, context.RequestAborted);
                notes.Add((JsonNode)"Status lookup failed. The service log names what failed.");
            }

            var status = await ResolveStatusAsync(
                postgres, historyServerId, fleetLevelStore, metric, anchor, now, statusHistoryRows, matchedRow, logger, context.RequestAborted);

            var lookbackHours = FamilyLookbackHours(metric);
            var trimmedMetric = string.IsNullOrWhiteSpace(metric) ? null : metric.Trim();

            JsonArray cells;
            string templateId;
            int templateVersion;

            /* #4223: reports (the collector-cost digest, the fleet sweep rollup, the analysis singles
               digest) declare no notebook at all, mechanical or authored -- checked BEFORE BuildCellsAsync
               (and so before either template path it resolves to) so a report never reaches pre-fetch or a
               template. Same 200-with-notes degrade every other empty/stale link on this endpoint takes
               (class summary's "degrade, never error"): no cells, an honest note, and for the one report
               with somewhere to send a reader, the note names it. */
            if (IsDeclaredNoNotebook(trimmedMetric))
            {
                cells = new JsonArray();
                templateId = "none/reports";
                templateVersion = 0;
                notes.Add((JsonNode)(
                    string.Equals(trimmedMetric, TriageLink.FleetSweepRollupMetric, StringComparison.Ordinal)
                        ? "Reports have no notebook; the Fleet Sweep Rollup opens the sweeps page."
                        : "Reports have no notebook."));
            }
            else
            {
                /* An unresolved link's panels read the registry name of the server its rows belong to, or nothing: the link's own
                   text would match part of another server's name, and no server at all picks the only one there is. */
                (cells, templateId, templateVersion) = await BuildCellsAsync(
                    metric, unresolvedLink ? scopeServer ?? serverName : serverName, asOf, windowEnd, serverId, anchor, postgres,
                    analysis, logger, notes, matchedIncident, matchedRow, status, lookbackHours, context.RequestAborted);
                if (unresolvedLink && scopeServer is null)
                {
                    LeaveOutServerCells(cells, notes, explain: !scopeReadFailed);
                }
            }

            var body = new JsonObject
            {
                ["alert"] = alertNode,
                ["status"] = status,
                ["notes"] = notes,
                ["template"] = new JsonObject
                {
                    ["id"] = templateId,
                    ["version"] = templateVersion,
                },
                ["definition"] = new JsonObject
                {
                    ["kind"] = "notebook",
                    ["cells"] = cells,
                },
            };

            if (scopeServer is not null)
            {
                body["scope_server"] = scopeServer;
            }

            /* #4348: the notebook's own body carries the alert row's text, so it is swept whole. */
            run.Complete(ReadOutcome.Ok);
            return DarlingWebStatementSweep.JsonText(body, "/api/alert-notebook", logger, 0, context.RequestAborted);
        });
    }

    /// <summary>The registry name (<c>servers.server_name</c>) the page scopes this notebook's chart cells by, or
    /// null when nothing resolves. The matched alert row's <c>server_id</c> names its server exactly, so that
    /// wins: the row's <c>server_name</c> is the display name the snapshot stored, not the registry key the
    /// compose runner filters on. With no matched row the link's own <c>server</c> is resolved the way every
    /// other server-scoped web read resolves one (<see cref="DarlingServerResolver"/>), except that only the whole
    /// registry name or display name counts (#12681). With no matched row, <paramref name="linkedServerId"/> (the one server
    /// an unresolved link's stored history names) comes next, so a renamed server's old name still scopes (#12698). A name several servers answer to resolves to nothing here: the resolver
    /// refuses it, and no scope beats the wrong scope, so the page leaves <c>scope_server</c> out instead of
    /// scoping the charts to whichever of them sorts first (what it did before the resolver refused such a name).
    /// A blank link server resolves to nothing here, never to the only registered server.</summary>
    internal static string? ScopeServerOf(
        IReadOnlyList<RegisteredServer> registry,
        DarlingAlertReader.AlertHistoryReadRow? matchedRow,
        string? linkServer,
        int? linkedServerId = null)
    {
        if ((matchedRow?.ServerId ?? linkedServerId) is { } rowServerId)
        {
            return registry.FirstOrDefault(s => s.ServerId == rowServerId)?.ServerName;
        }

        if (string.IsNullOrWhiteSpace(linkServer))
        {
            return null;
        }

        var (resolved, error) = DarlingServerResolver.ResolveOrError(registry, linkServer);
        if (error is not null)
        {
            return null;
        }

        var row = registry.FirstOrDefault(s => s.ServerId == resolved.ServerId);
        return DarlingServerResolver.IsFullName(linkServer, resolved.ServerName, row?.DisplayName) ? resolved.ServerName : null;
    }

    internal const string ServerCellsLeftOutNote =
        "No monitored server matched this link's server by its full name, so the panels that read a server are left out.";

    /// <summary>Removes the read and chart cells, for a link with no monitored server behind it (#12681).</summary>
    private static void LeaveOutServerCells(JsonArray cells, JsonArray notes, bool explain)
    {
        var removed = false;
        for (var i = cells.Count - 1; i >= 0; i--)
        {
            if ((string?)cells[i]?["type"] is "read" or "panel")
            {
                cells.RemoveAt(i);
                removed = true;
            }
        }

        if (removed && explain)
        {
            notes.Add((JsonNode)ServerCellsLeftOutNote);
        }
    }

    /// <summary>Reads the enabled registry once and hands it to <see cref="ScopeServerOf"/>. No matched row and
    /// no link server means nothing to resolve, so no registry read. A failed registry read degrades to "no
    /// scope server" with the same note the server lookup above gives, once, so the charts say they cannot be
    /// scoped rather than drawing an unscoped fleet. <c>ReadFailed</c> tells the page not to report a failed read
    /// as a name that matched nothing, and <paramref name="faultReported"/> keeps one fault to one log line (#12698).
    /// The alert notebook and triage both use this.</summary>
    internal static async Task<(string? Server, bool ReadFailed)> ResolveScopeServerAsync(
        NpgsqlDataSource postgres,
        DarlingAlertReader.AlertHistoryReadRow? matchedRow,
        string? linkServer,
        int? linkedServerId,
        JsonArray notes,
        ILogger logger,
        string route,
        bool faultReported,
        CancellationToken cancellationToken)
    {
        if (matchedRow is null && string.IsNullOrWhiteSpace(linkServer))
        {
            return (null, false);
        }

        var stopwatch = Stopwatch.StartNew();
        var (servers, fault) = await DarlingServerResolver.LoadEnabledOrFaultAsync(postgres, cancellationToken);
        if (fault is not null)
        {
            if (!faultReported)
            {
                DarlingWebFailureLog.Report(logger, route, stopwatch.ElapsedMilliseconds, fault, cancellationToken);
            }

            var note = DarlingWebFailureLog.IsStatementTimeoutSentence(fault)
                ? DarlingWebFailureLog.TimeoutMessage
                : DarlingWebFailureLog.GenericMessage;
            if (!notes.Any(n => n is JsonValue v && v.TryGetValue<string>(out var text) && text == note))
            {
                notes.Add((JsonNode)note);
            }

            return (null, true);
        }

        return (ScopeServerOf(servers, matchedRow, linkServer, linkedServerId), false);
    }

    /// <summary>The decide-and-build step <see cref="Map"/>'s handler delegates to (extracted for #4425 so a
    /// unit test can drive the exact same routing + pre-fetch-gate + builder-invoke path <c>Map</c> uses,
    /// without standing up a full <see cref="WebApplication"/>). Resolves the authored template for
    /// <paramref name="metric"/>, applies <see cref="ShouldPrefetch"/>'s gate, and returns the cells plus the
    /// template id/version — the SAME three values <c>Map</c>'s handler assembles the response body from.
    /// Falls back to the mechanical per-metric read list when no authored template matches, unchanged from
    /// before this extraction.</summary>
    internal static async Task<(JsonArray Cells, string TemplateId, int TemplateVersion)> BuildCellsAsync(
        string? metric, string? serverName, string? asOf, DateTime windowEnd, int? serverId, DateTime anchor,
        NpgsqlDataSource postgres, DarlingAnalysisService analysis,
        ILogger? logger, JsonArray? notes, AlertIncident? matchedIncident,
        DarlingAlertReader.AlertHistoryReadRow? matchedRow, string status, string lookbackHours, CancellationToken ct)
    {
        var trimmedMetric = string.IsNullOrWhiteSpace(metric) ? null : metric.Trim();
        var resolvedAuthored = ResolveAuthored(trimmedMetric);

        if (resolvedAuthored is not null)
        {
            var (authored, kind) = resolvedAuthored.Value;
            var windowStart = windowEnd - AuthoredLookback(trimmedMetric!);
            var authoredContext = ShouldPrefetch(authored, kind)
                ? await PrefetchAsync(kind, trimmedMetric!, serverId, anchor, postgres, analysis, logger, notes, ct)
                : AuthoredContext.Empty;

            /* #8323: a context template also learns the resolved server's engine, so the High CPU template emits that
               engine's gauge and drill-downs only. One registry read by primary key; a failure leaves the engine
               unknown and the template engine-blind, never a failed notebook. */
            if (authored.BuildCellsWithContext is not null && serverId is { } engineServerId)
            {
                authoredContext = authoredContext with { EngineKind = await ReadEngineKindAsync(postgres, engineServerId, logger, ct) };
            }

            var authoredCells = authored.Invoke(
                metric, serverName, asOf, windowStart, windowEnd, matchedIncident, matchedRow, status, authoredContext);
            return (authoredCells, authored.Id, authored.Version);
        }

        var sections = DarlingTriageEndpoint.SectionsFor(metric);
        var mechanicalCells = new JsonArray
        {
            HeaderCell(metric, serverName, matchedIncident, matchedRow),
            StatusCell(status),
        };

        /* #8553, #8584: the Deadlocks, Blocking and Long-Running Queries Cleared notebooks are mechanical (the alias shares the
           firing metric's SQL Server reads), so they learn the resolved server's engine here, as the firing templates do
           through their context (#8323's pattern): a PostgreSQL target gets the PostgreSQL cells and no SQL Server read, an
           engine that cannot be resolved gets both. Only these metrics pay the registry read; a SQL Server target's cells
           are exactly what they were.
           #8555: the CPU Resolved notebook does the same, so a SQL Server target has no Instance CPU (Performance Insights) cell
           and a PostgreSQL target has no SQL Server CPU read. */
        var resolvedFiring = trimmedMetric is null ? null : ResolvedMetricOf(trimmedMetric);
        var enginePickedMetric = EnginePickedResolutionMetric(resolvedFiring);
        var isCpuResolution = string.Equals(resolvedFiring, CpuFiringMetric, StringComparison.Ordinal);
        CollectorTargetEngine? resolutionEngine = null;
        if ((enginePickedMetric is not null || isCpuResolution) && serverId is { } resolutionServerId)
        {
            resolutionEngine = MonitoredEngineKind.EngineOf(await ReadEngineKindAsync(postgres, resolutionServerId, logger, ct));
        }

        /* #8555: an External:<source>:<key> alert with no resolved server (its source is not a monitored server) has nothing a
           per-server read could answer for: the page keeps the alert's own card and status and draws no read cell. */
        var noServerReads = serverId is null && IsExternalMetric(trimmedMetric);

        if (!noServerReads && (enginePickedMetric is null || resolutionEngine is null or CollectorTargetEngine.SqlServer))
        {
            foreach (var section in sections)
            {
                if (isCpuResolution && resolutionEngine is not null && !CpuSectionAppliesTo(section, resolutionEngine.Value))
                {
                    continue;
                }

                mechanicalCells.Add(ReadCell(section, serverName, asOf, lookbackHours));
            }
        }

        if (!noServerReads && enginePickedMetric is not null && resolutionEngine is null or CollectorTargetEngine.PostgreSql)
        {
            PgResolutionCells(mechanicalCells, enginePickedMetric!, serverName, asOf);
        }

        if (isCpuResolution && resolutionEngine is CollectorTargetEngine.PostgreSql)
        {
            /* The PostgreSQL target's drill-down the High CPU template draws (pg_stat_statements has no CPU column). */
            mechanicalCells.Add(AuthoredReadCell("get_pg_top_queries", "Top queries by execution time", serverName, asOf,
                ("hours", "24"), ("limit", "10")));
        }

        return (mechanicalCells, "mechanical/" + (trimmedMetric ?? "default"), MechanicalTemplateVersion);
    }

    /// <summary>#8553, #8584: the firing metric a mechanical Cleared notebook's engine pick keys on, or null when the resolved
    /// metric has no PostgreSQL cells of its own. The alert engine's recovery title resolves through
    /// <see cref="ResolvedMetricOf"/> to the firing metric, and only these firing metrics have an authored PostgreSQL read
    /// set: Deadlocks Detected, Blocking Detected, Blocking Wait Time and Long-Running Query.</summary>
    private static string? EnginePickedResolutionMetric(string? resolvedMetric)
    {
        foreach (var candidate in new[] { DeadlocksFiringMetric, "Blocking Detected", "Blocking Wait Time", "Long-Running Query" })
        {
            if (string.Equals(resolvedMetric, candidate, StringComparison.Ordinal))
            {
                return candidate;
            }
        }

        return null;
    }

    /// <summary>#8553, #8584: the PostgreSQL cells a Cleared notebook carries for <paramref name="firingMetric"/>, over the 4h
    /// window the mechanical sections use.</summary>
    private static void PgResolutionCells(JsonArray cells, string firingMetric, string? serverName, string? asOf)
    {
        if (string.Equals(firingMetric, DeadlocksFiringMetric, StringComparison.Ordinal))
        {
            PgDeadlockCells(cells, serverName, asOf, listHours: "4");
        }
        else if (string.Equals(firingMetric, "Long-Running Query", StringComparison.Ordinal))
        {
            PgLongRunningQueryCells(cells, serverName, asOf, hours: "4");
        }
        else
        {
            PgBlockingCells(cells, serverName, asOf, chainHours: "4", sessionHours: "4");
        }
    }

    /// <summary>#8323: the registry's engine kind for <paramref name="serverId"/>, or null when the registry has not
    /// stamped one or the read fails (logged at Debug: the notebook still builds, engine-blind).</summary>
    internal static async Task<string?> ReadEngineKindAsync(NpgsqlDataSource postgres, int serverId, ILogger? logger, CancellationToken ct)
    {
        try
        {
            return (await DarlingEngineCapability.ReadServerEngineAsync(postgres, serverId, ct)).EngineKind;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogDebug(ex, "The alert notebook could not read server {ServerId}'s engine kind; the template keeps both engines' cells.", serverId);
            return null;
        }
    }

    /// <summary>The header cell every mechanical template opens with: a markdown-shaped read-only summary of
    /// the alert this notebook is bound to. Not a <c>read</c> cell — it carries nothing
    /// <see cref="DarlingWebEndpoints.BuildReadDispatch"/> would recognise — so the SPA render slice renders
    /// it directly rather than dispatching it.</summary>
    private static JsonObject HeaderCell(
        string? metric, string? serverName, AlertIncident? incident, DarlingAlertReader.AlertHistoryReadRow? row)
    {
        var cell = new JsonObject
        {
            ["type"] = "header",
            ["title"] = string.IsNullOrWhiteSpace(metric) ? "Alert" : metric,
            ["server"] = serverName,
        };

        if (row is not null)
        {
            cell["alert_time"] = row.AlertTime.ToString("o", CultureInfo.InvariantCulture);
        }

        if (incident is not null)
        {
            cell["incident_since"] = incident.IncidentStartedUtc?.ToString("o", CultureInfo.InvariantCulture);
            cell["involved_objects"] = string.Join(", ", incident.InvolvedObjects);
            cell["database"] = incident.Database;
            cell["total_occurrences"] = incident.TotalOccurrences;
        }

        return cell;
    }

    /// <summary>The status cell: same shape as <see cref="HeaderCell"/> — a directly-rendered cell, not a
    /// <c>read</c> cell.</summary>
    private static JsonObject StatusCell(string status) => new()
    {
        ["type"] = "status",
        ["title"] = "Status",
        ["status"] = status,
    };

    /// <summary>Converts one <see cref="DarlingTriageEndpoint.TriageSection"/> into a <c>{type:"read"}</c> cell
    /// — the mechanical conversion every metric gets in this slice. <c>hours</c> is the SectionsFor entry's own
    /// declared value where it has one, else the family lookback; <c>limit</c> is the entry's own value where
    /// declared, else a fixed default, because every read cell must carry an explicit limit (the #4222 budget
    /// pin).</summary>
    private static JsonObject ReadCell(
        DarlingTriageEndpoint.TriageSection section, string? serverName, string? asOf, string lookbackHours)
    {
        var parameters = new JsonObject();
        if (!section.FleetLevel && !string.IsNullOrWhiteSpace(serverName))
        {
            parameters["server"] = serverName;
        }

        if (!string.IsNullOrEmpty(asOf))
        {
            parameters["as_of"] = asOf;
        }

        var hasHours = false;
        var hasLimit = false;
        foreach (var (key, value) in section.Params)
        {
            parameters[key] = value;
            hasHours |= string.Equals(key, "hours", StringComparison.Ordinal);
            hasLimit |= string.Equals(key, "limit", StringComparison.Ordinal);
        }

        if (!hasHours)
        {
            parameters["hours"] = lookbackHours;
        }

        if (!hasLimit)
        {
            parameters["limit"] = DefaultMechanicalCellLimit;
        }

        return new JsonObject
        {
            ["type"] = "read",
            ["read"] = section.Read,
            ["params"] = parameters,
            ["viz"] = ReadVizFor(section.Read),
            ["title"] = section.Title,
        };
    }

    /// <summary>The fixed limit a mechanical read cell gets when its <see cref="DarlingTriageEndpoint.TriageSection"/>
    /// declared none — generous for a drill-down table, bounded against an unbounded read on a busy SQL
    /// Server.</summary>
    private const string DefaultMechanicalCellLimit = "50";

    /// <summary>The family lookback (hours, as the wire string a read cell's <c>hours</c> param takes) used
    /// when a section declares none of its own. One flat value across every metric in this slice — the
    /// per-metric tuning <see cref="DarlingTriageEndpoint.SectionsByMetric"/> already carries on most entries
    /// is respected first; this is only the mechanical conversion's own fallback.</summary>
    private static string FamilyLookbackHours(string? metric) => "24";

    /* ═══════════════════════════ authored templates (#4222 slice b) ═══════════════════════════ */

    /// <summary>The authored family lookback (spec §3): 24h for both Blocking and Deadlocks, unless a future
    /// authored family needs a different one — kept as a per-metric switch, not a shared constant, so that
    /// day comes without touching this one's callers.</summary>
    private static TimeSpan AuthoredLookback(string metric) => TimeSpan.FromHours(24);

    /// <summary>The pre-fetched, immutable data an authored template's context builder gets to read — never
    /// the store itself (#4223). A missing rule or finding (deleted since the firing) is an honest empty
    /// context, per #2710's degrade rule: the missing flag is set, never an exception. <paramref name="EngineKind"/> (#8323) is
    /// the resolved server's engine kind (<c>MonitoredEngineKind</c>), read from the registry for every context template
    /// when the notebook has a server; null for a fleet-level store, a server the registry has not stamped, or a registry
    /// read that failed, and a template that reads it then keeps its engine-blind shape.</summary>
    internal sealed record AuthoredContext(CustomAlertRule? CustomRule, bool CustomRuleMissing, AnalysisFinding? Finding, bool FindingMissing, string? EngineKind = null)
    {
        /// <summary>The context every no-context family gets — no rule, no finding, nothing missing.</summary>
        public static readonly AuthoredContext Empty = new(null, false, null, false);
    }

    /// <summary>Which pre-fetch (if any) a prefix-routed authored template needs before its context builder
    /// runs. <see cref="PrefetchAsync"/> switches on this; <c>None</c> costs zero store reads.</summary>
    internal enum AuthoredContextKind
    {
        None,
        CustomRule,
        AnalysisFinding,
    }

    /// <summary>The endpoint's pre-fetch gate (#4223): an entry pays for <see cref="PrefetchAsync"/> only
    /// when it registered a <see cref="AuthoredTemplateEntry.BuildCellsWithContext"/> builder AND the
    /// resolved <paramref name="kind"/> is not <see cref="AuthoredContextKind.None"/> — every plain family
    /// (the overwhelming majority) reads neither the custom-rule nor the finding store.</summary>
    internal static bool ShouldPrefetch(AuthoredTemplateEntry entry, AuthoredContextKind kind) =>
        entry.BuildCellsWithContext is not null && kind != AuthoredContextKind.None;

    /// <summary>One authored template's cell-building delegate plus its id/version — the server-side
    /// evolution of a mechanical conversion for a metric whose forensic shape (spec §3) is worth composing
    /// by hand instead of listing reads. Exactly one of <see cref="BuildCells"/> (the plain, no-context
    /// shape every existing family registration uses, unchanged) and <see cref="BuildCellsWithContext"/> (a
    /// #4223 family whose template needs the pre-fetched <see cref="AuthoredContext"/>) is set — enforced at
    /// construction, not by a caller checking for null. <see cref="Invoke"/> is the single call site both
    /// shapes go through.</summary>
    internal readonly record struct AuthoredTemplateEntry
    {
        public AuthoredTemplateEntry(
            string Id,
            int Version,
            Func<string?, string?, string?, DateTime, DateTime, AlertIncident?, DarlingAlertReader.AlertHistoryReadRow?, string, JsonArray>? BuildCells,
            Func<string?, string?, string?, DateTime, DateTime, AlertIncident?, DarlingAlertReader.AlertHistoryReadRow?, string, AuthoredContext, JsonArray>? BuildCellsWithContext = null)
        {
            if ((BuildCells is null) == (BuildCellsWithContext is null))
            {
                throw new ArgumentException(
                    $"authored template '{Id}' must set exactly one of BuildCells or BuildCellsWithContext.");
            }

            this.Id = Id;
            this.Version = Version;
            this.BuildCells = BuildCells;
            this.BuildCellsWithContext = BuildCellsWithContext;
        }

        public string Id { get; }

        public int Version { get; }

        public Func<string?, string?, string?, DateTime, DateTime, AlertIncident?, DarlingAlertReader.AlertHistoryReadRow?, string, JsonArray>? BuildCells { get; }

        public Func<string?, string?, string?, DateTime, DateTime, AlertIncident?, DarlingAlertReader.AlertHistoryReadRow?, string, AuthoredContext, JsonArray>? BuildCellsWithContext { get; }

        /// <summary>Calls whichever builder this entry set — <see cref="BuildCellsWithContext"/> with
        /// <paramref name="context"/> for a #4223 context family, or the plain <see cref="BuildCells"/> for
        /// every existing family (ignoring <paramref name="context"/>, which the caller passes
        /// <see cref="AuthoredContext.Empty"/> for by convention). The one call site every template goes
        /// through, in <see cref="Map"/> and in the shared test theories alike.</summary>
        public JsonArray Invoke(
            string? metric, string? serverName, string? asOf, DateTime windowStart, DateTime windowEnd,
            AlertIncident? incident, DarlingAlertReader.AlertHistoryReadRow? row, string status, AuthoredContext context) =>
            BuildCellsWithContext is not null
                ? BuildCellsWithContext(metric, serverName, asOf, windowStart, windowEnd, incident, row, status, context)
                : BuildCells!(metric, serverName, asOf, windowStart, windowEnd, incident, row, status);
    }

    /// <summary>The authored-template registration table, sorted case-insensitively by the metric name each
    /// row matches on. One row per family, holding every alert-engine <c>MetricName</c> string that routes to
    /// it. <see cref="AuthoredTemplate"/> is a lookup against this table — a new family is added here, not by
    /// growing an if-chain.</summary>
    internal static readonly (string[] Metrics, AuthoredTemplateEntry Entry)[] s_authoredTemplates =
    {
        (new[] { "Blocking Detected", "Blocking Wait Time" },
            new AuthoredTemplateEntry("authored/blocking", BlockingTemplateVersion, BuildCells: null, BuildCellsWithContext: BuildBlockingCells)),
        (new[] { "Collection Stopped", "Capture Down", "Collector Cost Regression" },
            new AuthoredTemplateEntry("authored/self-monitor", SelfMonitorTemplateVersion, BuildSelfMonitorCells)),
        (new[] { "Deadlocks Detected" },
            new AuthoredTemplateEntry("authored/deadlocks", DeadlocksTemplateVersion, BuildCells: null, BuildCellsWithContext: BuildDeadlockCells)),
        (new[] { "Failed Agent Job", "Long-Running Job", "Agent Not Running" },
            new AuthoredTemplateEntry("authored/agent-job", AgentJobTemplateVersion, BuildAgentJobCells)),
        (new[] { "Forced Plan Failing" },
            new AuthoredTemplateEntry("authored/forced-plan-failing", ForcedPlanFailingTemplateVersion, BuildForcedPlanFailingCells)),
        (new[] { "High CPU", AlertFamily.CapacityAtCeilingMetric },
            new AuthoredTemplateEntry("authored/cpu", CpuTemplateVersion, BuildCells: null, BuildCellsWithContext: BuildCpuCells)),
        (new[] { "Long-Running Query" },
            new AuthoredTemplateEntry("authored/long-running-query", LongRunningQueryTemplateVersion, BuildCells: null, BuildCellsWithContext: BuildLongRunningQueryCells)),
        (new[] { "Poison Wait" },
            new AuthoredTemplateEntry("authored/poison-wait", PoisonWaitTemplateVersion, BuildCells: null, BuildCellsWithContext: BuildPoisonWaitCells)),
        (new[] { "PostgreSQL Replication Slot Retention" },
            new AuthoredTemplateEntry("authored/pg-replication-slot", PgReplicationSlotTemplateVersion, BuildPgReplicationSlotCells)),
        (new[] { "PostgreSQL Vacuum Horizon Blocked" },
            new AuthoredTemplateEntry("authored/pg-xmin-horizon", PgXminHorizonTemplateVersion, BuildPgXminHorizonCells)),
        (new[] { "PostgreSQL Wraparound Risk" },
            new AuthoredTemplateEntry("authored/pg-wraparound", PgWraparoundTemplateVersion, BuildPgWraparoundCells)),
        (new[] { "Runnable Queue" },
            new AuthoredTemplateEntry("authored/runnable-queue", RunnableQueueTemplateVersion, BuildRunnableQueueCells)),
        (new[] { "Server Unreachable", "Server Restored" },
            new AuthoredTemplateEntry("authored/server-connect", ServerConnectTemplateVersion, BuildServerConnectCells)),
    };

    /// <summary>#4223: is <paramref name="metric"/> one of the three reports (the collector-cost digest, the
    /// fleet sweep rollup, the analysis singles digest) that are declared to carry no notebook at all — a
    /// scheduled document read once a day, not an incident with a window worth composing reads over? Keyed on
    /// <see cref="AlertFamily.Reports"/> (the same census <see cref="TriageLink.Build"/> reads for the Fleet
    /// Sweep Rollup's own carve-out), not a local name list, so the two call sites can never disagree about
    /// which metrics are reports. <see cref="Map"/> reads this BEFORE <see cref="AuthoredTemplate"/> and
    /// degrades honestly instead of building either template for a metric this returns true for.</summary>
    internal static bool IsDeclaredNoNotebook(string? metric) =>
        metric is not null && AlertFamily.Of(metric) == AlertFamily.Reports;

    /// <summary>The authored template for a metric, or null when the metric falls back to the mechanical
    /// conversion — every metric NOT named in <see cref="s_authoredTemplates"/> keeps the byte-identical
    /// mechanical path. Keyed on the EXACT alert-engine <c>MetricName</c> strings (the same literals
    /// <see cref="DarlingTriageEndpoint.SectionsByMetric"/> keys on), case-insensitively, matching every other
    /// metric lookup on this endpoint. Made <c>internal</c> (not private) so
    /// <see cref="Darling.Tests.AlertNotebookAuthoredTemplateTests"/> can call it directly via
    /// <c>InternalsVisibleTo</c> instead of reflection — the same visibility <see cref="MatchAlert"/> and
    /// <see cref="StatusFromHistory"/> already use for their own pins.</summary>
    internal static AuthoredTemplateEntry? AuthoredTemplate(string? metric)
    {
        if (string.IsNullOrWhiteSpace(metric))
        {
            return null;
        }

        foreach (var (metrics, entry) in s_authoredTemplates)
        {
            foreach (var candidate in metrics)
            {
                if (string.Equals(metric, candidate, StringComparison.OrdinalIgnoreCase))
                {
                    return entry;
                }
            }
        }

        return null;
    }

    /// <summary>The prefix-routed authored templates (#4223): a metric that fails the exact-name lookup
    /// above falls through to here, EMPTY in this step — the families that register a <c>Custom:</c> or
    /// <c>Analysis: </c> row, and the pre-fetch each needs, follow in the next PRs. Ordered by nothing in
    /// particular yet; <see cref="ResolveAuthoredPrefixed(string, (string Prefix, AuthoredContextKind Kind, AuthoredTemplateEntry Entry)[])"/>
    /// picks the LONGEST matching prefix, so table order never matters.</summary>
    internal static readonly (string Prefix, AuthoredContextKind Kind, AuthoredTemplateEntry Entry)[] s_authoredPrefixTemplates =
    {
        ("Custom:", AuthoredContextKind.CustomRule,
            new AuthoredTemplateEntry("authored/custom-rule", CustomRuleTemplateVersion, BuildCells: null, BuildCellsWithContext: BuildCustomRuleCells)),
        ("Analysis: ", AuthoredContextKind.AnalysisFinding,
            new AuthoredTemplateEntry("authored/analysis-finding", AnalysisFindingTemplateVersion, BuildCells: null, BuildCellsWithContext: BuildAnalysisFindingCells)),
    };

    /// <summary>Exact-then-prefix resolution, with the kind the caller needs to run the right pre-fetch
    /// (<see cref="PrefetchAsync"/>) before invoking the entry. Exact names win outright (unchanged
    /// behavior); failing that, the LONGEST registered prefix that matches wins, ordinal case-insensitive
    /// like every other metric lookup on this endpoint; no match falls through to the mechanical
    /// template.</summary>
    internal static (AuthoredTemplateEntry Entry, AuthoredContextKind Kind)? ResolveAuthored(string? metric)
    {
        if (string.IsNullOrWhiteSpace(metric))
        {
            return null;
        }

        var exact = AuthoredTemplate(metric);
        if (exact is not null)
        {
            return (exact.Value, AuthoredContextKind.None);
        }

        return ResolveAuthoredPrefixed(metric, s_authoredPrefixTemplates);
    }

    /// <summary>The prefix half of <see cref="ResolveAuthored"/>, taking the table as a parameter so the test
    /// theories can exercise exact-vs-prefix and longest-prefix-wins against a table the production one
    /// isn't (this step's table is empty).</summary>
    internal static (AuthoredTemplateEntry Entry, AuthoredContextKind Kind)? ResolveAuthoredPrefixed(
        string metric, (string Prefix, AuthoredContextKind Kind, AuthoredTemplateEntry Entry)[] prefixTable)
    {
        (string Prefix, AuthoredContextKind Kind, AuthoredTemplateEntry Entry)? best = null;

        foreach (var row in prefixTable)
        {
            if (metric.StartsWith(row.Prefix, StringComparison.OrdinalIgnoreCase)
                && (best is null || row.Prefix.Length > best.Value.Prefix.Length))
            {
                best = row;
            }
        }

        return best is null ? null : (best.Value.Entry, best.Value.Kind);
    }

    /// <summary>The async pre-fetch behind a #4223 context family (spec §4): read exactly the store the
    /// resolved <see cref="AuthoredContextKind"/> names, into an <see cref="AuthoredContext"/> the builder
    /// reads but never writes through. <c>None</c> touches no store at all — the caller only invokes this for
    /// an entry whose <see cref="AuthoredTemplateEntry.BuildCellsWithContext"/> is set, so a plain family
    /// never pays for a read it doesn't use. A deleted rule or finding degrades to the matching "missing"
    /// flag (#2710), never an exception; only cancellation propagates.</summary>
    internal static async Task<AuthoredContext> PrefetchAsync(
        AuthoredContextKind kind, string metric, int? serverId, DateTime anchor,
        NpgsqlDataSource postgres, DarlingAnalysisService analysis, CancellationToken ct)
    {
        return await PrefetchAsync(kind, metric, serverId, anchor, postgres, analysis, logger: null, notes: null, ct);
    }

    /// <summary>The full pre-fetch, with the optional logger/notes the endpoint's call site passes so a store
    /// failure (not cancellation) is reported the same way every sibling read on this endpoint reports one,
    /// AND surfaces as a note on the response instead of vanishing silently.</summary>
    internal static async Task<AuthoredContext> PrefetchAsync(
        AuthoredContextKind kind, string metric, int? serverId, DateTime anchor,
        NpgsqlDataSource postgres, DarlingAnalysisService analysis,
        ILogger? logger, JsonArray? notes, CancellationToken ct)
    {
        Interlocked.Increment(ref s_prefetchCallsForTest);

        switch (kind)
        {
            case AuthoredContextKind.None:
                return AuthoredContext.Empty;

            case AuthoredContextKind.CustomRule:
                return await PrefetchCustomRuleAsync(metric, postgres, logger, notes, ct);

            case AuthoredContextKind.AnalysisFinding:
                return await PrefetchAnalysisFindingAsync(metric, serverId, anchor, analysis, logger, notes, ct);

            default:
                return AuthoredContext.Empty;
        }
    }

    /// <summary>Parses the <c>Custom:&lt;id&gt;</c> metric (the exact inverse of
    /// <see cref="CustomAlertEvaluator.MetricNameFor"/>) and reads the rule. A bad parse or a store
    /// <c>NotFound</c>/null-<c>Ok</c> row is an honest missing context, not an error.</summary>
    private static async Task<AuthoredContext> PrefetchCustomRuleAsync(
        string metric, NpgsqlDataSource postgres, ILogger? logger, JsonArray? notes, CancellationToken ct)
    {
        var idText = metric.Length > "Custom:".Length ? metric["Custom:".Length..] : string.Empty;
        if (!long.TryParse(idText, NumberStyles.Integer, CultureInfo.InvariantCulture, out var ruleId))
        {
            return AuthoredContext.Empty with { CustomRuleMissing = true };
        }

        var stopwatch = Stopwatch.StartNew();
        try
        {
            var result = await new CustomAlertRuleStore(postgres, McpCommandDeadlines.ReadSeconds).GetAsync(ruleId, ct);
            return result switch
            {
                CustomAlertRuleResult.Ok(CustomAlertRule rule) => new AuthoredContext(rule, false, null, false),
                _ => AuthoredContext.Empty with { CustomRuleMissing = true },
            };
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (logger is not null)
            {
                DarlingWebFailureLog.Report(logger, "/api/alert-notebook:prefetch", stopwatch.ElapsedMilliseconds, ex, ct);
            }

            notes?.Add((JsonNode)"The rule could not be read.");
            return AuthoredContext.Empty with { CustomRuleMissing = true };
        }
    }

    /// <summary>Parses the 8-character story-path-hash suffix off an <c>Analysis: {category} [{hash8}]</c>
    /// metric (<see cref="FindingMessageFormatter.MetricName"/>'s exact format) and matches it against the
    /// server's recent findings — the finding whose FULL <c>StoryPathHash</c> STARTS WITH all 8 characters,
    /// so two findings sharing a shorter prefix but differing at the 8th are never confused. None found (aged
    /// past retention, muted, or the parse itself failed) is an honest missing context.</summary>
    private static async Task<AuthoredContext> PrefetchAnalysisFindingAsync(
        string metric, int? serverId, DateTime anchor, DarlingAnalysisService analysis,
        ILogger? logger, JsonArray? notes, CancellationToken ct)
    {
        var openBracket = metric.LastIndexOf('[');
        var closeBracket = metric.LastIndexOf(']');
        var hash8 = openBracket >= 0 && closeBracket > openBracket
            ? metric[(openBracket + 1)..closeBracket]
            : string.Empty;

        if (hash8.Length != 8 || serverId is null)
        {
            return AuthoredContext.Empty with { FindingMissing = true };
        }

        var stopwatch = Stopwatch.StartNew();
        try
        {
            var findings = await analysis.GetRecentFindingsAsync(serverId.Value, hoursBack: 24, limit: 200, asOfUtc: anchor, ct);
            var match = PickFindingByHash(findings, hash8);

            return match is null
                ? AuthoredContext.Empty with { FindingMissing = true }
                : new AuthoredContext(null, false, match, false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (logger is not null)
            {
                DarlingWebFailureLog.Report(logger, "/api/alert-notebook:prefetch", stopwatch.ElapsedMilliseconds, ex, ct);
            }

            notes?.Add((JsonNode)"The finding could not be read.");
            return AuthoredContext.Empty with { FindingMissing = true };
        }
    }

    /// <summary>The eight-character finding match (#4223): the first finding whose FULL <c>StoryPathHash</c>
    /// starts with all of <paramref name="hash8"/> (ordinal), skipping any finding with no hash at all — the
    /// same first-match rule <see cref="PrefetchAnalysisFindingAsync"/> always used, unchanged. Two findings
    /// sharing a shorter prefix but differing at the 8th character are never confused, because the compare is
    /// always all 8 characters.</summary>
    internal static AnalysisFinding? PickFindingByHash(IEnumerable<AnalysisFinding> findings, string hash8) =>
        findings.FirstOrDefault(f =>
            !string.IsNullOrEmpty(f.StoryPathHash) && f.StoryPathHash.StartsWith(hash8, StringComparison.Ordinal));

    /// <summary>The reads this endpoint's authored templates call that declare no <c>limit</c> param at all
    /// (<see cref="DarlingWebEndpoints.BuildReadDispatch"/>'s own catalog) — a chart/trend read whose budget
    /// is the bucket count, not a row cap (spec §3's own budget rule: "every read cell has an explicit limit,
    /// OR its trend goes through the chart bucket budget"). <see cref="AuthoredReadCell"/> must not force a
    /// 'limit' onto one of these, or <c>ValidateReadPanelSpec</c>'s undeclared-param check reds it. Widened to
    /// <c>internal</c> (#4223) so the shared budget theory in <c>AlertNotebookAuthoredTemplateTests</c> checks
    /// membership in this set instead of hardcoding one read name.</summary>
    internal static readonly IReadOnlySet<string> s_authoredLimitlessTrendReads = new HashSet<string>(StringComparer.Ordinal)
    {
        "get_deadlock_trend",
        /* #4223 Poison Wait: get_wait_trend has a bucket-count budget, not a row cap (PReqText("wait_type")
           with no PLimit). get_memory_grants and get_resource_semaphore declare no limit param at all
           (DarlingWebEndpoints.CatalogDescriptors). */
        "get_wait_trend",
        "get_pg_wait_trend",
        "get_memory_grants",
        "get_resource_semaphore",
        /* #4223: get_top_queries_by_cpu / get_top_procedures_by_cpu / get_cpu_scheduler_pressure declare no
           'limit' param at all -- the first two cap with 'top' (carried explicitly below), the last has no
           row cap to carry. */
        "get_top_queries_by_cpu",
        "get_top_procedures_by_cpu",
        "get_cpu_scheduler_pressure",
        /* #4223: get_collection_health and get_running_jobs declare only PServer() — no hours/limit/as_of at
           all — so ServerOnlyReadCell never adds a limit param and this exemption applies here too, even
           though neither is a trend read. */
        "get_collection_health",
        "get_running_jobs",
        /* #4223 (dev merge): none of the three PostgreSQL primary reads declare a 'limit' param (PServer/PHours/
           PAsOf only), so the same no-forced-limit exemption applies here even though they aren't trend reads. */
        "get_pg_wraparound_risk",
        "get_pg_xmin_horizon",
        "get_pg_replication_slots",
        /* #4223 self-monitor: get_collector_cost declares only 'days_back'/'collector_name' -- no 'limit'
           param at all (it always returns the one collector's daily trend or the ranked list). */
        "get_collector_cost",
    };

    /// <summary>An authored template's read cell (spec §1 binding): <c>server</c>, <c>as_of = window_end</c>
    /// and every fixed param the call declares, PLUS an explicit <c>hours</c> when the call did not, PLUS an
    /// explicit <c>limit</c> when the call did not AND the read is not one of
    /// <see cref="s_authoredLimitlessTrendReads"/> (a bucketed trend read has no <c>limit</c> param to
    /// carry). <c>viz</c> is "table" for a drill-down read and "line" for a trend read (<see cref="s_lineReads"/>).</summary>
    private static JsonObject AuthoredReadCell(
        string read, string title, string? serverName, string? asOf, params (string Key, string Value)[] fixedParams)
    {
        var parameters = new JsonObject();
        if (!string.IsNullOrWhiteSpace(serverName))
        {
            parameters["server"] = serverName;
        }

        if (!string.IsNullOrEmpty(asOf))
        {
            parameters["as_of"] = asOf;
        }

        var hasHours = false;
        var hasLimit = false;
        foreach (var (key, value) in fixedParams)
        {
            parameters[key] = value;
            hasHours |= string.Equals(key, "hours", StringComparison.Ordinal);
            hasLimit |= string.Equals(key, "limit", StringComparison.Ordinal);
        }

        if (!hasHours)
        {
            parameters["hours"] = "24";
        }

        if (!hasLimit && !s_authoredLimitlessTrendReads.Contains(read))
        {
            parameters["limit"] = DefaultMechanicalCellLimit;
        }

        return new JsonObject
        {
            ["type"] = "read",
            ["read"] = read,
            ["params"] = parameters,
            ["viz"] = ReadVizFor(read),
            ["title"] = title,
        };
    }

    /// <summary>The reads whose cell is a chart: a bucketed trend read is a series over time, so its cell draws as a
    /// line (the page fills the series from its field catalog, <c>read-fields.js</c>). Every other read is a table.</summary>
    internal static readonly IReadOnlySet<string> s_lineReads = new HashSet<string>(StringComparer.Ordinal)
    {
        "get_deadlock_trend",
        "get_wait_trend",
        "get_pg_wait_trend",
        "get_tempdb_trend",
        "get_cpu_utilization",
        "get_pg_cpu_utilization",
        "get_blocking_stats",
        "get_lock_wait_trend",
    };

    private static string ReadVizFor(string read) => s_lineReads.Contains(read) ? "line" : "table";

    /// <summary>Ports the <c>blocking-rca</c> / <c>deadlock-postmortem</c> time-series panel spec
    /// (<c>notebook.js</c>'s <c>tsPanel</c>, <c>aggregate: "count"</c>, a deadlock/blocking annotation) into a
    /// server-side composed cell (spec §1 binding): an absolute <c>range</c> equal to the computed window, and
    /// — where the incident carries a database and the source has that dimension — a bound <c>database_name</c>
    /// filter.</summary>
    private static JsonObject TimelinePanel(
        string title, string source, string measure, DateTime windowStart, DateTime windowEnd,
        string annotation, string? databaseFilter)
    {
        var cell = new JsonObject
        {
            ["type"] = "panel",
            ["title"] = title,
            ["source"] = source,
            ["measure"] = measure,
            ["aggregate"] = "count",
            ["viz"] = "line",
            ["timeBucket"] = "hour",
            ["annotations"] = new JsonArray { annotation },
            ["range"] = new JsonObject
            {
                ["windowStart"] = windowStart.ToString("o", CultureInfo.InvariantCulture),
                ["windowEnd"] = windowEnd.ToString("o", CultureInfo.InvariantCulture),
            },
        };

        if (!string.IsNullOrWhiteSpace(databaseFilter))
        {
            cell["filters"] = new JsonArray
            {
                new JsonObject
                {
                    ["dimension"] = "database_name",
                    ["op"] = "eq",
                    ["value"] = databaseFilter,
                },
            };
        }

        return cell;
    }

    /// <summary>Ports a <c>rankedPanel</c> spec (<c>notebook.js</c>, <c>aggregate: "count"</c>, top 10 unless
    /// stated, <c>viz: "bar"</c>/<c>"pie"</c>) into a server-side composed cell — same binding rule as
    /// <see cref="TimelinePanel"/>. Lock modes keep the source template's <c>pie</c>/topN-8 shape; every other
    /// ranked breakdown here keeps the source template's <c>bar</c>/topN-10.</summary>
    private static JsonObject RankedPanel(
        string title, string source, string measure, DateTime windowStart, DateTime windowEnd,
        string groupBy, string? databaseFilter)
    {
        var isLockMode = string.Equals(groupBy, "lock_mode", StringComparison.Ordinal);
        var cell = new JsonObject
        {
            ["type"] = "panel",
            ["title"] = title,
            ["source"] = source,
            ["measure"] = measure,
            ["aggregate"] = "count",
            ["viz"] = isLockMode ? "pie" : "bar",
            ["topN"] = isLockMode ? 8 : 10,
            ["groupBy"] = new JsonArray { groupBy },
            ["range"] = new JsonObject
            {
                ["windowStart"] = windowStart.ToString("o", CultureInfo.InvariantCulture),
                ["windowEnd"] = windowEnd.ToString("o", CultureInfo.InvariantCulture),
            },
        };

        /* Only bind the database filter when the breakdown ISN'T grouping by database itself -- "Blocking by
           database" must show every database, not just the incident's one. */
        if (!string.IsNullOrWhiteSpace(databaseFilter) && !string.Equals(groupBy, "database_name", StringComparison.Ordinal))
        {
            cell["filters"] = new JsonArray
            {
                new JsonObject
                {
                    ["dimension"] = "database_name",
                    ["op"] = "eq",
                    ["value"] = databaseFilter,
                },
            };
        }

        return cell;
    }

    /// <summary>The collector-freshness read (arms 3/4): the newest row for this server that counts as
    /// evidence the instrument is up. Only <c>SUCCESS</c> counts (#4378): <c>SKIPPED</c> can be written
    /// WITHOUT the run ever contacting the target — <c>Lite/Services/RemoteCollectorService.cs</c>'s
    /// user-cancelled-MFA catch writes <c>SKIPPED</c> before any query reaches the server — and Darling's
    /// own per-run classifier, <c>EnumeratedCollectorDriver.ClassifyReturnedRun</c>, never returns
    /// <c>SKIPPED</c> at all, so it proves nothing about server reachability here. An <c>ERROR</c> row must
    /// NOT count either: it is proof the collector attempted and failed, which is exactly the case this arm
    /// exists to tell apart from a collector that never ran at all.</summary>
    internal const string CollectorFreshnessSql =
        "SELECT collection_time FROM v_collection_log WHERE server_id = $1 AND status = 'SUCCESS' " +
        "ORDER BY collection_time DESC LIMIT 1";

    /// <summary>
    /// The four status arms (#4222): a resolution row for this metric after <c>at</c> -&gt; "Resolved at T";
    /// else a later same-metric firing -&gt; "Fired again at T"; else, if the metric's collector has run since
    /// <c>at</c> -&gt; "No resolution recorded"; else "Unknown (not collected since T)". NEVER "ongoing" — an
    /// absence of rows is not evidence while the instrument is down.
    ///
    /// <para>A fleet-level store alert skips the last two arms (#4756): a store self-alert has no collector,
    /// and the process that evaluates it also serves this page, so the "instrument is down" reading that
    /// "Unknown" carries cannot apply. With no resolution row and no later firing it reads "No resolution
    /// recorded".</para>
    /// </summary>
    internal static async Task<string> ResolveStatusAsync(
        NpgsqlDataSource postgres, int? serverId, bool fleetLevelStore, string? metric, DateTime anchor, DateTime now,
        List<DarlingAlertReader.AlertHistoryReadRow> historyRows,
        DarlingAlertReader.AlertHistoryReadRow? matchedRow, ILogger logger, System.Threading.CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(metric))
        {
            return "Unknown (not collected since " + anchor.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture) + ")";
        }

        var arm12 = StatusFromHistory(historyRows, metric, anchor, matchedRow, serverId, fleetLevelStore);
        if (arm12 is not null)
        {
            return arm12;
        }

        /* Arms 3/4: collector freshness since `at`. get_collection_log's own store (v_collection_log) is read
           directly here — a fleet-level store metric has no server, so a null serverId reads "not collected"
           honestly rather than faking a server scope. */
        var anchorStamp = anchor.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
        if (fleetLevelStore)
        {
            /* #4756: a store self-alert has no collector to have stopped, so "Unknown (not collected since ...)"
               would tell the reader the instrument is down when the very process that evaluates the alert is
               serving this page. No resolution row and no later firing is all that is known. */
            return "No resolution recorded";
        }

        if (serverId is null)
        {
            return "Unknown (not collected since " + anchorStamp + ")";
        }

        var freshnessStopwatch = Stopwatch.StartNew();
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            await using var command = new NpgsqlCommand(CollectorFreshnessSql, connection)
            {
                CommandTimeout = McpCommandDeadlines.ReadSeconds,
            };
            command.Parameters.AddWithValue(serverId.Value);
            var result = await command.ExecuteScalarAsync(cancellationToken);
            if (result is DateTime lastCollected && lastCollected >= anchor)
            {
                return "No resolution recorded";
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            DarlingWebFailureLog.Report(logger, "/api/alert-notebook:collector-freshness", freshnessStopwatch.ElapsedMilliseconds, ex, cancellationToken);
        }

        return "Unknown (not collected since " + anchorStamp + ")";
    }

    /// <summary>The endpoint's dedup-first / nearest-in-time alert match (#4222), extracted as a pure seam
    /// (#4366 review F4) so <see cref="AlertNotebookEndpointTests"/> can pin it directly against real
    /// <see cref="DarlingAlertReader.AlertHistoryReadRow"/> values instead of copying the rule into the test.
    ///
    /// <para><b>F3 fix.</b> Rows arrive newest-first, and a dedup key identifies the INCIDENT, not a single
    /// row — so a same-key re-fire inside the match window used to win by being first in iteration order
    /// (effectively "newest", since the caller's rows are DESC). That let a re-fire masquerade as the
    /// original firing and hide itself from the status arms' "later same-metric firing" check. This picks the
    /// NEAREST dedup match to <paramref name="anchor"/> instead, ties broken toward the earlier
    /// (closer-to-firing) row, matching the nearest-in-time fallback's own tie behaviour below.</para></summary>
    internal static (DarlingAlertReader.AlertHistoryReadRow? Row, AlertIncident? Incident) MatchAlert(
        IReadOnlyList<DarlingAlertReader.AlertHistoryReadRow> rows, string? metric, string? dedup, DateTime anchor)
    {
        var sameMetric = new List<DarlingAlertReader.AlertHistoryReadRow>();
        foreach (var row in rows)
        {
            if (string.IsNullOrWhiteSpace(metric)
                || string.Equals(row.MetricName, metric.Trim(), StringComparison.OrdinalIgnoreCase))
            {
                sameMetric.Add(row);
            }
        }

        DarlingAlertReader.AlertHistoryReadRow? matchedRow = null;
        AlertIncident? matchedIncident = null;

        if (!string.IsNullOrWhiteSpace(dedup))
        {
            var key = dedup.Trim();
            var best = long.MaxValue;
            foreach (var row in sameMetric)
            {
                if (!AlertContextSerializer.TryDeserialize(row.ContextJson, out var ctx) || ctx.Incidents is not { Count: > 0 })
                {
                    continue;
                }

                foreach (var incident in ctx.Incidents)
                {
                    if (!string.Equals(incident.DedupKey, key, StringComparison.Ordinal))
                    {
                        continue;
                    }

                    var distance = Math.Abs((row.AlertTime - anchor).Ticks);
                    if (distance < best || (distance == best && matchedRow is not null && row.AlertTime < matchedRow.AlertTime))
                    {
                        best = distance;
                        matchedRow = row;
                        matchedIncident = incident;
                    }

                    break;
                }
            }
        }

        if (matchedRow is null && sameMetric.Count > 0)
        {
            sameMetric.Sort((a, b) =>
            {
                var cmp = Math.Abs((a.AlertTime - anchor).Ticks).CompareTo(Math.Abs((b.AlertTime - anchor).Ticks));
                return cmp != 0 ? cmp : b.AlertTime.CompareTo(a.AlertTime);
            });
            matchedRow = sameMetric[0];
            if (AlertContextSerializer.TryDeserialize(matchedRow.ContextJson, out var ctx) && ctx.Incidents is { Count: > 0 })
            {
                matchedIncident = ctx.Incidents[0];
            }
        }

        return (matchedRow, matchedIncident);
    }

    /// <summary>The AG and self-monitor connect family's own recovery edges (#4378): each pair already fires
    /// under its OWN metric name (<see cref="DarlingTriageEndpoint.SectionsByMetric"/> maps every one of
    /// these directly, so they need no <see cref="DarlingTriageEndpoint.ResolutionAliases"/> entry — that
    /// list folds a resolution TITLE onto a different firing metric, which none of these do). Kept here
    /// rather than in <c>ResolutionAliases</c> because that list also builds
    /// <see cref="DarlingTriageEndpoint.SectionsByMetric"/>, and every metric below already has its own
    /// entry there; adding these pairs to it would define the SAME key twice. <c>AG Failover</c> has no
    /// natural recovery — a failover is an event, not a condition that clears — so it is deliberately absent.</summary>
    internal static readonly IReadOnlyList<(string Firing, string Recovery)> NotebookRecoveryEdges = new[]
    {
        ("AG Replica Disconnected", "AG Replica Reconnected"),
        ("AG Database Suspended", "AG Data Movement Resumed"),
        ("AG Sync Fell Behind", "AG Sync Recovered"),
        ("Distributed AG Link Disconnected", "Distributed AG Link Reconnected"),
        ("Distributed AG Link Not Healthy", "Distributed AG Link Recovered"),
        ("Distributed AG Lag", "Distributed AG Lag Recovered"),
        ("Server Unreachable", "Server Restored"),
        /* #8555: the self-monitor pair. A capture that comes back writes "Capture Restored", and one that is cleared without its
           session coming back (the engine does not run it, or its collector is off) writes "Capture Cleared"; both close the
           "Capture Down" that fired. "Collection Resumed" closes "Collection Stopped" the same way. */
        ("Capture Down", "Capture Restored"),
        ("Capture Down", "Capture Cleared"),
        ("Collection Stopped", "Collection Resumed"),
    };

    /// <summary>The suffix an external alert's resolution row carries after its fire's name (<see cref="ExternalAlertDrain.ResolvedMetricNameFor"/>).</summary>
    private const string ExternalResolvedSuffix = " Resolved";

    /// <summary>#8555: is this an <c>External:&lt;source&gt;:&lt;key&gt;</c> alert, the name a submitter's alert is delivered and recorded under?</summary>
    internal static bool IsExternalMetric(string? metric) =>
        !string.IsNullOrWhiteSpace(metric)
        && metric.TrimStart().StartsWith(AlertFamily.ExternalMetricPrefix, StringComparison.Ordinal);

    /// <summary>The stored <c>metric_name</c>s that resolve <paramref name="metric"/> (#4755): every alias in
    /// <see cref="DarlingTriageEndpoint.ResolutionAliases"/> whose canonical name is this metric, plus the
    /// recovery name of every <see cref="NotebookRecoveryEdges"/> pair whose firing is this metric. The INPUT
    /// metric is matched to the canonical or firing name case-insensitively, but the names come back exactly
    /// as the product writes them, because the store read compares them with <c>=</c>. Empty when the metric
    /// has no resolution edge (a failover is an event, not a condition that clears). Both the store read and
    /// <see cref="StatusFromHistory"/>'s classification use this one list, so they cannot disagree about
    /// what counts as a resolution row.</summary>
    internal static IReadOnlyList<string> ResolutionRowNames(string metric)
    {
        var trimmedMetric = metric.Trim();
        var names = new List<string>();
        foreach (var (alias, canonical) in DarlingTriageEndpoint.ResolutionAliases)
        {
            if (string.Equals(canonical, trimmedMetric, StringComparison.OrdinalIgnoreCase)
                && !names.Contains(alias, StringComparer.Ordinal))
            {
                names.Add(alias);
            }
        }

        foreach (var (firing, recovery) in NotebookRecoveryEdges)
        {
            if (string.Equals(firing, trimmedMetric, StringComparison.OrdinalIgnoreCase)
                && !names.Contains(recovery, StringComparer.Ordinal))
            {
                names.Add(recovery);
            }
        }

        /* #8555: an external alert's clear is recorded under its fire's name and " Resolved" (ExternalAlertDrain.ResolvedMetricNameFor),
           a name no table lists because the source and key are the submitter's. */
        if (IsExternalMetric(trimmedMetric) && !trimmedMetric.EndsWith(ExternalResolvedSuffix, StringComparison.OrdinalIgnoreCase))
        {
            names.Add(trimmedMetric + ExternalResolvedSuffix);
        }

        return names;
    }

    /// <summary>The rows status arms 1 and 2 read (#4755): the FIRST resolution row after the alert and, when
    /// there is none, the FIRST later firing of the same metric — each one targeted store read with no window
    /// and no shared row cap, dismissed rows included, scoped to <paramref name="serverId"/> only when it is
    /// known. The list holds at most one row (arm 1 wins whenever it has a row, so the re-fire read only runs
    /// without one), in the shape <see cref="StatusFromHistory"/> already classifies. Empty, with no store
    /// round trip, when the answer cannot depend on a row: a blank metric, an unresolved server that is not a
    /// fleet-level alert (both answer "Unknown" before any row is looked at), or an anchor that is not before
    /// <paramref name="now"/>.</summary>
    internal static async Task<List<DarlingAlertReader.AlertHistoryReadRow>> ReadStatusRowsAsync(
        NpgsqlDataSource postgres, int? serverId, bool fleetLevelStore, string? metric, DateTime anchor, DateTime now,
        DarlingAlertReader.AlertHistoryReadRow? matchedRow, System.Threading.CancellationToken cancellationToken)
    {
        var rows = new List<DarlingAlertReader.AlertHistoryReadRow>();
        if (string.IsNullOrWhiteSpace(metric) || (serverId is null && !fleetLevelStore) || anchor >= now)
        {
            return rows;
        }

        var trimmedMetric = metric.Trim();

        /* #8095: a row that is itself a resolution has no resolution of its own to find, and a later row of its own name is another
           clearing, not a re-fire. The one row its status needs is the firing it closed: the newest firing of the resolved metric at or
           before the anchor, which StatusFromHistory names. */
        var resolvedMetric = AlertResolutionRecords.ReadResolves(matchedRow?.ContextJson) ?? ResolvedMetricOf(trimmedMetric);
        if (resolvedMetric is not null)
        {
            var firing = await DarlingAlertReader.GetNewestFiringAtOrBeforeAsync(
                postgres, anchor, serverId, resolvedMetric, matchedRow, cancellationToken);
            if (firing is not null)
            {
                rows.Add(firing);
            }

            return rows;
        }

        var firingName = matchedRow is not null && !string.IsNullOrWhiteSpace(matchedRow.MetricName)
            ? matchedRow.MetricName
            : trimmedMetric;
        var resolution = await DarlingAlertReader.GetFirstResolutionAfterAsync(
            postgres, anchor, now, serverId, firingName, ResolutionRowNames(trimmedMetric), matchedRow, cancellationToken);
        if (resolution is not null)
        {
            rows.Add(resolution);
            return rows;
        }

        /* The re-fire read compares the stored name with `=`, so it uses the matched row's own spelling when
           there is a match, and the trimmed input otherwise. The matched row itself is not its own re-fire. */
        var refire = await DarlingAlertReader.GetFirstRefireAfterAsync(
            postgres, anchor, now, serverId, firingName, matchedRow, cancellationToken);
        if (refire is not null)
        {
            rows.Add(refire);
        }

        return rows;
    }

    /// <summary>#8095: the metric a resolution row closes, the inverse of <see cref="ResolutionRowNames"/> over the same two tables: the
    /// canonical name behind a <see cref="DarlingTriageEndpoint.ResolutionAliases"/> alias, the firing of a <see cref="NotebookRecoveryEdges"/>
    /// recovery, or the name before a " Cleared" or " Resolved" suffix the alert engine writes directly; <c>null</c> for a firing metric.</summary>
    internal static string? ResolvedMetricOf(string metric)
    {
        foreach (var (alias, canonical) in DarlingTriageEndpoint.ResolutionAliases)
        {
            if (string.Equals(alias, metric, StringComparison.OrdinalIgnoreCase))
            {
                return canonical;
            }
        }

        foreach (var (firing, recovery) in NotebookRecoveryEdges)
        {
            if (string.Equals(recovery, metric, StringComparison.OrdinalIgnoreCase))
            {
                return firing;
            }
        }

        foreach (var suffix in new[] { " Cleared", " Resolved" })
        {
            if (metric.Length > suffix.Length && metric.EndsWith(suffix, StringComparison.OrdinalIgnoreCase))
            {
                return metric.Substring(0, metric.Length - suffix.Length).TrimEnd();
            }
        }

        return null;
    }

    /// <summary>Status arms 1 and 2 (#4222), extracted as a pure seam (#4366 review F4) over whatever rows the
    /// caller has already gathered — the caller is responsible for the window. The endpoint passes the rows
    /// <see cref="ReadStatusRowsAsync"/> returns: the first resolution row and the first later firing, read
    /// straight from the store with no window (#4755), or for a row that is itself a resolution the newest firing it closed (#8095).
    /// Returns null when neither arm fires, meaning the caller should fall through to the collector-freshness arms.
    ///
    /// <para><b>F2 fix.</b> When the caller has no resolved server id and the alert is not a fleet-level
    /// metric, this returns Unknown immediately rather than scanning fleet-wide rows — an unresolved
    /// <c>server=</c> query used to let another host's resolution or re-fire answer for a server the caller
    /// never actually reached. When a server id IS known, rows are filtered to that server before either arm
    /// runs, for the same reason.</para></summary>
    internal static string? StatusFromHistory(
        IReadOnlyList<DarlingAlertReader.AlertHistoryReadRow> rows, string metric, DateTime anchor,
        DarlingAlertReader.AlertHistoryReadRow? matchedRow, int? serverId, bool fleetLevelStore)
    {
        if (serverId is null && !fleetLevelStore)
        {
            return "Unknown (not collected since " + anchor.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture) + ")";
        }

        var trimmedMetric = metric.Trim();
        var scoped = serverId.HasValue
            ? rows.Where(row => row.ServerId == serverId.Value)
            : rows;

        /* #8095: the row opened is itself a resolution ("Blocking Cleared", "CPU Resolved", or "<metric> Cleared" as the Alert History
           link names a Cleared row). The arms below look for a resolution of the metric they are given, so for this row they find none and
           would say "No resolution recorded" about the resolution. It reads as what it is, with the firing it closed when the rows hold one:
           the newest firing of the resolved metric at or before `at`. */
        var resolvedMetric = AlertResolutionRecords.ReadResolves(matchedRow?.ContextJson) ?? ResolvedMetricOf(trimmedMetric);
        if (resolvedMetric is not null)
        {
            DateTime? firedAt = null;
            foreach (var row in scoped)
            {
                if (row.AlertTime <= anchor
                    && string.Equals(row.MetricName, resolvedMetric, StringComparison.OrdinalIgnoreCase)
                    && (firedAt is null || row.AlertTime > firedAt))
                {
                    firedAt = row.AlertTime;
                }
            }

            return firedAt is DateTime fired
                ? "Resolution of the " + resolvedMetric + " alert that fired at " + fired.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture)
                : "Resolution of a " + resolvedMetric + " alert";
        }

        /* Arm 1: a resolution row for THIS metric after `at`. ResolutionAliases maps a resolution TITLE to
           its firing metric; a resolution row's own metric_name is the alias, not the canonical name, so the
           search is over every alias that folds onto this metric plus the metric's own resolved-title
           siblings the alert engine may write directly. */
        DateTime? resolvedAt = null;
        var resolutionNames = ResolutionRowNames(trimmedMetric);
        foreach (var row in scoped)
        {
            if (row.AlertTime <= anchor)
            {
                continue;
            }

            /* The row's own "Resolves" member decides; the name tables speak for a row stored without it. */
            var resolves = AlertResolutionRecords.ReadResolves(row.ContextJson);
            var isResolutionRow = resolves is not null
                ? string.Equals(resolves, trimmedMetric, StringComparison.OrdinalIgnoreCase)
                : resolutionNames.Contains(row.MetricName, StringComparer.OrdinalIgnoreCase);

            if (isResolutionRow && (resolvedAt is null || row.AlertTime < resolvedAt))
            {
                resolvedAt = row.AlertTime;
            }
        }

        if (resolvedAt is DateTime resolved)
        {
            return "Resolved at " + resolved.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
        }

        /* Arm 2: a later same-metric firing. */
        DateTime? refiredAt = null;
        foreach (var row in scoped)
        {
            if (row.AlertTime <= anchor)
            {
                continue;
            }

            if (string.Equals(row.MetricName, trimmedMetric, StringComparison.OrdinalIgnoreCase)
                && (matchedRow is null || row.AlertTime != matchedRow.AlertTime))
            {
                if (refiredAt is null || row.AlertTime < refiredAt)
                {
                    refiredAt = row.AlertTime;
                }
            }
        }

        if (refiredAt is DateTime refired)
        {
            return "Fired again at " + refired.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
        }

        return null;
    }

    /// <summary>One alert-history row plus its dedup-matched incident's facts, in the SAME wire shape
    /// <see cref="DarlingTriageEndpoint"/>'s own row node uses, extended with the incident facts the spec
    /// requires (Incident Since, Involved Objects, Database, Total Occurrences).</summary>
    internal static JsonObject AlertRowNode(DarlingAlertReader.AlertHistoryReadRow row, AlertIncident? incident)
    {
        var node = new JsonObject
        {
            ["alert_time"] = row.AlertTime.ToString("o", CultureInfo.InvariantCulture),
            ["server_id"] = row.ServerId,
            ["server_name"] = row.ServerName,
            ["metric_name"] = row.MetricName,
            ["current_value"] = row.CurrentValue,
            ["threshold_value"] = row.ThresholdValue,
            /* The flag get_alert_history carries: a row whose alert reports a state, not a measurement (a resolution, Database State,
               Agent Not Running), so its stored 0 is not a reading and the header shows the dash Alert History shows for it. */
            ["state_only"] = AlertMetricClassifier.IsStateOnly(row.MetricName),
            ["detail_text"] = row.DetailText,
            /* #7918: whether an operator dismissed this firing, so the page can show the card as a dismissed one. */
            ["dismissed"] = row.Dismissed,
            /* #5642: the fire-time age of the newest sample, read from the persisted context. */
            ["newest_sample"] = NewestSampleNode(row.ContextJson),
            /* #5654: the source an external alert came from, read from the persisted context; null for every built-in alert. */
            ["external_source"] = AlertContextSerializer.TryReadExternalSource(row.ContextJson),
        };

        if (incident is not null)
        {
            node["incident_since"] = incident.IncidentStartedUtc?.ToString("o", CultureInfo.InvariantCulture);
            node["involved_objects"] = string.Join(", ", incident.InvolvedObjects);
            node["database"] = incident.Database;
            node["total_occurrences"] = incident.TotalOccurrences;
        }

        return node;
    }

    /// <summary>The <c>newest_sample</c> node of an alert row (#5642), shared by the notebook and the triage
    /// page so both publish the shape <c>get_alert_history</c> does: null when the row carries no sample age.</summary>
    internal static JsonNode? NewestSampleNode(string? contextJson) =>
        AlertNewestSampleWire.FromContextJson(contextJson) is AlertNewestSampleWire wire
            ? JsonSerializer.SerializeToNode(wire)
            : null;

    /// <summary>The first non-empty value for a query key, or null — the read surface's binding rule, which this
    /// calls rather than restates (#5245: a repeated key is its first value, not the values joined by a comma).</summary>
    internal static string? Query(HttpContext context, string key) =>
        DarlingWebEndpoints.First(context, key);
}
