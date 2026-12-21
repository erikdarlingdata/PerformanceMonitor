/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The fleet sweep's one wire shape (#3466): the builders that turn <see cref="FleetSweepStore"/>'s rows into the JSON both the web feed's <c>/api/sweeps</c> routes and the
/// <c>get_sweep_reports</c> MCP tool serve, so the two surfaces cannot drift. The store's reads stay row-shaped because the engine joins them relationally.
/// <para>Stored documents ride embedded as objects, not re-escaped strings: <c>report_json</c>, <c>instrument_liveness_json</c> and the evidence payloads are JSON the service wrote.
/// A payload that does not parse is carried verbatim as a string rather than dropped, so a reader sees the field held something unreadable, never an absence that looks deliberate.</para>
/// <para>Every run node carries the mute header (<c>alerts_enabled</c>) and the liveness verdict (<c>instruments_alive</c>) unconditionally. The detail shape carries
/// <c>would_have_paged</c> whenever the sweep ran under master-off, including empty: "muted, and nothing would have paged" is a statement the operator is owed, where an absent
/// key reads as "nothing was checked". Documents persisted before the engine's storage gate carry a fabricated <c>would_have_paged: []</c> on alerts-on sweeps (#3478),
/// so <see cref="BuildRunNode"/> strips the key from the alerts-on embed (the render's copy, never the stored row).</para>
/// <para>Tick-scale ids are JSON strings on the wire (#3487). A sweep id is <c>DateTime.UtcNow.Ticks</c>-scale, far past JavaScript's <c>Number.MAX_SAFE_INTEGER</c>, so a JSON number
/// loses its low-order digits in any double-based client. See <see cref="SweepIdString"/>. The two id fields inside the embedded stored report are converted on the freshly parsed copy.</para>
/// </summary>
public static class FleetSweepPresentation
{
    /// <summary>
    /// The timeline payload: the runs inside the caller's span, newest first, each with its full document embedded. Both bounds are echoed back (#2506)
    /// so the client renders the window it was served, not the one it asked for.
    /// </summary>
    public static JsonObject BuildTimelineNode(
        IReadOnlyList<FleetSweepRun> runs, DateTime spanStartUtc, DateTime spanEndUtc)
    {
        ArgumentNullException.ThrowIfNull(runs);

        var sweeps = new JsonArray();
        foreach (var run in runs)
        {
            sweeps.Add(BuildRunNode(run));
        }

        return new JsonObject
        {
            ["span_start"] = spanStartUtc.ToString("o"),
            ["span_end"] = spanEndUtc.ToString("o"),
            ["count"] = runs.Count,
            ["sweeps"] = sweeps,
        };
    }

    /// <summary>
    /// One run row on the wire: the header facts plus the document and liveness block embedded as objects. The mute header and the liveness verdict are always present.
    /// The embedded report's <c>would_have_paged</c> is absent on an alerts-on sweep, stripped here (#3478) because legacy documents carry it fabricated.
    /// </summary>
    public static JsonObject BuildRunNode(FleetSweepRun run)
    {
        ArgumentNullException.ThrowIfNull(run);

        var report = EmbedJson(run.ReportJson);

        /* The render rules over the freshly parsed embed (EmbedJson parses per call) — NEVER the
           stored row, so the record keeps what was written while the wire keeps the contract. The
           type guard keeps the unparseable-payload arm intact on both rules: a verbatim string is
           carried whole, not probed. */
        if (report is JsonObject reportObject)
        {
            /* The back-compat arm of #3478: every alerts-on sweep persisted before the engine's
               storage gate carries would_have_paged: [] — written unconditionally, never derived —
               and stored documents are immutable, living out their retention as-written. On an
               alerts-on sweep no would-have-paged check was made, and serving an empty ledger would
               claim one. */
            if (run.AlertsEnabled)
            {
                reportObject.Remove("would_have_paged");
            }

            /* #3487's arm B, the same never-touch-stored-rows shape: the stored document spells its
               two ids as JSON numbers (the engine's deliberate choice — see the composition site's
               reasoning in FleetSweepEngine), and every persisted document carries them that way for
               its whole retention. The wire contract is SweepIdString's, so the embed's copies are
               re-spelled as strings here — which also keeps the embed's ids usable if the engine
               ever changes its stored spelling, because the restring is a no-op on a string. */
            RestringTickScaleId(reportObject, "sweep_id");
            RestringTickScaleId(reportObject, "previous_sweep_id");
        }

        return new JsonObject
        {
            ["sweep_id"] = SweepIdString(run.SweepId),
            ["swept_at"] = run.SweptAtUtc.ToString("o"),
            ["span_start"] = run.SpanStartUtc.ToString("o"),
            ["span_end"] = run.SpanEndUtc.ToString("o"),
            ["previous_sweep_id"] = SweepIdString(run.PreviousSweepId),
            ["alerts_enabled"] = run.AlertsEnabled,
            ["servers_expected"] = run.ServersExpected,
            ["servers_reported"] = run.ServersReported,
            ["instruments_alive"] = run.InstrumentsAlive,
            ["instrument_liveness"] = EmbedJson(run.InstrumentLivenessJson),
            ["report"] = report,
        };
    }

    /// <summary>
    /// One sweep in full: the run node plus its per-server verdicts and, whenever the sweep ran under master-off, the would-have-paged ledger with server names joined from the
    /// verdicts the same sweep wrote, so an operator needs no second lookup. The key is present-and-empty on a muted sweep with nothing to report (that is a finding)
    /// and absent on an alerts-on sweep: the engine writes no ledger there, and an empty array would claim a check that was never made.
    /// </summary>
    public static JsonObject BuildSweepDetailNode(
        FleetSweepRun run,
        IReadOnlyList<FleetSweepServerVerdict> verdicts,
        IReadOnlyList<FleetSweepWouldHavePagedEntry> wouldHavePaged)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(verdicts);
        ArgumentNullException.ThrowIfNull(wouldHavePaged);

        var node = BuildRunNode(run);

        /* The detail carries every server's verdict below, band and reason included, so the document's
           critical_servers (the critical verdicts' names and reasons again) is not embedded beside them:
           the three surfaces that read a detail (the web feed, the Viewer, get_sweep_reports' latest and
           by-id answers) ship the list once, in verdicts. The same render-over-the-embed rule as the
           would_have_paged strip above: the stored row keeps what was written, and a timeline entry, which
           has no verdicts beside it, keeps the list in its embedded document. */
        if (node["report"] is JsonObject embedded)
        {
            embedded.Remove("critical_servers");
        }

        var verdictArray = new JsonArray();
        var namesById = new Dictionary<int, string>();
        foreach (var verdict in verdicts)
        {
            namesById[verdict.ServerId] = verdict.ServerName;
            verdictArray.Add(BuildVerdictNode(verdict));
        }

        node["verdicts"] = verdictArray;

        if (!run.AlertsEnabled)
        {
            var ledger = new JsonArray();
            foreach (var entry in wouldHavePaged)
            {
                ledger.Add(new JsonObject
                {
                    ["server_id"] = entry.ServerId,
                    ["server"] = namesById.TryGetValue(entry.ServerId, out var name) ? name : null,
                    ["family"] = entry.AlertFamily,
                    ["evidence"] = EmbedJson(entry.EvidenceJson),
                });
            }

            node["would_have_paged"] = ledger;
        }

        return node;
    }

    /// <summary>One verdict row: the band beside the previous band with the transition pre-computed (<c>band_changed</c>, so no client re-derives string equality),
    /// the reason as stored (null on a card that needs no defending), and the signals evidence embedded so a reader can disagree with the band.</summary>
    public static JsonObject BuildVerdictNode(FleetSweepServerVerdict verdict)
    {
        ArgumentNullException.ThrowIfNull(verdict);

        return new JsonObject
        {
            ["server_id"] = verdict.ServerId,
            ["server"] = verdict.ServerName,
            ["band"] = verdict.Band,
            ["previous_band"] = verdict.PreviousBand,
            ["band_changed"] = verdict.PreviousBand is not null
                && !string.Equals(verdict.Band, verdict.PreviousBand, StringComparison.Ordinal),
            ["reason"] = verdict.BandReason,
            ["signals"] = verdict.VerdictJson is null ? null : EmbedJson(verdict.VerdictJson),
        };
    }

    /// <summary>
    /// The watch-item payload: each row with its hysteresis position, the standing counters and the bars they count toward
    /// (<see cref="FleetSweepWatchStateMachine.EntryConsecutiveSweeps"/> / <see cref="FleetSweepWatchStateMachine.ExitConsecutiveSweeps"/>, from the machine's own constants),
    /// because "1 consecutive miss" only means something beside "of 2 to close". Each row is named (#3482) from the caller's batch read
    /// (<see cref="FleetSweepStore.GetSweepServerNamesAsync"/>). The <c>server</c> field is omitted on the fleet-scope sentinel (the fleet has no server name)
    /// and when the id resolves to no retained verdict row, where the client's "server N" fallback is the honest degrade.
    /// </summary>
    public static JsonObject BuildWatchItemsNode(
        IReadOnlyList<FleetSweepWatchItem> items, IReadOnlyDictionary<int, string> serverNamesById)
    {
        ArgumentNullException.ThrowIfNull(items);
        ArgumentNullException.ThrowIfNull(serverNamesById);

        var array = new JsonArray();
        foreach (var item in items)
        {
            var fleetScope = item.ServerId == FleetSweepStore.FleetScopeServerId;
            var node = new JsonObject
            {
                ["server_id"] = item.ServerId,
                /* The fleet-scope sentinel named on the wire, so no client has to know that 0 means
                   the fleet — the store constant is the one authority for the number. */
                ["fleet_scope"] = fleetScope,
                ["item"] = item.ItemKey,
                ["condition"] = item.Condition,
                ["state"] = item.State,
                ["consecutive_hits"] = item.ConsecutiveHits,
                ["consecutive_misses"] = item.ConsecutiveMisses,
                /* Sweep ids, so they ride as strings like the run node's (#3487) — a worklist row's
                   anchors are exactly the ids an agent would feed back to the sweep_id fetch. */
                ["first_seen_sweep_id"] = SweepIdString(item.FirstSeenSweepId),
                ["last_seen_sweep_id"] = SweepIdString(item.LastSeenSweepId),
                ["opened_sweep_id"] = SweepIdString(item.OpenedSweepId),
                ["closed_sweep_id"] = SweepIdString(item.ClosedSweepId),
                ["first_seen_at"] = item.FirstSeenAtUtc.ToString("o"),
                ["last_seen_at"] = item.LastSeenAtUtc.ToString("o"),
                /* Evidence rides VERBATIM, a numeric sweep_id included (the instruments-dead item's
                   stored evidence carries one): it is the engine's stored word, shown whole so a
                   reader can disagree with it, and the anchors above are the drill-down keys. */
                ["evidence"] = item.EvidenceJson is null ? null : EmbedJson(item.EvidenceJson),
            };

            /* The fleet-scope guard is explicit rather than left to a map miss: no verdict row SHOULD
               carry the sentinel id, but a name for "the fleet" would be a fabrication however it got
               into the map, and the fleet_scope flag above is the field a client renders from. */
            if (!fleetScope && serverNamesById.TryGetValue(item.ServerId, out var serverName))
            {
                node["server"] = serverName;
            }

            array.Add(node);
        }

        return new JsonObject
        {
            ["count"] = items.Count,
            ["entry_bar_sweeps"] = FleetSweepWatchStateMachine.EntryConsecutiveSweeps,
            ["exit_bar_sweeps"] = FleetSweepWatchStateMachine.ExitConsecutiveSweeps,
            ["items"] = array,
        };
    }

    /// <summary>
    /// A tick-scale id spelled as a JSON string, null staying null ("no previous sweep" is an absence). Sweep ids are <c>DateTime.UtcNow.Ticks</c>-scale (~6.4e17),
    /// far past <c>Number.MAX_SAFE_INTEGER</c> (2^53), so a JS <c>JSON.parse</c> rounds a numeric one to the nearest double and the drill-down fetches a neighbor that was never recorded (#3487).
    /// The input side takes <c>sweep_id</c> as a string with exact-parse-or-refuse (#2548).
    /// </summary>
    private static JsonValue? SweepIdString(long? id) =>
        id is null ? null : JsonValue.Create(id.Value.ToString(CultureInfo.InvariantCulture));

    /// <summary>
    /// Re-spells one field of a freshly parsed embedded document from a JSON number to a JSON string (<see cref="SweepIdString"/>'s contract).
    /// An absent key stays absent, a null stays null, and a value that is not a whole number the store's <c>bigint</c> could have produced, including a string, is left as stored:
    /// this is a spelling rule, not a repair.
    /// </summary>
    private static void RestringTickScaleId(JsonObject document, string key)
    {
        if (document.TryGetPropertyValue(key, out var value)
            && value is JsonValue number
            && number.TryGetValue<long>(out var id))
        {
            document[key] = JsonValue.Create(id.ToString(CultureInfo.InvariantCulture));
        }
    }

    /// <summary>
    /// A stored JSON payload embedded as a node, or carried verbatim as a string when it does not parse (hand-fed test state or truncation),
    /// so a reader sees the field held something unreadable rather than an absence that looks deliberate.
    /// </summary>
    internal static JsonNode? EmbedJson(string json)
    {
        ArgumentNullException.ThrowIfNull(json);

        try
        {
            /* #8572: a stored signals document carries unrounded doubles (a window in minutes as 13.287291981666666). They are rounded as the
               document is embedded, so every row stored before the fix reads clean on the MCP tool, the web feed and the Viewer alike. */
            return McpHelpers.RoundFloatNoise(JsonNode.Parse(json));
        }
        catch (JsonException)
        {
            return JsonValue.Create(json);
        }
    }
}
