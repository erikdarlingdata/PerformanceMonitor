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
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #10536: the applied-change keys of <c>get_change_watches</c>: <c>applied_changes</c> (a server's recorded applied changes, newest applied
/// time first, at most <see cref="PageSize"/>), <c>applied_classes</c> (per change class over the whole store, its record: recorded, measured, the median delivered share of the
/// ceiling and far_below) and
/// <c>applied_note</c>, and <c>applied_suggestions</c> (the server's recent manual plan forces offered as records, with the record call's
/// arguments; nothing is written). Nothing is computed here: each entry shows what the hourly applied-change pass wrote. The keys take at
/// most <see cref="CapBytes"/> of the reply, cut first, suggestions before applied changes, and control servers are counted, never named.
/// </summary>
internal static class DarlingMcpAppliedChangesSection
{
    /// <summary>The most applied changes one reply lists.</summary>
    internal const int PageSize = 20;

    /// <summary>The most bytes the applied keys take of the reply. The watches keep the rest of the response budget.</summary>
    internal const int CapBytes = 8 * 1024;

    /// <summary>The note every applied section carries: what measuring and unmeasured show, and v1's rule.</summary>
    internal const string Note =
        "An applied change is measured in mean cores used, the week after it against the week before, beside a control set of the store's other servers of the same engine and Azure SQL Database flag chosen once from data before it. " +
        "A measuring entry shows only its counted after-window hours: no effect number is shown until the after window is complete and 6 hours have passed. " +
        "An unmeasured entry carries one reason and no number. A measured entry's effect is negative when cores were saved. The projection is not changed by this effect.";

    /// <summary>#11110: the sentence <c>applied_note</c> adds after <see cref="Note"/> when <c>applied_classes</c> is empty, so an empty
    /// store says that nothing is recorded and how a change gets recorded.</summary>
    internal const string EmptyStoreNote =
        "No applied change is recorded on this store yet: record_perfcast_applied_change records one, a write tool served only with mcp.allowWrites or a named operator token.";

    /// <summary>The most suggested records one reply lists, newest capture first.</summary>
    internal const int SuggestionsShown = 10;

    /// <summary>What the section read: one page of the server's rows, the server's row count, the store's class counts and the server's
    /// suggested records. A section the store could not read carries <paramref name="UnavailableReason"/> and nothing else.</summary>
    internal sealed record Read(
        IReadOnlyList<PerfCastAppliedChange> Rows, int Total, IReadOnlyList<PerfCastAppliedClassRecord> Classes, string? UnavailableReason = null,
        Suggestions? Suggested = null);

    /// <summary>
    /// #10536: the server's plan forces offered as applied-change records: every one the read kept (newest capture first), the offerable
    /// forces in the whole window (#11185), the window's count left out for a missing query hash, the server name the record tool takes,
    /// and the reason when the read failed (then nothing else).
    /// </summary>
    internal sealed record Suggestions(
        IReadOnlyList<PerfCastPlanForceCandidate> Offered, int OfferableTotal, int WithoutHash, string ServerName, string? UnavailableReason = null);

    /// <summary>
    /// Reads one page of the server's rows from <paramref name="offset"/>, the store's class counts, which are read whether or not this
    /// server has a row, and the server's suggested records as of <paramref name="nowUtc"/>. A store with no applied-change table (below
    /// V346) or a login with no SELECT on it answers a section that names the reason, so the watches still answer. A failed suggestions
    /// read marks only the suggestions unavailable.
    /// </summary>
    internal static async Task<Read> ReadAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, int offset, DateTime nowUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        try
        {
            var (rows, total) = await PerfCastAppliedChangeStore.ReadServerPageAsync(postgres, serverId, offset, PageSize, commandTimeoutSeconds, cancellationToken);
            var classes = await PerfCastAppliedChangeStore.ReadClassRecordsAsync(postgres, commandTimeoutSeconds, cancellationToken);
            var suggested = await ReadSuggestionsAsync(postgres, serverId, serverName, nowUtc, commandTimeoutSeconds, cancellationToken);
            return new Read(rows, total, classes, Suggested: suggested);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            return new Read([], 0, [], string.Create(CultureInfo.InvariantCulture,
                $"{PerfCastAppliedChangeStore.Table} does not exist: the store is below V{PerfCastAppliedChangeStore.Version}, so no applied change can be read."));
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.InsufficientPrivilege)
        {
            return new Read([], 0, [],
                $"The store login has no SELECT on {PerfCastAppliedChangeStore.Table}: re-run provision-roles.sql after the migration, then the applied changes can be read.");
        }
    }

    /// <summary>What <c>applied_suggestions_note</c> says: why forces without a query hash are not offered, and how left-out ones are
    /// reached, each in the singular for a count of 1. Null when neither applies.</summary>
    internal static string? SuggestionsNote(int withoutHash, int leftOut)
    {
        var ci = CultureInfo.InvariantCulture;
        var parts = new List<string>(2);
        if (withoutHash > 0)
        {
            parts.Add(withoutHash == 1
                ? "1 plan force is not offered because its Query Store text, which carries the query hash a record needs, is not collected yet."
                : string.Create(ci,
                    $"{withoutHash} plan forces are not offered because their Query Store text, which carries the query hash a record needs, is not collected yet."));
        }

        if (leftOut > 0)
        {
            string counted = leftOut == 1 ? "1 more suggested record is" : string.Create(ci, $"{leftOut} more suggested records are");
            parts.Add(string.Create(ci,
                $"{counted} left out (at most {SuggestionsShown} per call, newest change_time first, cut before any applied change to stay within {CapBytes:#,0} bytes). A recorded suggestion is no longer offered, so the next call shows the next ones."));
        }

        return parts.Count == 0 ? null : string.Join(" ", parts);
    }

    /// <summary>The server's suggested records: the newest offerable plan forces the read takes, which leaves out AUTO and NONE itself by
    /// the one forcing-type rule. A store error or timeout answers the reason and no suggestion; the caller's own cancellation propagates.</summary>
    private static async Task<Suggestions> ReadSuggestionsAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime nowUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        try
        {
            var read = await PerfCastAppliedChangeStore.ReadPlanForceSuggestionsAsync(
                postgres, serverId, nowUtc, PerfCastAppliedChangeStore.SuggestionReadRows, commandTimeoutSeconds, cancellationToken);
            return Pick(read, serverName);
        }
        catch (NpgsqlException ex) when (!cancellationToken.IsCancellationRequested)
        {
            string why = ex is PostgresException pg ? "SQLSTATE " + pg.SqlState : "the read failed or timed out";
            return new Suggestions([], 0, 0, serverName, $"The change watches' plan forces could not be read ({why}), so no suggested record is offered.");
        }
    }

    /// <summary>
    /// The candidates offered as suggested records, every one the read took: its SQL leaves out the AUTO forces (automatic plan correction,
    /// SQL Server's action) and the NONE forces (an unforce) by <see cref="ChangeWatchPlanForcing.Parse"/>'s rule, so each candidate's
    /// forcing type is MANUAL or unknown, and it leaves out the recorded forces and the forces without a query hash, all before its limit,
    /// and takes both counts over the whole window from the same test (#11185, #11188). Nothing is filtered here.
    /// </summary>
    internal static Suggestions Pick(PerfCastPlanForceSuggestions read, string serverName)
    {
        ArgumentNullException.ThrowIfNull(read);
        return new Suggestions(read.Candidates.ToList(), read.OfferableTotal, read.WithoutHash, serverName);
    }

    /// <summary>One suggested record: the change, the exact <c>record_perfcast_applied_change</c> arguments and a sentence.</summary>
    internal static JsonObject SuggestionEntry(PerfCastPlanForceCandidate candidate, string serverName)
    {
        ArgumentNullException.ThrowIfNull(candidate);
        var change = candidate.Change;
        /* #11216: the instant is the UTC time with a Z, and record_args.applied_at feeds the record tool, which reads ISO-8601 UTC. */
        string at = McpHelpers.FormatUtcInstant(change.ChangeTimeUtc);
        return new JsonObject
        {
            ["change_key"] = change.Key,
            ["watch_id"] = candidate.WatchId.ToString(),
            ["change_time"] = at,
            ["database_name"] = change.DatabaseName,
            ["query_id"] = change.QueryId,
            ["plan_id"] = change.PlanId,
            ["forcing_type"] = change.PlanForcingType,
            ["consumer_key"] = candidate.QueryHash,
            ["record_args"] = new JsonObject
            {
                ["server_name"] = serverName,
                ["change_class"] = AppliedChangeRules.ClassPlanForce,
                ["consumer_kind"] = "query",
                ["consumer_key"] = candidate.QueryHash,
                ["applied_at"] = at,
            },
            ["sentence"] = string.Create(CultureInfo.InvariantCulture,
                $"A plan force for query_id {change.QueryId} in {change.DatabaseName} was first captured at {change.ChangeTimeUtc:yyyy-MM-dd HH:mm} UTC. If it was applied on purpose, record_perfcast_applied_change with record_args records it. applied_at is the first capture that shows the force, at or after the force itself."),
        };
    }

    /// <summary>
    /// Adds the applied keys to <paramref name="payload"/>, cut to <see cref="CapBytes"/>: whole entries are kept newest first and the rest
    /// are left out, with <c>applied_changes_left_out</c>, <c>applied_next_offset</c> and <c>applied_budget_note</c> saying how to read them.
    /// </summary>
    internal static void AddTo(JsonObject payload, Read read, int offset)
    {
        ArgumentNullException.ThrowIfNull(payload);
        ArgumentNullException.ThrowIfNull(read);
        foreach (var (key, value) in Build(read, offset))
        {
            payload[key] = value;
        }
    }

    /// <summary>The applied keys, at most <see cref="CapBytes"/> when serialized.</summary>
    internal static JsonObject Build(Read read, int offset)
    {
        ArgumentNullException.ThrowIfNull(read);
        if (read.UnavailableReason is not null)
        {
            return new JsonObject
            {
                ["applied_status"] = "unavailable",
                ["applied_unavailable_reason"] = read.UnavailableReason,
            };
        }

        var entries = read.Rows.Select(Entry).ToList();
        var classes = new JsonArray(read.Classes.Select(c => (JsonNode)ClassEntry(c)).ToArray());
        var suggested = read.Suggested;
        List<JsonObject> suggestions = suggested is null
            ? []
            : suggested.Offered.Take(SuggestionsShown).Select(c => SuggestionEntry(c, suggested.ServerName)).ToList();
        int keep = entries.Count;
        int keepSuggestions = suggestions.Count;
        while (true)
        {
            var node = Section(entries.Take(keep).ToList(), classes, read.Total, offset, keep, suggested, suggestions.Take(keepSuggestions).ToList());
            if ((keep == 0 && keepSuggestions == 0) || Encoding.UTF8.GetByteCount(node.ToJsonString(McpHelpers.JsonOptions)) <= CapBytes)
            {
                return node;
            }

            /* Suggestions are cut before any applied change. */
            if (keepSuggestions > 0)
            {
                keepSuggestions--;
            }
            else
            {
                keep--;
            }
        }
    }

    private static JsonObject Section(
        IReadOnlyList<JsonObject> kept, JsonArray classes, int total, int offset, int keep, Suggestions? suggested, List<JsonObject> keptSuggestions)
    {
        int leftOut = Math.Max(0, total - offset - keep);
        var node = new JsonObject
        {
            ["applied_changes"] = new JsonArray(kept.Select(e => (JsonNode)e.DeepClone()).ToArray()),
            ["applied_changes_total"] = total,
            ["applied_offset"] = offset,
            ["applied_classes"] = classes.DeepClone(),
            ["applied_note"] = classes.Count == 0 ? Note + " " + EmptyStoreNote : Note,
        };
        if (suggested?.UnavailableReason is string why)
        {
            node["applied_suggestions_status"] = "unavailable";
            node["applied_suggestions_unavailable_reason"] = why;
        }
        else if (suggested is not null)
        {
            /* #11185: the window's offerable total, not the page read, less the entries kept after the byte cut. */
            int suggestionsLeftOut = suggested.OfferableTotal - keptSuggestions.Count;
            node["applied_suggestions"] = new JsonArray(keptSuggestions.Select(e => (JsonNode)e.DeepClone()).ToArray());
            node["applied_suggestions_without_hash"] = suggested.WithoutHash;
            if (suggestionsLeftOut > 0)
            {
                node["applied_suggestions_left_out"] = suggestionsLeftOut;
            }

            if (SuggestionsNote(suggested.WithoutHash, suggestionsLeftOut) is string note)
            {
                node["applied_suggestions_note"] = note;
            }
        }
        if (leftOut > 0)
        {
            node["applied_changes_left_out"] = leftOut;
            node["applied_next_offset"] = offset + keep;
            node["applied_budget_note"] = string.Create(CultureInfo.InvariantCulture,
                $"applied_changes holds {keep:#,0} of the {total - offset:#,0} applied changes from applied_offset {offset:#,0} (at most {PageSize} per call, newest applied_at first, held to {CapBytes:#,0} bytes), so {leftOut:#,0} were left out. Call get_change_watches with applied_offset {offset + keep} to read the next ones.");
        }

        return node;
    }

    /// <summary>
    /// #10536: one class's record over the store: its counts, the median delivered fraction over its changes measured with an effect
    /// number and a ceiling above 0, <c>far_below</c> (<see cref="PerfCastAppliedClassRecord.FarBelow"/>) and a sentence in those numbers.
    /// The median is the record's, rounded where it is read, so far_below, median_delivered_fraction and the sentence use one value.
    /// </summary>
    internal static JsonObject ClassEntry(PerfCastAppliedClassRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);
        double? median = record.MedianDeliveredFraction;
        bool farBelow = record.FarBelow;
        return new JsonObject
        {
            ["class"] = record.ChangeClass,
            ["applied"] = record.Applied,
            ["measured"] = record.Measured,
            ["measured_with_ceiling"] = record.MeasuredWithCeiling,
            ["median_delivered_fraction"] = median,
            ["far_below"] = farBelow,
            ["sentence"] = ClassSentence(record.ChangeClass, record.Applied, record.Measured, record.MeasuredWithCeiling, median, farBelow),
        };
    }

    /// <summary>A class record's sentence, in its own numbers.</summary>
    internal static string ClassSentence(string changeClass, int applied, int measured, int measuredWithCeiling, double? median, bool farBelow)
    {
        var ci = CultureInfo.InvariantCulture;
        if (median is not double m)
        {
            return string.Create(ci,
                $"{changeClass} changes here: {applied} recorded and {measured} measured, and none measured with a ceiling and an effect number, so no delivered share of the ceiling is shown.");
        }

        // The median is the record's, rounded to 3 digits where it is read, so the percent has at most one decimal: 0.245 reads 24.5%.
        string head = string.Create(ci,
            $"{changeClass} changes here deliver a median {Math.Round(m * 100, 1, MidpointRounding.AwayFromZero):0.#}% of their ceiling ({measuredWithCeiling} measured).");
        if (!AppliedChangeRules.IsJudged(changeClass))
        {
            return head + " The other class is counted but never judged far below.";
        }

        if (farBelow)
        {
            return head + string.Create(ci,
                $" That is far below: under {AppliedChangeRules.FarBelowFraction * 100:0}% with at least {AppliedChangeRules.FarBelowMinimumMeasured} measured.");
        }

        return measuredWithCeiling < AppliedChangeRules.FarBelowMinimumMeasured
            ? head + string.Create(ci, $" Far below needs at least {AppliedChangeRules.FarBelowMinimumMeasured} measured with a ceiling, so it is not judged.")
            : head + string.Create(ci, $" That is not far below, which needs a median under {AppliedChangeRules.FarBelowFraction * 100:0}%.");
    }

    /// <summary>One entry, from the row and the pass's stored answer.</summary>
    internal static JsonObject Entry(PerfCastAppliedChange row)
    {
        ArgumentNullException.ThrowIfNull(row);
        var window = AppliedChangeEffectEngine.Window(row.AppliedAt);
        JsonObject? result = null;
        if (!string.IsNullOrWhiteSpace(row.ResultJson))
        {
            result = JsonNode.Parse(row.ResultJson) as JsonObject;
        }

        bool isMeasured = row.State == AppliedChangeRules.StateMeasured;
        /* #11179: a measuring row answers as the pass's measuring answer does, its whole set counted, none dropped and no reason or paired
           hours, also when a reopen left the stored answer of its last measurement in place until the next pass measures it again. */
        bool isMeasuring = row.State == AppliedChangeRules.StateMeasuring;
        /* #11193: the start write and every measuring pass store state measuring, and a finished measurement stores measured or
           unmeasured, so a measuring row whose stored state is another is reopened: its counted_after_hours is its last measurement's
           count until the next pass counts the after window again, and its sentence says so. */
        bool isReopened = isMeasuring && Str(result, "state") is string stored && stored != AppliedChangeRules.StateMeasuring;
        string? reason = isMeasuring ? null : Str(result, "not_measured_reason");
        int controlCount = isMeasuring ? row.ControlServerIds?.Distinct().Count() ?? 0 : Int(result, "control_count") ?? 0;
        int sameEngine = Int(result, "same_engine_servers") ?? 0;
        double? effectCores = isMeasured ? Num(result, "effect_cores") : null;
        double? effectFraction = isMeasured ? Num(result, "effect_percent") : null;
        double? ofBox = isMeasured ? Num(result, "effect_percent_of_box") : null;
        double? low = isMeasured ? Num(result, "band_low_cores") : null;
        double? high = isMeasured ? Num(result, "band_high_cores") : null;
        var entry = new JsonObject
        {
            ["applied_change_id"] = row.AppliedChangeId,
            ["change_class"] = row.ChangeClass,
            ["consumer_kind"] = row.ConsumerKind,
            ["consumer_key"] = row.ConsumerKey,
            ["applied_at"] = McpHelpers.FormatUtcInstant(row.AppliedAt),
            ["recorded_by"] = row.RecordedBy,
            ["state"] = row.State,
            ["not_measured_reason"] = row.State == AppliedChangeRules.StateUnmeasured ? reason : null,
            ["before_window"] = Span(window.BeforeStartUtc, window.BeforeEndUtc),
            ["after_window"] = Span(window.AfterStartUtc, window.AfterEndUtc),
            ["control_count"] = row.State == AppliedChangeRules.StateRecorded ? null : controlCount,
            ["controls_dropped"] = row.State == AppliedChangeRules.StateRecorded ? null : isMeasuring ? 0 : Int(result, "controls_dropped") ?? 0,
            ["paired_hours"] = isMeasured || reason is not null ? Int(result, "paired_hours") : null,
            ["counted_after_hours"] = row.State == AppliedChangeRules.StateMeasuring ? Int(result, "counted_after_hours") ?? 0 : null,
            ["effect_cores"] = Round(effectCores, 3),
            ["effect_percent"] = Round(effectFraction * 100, 1),
            ["effect_percent_of_box"] = Round(ofBox, 1),
            ["band_low_cores"] = Round(low, 3),
            ["band_high_cores"] = Round(high, 3),
            ["ceiling_cores"] = Round(PerfCastAppliedChangePass.Finite(row.CeilingCores), 3),
        };
        if (reason == AppliedChangeRules.ReasonTooFewControls)
        {
            entry["same_engine_servers"] = sameEngine;
            entry["servers_needed"] = Int(result, "servers_needed") ?? AppliedChangeRules.ServersNeeded;
            entry["controls_needed"] = Int(result, "controls_needed") ?? AppliedChangeRules.MinimumControls;
        }

        entry["sentence"] = Sentence(row.State, reason, window, Int(result, "counted_after_hours") ?? 0, controlCount, sameEngine,
            effectCores, effectFraction, ofBox, low, high, result?["within_noise"]?.GetValueKind() == JsonValueKind.True, isReopened);
        return entry;
    }

    /// <summary>The entry's one sentence: what its state means, in the reply's own numbers. A reopened measuring row
    /// (<paramref name="reopened"/>) says its count is its last measurement's, which the next hourly pass counts again.</summary>
    internal static string Sentence(
        string state, string? reason, AppliedChangeWindow window, int countedAfter, int controlCount, int sameEngine,
        double? effectCores, double? effectFraction, double? ofBox, double? low, double? high, bool withinNoise, bool reopened = false)
    {
        var ci = CultureInfo.InvariantCulture;
        if (state == AppliedChangeRules.StateRecorded)
        {
            return string.Create(ci,
                $"Recorded. The hourly pass chooses the control set once the before window has settled, from {window.BeforeEndUtc.AddHours(AppliedChangeRules.SettleHours):yyyy-MM-dd HH:mm} UTC.");
        }

        if (state == AppliedChangeRules.StateMeasuring)
        {
            string counted = reopened
                ? string.Create(ci, $"Measuring again: {countedAfter} of {AppliedChangeRules.WindowHours} after-window hours were counted at its last measurement, and the next hourly pass counts them again.")
                : string.Create(ci, $"Measuring: {countedAfter} of {AppliedChangeRules.WindowHours} after-window hours counted.");
            return counted + string.Create(ci,
                $" No effect is shown until the after window ends at {window.AfterEndUtc:yyyy-MM-dd HH:mm} UTC and {AppliedChangeRules.SettleHours} hours have passed.");
        }

        if (state == AppliedChangeRules.StateMeasured && effectCores is double e)
        {
            // A percent is null when what the controls predict is 0 cores, and a share of the box is null with no CPU count.
            var parts = new List<string>(2);
            if (effectFraction is double f)
            {
                parts.Add(string.Create(ci, $"{f * 100:+0.0;-0.0;0.0}% against what the controls predict"));
            }

            if (ofBox is double b)
            {
                parts.Add(string.Create(ci, $"{b:+0.0;-0.0;0.0}% of the box"));
            }

            string shares = parts.Count == 0 ? "" : " (" + string.Join(", ", parts) + ")";
            string band = low is double l && high is double h ? string.Create(ci, $", 80% band {l:+0.000;-0.000;0.000} to {h:+0.000;-0.000;0.000} cores") : "";
            return string.Create(ci, $"Measured: mean cores used changed by {e:+0.000;-0.000;0.000} cores{shares}, against {controlCount} controls{band}.") +
                (withinNoise ? " The band holds 0, so this is within noise." : "");
        }

        if (state == AppliedChangeRules.StateMeasured)
        {
            return string.Create(ci, $"Measured against {controlCount} controls, but the effect is not a finite number, so none is shown.");
        }

        return reason switch
        {
            AppliedChangeRules.ReasonEngineNotMeasured => "Unmeasured: only a SQL Server's CPU converts to cores used, so this engine is not measured.",
            AppliedChangeRules.ReasonChangedServerBoxChanged => "Unmeasured: this server's CPU count changed inside the before or after window.",
            AppliedChangeRules.ReasonChangedServerTooFewHours => string.Create(ci, $"Unmeasured: this server has fewer than {AppliedChangeRules.CoverageHours} of {AppliedChangeRules.WindowHours} hours with CPU in both windows."),
            AppliedChangeRules.ReasonChangedServerTooIdle => string.Create(ci, $"Unmeasured: this server used under {AppliedChangeRules.CoreFloor:0.0} cores on average in the before window."),
            AppliedChangeRules.ReasonOverlappingChange => "Unmeasured: another applied change on this server falls inside the windows.",
            AppliedChangeRules.ReasonTooFewControls => string.Create(ci,
                $"Unmeasured: {controlCount} controls qualify and {AppliedChangeRules.MinimumControls} are needed. The store has {sameEngine} servers of this engine and Azure SQL Database flag and a measurement needs {AppliedChangeRules.ServersNeeded}, this one included."),
            _ => "Unmeasured.",
        };
    }

    private static JsonObject Span(DateTime start, DateTime end) => new()
    {
        ["start"] = McpHelpers.FormatUtcInstant(start),
        ["end"] = McpHelpers.FormatUtcInstant(end),
    };

    private static double? Round(double? value, int digits) =>
        value is double v && double.IsFinite(v) ? Math.Round(v, digits, MidpointRounding.AwayFromZero) : null;

    private static string? Str(JsonObject? node, string key) =>
        node?[key] is JsonValue v && v.GetValueKind() == JsonValueKind.String ? v.GetValue<string>() : null;

    private static int? Int(JsonObject? node, string key) =>
        node?[key] is JsonValue v && v.GetValueKind() == JsonValueKind.Number ? v.GetValue<int>() : null;

    private static double? Num(JsonObject? node, string key) =>
        node?[key] is JsonValue v && v.GetValueKind() == JsonValueKind.Number ? v.GetValue<double>() : null;
}
