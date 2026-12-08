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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #10533: the ceilings of one saved projection, from what it saved, in the shape of <c>get_headroom_projection</c>'s ceilings section
/// (<see cref="DarlingMcpHeadroomCeilings"/>). The hours are its saved <c>cpu_p95</c> points, the limit its saved <c>cpu</c> headroom row, and
/// the consumers and split its saved query, procedure, sqlserver_cpu and other_cpu rows. Those rows are keyed by the UTC hour of the week
/// (<see cref="PerfCastConsumerReader.HourOfWeek"/>), each at the first lookahead hour with that UTC hour of the week, so the engine folds on
/// UTC. The one live read is the engine, which the save does not keep: whether the server is PostgreSQL comes from its registration as it is
/// now, as the live section reads it, and whether it is an Azure SQL Database from the engine edition of its newest properties row at or before
/// the save.
/// </summary>
internal static class DarlingMcpSavedCeilings
{
    /// <summary>A crossing, but the projection was saved with no query or procedure rows, or with both kinds named as failed in its
    /// consumers note.</summary>
    internal const string StateConsumersNotSaved = "consumers_not_saved";

    /// <summary>#10855: a crossing with consumers matched to it (the engine's ceilings) on a projection keyed on the server's local clock (its
    /// saved <c>local_hours</c> assumption). The consumers were saved on UTC hours of the week and the save keeps no offsets, so across a
    /// daylight saving change in the lookback or the lookahead the crossing's UTC slot can hold another local hour's consumers, and a consumer
    /// could be shown clearing a crossing it does not run in.</summary>
    internal const string StateConsumersOnUtcHours = "consumers_on_utc_hours";

    /// <summary>#10855: a what-if save (the queries multiplier applied is not 1) whose saved hours are not the ones the live section judges: its
    /// headroom row reaches the limit at today's queries, or its saved multiplier check's 95th percentile fit does not hold and the multiplier is
    /// over 1x, where live judges the hours at 1x and the saved ones cannot be scaled back, or its hours cross under a reach given with no date,
    /// where live's do not.</summary>
    internal const string StateHoursAtWhatIf = "hours_at_what_if";

    /// <summary>#10855: a crossing with query or procedure rows saved, but the save's sqlserver_cpu read failed, so no hour has the SQL Server
    /// CPU split the engine matches consumers on.</summary>
    internal const string StateSplitNotSaved = "split_not_saved";

    /// <summary>The assumption key the save keeps when the projection's hours are the server's local clock.</summary>
    private const string LocalHoursKey = "local_hours";

    /// <summary>$1 server_id, $2 saved_at: the server's engine kind and the engine edition of its newest properties row at or before the save.</summary>
    internal const string EngineSql = @"
SELECT s.engine_kind,
       (SELECT p.engine_edition
        FROM server_properties AS p
        WHERE p.server_id = s.server_id
        AND   p.collection_time <= $2
        ORDER BY p.collection_time DESC
        LIMIT 1)
FROM servers AS s
WHERE s.server_id = $1";

    /// <summary>The node, and the note that says how it differs from the live section. On a state the engine did not answer the note is
    /// null, except after a failed read on every state the saved section answers after the engine runs (<see cref="StateConsumersNotSaved"/>,
    /// <see cref="StateSplitNotSaved"/>, <see cref="StateConsumersOnUtcHours"/> and <see cref="StateHoursAtWhatIf"/> on a crossing under a reach
    /// with no date), where it names the kinds whose read failed at save.</summary>
    internal sealed record SavedCeilings(object Node, string? Note);

    /// <summary>The ceilings of <paramref name="detail"/>. The engine read runs under one <paramref name="commandTimeoutSeconds"/> deadline, and a
    /// read that throws or runs past it answers <see cref="DarlingMcpHeadroomCeilings.StateFailed"/> while the rest of the detail answers. Only the
    /// caller's own cancellation propagates.</summary>
    /// <param name="engineRead">Reads the engine kind and edition. Null in the tool, which runs <see cref="EngineSql"/>. A test passes a read that throws.</param>
    internal static async Task<SavedCeilings> ReadAsync(
        NpgsqlDataSource postgres, string serverName, PerfCastSavedProjectionDetail detail, int commandTimeoutSeconds, ILogger? logger,
        CancellationToken cancellationToken, Func<CancellationToken, Task<(string? Kind, int? Edition)>>? engineRead = null)
    {
        ArgumentNullException.ThrowIfNull(detail);
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(commandTimeoutSeconds));
        try
        {
            /* #11067: the read is waited for only until the deadline, even on an open the store has not answered. */
            var (kind, edition) = await StoreReadDeadline.WithinAsync(
                engineRead ?? (t => ReadEngineAsync(postgres, detail.Header.ServerId, detail.Header.SavedAt, commandTimeoutSeconds, t)), deadline.Token);
            return Of(serverName, detail, kind, edition);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "get_saved_perfcast_projections: the ceilings of projection {ProjectionId} failed; the answer goes without them.", detail.Header.ProjectionId);
            var timedOut = ex is TimeoutException || ex.InnerException is TimeoutException || ex is OperationCanceledException;
            return new(DarlingMcpHeadroomCeilings.Status(DarlingMcpHeadroomCeilings.StateFailed, timedOut
                ? string.Create(CultureInfo.InvariantCulture, $"The ceilings read timed out after {commandTimeoutSeconds} s, so no ceilings are given. The rest of the saved projection is complete.")
                : $"The ceilings read failed ({ex.GetType().Name}), so no ceilings are given. The rest of the saved projection is complete."), null);
        }
    }

    private static async Task<(string? Kind, int? Edition)> ReadEngineAsync(
        NpgsqlDataSource postgres, int serverId, DateTime savedAt, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(EngineSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(savedAt, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return (null, null);
        }

        return (reader.IsDBNull(0) ? null : reader.GetString(0),
                reader.IsDBNull(1) ? null : Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture));
    }

    /// <summary>The ceilings of <paramref name="detail"/> on a server of <paramref name="engineKind"/> and <paramref name="engineEdition"/>.</summary>
    internal static SavedCeilings Of(string serverName, PerfCastSavedProjectionDetail detail, string? engineKind, int? engineEdition)
    {
        ArgumentNullException.ThrowIfNull(detail);
        if (MonitoredEngineKind.IsPostgres(engineKind))
        {
            return new(DarlingMcpHeadroomCeilings.Status(DarlingMcpHeadroomCeilings.StateNotCollected,
                $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}, which collects no SQL Server query or procedure CPU, so no ceilings are given. This is a permanent engine gap, not a collection outage."), null);
        }

        var request = RequestOf(detail, engineEdition == 5);
        if (request is null)
        {
            return new(DarlingMcpHeadroomCeilings.Status(CeilingsEngine.StateProjectionUnavailable,
                "The projection was saved with no CPU headroom row (today's use was not measured), so it has no limit and no ceilings are given."), null);
        }

        /* Live judges the ceilings on its hours at 1x when the limit is reached today or the 95th percentile fit does not hold
           (CpuHeadroomEngine's headroomMultiplier), and the saved hours are at the applied multiplier. They are the 1x hours only where the
           engine moves no hour: at 1x, and under 1x on a weak 95th percentile fit (#10796). Elsewhere such a what-if is declined before the
           engine runs: under 1x its hours can all sit under the limit while the headroom row says the limit is reached today, and over 1x on
           a weak fit its hours carry the larger slope's upper estimate and can cross where the 1x hours do not. A save that kept no
           multiplier check is judged on its headroom row alone. */
        double applied = detail.Header.Inputs.QueriesMultiplier;
        var appliedText = AppliedText(applied);
        bool reachedToday = ReachedAtToday(detail);
        var (passed, p95FitHolds) = MultiplierCheckOf(detail.Header.Inputs.Detail);
        bool weakFit = passed == true && p95FitHolds == false;
        bool hoursAtOneX = applied == 1.0 || passed == false || (weakFit && applied < 1.0);
        if (!hoursAtOneX && (reachedToday || weakFit))
        {
            string reason = reachedToday && weakFit
                ? "The saved headroom row reaches the limit at today's queries and the saved multiplier check's hourly 95th percentile fit does not hold"
                : reachedToday
                    ? "The saved headroom row reaches the limit at today's queries"
                    : "The saved multiplier check's hourly 95th percentile fit does not hold, so its hours over 1x are an upper estimate on the larger slope";
            return new(DarlingMcpHeadroomCeilings.Status(StateHoursAtWhatIf,
                $"{reason}. get_headroom_projection judges the ceilings on the hours at 1x there, but this what-if saved its hours at the applied {appliedText}x queries, so no ceilings are given from them. A save at 1x keeps them."), null);
        }

        var result = CeilingsEngine.Compute(request);
        var failed = FailedKinds(detail.Header.Inputs.Detail);
        bool crosses = result.State is not (CeilingsEngine.StateNothingToRecommend or CeilingsEngine.StateProjectionUnavailable);

        /* Under a reach given with no date the applied multiplier does not reach the limit, and live judges hours that do not cross (at the
           hundredth under the rounded-up reach when the unrounded one is passed). Saved hours at the applied multiplier that cross are
           declined, never answered with ceilings live would not give. */
        if (applied != 1.0 && crosses && UnderReachWithNoDate(detail, applied) is double reach)
        {
            return new(DarlingMcpHeadroomCeilings.Status(StateHoursAtWhatIf, string.Create(CultureInfo.InvariantCulture,
                $"The saved headroom row reaches the limit at {reach:0.0#}x queries with no date, so get_headroom_projection judges the ceilings on hours that do not cross, but this what-if's hours saved at the applied {appliedText}x queries cross, so no ceilings are given from them. A save at 1x keeps them.")), FailedNote(failed));
        }

        if (crosses && ConsumersNotSaved(detail, failed))
        {
            /* #10855: a read that failed at save is named, so it never reads as a save that looked and found none. */
            var failedConsumers = failed.Where(k => k is "query" or "procedure").Order(StringComparer.Ordinal).ToList();
            return new(DarlingMcpHeadroomCeilings.Status(StateConsumersNotSaved, failedConsumers.Count == 0
                ? "The projection crosses the limit, but it was saved with no query or procedure consumers, so no ceilings are given. A new save reads them again."
                : "The projection crosses the limit, but the save's " + string.Join(" and ", failedConsumers) + " read failed or ran past its share of the time, so it was saved with no query or procedure consumers and no ceilings are given. A new save reads them again."),
                FailedNote(failed));
        }

        /* #10855: with no saved sqlserver_cpu row the engine matches no hour and answers consumers_not_collected, which says no query or
           procedure CPU was collected. When the save's SQL Server CPU read failed, the consumers were saved and the split is what is missing. */
        if (string.Equals(result.State, CeilingsEngine.StateConsumersNotCollected, StringComparison.Ordinal) && failed.Contains("sqlserver_cpu"))
        {
            return new(DarlingMcpHeadroomCeilings.Status(StateSplitNotSaved,
                "The projection crosses the limit and its query or procedure consumers were saved, but the save's sqlserver_cpu read failed or ran past its share of the time, so no hour has the SQL Server CPU split the consumers are matched on and no ceilings are given. A new save reads it again."),
                FailedNote(failed));
        }

        /* The save keeps no UTC offsets, so whether the lookback or the lookahead spans an offset change is not known from the saved rows: a
           local-clock projection whose consumers were matched to the crossing (state ceilings) is declined. Its hours and limit alone decide
           nothing_to_recommend, and consumers_not_collected and consumers_measured_zero list no consumer, so those answers stand. */
        if (string.Equals(result.State, CeilingsEngine.StateCeilings, StringComparison.Ordinal) && HasAssumption(detail.Header.Inputs.Detail, LocalHoursKey))
        {
            return new(DarlingMcpHeadroomCeilings.Status(StateConsumersOnUtcHours,
                "The projection's hours are the server's local clock, but its consumers were saved on UTC hours of the week, so across a daylight saving change in the lookback or the lookahead the crossing's UTC hour can hold the consumers of the local hour beside it, an hour off the crossing. No ceilings are given from them. get_headroom_projection gives today's on the local clock."),
                FailedNote(failed));
        }

        /* A saved projection reads and keeps no findings, so its consumers' links are null (not read), never empty (none found). */
        var fit = new DarlingMcpHeadroomCeilings.CeilingsFit(result, null, result.Consumers.Count > 0 ? LinksNote : null);
        return new(DarlingMcpHeadroomCeilings.Fitted(fit, DarlingMcpHeadroomCeilings.SectionBytes), NoteOf(failed));
    }

    /// <summary>The saved section's links_note when it lists a consumer: the save keeps no findings, so every consumer's links and
    /// links_left_off are null.</summary>
    internal const string LinksNote =
        "A saved projection saves no findings, so links is null on every consumer. get_headroom_projection links today's consumers to the findings the store holds.";

    /// <summary>The engine's request from the saved rows, or null when no <c>cpu</c> headroom row was saved. Each saved slot is one UTC hour
    /// the engine matches on: a query or procedure row is a sample at its slot, and the kind's CPU outside the slot's top 5 is one Rest sample,
    /// the kind's total there (the rank 1 row's value over its share, the share of the total before the top-5 cut) less the saved values. A
    /// slot and kind whose rank 1 row has no share above 0 gives no sample, so its total is never the top 5's alone. The CPU count is not
    /// passed: the saved sqlserver_cpu row is a mean percent with no count of the hours behind it, so SQL Server's CPU time is not known.</summary>
    internal static CeilingsRequest? RequestOf(PerfCastSavedProjectionDetail detail, bool databaseQuota)
    {
        ArgumentNullException.ThrowIfNull(detail);
        var cpu = detail.Headroom.FirstOrDefault(h => string.Equals(h.LimitName, DarlingMcpPerfCastSaveTools.CpuLimitName, StringComparison.Ordinal));
        if (cpu is null)
        {
            return null;
        }

        var hours = detail.Hours
            .Where(h => string.Equals(h.Metric, DarlingMcpPerfCastSaveTools.CpuP95Metric, StringComparison.Ordinal))
            .Select(h => new CeilingHour(h.HourStart, h.Point))
            .ToList();
        var other = detail.Consumers
            .Where(c => string.Equals(c.Kind, "other_cpu", StringComparison.Ordinal))
            .GroupBy(c => c.HourStart)
            .ToDictionary(g => g.Key, g => g.First().Value);
        var split = detail.Consumers
            .Where(c => string.Equals(c.Kind, "sqlserver_cpu", StringComparison.Ordinal))
            .Select(c => new CeilingSplitHour(c.HourStart, c.Value, other.TryGetValue(c.HourStart, out double o) ? o : double.NaN))
            .ToList();

        var consumers = new List<ConsumerHourSample>();
        foreach (var slot in detail.Consumers
            .Where(c => c.Kind is "query" or "procedure")
            .GroupBy(c => (c.HourStart, c.Kind)))
        {
            var top = slot.OrderBy(c => c.Rank).First();
            if (top.Share is not double share || !double.IsFinite(share) || share <= 0 || !double.IsFinite(top.Value))
            {
                continue;
            }

            double total = top.Value / share;
            consumers.AddRange(slot.Select(c => new ConsumerHourSample(c.HourStart, c.Kind, c.Name, c.Name, c.Value)));
            double rest = total - slot.Sum(c => c.Value);
            if (rest > 0 && double.IsFinite(rest))
            {
                consumers.Add(new ConsumerHourSample(slot.Key.HourStart, slot.Key.Kind, "", "", rest, Rest: true));
            }
        }

        var inputs = detail.Header.Inputs;
        return new CeilingsRequest(hours, cpu.LimitValue, split, consumers, inputs.QueriesMultiplier, inputs.LookaheadDays,
            HourOfWeek: null, CpuCount: null, DatabaseQuota: databaseQuota);
    }

    /// <summary>True when no query or procedure row was saved, or both kinds are named as failed in the saved consumers note.</summary>
    private static bool ConsumersNotSaved(PerfCastSavedProjectionDetail detail, IReadOnlyCollection<string> failed) =>
        !detail.Consumers.Any(c => c.Kind is "query" or "procedure") || (failed.Contains("query") && failed.Contains("procedure"));

    /// <summary>True when the saved <c>cpu</c> headroom row reaches the limit at today's queries: its reached_at_multiplier is 1, which the
    /// engine gives only when today's peak is at or over the limit (a reach with growth is at least 1.01).</summary>
    private static bool ReachedAtToday(PerfCastSavedProjectionDetail detail) =>
        detail.Headroom.Any(h => string.Equals(h.LimitName, DarlingMcpPerfCastSaveTools.CpuLimitName, StringComparison.Ordinal)
                                 && h.ReachedAtMultiplier is double at && at <= 1.0);

    /// <summary>The saved <c>cpu</c> headroom row's reach when it is over <paramref name="applied"/> and has no reached_on, else null.</summary>
    private static double? UnderReachWithNoDate(PerfCastSavedProjectionDetail detail, double applied) =>
        detail.Headroom.FirstOrDefault(h => string.Equals(h.LimitName, DarlingMcpPerfCastSaveTools.CpuLimitName, StringComparison.Ordinal)
                                            && h.ReachedAtMultiplier is double at && at > applied && h.ReachedOn is null)?.ReachedAtMultiplier;

    /// <summary>The applied multiplier as the sentences show it, at 2 places, or in full when 2 places would change it (0.999x, never read
    /// as today's queries, and 1.339x, never read as 1.34x).</summary>
    private static string AppliedText(double applied)
    {
        var text = applied.ToString("0.0#", CultureInfo.InvariantCulture);
        return double.Parse(text, CultureInfo.InvariantCulture) != applied ? applied.ToString("R", CultureInfo.InvariantCulture) : text;
    }

    /// <summary>The saved detail's <c>multiplier_check.passed</c> and <c>multiplier_check.p95_fit_holds</c>, each null when the detail is not
    /// readable or does not keep it.</summary>
    internal static (bool? Passed, bool? P95FitHolds) MultiplierCheckOf(string detailJson)
    {
        try
        {
            using var document = JsonDocument.Parse(detailJson);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty("multiplier_check", out var check)
                || check.ValueKind != JsonValueKind.Object)
            {
                return (null, null);
            }

            static bool? Flag(JsonElement o, string name) =>
                o.TryGetProperty(name, out var v) && v.ValueKind is JsonValueKind.True or JsonValueKind.False ? v.GetBoolean() : null;
            return (Flag(check, "passed"), Flag(check, "p95_fit_holds"));
        }
        catch (JsonException)
        {
            return (null, null);
        }
    }

    /// <summary>True when the saved detail's assumptions name <paramref name="key"/>, false when they do not or the detail is not readable.</summary>
    internal static bool HasAssumption(string detailJson, string key)
    {
        try
        {
            using var document = JsonDocument.Parse(detailJson);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty("assumptions", out var assumptions)
                || assumptions.ValueKind != JsonValueKind.Array)
            {
                return false;
            }

            return assumptions.EnumerateArray().Any(a => a.ValueKind == JsonValueKind.Object
                && a.TryGetProperty("key", out var k)
                && k.ValueKind == JsonValueKind.String
                && string.Equals(k.GetString(), key, StringComparison.Ordinal));
        }
        catch (JsonException)
        {
            return false;
        }
    }

    /// <summary>The kinds the saved detail's consumers_note names as saved with no rows (<see cref="DarlingMcpPerfCastSaveTools.ConsumersNote"/>:
    /// the list after its colon), empty when it names none or the detail is not readable.</summary>
    internal static IReadOnlyCollection<string> FailedKinds(string detailJson)
    {
        try
        {
            using var document = JsonDocument.Parse(detailJson);
            if (document.RootElement.ValueKind != JsonValueKind.Object
                || !document.RootElement.TryGetProperty("consumers_note", out var note)
                || note.ValueKind != JsonValueKind.String
                || note.GetString() is not { } text)
            {
                return [];
            }

            int colon = text.LastIndexOf(':');
            return colon < 0
                ? []
                : text[(colon + 1)..].TrimEnd('.').Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries).ToHashSet(StringComparer.Ordinal);
        }
        catch (JsonException)
        {
            return [];
        }
    }

    /// <summary>How the saved section differs from the live one.</summary>
    private static string NoteOf(IReadOnlyCollection<string> failed)
    {
        return "Computed from the consumers saved with the projection, not today's data, on the UTC hours of the week they were saved on. " +
               "A consumer outside an hour's saved top 5 is not attributed its CPU there: that CPU is in the hour's rest of its kind, so the consumer moves that hour less than it would with its full CPU. " +
               "SQL Server's CPU time per hour was not saved, so a removal is of the kind's saved CPU without the live section's cap at SQL Server's CPU, and on sparse query collection a ceiling can move the crossing further than the live section would. " +
               "cpu_ms and the shares are over the whole lookback at the crossing hours of the week, split.hours counts saved hours of the week, and whether the server is an Azure SQL Database is read from its newest properties at or before saved_at." +
               (FailedNote(failed) is { } note ? " " + note : "");
    }

    /// <summary>The sentence that names the CPU kinds saved with no rows because their read failed at save, or null when none did.</summary>
    private static string? FailedNote(IReadOnlyCollection<string> failed)
    {
        var failedCpu = failed.Where(k => k is "query" or "procedure" or "sqlserver_cpu" or "other_cpu").ToList();
        return failedCpu.Count == 0 ? null : "Saved with no rows, because the read failed at save: " + string.Join(", ", failedCpu) + ".";
    }
}
