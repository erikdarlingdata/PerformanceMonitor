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
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The store host profile is built in the service (it reads the service's host and local files), so the viewer asks
/// for it with the <c>fetch_store_host</c> command (#12805). The answer is the <c>get_store_host</c> JSON.
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>The command type, which must match the service executor's case.</summary>
    public const string CommandFetchStoreHost = "fetch_store_host";

    internal const string StoreHostNeedsEditText = "The store host needs an account that can edit.";
    internal const string StoreHostTimedOutText = "The service did not answer in time.";
    internal const string StoreHostOlderServiceText = "The service must be updated to show the store host.";
    internal const string StoreHostFailedText = "The store host could not be read.";
    internal const string StoreHostUnavailableText = "Store host profile not available.";

    /// <summary>Asks the service for the profile, then deletes the command row.</summary>
    internal async Task<StoreHostView> RequestStoreHostAsync(CancellationToken cancellationToken = default)
    {
        var commandId = await EnqueueCommandAsync(CommandFetchStoreHost, targetServerId: null, argsJson: null, RequestedBy(), cancellationToken);
        var result = await PollCommandResultAsync(commandId, DefaultCommandTimeout, cancellationToken);
        if (result is not null)
        {
            try
            {
                await DeleteCommandAsync(commandId, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* The service-side reaper removes the row; cleanup never hides the answer. */
            }
        }

        return ParseStoreHostResult(result, DateTime.UtcNow);
    }

    /// <summary>Maps a polled result to what the panel shows: the three parts, or one sentence (pure). The words are the
    /// web's Store host card (sweeps.js).</summary>
    internal static StoreHostView ParseStoreHostResult(CommandResult? result, DateTime nowUtc)
    {
        if (result is null)
        {
            return StoreHostView.Only(StoreHostTimedOutText);
        }

        if (result.Status != StatusSucceeded)
        {
            var older = result.ResultStatus == "unknown command_type"
                || ReadStringField(result.ResultJson, "error") == "unknown command_type";
            return StoreHostView.Only(older ? StoreHostOlderServiceText : StoreHostFailedText);
        }

        try
        {
            using var document = JsonDocument.Parse(result.ResultJson ?? "");
            var root = document.RootElement;

            /* A status envelope (unavailable, invalid, error) carries its own sentence. A profile never has one. */
            if (root.TryGetProperty("status", out _))
            {
                var said = StoreHostText.Raw(root, "message");
                return StoreHostView.Only(string.IsNullOrEmpty(said) ? StoreHostUnavailableText : said);
            }

            var ram = root.GetProperty("ram");
            var volume = root.GetProperty("data_volume");
            var store = root.GetProperty("store");
            var cloud = root.GetProperty("cloud");

            var provider = StoreHostText.Raw(cloud, "provider");
            var note = StoreHostText.Raw(volume, "note");
            var facts = new List<StoreHostFact>
            {
                new("Platform", StoreHostText.Text(root, "platform")
                    + (StoreHostText.Flag(root, "containerized") == true ? " (containerized)" : "")),
                new("CPUs", StoreHostText.Int(StoreHostText.Number(root, "processor_count"))),
                new("Cloud", string.IsNullOrEmpty(provider) ? "not detected" : provider + " (" + StoreHostText.Text(cloud, "instance_type") + ")"),
                new("RAM", StoreHostText.Bytes(ram, "effective_bytes") + " effective of " + StoreHostText.Bytes(ram, "total_bytes")
                    + " total, " + StoreHostText.RamSource(StoreHostText.Raw(ram, "source"))),
                new("Data volume", StoreHostText.Bytes(volume, "free_bytes") + " free of " + StoreHostText.Bytes(volume, "total_bytes")
                    + " (" + StoreHostText.Text(volume, "filesystem") + ")" + (string.IsNullOrEmpty(note) ? "" : " — " + note)),
                new("Managed store", StoreHostText.Flag(root, "managed") switch { true => "yes", false => "no", _ => "—" }),
                new("PostgreSQL / TimescaleDB", StoreHostText.Text(store, "postgres_version") + " / " + StoreHostText.Text(store, "timescale_version")),
                new("Store size", StoreHostText.StoreSize(store, nowUtc)),
                new("Lifetime buffer hit", StoreHostText.Percent(StoreHostText.Number(store, "buffer_hit_ratio_percent"))),
                new("Uncompressed chunks", StoreHostText.Uncompressed(store)),
            };

            var settings = new List<StoreHostSettingRow>();
            if (root.TryGetProperty("settings", out var settingList) && settingList.ValueKind == JsonValueKind.Array)
            {
                foreach (var s in settingList.EnumerateArray())
                {
                    var verdict = StoreHostText.Raw(s, "verdict");
                    settings.Add(new StoreHostSettingRow(
                        StoreHostText.Text(s, "name"), StoreHostText.Text(s, "current"), StoreHostText.Text(s, "derived"),
                        StoreHostText.Text(s, "source"), StoreHostText.VerdictLabel(verdict), StoreHostText.VerdictSeverity(verdict)));
                }
            }

            var planner = new List<StoreHostPlannerRow>();
            if (root.TryGetProperty("planner_costs", out var plannerList) && plannerList.ValueKind == JsonValueKind.Array)
            {
                foreach (var c in plannerList.EnumerateArray())
                {
                    var matches = StoreHostText.Flag(c, "matches_managed");
                    planner.Add(new StoreHostPlannerRow(
                        StoreHostText.Text(c, "name"), StoreHostText.Text(c, "current"), StoreHostText.Text(c, "source"),
                        StoreHostText.Text(c, "source_file"), StoreHostText.Text(c, "managed_value"),
                        matches switch { true => "Yes", false => "No", _ => "—" }, matches == false ? "Warning" : ""));
                }
            }

            var headline = StoreHostText.Flag(root, "any_stale") == true
                ? "One or more settings are stale after a hardware change."
                : "No setting is stale after a hardware change.";
            return new StoreHostView(null, headline, facts, settings, planner, StoreHostText.Raw(root, "planner_cost_warning"));
        }
        catch (Exception ex) when (ex is JsonException or KeyNotFoundException or InvalidOperationException or FormatException)
        {
            return StoreHostView.Only(StoreHostFailedText);
        }
    }
}

/// <summary>The store host card: one sentence (<see cref="Message"/>), or the three parts.</summary>
internal sealed record StoreHostView(
    string? Message, string Headline, IReadOnlyList<StoreHostFact> Facts, IReadOnlyList<StoreHostSettingRow> Settings,
    IReadOnlyList<StoreHostPlannerRow> PlannerCosts, string? PlannerWarning)
{
    public static StoreHostView Only(string message) => new(message, "", [], [], [], null);
}

internal sealed record StoreHostFact(string Host, string Value);

internal sealed record StoreHostSettingRow(string Name, string Current, string Derived, string Source, string Verdict, string Severity);

internal sealed record StoreHostPlannerRow(
    string Name, string Current, string Source, string File, string Managed, string Matches, string Severity);

/// <summary>The web page's value formats (util.js and sweeps.js) for the store host card.</summary>
internal static class StoreHostText
{
    private const string None = "—";

    private static bool Get(JsonElement owner, string name, out JsonElement value) =>
        owner.TryGetProperty(name, out value) && value.ValueKind != JsonValueKind.Null;

    public static string? Raw(JsonElement owner, string name) =>
        Get(owner, name, out var v) ? (v.ValueKind == JsonValueKind.String ? v.GetString() : v.GetRawText()) : null;

    public static string Text(JsonElement owner, string name) => Raw(owner, name) is { Length: > 0 } s ? s : None;

    public static double? Number(JsonElement owner, string name) =>
        Get(owner, name, out var v) && v.ValueKind == JsonValueKind.Number ? v.GetDouble() : null;

    public static bool? Flag(JsonElement owner, string name) =>
        Get(owner, name, out var v) && v.ValueKind is JsonValueKind.True or JsonValueKind.False ? v.GetBoolean() : null;

    public static string Int(double? value) => value is { } v ? v.ToString("N0", CultureInfo.CurrentCulture) : None;

    public static string Percent(double? value) => value is not { } v
        ? None
        : (v != 0 && Math.Abs(v) < 1 ? v.ToString("G1", CultureInfo.CurrentCulture)
            : Math.Round(v, MidpointRounding.AwayFromZero).ToString("0", CultureInfo.CurrentCulture)) + "%";

    public static string Bytes(JsonElement owner, string name) => Megabytes(Number(owner, name) / (1024 * 1024));

    private static string Megabytes(double? megabytes)
    {
        if (megabytes is not { } mb)
        {
            return None;
        }

        /* A value that rounds up to 1,024 MB reads as 1.0 GB, as on the web. */
        return Math.Abs(mb) < 1024 && Math.Round(Math.Abs(mb), MidpointRounding.AwayFromZero) < 1024
            ? mb.ToString("N0", CultureInfo.CurrentCulture) + " MB"
            : (mb / 1024).ToString("N1", CultureInfo.CurrentCulture) + " GB";
    }

    private static string Age(double milliseconds) => milliseconds switch
    {
        < 999.5 => Int(milliseconds) + " ms",
        < 59_950 => (milliseconds / 1000).ToString("N1", CultureInfo.CurrentCulture) + " s",
        < 3_597_000 => (milliseconds / 60_000).ToString("N1", CultureInfo.CurrentCulture) + " min",
        _ => (milliseconds / 3_600_000).ToString("N1", CultureInfo.CurrentCulture) + " h",
    };

    public static string RamSource(string? source) => source switch
    {
        "GlobalMemoryStatusEx" => "read from Windows",
        { } s when s.StartsWith("/proc/meminfo", StringComparison.Ordinal) => "read from the Linux host",
        { } s when s.StartsWith("GC.GetGCMemoryInfo()", StringComparison.Ordinal) => "an estimate, because the host gave no reading",
        { Length: > 0 } s => s,
        _ => "source unknown",
    };

    /// <summary>The figure and its age at <paramref name="nowUtc"/>, or why it is unavailable.</summary>
    public static string StoreSize(JsonElement store, DateTime nowUtc)
    {
        if (Number(store, "size_bytes") is null)
        {
            var reason = Raw(store, "size_unavailable_reason");
            return "unavailable" + (string.IsNullOrEmpty(reason) ? "" : " (" + reason + ")");
        }

        double? age = DateTime.TryParse(Raw(store, "size_as_of"), CultureInfo.InvariantCulture,
            DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal, out var asOf)
            ? Math.Max(0, Math.Round((nowUtc - asOf).TotalSeconds))
            : Number(store, "size_age_seconds");
        var estimated = Flag(store, "size_estimated") == true;
        var size = Bytes(store, "size_bytes");
        if (age is not { } seconds)
        {
            return size + (estimated ? " (estimate)" : "");
        }

        return size + " (" + (estimated ? "hourly sweep estimate, " : "hourly sweep, ") + Age(seconds * 1000) + " old)";
    }

    public static string Uncompressed(JsonElement store)
    {
        if (Number(store, "uncompressed_chunk_bytes") is null)
        {
            var reason = Raw(store, "uncompressed_unavailable_reason");
            return "unavailable" + (string.IsNullOrEmpty(reason) ? "" : " (" + reason + ")");
        }

        return Int(Number(store, "uncompressed_chunk_count")) + " chunks, " + Bytes(store, "uncompressed_chunk_bytes")
            + " (" + Percent(Number(store, "uncompressed_chunk_percent_of_ram")) + " of RAM)";
    }

    public static string VerdictLabel(string? verdict) => verdict switch
    {
        "stale_after_hardware_change" => "Stale after hardware change",
        "operator_override" => "Operator override",
        "not_managed" => "Not managed",
        "matches" => "Matches",
        { Length: > 0 } v => v,
        _ => None,
    };

    public static string VerdictSeverity(string? verdict) =>
        verdict?.StartsWith("stale", StringComparison.Ordinal) == true ? "Healthy" : verdict == "matches" ? "Healthy" : "";
    // fault
}
