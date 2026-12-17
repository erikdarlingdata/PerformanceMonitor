/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.FrontDoor;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// <c>get_store_connections</c> (#9437): the monitoring STORE's own connection pressure, a minute at a time. Darling-only and served by the
/// central store host with the rest of the <c>get_store_*</c> family: Lite keeps its data in DuckDB and has no PostgreSQL store to sample.
/// A new tool rather than a block of <c>get_store_metrics</c> because that read is hourly and size-shaped, and this one is per minute and
/// answers a different question: who held the slots when a client could not get one.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpStoreConnectionsTools
{
    /// <summary>This tool's entries on the web read surface and in Custom Views validation, kept here and not in the shared lists (#9477).</summary>
    internal sealed class Registration : IReadToolRegistration
    {
        public ReadToolRegistration Read { get; } = new(
            "get_store_connections",
            (c, pg, an) => GetStoreConnections(
                pg,
                DarlingWebEndpoints.Hours(c, DefaultHoursBack),
                DarlingWebEndpoints.Rows(c, "limit", DefaultLimit),
                DarlingWebEndpoints.Str(c, "role"),
                DarlingWebEndpoints.Str(c, "application"),
                DarlingWebEndpoints.Str(c, "group_by") ?? "none",
                DarlingWebEndpoints.AsOf(c),
                responseByteBudget: null,
                c.RequestAborted),
            new(
                DarlingWebEndpoints.CatOverview,
                "The monitoring store's OWN connections a minute at a time: client backends by role, application, state and wait type, with the slots left before new logins are refused. Not a monitored server's.",
                new[]
                {
                    DarlingWebEndpoints.PHours(DefaultHoursBack),
                    DarlingWebEndpoints.PLimit(DefaultLimit),
                    DarlingWebEndpoints.PText("role"),
                    DarlingWebEndpoints.PText("application"),
                    DarlingWebEndpoints.PTextDefault("group_by", "none"),
                    DarlingWebEndpoints.PAsOf(),
                }));
    }

    /// <summary>Default minutes returned: an hour at the sample's one-minute grain.</summary>
    public const int DefaultLimit = 60;

    /// <summary>Default window, hours.</summary>
    public const int DefaultHoursBack = 1;

    /// <summary>The longest filter text accepted. A PostgreSQL role or application name is at most 63 bytes, so longer cannot match.</summary>
    internal const int MaxFilterLength = 63;

    /// <summary>The <c>host_load</c> sentence when no returned minute carries a host figure.</summary>
    internal const string HostLoadNotAvailableText =
        "No returned minute has a host figure. The service reads available memory only for a managed store on its own Windows host, "
        + "and reads no CPU percent or disk queue for any store, so a bring-your-own or compose store has none of the three.";

    /// <summary>
    /// #11927: the <c>host_load</c> verdict and its note for the minutes a reply shows. <c>available</c> means all three counters carry a number on
    /// every shown minute, <c>not_available</c> that none does on any, and <c>partial</c> everything between: the note then names each counter that
    /// is missing and why, so a null on a minute row never reads as an idle host. The service reads no CPU percent and no disk queue for any store
    /// (<c>DarlingWorker.ReadStoreHostLoad</c>), so a reply today is <c>partial</c> at best.
    /// </summary>
    internal static (string Status, string? Note) HostLoad(IReadOnlyList<DarlingStoreConnectionsReader.Minute> shown)
    {
        var total = shown.Count;
        var cpu = shown.Count(m => m.HostCpuPercent != null);
        var memory = shown.Count(m => m.HostAvailableMemoryBytes != null);
        var queue = shown.Count(m => m.HostDiskQueue != null);

        if (cpu == total && memory == total && queue == total)
        {
            return ("available", null);
        }

        if (cpu == 0 && memory == 0 && queue == 0)
        {
            return ("not_available", HostLoadNotAvailableText);
        }

        var missing = new List<string>();
        if (cpu == 0)
        {
            missing.Add("cpu_percent is null on every returned minute because the service reads no CPU percent for any store");
        }
        else if (cpu < total)
        {
            missing.Add($"cpu_percent is null on {total - cpu} of {total} returned minutes because the host read gave no figure on those minutes");
        }

        if (memory == 0)
        {
            missing.Add("available_memory_bytes is null on every returned minute because the service reads it only for a managed store on its own Windows host");
        }
        else if (memory < total)
        {
            missing.Add($"available_memory_bytes is null on {total - memory} of {total} returned minutes because the host read gave no figure on those minutes");
        }

        if (queue == 0)
        {
            missing.Add("disk_queue is null on every returned minute because the service reads no disk queue for any store");
        }
        else if (queue < total)
        {
            missing.Add($"disk_queue is null on {total - queue} of {total} returned minutes because the host read gave no figure on those minutes");
        }

        return ("partial", "Host load is partial, and a null is a figure not read, never an idle host: " + string.Join("; ", missing) + ".");
    }

    [FrontDoorClass(FrontDoorToolClass.FanOut)]
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_store_connections"), Description(
        "Gets the monitoring STORE's OWN connections a minute at a time, not a monitored server's. It takes no server_name. Each minute: client backends by role, "
        + "application, state and wait type, and slots_available (max_connections less the reserved slots less the backends counted). "
        + "Use it when a client could not get a connection. Newest minute first. <<GUIDE>> "
        + "Reads collect.store_connection_samples and collect.store_connection_slots, which the service fills once a minute from pg_stat_activity (client backends only) and keeps for 14 days. "
        + "slots_available is stored raw and goes below zero when superusers use the reserved slots. A role that is not a superuser and not in pg_read_all_stats sees empty state and wait columns for other roles' backends: the counts stay right. "
        + "role and application are exact-match filters. With a filter, only minutes that have a matching group are returned, so limit counts those minutes, and each minute's slots block still describes the whole store. "
        + "group_by folds each minute's groups to role, application or state (sums of backends, the other columns null). none keeps the full grain. "
        + "host_load says available (all three host figures on every returned minute), partial or not_available for the returned minutes: available_memory_bytes is filled only for a managed store on the service's own host, cpu_percent and disk_queue are never read, and a figure not read is null. host_load_note names each missing figure and why, so a null is never an idle host. "
        + "truncated is true when more minutes lie in the window than limit. "
        + "The reply is held to the 32,768-byte response budget, newest minutes first and whole minutes only: budget_truncated is true when minutes were left off the end for the budget, "
        + "and budget_note says how many of how many fit and the call that reads the older ones (an as_of earlier than oldest_returned_sample_time, or a group_by fold, or a role or application filter). "
        + "truncated and budget_truncated are independent, so either or both can be true. minutes_returned is how many minutes the answer holds. "
        + "An out-of-range window, limit or group_by is refused, never clamped.")]
    public static Task<string> GetStoreConnections(
        NpgsqlDataSource postgres,
        [Description("Hours of history. Default 1; max 168.")] int hours_back = DefaultHoursBack,
        [Description("Maximum minutes to return, newest first. Default 60; max 1000. The response budget can cut the page further (budget_truncated).")] int limit = DefaultLimit,
        [Description("Only minutes with backends of this role, and only that role's groups. Exact match. Omit for all.")] string? role = null,
        [Description("Only minutes with backends of this application name, and only its groups. Exact match. Omit for all.")] string? application = null,
        [Description("Fold each minute's groups: none (default), role, application or state.")] string group_by = "none",
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default) =>
        GetStoreConnections(postgres, hours_back, limit, role, application, group_by, as_of, McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>
    /// get_store_connections under an explicit <paramref name="responseByteBudget"/> (#10085): the MCP tool passes
    /// <see cref="McpResponseBudget.DefaultBytes"/> and keeps the newest whole minutes that fit it, the web viewer's <c>/api/read</c> mirror
    /// passes null and keeps every minute of the page.
    /// </summary>
    internal static async Task<string> GetStoreConnections(
        NpgsqlDataSource postgres, int hours_back, int limit, string? role, string? application, string group_by, string? as_of, int? responseByteBudget,
        CancellationToken cancellationToken)
    {
        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null)
        {
            return validation;
        }

        validation = McpHelpers.ValidateTop(limit);
        if (validation != null)
        {
            return validation;
        }

        validation = McpHelpers.ValidateChoice(group_by, DarlingStoreConnectionsReader.GroupByChoices, "group_by");
        if (validation != null)
        {
            return validation;
        }

        var roleFilter = Normalise(role);
        var applicationFilter = Normalise(application);
        if (roleFilter is { Length: > MaxFilterLength })
        {
            return McpHelpers.Refusal("role", $"Invalid role value of {roleFilter.Length} characters. A PostgreSQL role name is at most {MaxFilterLength}.");
        }

        if (applicationFilter is { Length: > MaxFilterLength })
        {
            return McpHelpers.Refusal("application", $"Invalid application value of {applicationFilter.Length} characters. A PostgreSQL application name is at most {MaxFilterLength}.");
        }

        var groupBy = string.IsNullOrWhiteSpace(group_by)
            ? "none"
            : DarlingStoreConnectionsReader.GroupByChoices.First(c => string.Equals(c, group_by.Trim(), StringComparison.OrdinalIgnoreCase));

        try
        {
            var windowStart = windowEnd.AddHours(-hours_back);

            /* limit + 1 is the fetch and the extra row is the observed truncation signal (McpHelpers.BoundPage). */
            var fetched = await DarlingStoreConnectionsReader.GetMinutesAsync(
                postgres, windowStart, windowEnd, roleFilter, applicationFilter, limit + 1, cancellationToken);
            var (minutes, truncated) = McpHelpers.BoundPage(fetched, limit);

            if (minutes.Count == 0)
            {
                var filtered = roleFilter != null || applicationFilter != null;
                if (filtered && await DarlingStoreConnectionsReader.AnyMinuteAsync(postgres, windowStart, windowEnd, cancellationToken))
                {
                    return McpHelpers.Status(
                        "empty",
                        $"The service sampled the store's connections {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, and no minute had a backend that matches the role or application filter.");
                }

                return McpHelpers.Status(
                    "unavailable",
                    $"No store connection sample {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}. The service samples once a minute and keeps {StoreConnectionSamples.RetentionDays} days, "
                    + "so an empty window means it was not running, the store was unreachable, or the window is older than the retention.");
            }

            var newest = minutes[0].SampleTime;
            var oldest = minutes[minutes.Count - 1].SampleTime;
            var groups = await DarlingStoreConnectionsReader.GetGroupsAsync(
                postgres, oldest, newest, roleFilter, applicationFilter, groupBy, cancellationToken);
            var byMinute = groups.ToLookup(g => g.SampleTime);

            /* #10085: the newest minutes that fit the response budget, whole minutes only. Everything that describes the page (the count, the
               host_load verdict, the oldest minute the note names) is computed over the minutes kept, and truncated stays the row limit's flag. */
            string Reply(int kept)
            {
                var shown = minutes.Take(kept).ToList();
                var cut = kept < minutes.Count;
                var hostLoad = HostLoad(shown);
                var oldestShownAt = shown[shown.Count - 1].SampleTime;
                var oldestShown = McpHelpers.FormatEffectiveStart(oldestShownAt);

                return JsonSerializer.Serialize(new
                {
                    status = "ok",
                    hours_back,
                    as_of = windowEnd.ToString("o", System.Globalization.CultureInfo.InvariantCulture),
                    retention_days = StoreConnectionSamples.RetentionDays,
                    group_by = groupBy,
                    role = roleFilter,
                    application = applicationFilter,
                    minutes_returned = shown.Count,
                    truncated,
                    budget_truncated = cut,
                    budget_note = cut
                        ? McpResponseBudget.PageCutNote(minutes.Count, kept, "newest first", "minutes",
                            $"Pass an as_of earlier than {oldestShown}, since a window ending at that minute returns it again, to read the older minutes. "
                            + "Folding each minute's groups with group_by, or filtering by role or application, fits more minutes in one answer.")
                        : null,
                    oldest_returned_sample_time = McpHelpers.FormatEffectiveStart(oldestShownAt),
                    host_load = hostLoad.Status,
                    host_load_note = hostLoad.Note,
                    minutes = shown.Select(m => new
                    {
                        sample_time = Iso(m.SampleTime),
                        slots = new
                        {
                            max_connections = m.MaxConnections,
                            superuser_reserved_connections = m.SuperuserReserved,
                            reserved_connections = m.Reserved,
                            backends_total = m.BackendsTotal,
                            slots_available = m.SlotsAvailable,
                        },
                        host = new
                        {
                            cpu_percent = m.HostCpuPercent,
                            available_memory_bytes = m.HostAvailableMemoryBytes,
                            disk_queue = m.HostDiskQueue,
                        },
                        groups = byMinute[m.SampleTime].Select(g => new
                        {
                            role = g.Role,
                            application = g.Application,
                            state = g.State,
                            wait_event_type = g.WaitEventType,
                            backends = g.Backends,
                        }),
                    }),
                }, McpHelpers.JsonOptions);
            }

            return responseByteBudget is int budget
                ? McpResponseBudget.FitPrefix(minutes.Count, Reply, budget, minimum: 1).Json
                : Reply(minutes.Count);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            /* Not an error: the tables are newer than this store, so the answer is the unavailable status below. */
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_store_connections", ex);
        }

        /* A store below the migration that creates the tables: not an error, so it is answered outside the catch. */
        return McpHelpers.Status(
            "unavailable",
            $"The store's schema is below version {StoreConnectionSamples.Version}, which adds the connection tables. Upgrade the service so the store migrates, then wait a minute for the first sample.");
    }

    private static string? Normalise(string? value) => string.IsNullOrWhiteSpace(value) ? null : value.Trim();

    /// <summary>A minute's store time (naive UTC) as the ISO text every sample_time on this payload carries.</summary>
    private static string Iso(DateTime sampleTime) =>
        DateTime.SpecifyKind(sampleTime, DateTimeKind.Utc).ToString("o", System.Globalization.CultureInfo.InvariantCulture);
}
