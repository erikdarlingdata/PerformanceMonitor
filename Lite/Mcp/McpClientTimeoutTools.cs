using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// The Client Timeouts read (#5640) — get_client_timeouts — over Lite's DuckDB store. The Lite twin of Darling's
/// <c>DarlingMcpClientTimeoutTools</c>: both run the one shared <see cref="AttentionWindowSql"/> text and judge it with the one
/// shared <see cref="ClientTimeoutsRead"/>, which applies the alert's own freshness and span rule, so the tool and the alert cannot
/// disagree about how many timeouts a window held.
/// </summary>
[McpServerToolType]
public sealed class McpClientTimeoutTools
{
    private const string Collector = "attention";

    [McpServerTool(Name = "get_client_timeouts"), Description("Gets client timeouts (queries a client cancelled or timed out) for one server over a time range: exact count and rate per minute, plus sampled top statements, databases, client apps and recent events. Samples are a subset, never the total. empty = collector ran, none counted; unavailable = no recent run; not_collected = engine without the collector; precondition = capture session missing. hours_back is whole hours (minimum 1): for a short alert window set as_of to its end and read sampled_events' event_time. <<GUIDE>> Reading guide for get_client_timeouts. count is exact: it is the sum of the attention collector's event_counter deltas, one per run, so it holds every client cancel or timeout the capture session counted, however many events the ring buffer kept. top_statements, top_databases, top_client_apps and sampled_events come from the ring buffer, which keeps at most 1,000 events and can miss some: they are a subset, they show what the timeouts looked like and never how many there were (samples_note says so on every answer). limit cuts only sampled_events and matched_calls (sampled_events_truncated and matched_calls_truncated say it did), never count or the top lists. A reply over the 32 KB response budget lists fewer sampled_events than limit and, when matched_calls alone are over it, fewer matched_calls (budget_truncated true, budget_note names the block and says what to do). A sampled attention that lasted under 1 s used to be left out of the rate as too short to be a client timeout. It is now matched to a captured call that ended aborted (same session and database, the call ending within 100 ms of the attention): that call is the command the client cancelled, and the attention only timed the cancel, so its length is not the timeout's length. A matched sample is judged and shows matched_call: true, matched_calls in excluded_from_alert counts them, and the top-level matched_calls lists each call with how long it ran (elapsed_seconds) and its object or statement. below_duration_floor_events now counts only the samples no call matched. rate_per_minute is count divided by minutes_covered, the minutes between the oldest and newest collector run the read used, not the whole hours_back window, so minutes the collector did not cover do not dilute the rate. Status words: empty means the collector ran across the window and its counter did not move, a true zero; unavailable means no recent successful run (the newest is outside the freshness window, or fewer than two runs), so no count is claimed, because an absent row is not a zero, and get_collection_health shows why; not_collected means the collector does not run on this server's engine, which is permanent and needs no fix; precondition means the collector's latest run recorded a missing or denied capture session, and the message names the fix. An attention is a client cancel or timeout, so a high rate is a client-side symptom (the client gave up waiting), not proof the server failed: look at top_statements and their waits next (get_wait_stats, get_waiting_tasks, get_active_queries).")]
    public static async Task<string> GetClientTimeouts(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Whole hours, minimum 1, no fractions. Default 1. For an alert's few minutes set as_of to its end and read event_time in sampled_events.")] int hours_back = 1,
        [Description("Sampled events to return, newest first. Default 20. A reply can list fewer for size (budget_truncated). Never cuts the count or top lists.")] int limit = 20,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var hoursError = McpHelpers.ValidateWindow(hours_back, as_of, out var windowEnd);
            if (hoursError != null) return hoursError;

            var limitError = McpHelpers.ValidateTop(limit);
            if (limitError != null) return limitError;

            var unmet = await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, Collector);
            if (unmet != null)
            {
                return unmet;
            }

            var windowStart = windowEnd.AddHours(-hours_back);
            var (window, samples) = await dataService.GetAttentionRangeAsync(resolved.ServerId, windowStart, windowEnd, limit);
            var (kind, reading) = ClientTimeoutsRead.Classify(window, windowEnd);

            if (kind == ClientTimeoutsKind.NotObserved)
            {
                /* A collector that recorded a denial or a missing session on its latest run has a specific sentence, which is better
                   evidence than the generic one. */
                /* #7005: the window notice (an unavailable answer only; a precondition says its own cause). */
                return await McpQueryTools.WithEmptyWindowNoticeAsync(
                    await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, Collector)
                        /* #10212: the attention collector reads Extended Events and can succeed with zero events. A fresh newest run that succeeded,
                           in a window that holds no count rows at all, is a true negative (empty). A window that holds count rows has measured something a
                           single run cannot span, so it keeps unavailable. A stale newest run is a collector that stopped, and keeps unavailable.
                           Darling's twin. */
                        ?? (window.Counts.Count == 0
                            && ClientTimeoutsRead.NewestRunIsFresh(window, windowEnd)
                            && await McpRuntimePrecondition.HealthyEmptyMessageAsync(
                                dataService, resolved.ServerId, resolved.DisplayName, Collector, "client timeout counts") is { } healthyEmpty
                                ? McpHelpers.Status("empty", healthyEmpty)
                                : null)
                        ?? McpHelpers.Status("unavailable", ClientTimeoutsRead.UnavailableMessage(resolved.DisplayName, window, windowEnd, hours_back)),
                    dataService, QueryWindowRelation.AttentionEvents, resolved.ServerId, windowStart, windowEnd, "attention_events");
            }

            if (kind == ClientTimeoutsKind.Quiet)
            {
                return await McpQueryTools.WithEmptyWindowNoticeAsync(
                    McpHelpers.Status("empty", ClientTimeoutsRead.EmptyMessage(resolved.DisplayName, reading!, hours_back)),
                    dataService, QueryWindowRelation.AttentionEvents, resolved.ServerId, windowStart, windowEnd, "attention_events");
            }

            /* #9593: the window notice is read first, because its three keys close the reply and count against the response budget with the rest.
               The newest sampled events that fit are kept (the oldest are left off whole). #9884: when the reply is still over the budget with none of
               them, the oldest matched calls are left off whole too, and count, the rates and the top lists stay whole. */
            var notice = await McpQueryTools.WindowNoticeAsync(
                () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.AttentionEvents, resolved.ServerId, windowStart, windowEnd),
                windowStart, windowEnd, "attention_events");

            string Reply(ClientTimeoutsFit fit) => JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                client_timeouts = ClientTimeoutsRead.Payload(reading!, window, samples, limit, 2000, fit),
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
            }, McpHelpers.JsonOptions);

            return ClientTimeoutsRead.FitToBudget(ClientTimeoutsRead.EventsReturned(samples, limit), ClientTimeoutsRead.MatchedCallsReturned(window, limit), 2000, Reply);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_client_timeouts", ex);
        }
    }
}
