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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using ModelContextProtocol;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #9259: one event type of the MCP Events extension (<c>io.modelcontextprotocol/events</c>, beta), a newly filed investigation request,
/// served by <c>events/list</c> and <c>events/poll</c> (poll mode only: this host is stateless, so it cannot hold a stream).
/// A client that subscribes is woken when a request opens, where today an agent long-polls <c>wait_for_investigation_requests</c>.
/// <para>The source is the long poll's: the journal's <c>opened</c> events, read through the same catch-up read and the same cursor
/// (<see cref="DarlingMcpInvestigationTools.WaitCursor"/>), so a request is delivered once and a held request wakes nothing. The
/// store is the queue and nothing is kept in memory. An event's data is the row <c>list_investigation_requests</c> returns for the
/// request, passed through the same statement and <c>mcp.dataDetail</c> masking an answer of that tool gets.</para>
/// <para>Served only where the investigation tools are served (<c>mcp.allowInvestigations</c> with a token, or an agent token) and
/// only with <c>mcp.allowEvents</c> on. A caller that is not served the investigation tools sees no event type, and a poll for it is
/// answered as an unknown event. The requests ride the same MCP route, behind the same token gate.</para>
/// </summary>
internal static class DarlingMcpInvestigationEvents
{
    internal const string ExtensionId = "io.modelcontextprotocol/events";

    internal const string MethodList = "events/list";

    internal const string MethodPoll = "events/poll";

    /// <summary>The event type's name.</summary>
    internal const string EventName = "investigation_request.opened";

    /// <summary>How long a client waits between polls when the last one returned nothing more to read.</summary>
    internal const int NextPollMs = 5000;

    /// <summary>The longest age a maxAgeMs counts (ten years, in milliseconds), so a huge value is a long age and not an overflow.</summary>
    private const long MaxAgeMs = 315_360_000_000L;

    /// <summary>The spec's code for an unknown event (NotFound).</summary>
    private const int NotFoundCode = -32023;

    /// <summary>The requests the wait's catch-up read finds past a position (the store's <c>OpenedSinceAsync</c>).</summary>
    internal delegate Task<IReadOnlyList<InvestigationOpenedRow>> OpenedReader(
        DateTime sinceUtc, IReadOnlyCollection<int>? routeIds, int limit, CancellationToken cancellationToken);

    /// <summary>The list's rows for some request ids, on one server when <c>serverId</c> is set.</summary>
    internal delegate Task<IReadOnlyList<InvestigationRequestRow>> RequestReader(
        IReadOnlyCollection<Guid> requestIds, int? serverId, CancellationToken cancellationToken);

    /// <summary>A server name the way the tools take it (exact, then partial) as its id.</summary>
    internal delegate Task<int> ServerResolver(string serverName, CancellationToken cancellationToken);

    /// <summary>The statement and data-detail masking of an answer's JSON.</summary>
    internal delegate Task<string> Protector(string json, CancellationToken cancellationToken);

    /// <summary>
    /// Declares the extension and registers its two methods. <paramref name="serves"/> says whether the request's caller is served the
    /// investigation tools; it is read per request, so a start with named tokens narrows each caller to its own role.
    /// </summary>
    internal static void Register(IServiceCollection services, Func<IServiceProvider?, bool> serves)
    {
#pragma warning disable MCPEXP002 // McpServerRequestHandler is the SDK's experimental seam for a method it does not know, the one the Tasks extension uses
        services.Configure<McpServerOptions>(options =>
        {
            options.Capabilities ??= new ServerCapabilities();
            options.Capabilities.Extensions ??= new Dictionary<string, object>();
            options.Capabilities.Extensions[ExtensionId] = new JsonObject();

            options.RequestHandlers ??= new List<McpServerRequestHandler>();
            options.RequestHandlers.Add(new McpServerRequestHandler
            {
                Method = MethodList,
                Handler = (context, _) => ValueTask.FromResult<JsonNode?>(ListResult(serves(context.Services))),
            });
            options.RequestHandlers.Add(new McpServerRequestHandler
            {
                Method = MethodPoll,
                RoutingNameParameter = "name",
                Handler = async (context, cancellationToken) =>
                {
                    var provider = context.Services;
                    if (!serves(provider) || provider is null)
                    {
                        throw NotFound();
                    }

                    var postgres = provider.GetRequiredService<NpgsqlDataSource>();
                    var store = DarlingMcpInvestigationTools.Store(postgres);
                    return await PollAsync(
                        context.Params, store.OpenedSinceAsync, store.ListByIdsAsync,
                        async (name, token) =>
                        {
                            var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, name, token);
                            return error is null
                                ? resolved.ServerId
                                : throw new McpProtocolException($"server_name '{name}' matches no monitored server.", McpErrorCode.InvalidParams);
                        },
                        (json, token) => ProtectAsync(provider, json, token),
                        () => DateTime.UtcNow, cancellationToken);
                },
            });
        });
#pragma warning restore MCPEXP002
    }

    private static McpProtocolException NotFound() =>
        new($"Unknown event '{EventName}' for this caller.", (McpErrorCode)NotFoundCode);

    /// <summary>The <c>events/list</c> answer: the one event type, or none for a caller that is not served the investigation tools.</summary>
    internal static JsonNode ListResult(bool served)
    {
        var events = new JsonArray();
        if (served)
        {
            events.Add(new JsonObject
            {
                ["name"] = EventName,
                ["title"] = "Investigation request opened",
                ["description"] = "Fires when an alert opens a new investigation request for your agent. The data is the request as "
                    + "list_investigation_requests returns it. Claim it with claim_investigation_request. A request held by a planned change "
                    + "window fires nothing. A cursor resumes where the last poll stopped.",
                ["delivery"] = new JsonArray("poll"),
                ["inputSchema"] = new JsonObject
                {
                    ["type"] = "object",
                    ["properties"] = new JsonObject
                    {
                        ["server_name"] = new JsonObject
                        {
                            ["type"] = "string",
                            ["description"] = "Only requests for this server (exact name, then partial). Omit for every server.",
                        },
                    },
                    ["additionalProperties"] = false,
                },
                ["payloadSchema"] = new JsonObject
                {
                    ["type"] = "object",
                    ["description"] = "One row of list_investigation_requests: request_id, route_id, server, family, first metric, alert count, "
                        + "state, lease and expiry, held_by, and detail_text for a Change Watch request.",
                    ["properties"] = new JsonObject
                    {
                        ["request_id"] = new JsonObject { ["type"] = "string" },
                        ["route_id"] = new JsonObject { ["type"] = "integer" },
                        ["server_name"] = new JsonObject { ["type"] = "string" },
                        ["family"] = new JsonObject { ["type"] = "string" },
                        ["state"] = new JsonObject { ["type"] = "string" },
                    },
                },
            });
        }

        return new JsonObject { ["resultType"] = "complete", ["events"] = events };
    }

    /// <summary>
    /// The <c>events/poll</c> answer. A null cursor starts now and returns no events. Otherwise it returns the <c>opened</c> events
    /// journaled after the cursor, oldest first, at most <c>maxEvents</c> (100 at most), with the cursor past them. The cursor and the
    /// read are the long poll's (<see cref="DarlingMcpInvestigationTools.WaitCursor"/>), so the cursor moves past every event kind the
    /// read met and only the opened ones are delivered.
    /// </summary>
    internal static async Task<JsonNode> PollAsync(
        JsonNode? parameters, OpenedReader read, RequestReader rows, ServerResolver resolveServer, Protector protect,
        Func<DateTime> utcNow, CancellationToken cancellationToken)
    {
        if (parameters is not JsonObject args
            || !args.TryGetPropertyValue("name", out var nameNode) || nameNode is not JsonValue nameValue
            || !nameValue.TryGetValue<string>(out var name) || !string.Equals(name, EventName, StringComparison.Ordinal))
        {
            throw NotFound();
        }

        string? serverName = null;
        if (args["arguments"] is JsonObject arguments)
        {
            foreach (var (key, value) in arguments)
            {
                if (!string.Equals(key, "server_name", StringComparison.Ordinal)
                    || value is not JsonValue serverValue || !serverValue.TryGetValue(out serverName) || string.IsNullOrWhiteSpace(serverName))
                {
                    throw new McpProtocolException(
                        "The arguments do not match the event's inputSchema: only server_name (a name) is accepted.", McpErrorCode.InvalidParams);
                }
            }
        }

        DarlingMcpInvestigationTools.WaitCursor? cursor = null;
        if (args["cursor"] is JsonValue cursorValue
            && (!cursorValue.TryGetValue<string>(out var cursorText)
                || !DarlingMcpInvestigationTools.WaitCursor.TryParse(cursorText, out cursor)))
        {
            throw new McpProtocolException("Invalid cursor. Pass the cursor the last poll answered, or null to start now.", McpErrorCode.InvalidParams);
        }

        var max = DarlingMcpInvestigationTools.MaxWaitRows;
        if (args["maxEvents"] is JsonValue maxValue && maxValue.TryGetValue<int>(out var maxEvents))
        {
            max = Math.Clamp(maxEvents, 1, max);
        }

        /* A name that matches no server is refused first, before the read and before the cursor moves, so it fails at once on every poll
           and a good name is unaffected. */
        int? serverId = serverName is null ? null : await resolveServer(serverName, cancellationToken);

        var now = utcNow();
        var truncated = false;
        DateTime? ageFloor = null;
        DateTime? ageFloor = null;
        /* maxAgeMs: when the age floor is later than the cursor, the cursor starts at the floor and says so. The rows older than the
           floor the read meets are marked answered on that cursor, so an event already delivered does not come again on this poll or
           the next, and none older than the floor is sent. */
        if (cursor is not null && args["maxAgeMs"] is JsonValue ageValue && ageValue.TryGetValue<long>(out var ageMs) && ageMs > 0)
        {
            var floor = now - TimeSpan.FromMilliseconds(Math.Min(ageMs, MaxAgeMs));
            if (cursor.Watermark < floor)
            {
                ageFloor = floor;
                truncated = true;
            }
        }

        IReadOnlyList<InvestigationOpenedRow> fresh;
        IReadOnlyList<InvestigationOpenedRow> seen;
        if (cursor is null)
        {
            seen = await read(now - DarlingMcpInvestigationTools.CursorOverlap, null, DarlingMcpInvestigationTools.WaitReadLimit, cancellationToken);
            (fresh, cursor) = DarlingMcpInvestigationTools.WaitCursor.Start(now, seen).Advance(seen, max);
        }
        else
        {
            seen = await read((ageFloor ?? cursor.Watermark) - DarlingMcpInvestigationTools.CursorOverlap, null, DarlingMcpInvestigationTools.WaitReadLimit, cancellationToken);
            if (ageFloor is { } cut)
            {
                cursor = DarlingMcpInvestigationTools.WaitCursor.At(cut, seen.Where(r => r.CursorTimeUtc < cut).Select(r => r.CursorKey));
            }

            (fresh, cursor) = cursor.Advance(seen, max);
        }

        /* A page of exactly max is not more: more is a row the cursor did not answer, found by advancing the cursor past this page.
           Only the rows the next read would return count: the cursor forgets the ones older than its overlap. */
        var nextRead = cursor.Watermark - DarlingMcpInvestigationTools.CursorOverlap;
        var hasMore = fresh.Count >= max && cursor.Advance(seen.Where(r => r.CursorTimeUtc > nextRead).ToList(), 1).Fresh.Count > 0;

        var opened = fresh.Where(r => string.Equals(r.Event, InvestigationEvents.Opened, StringComparison.Ordinal)).ToList();
        var events = new JsonArray();
        if (opened.Count > 0)
        {
            var found = (await rows(opened.Select(r => r.RequestId).Distinct().ToArray(), serverId, cancellationToken))
                .ToDictionary(r => r.RequestId);
            var matched = opened.Where(r => found.ContainsKey(r.RequestId)).ToList();
            if (matched.Count > 0)
            {
                var data = new JsonArray(matched.Select(r => (JsonNode?)DarlingMcpInvestigationTools.WithHeldBy(found[r.RequestId])).ToArray());
                var protectedData = JsonNode.Parse(await protect(data.ToJsonString(), cancellationToken)) as JsonArray
                    ?? throw new McpProtocolException("The events could not be served at this data detail.", McpErrorCode.InternalError);
                for (var i = 0; i < matched.Count; i++)
                {
                    events.Add(new JsonObject
                    {
                        ["eventId"] = matched[i].EventId.ToString("D", CultureInfo.InvariantCulture),
                        ["name"] = EventName,
                        ["timestamp"] = (matched[i].EventTimeUtc ?? matched[i].OpenedAtUtc).ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
                        ["data"] = protectedData[i]?.DeepClone(),
                    });
                }
            }
        }

        return new JsonObject
        {
            ["resultType"] = "complete",
            ["events"] = events,
            ["cursor"] = cursor.Encode(),
            ["truncated"] = truncated,
            ["hasMore"] = hasMore,
            ["nextPollMs"] = NextPollMs,
        };
    }

    /// <summary>
    /// The same two passes an answer of <c>list_investigation_requests</c> gets in the host: the statement filter, then <c>mcp.dataDetail</c>
    /// at the level this request is served. An event does not go through the call-tool filters, so its data is run through them here.
    /// </summary>
    private static async Task<string> ProtectAsync(IServiceProvider provider, string json, CancellationToken cancellationToken)
    {
        var result = SensitiveStatementOutputFilter.Sweep(new CallToolResult { Content = [new TextContentBlock { Text = json }] });
        var mode = (provider.GetService(typeof(McpDataDetailSetting)) as McpDataDetailSetting)?.Mode ?? McpDataDetail.Full;
        if (mode != McpDataDetail.Full)
        {
            var key = await PseudonymKeySources.KeyForAsync(provider.GetService(typeof(IPseudonymKeySource)) as IPseudonymKeySource, mode, cancellationToken);
            result = McpDataDetailFilter.Mask(result, mode, key, "list_investigation_requests");
        }

        return result.Content.OfType<TextContentBlock>().First().Text;
    }
}
