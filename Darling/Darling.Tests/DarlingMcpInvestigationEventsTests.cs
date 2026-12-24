/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.TestHost;
using ModelContextProtocol;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #9259: the investigation-request event of the MCP Events extension. The type is listed to a caller served the investigation tools
/// with <c>mcp.allowEvents</c> on, and absent otherwise. A request filed after a cursor reaches a poll with the list's row as data, only
/// <c>opened</c> events count, the server filter holds, and a cursor resumes without repeats.
/// </summary>
public sealed class DarlingMcpInvestigationEventsTests
{
    private const string Token = "events-test-token";

    private static readonly DateTime T0 = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);

    [Fact]
    public async Task TheEventTypeIsListedWhenOnAndServed_AndAbsentOtherwise()
    {
        using var served = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig { AllowInvestigations = true, AllowEvents = true }, Token);
        using var switchedOff = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig { AllowInvestigations = true }, Token);
        using var notServed = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig { AllowEvents = true }, Token);

        var listed = await ListAsync(served);
        var off = await ListAsync(switchedOff);
        var unserved = await ListAsync(notServed);

        Assert.Contains(DarlingMcpInvestigationEvents.EventName, listed, StringComparison.Ordinal);
        Assert.Contains("\"delivery\":[\"poll\"]", listed, StringComparison.Ordinal);
        Assert.DoesNotContain(DarlingMcpInvestigationEvents.EventName, off, StringComparison.Ordinal);
        Assert.Contains("error", off, StringComparison.Ordinal);
        Assert.DoesNotContain(DarlingMcpInvestigationEvents.EventName, unserved, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AFiledRequest_ReachesAPoll_WithTheListRowAsData_AndNothingElseWakesIt()
    {
        var journal = new Journal();
        var start = await journal.PollAsync(null);
        Assert.Empty(start.Events);

        var request = journal.Add("srv-a", 1);
        journal.Add("srv-a", 1, existing: request, kind: "joined");
        var answer = await journal.PollAsync(start.Cursor);

        var delivered = Assert.Single(answer.Events);
        Assert.Equal(DarlingMcpInvestigationEvents.EventName, (string)delivered!["name"]!);
        Assert.Equal(journal.EventIds[request].ToString("D"), (string)delivered["eventId"]!);
        var data = delivered["data"]!.AsObject();
        Assert.Equal(request.ToString(), (string)data["request_id"]!);
        Assert.Equal("srv-a", (string)data["server_name"]!);
        Assert.True(data.ContainsKey("held_by"));
    }

    [Fact]
    public async Task TheServerFilter_DeliversOnlyThatServersRequests_AndTheCursorStillMovesPastTheOthers()
    {
        var journal = new Journal();
        var start = await journal.PollAsync(null);
        var wanted = journal.Add("srv-a", 1);
        journal.Add("srv-b", 2);

        var answer = await journal.PollAsync(start.Cursor, server: "srv-a");
        var again = await journal.PollAsync(answer.Cursor, server: "srv-a");

        Assert.Equal(wanted.ToString(), (string)Assert.Single(answer.Events)!["data"]!["request_id"]!);
        Assert.Empty(again.Events);
    }

    [Fact]
    public async Task ACursorResumes_WhereThePollStopped_WithoutRepeats()
    {
        var journal = new Journal();
        var start = await journal.PollAsync(null);
        var ids = new[] { journal.Add("srv-a", 1), journal.Add("srv-a", 1), journal.Add("srv-a", 1) };

        var first = await journal.PollAsync(start.Cursor, maxEvents: 2);
        var second = await journal.PollAsync(first.Cursor, maxEvents: 2);
        var third = await journal.PollAsync(second.Cursor, maxEvents: 2);

        Assert.True(first.HasMore);
        Assert.Equal(ids.Take(2).Select(i => i.ToString()), first.Events.Select(e => (string)e!["data"]!["request_id"]!));
        Assert.Equal(ids.Skip(2).Select(i => i.ToString()), second.Events.Select(e => (string)e!["data"]!["request_id"]!));
        Assert.Empty(third.Events);
    }

    [Fact]
    public async Task MaxAgeMs_WithACursor_RepeatsNoDeliveredEvent_AndSendsNoneOlderThanTheFloor()
    {
        var journal = new Journal();
        var start = await journal.PollAsync(null);
        var delivered = new[] { journal.Add("srv-a", 1), journal.Add("srv-a", 1) };
        var skipped = journal.Add("srv-a", 1);
        var first = await journal.PollAsync(start.Cursor, maxEvents: 2);
        Assert.Equal(delivered.Select(i => i.ToString()), first.Events.Select(e => (string)e!["data"]!["request_id"]!));

        journal.Pass(TimeSpan.FromMinutes(3));
        var fresh = journal.Add("srv-a", 1);
        var answer = await journal.PollAsync(first.Cursor, maxAgeMs: 60_000);
        var again = await journal.PollAsync(answer.Cursor, maxAgeMs: 60_000);

        Assert.True(answer.Truncated);
        Assert.Equal(fresh.ToString(), (string)Assert.Single(answer.Events)!["data"]!["request_id"]!);
        Assert.DoesNotContain(skipped.ToString(), answer.Events.Select(e => (string)e!["data"]!["request_id"]!));
        Assert.Empty(again.Events);
        Assert.False(again.Truncated);
    }

    [Fact]
    public async Task AServerNameThatMatchesNoServer_IsRefusedOnAPollWithNoEvents_AndTheCursorIsNotConsumed()
    {
        var journal = new Journal();
        journal.Add("srv-a", 1);
        var start = await journal.PollAsync(null);

        var refused = await Assert.ThrowsAsync<McpProtocolException>(() => journal.PollAsync(start.Cursor, server: "nope"));
        var wanted = journal.Add("srv-a", 1);
        var answer = await journal.PollAsync(start.Cursor, server: "srv-a");

        Assert.Equal(McpErrorCode.InvalidParams, refused.ErrorCode);
        Assert.Equal(wanted.ToString(), (string)Assert.Single(answer.Events)!["data"]!["request_id"]!);
    }

    [Fact]
    public async Task HasMore_IsFalseForAPageOfExactlyMax_AndTrueWhenOneMoreWaits()
    {
        var exact = new Journal();
        var exactStart = await exact.PollAsync(null);
        exact.Add("srv-a", 1);
        exact.Add("srv-a", 1);
        var full = await exact.PollAsync(exactStart.Cursor, maxEvents: 2);

        var over = new Journal();
        var overStart = await over.PollAsync(null);
        over.Add("srv-a", 1);
        over.Add("srv-a", 1);
        over.Add("srv-a", 1);
        var page = await over.PollAsync(overStart.Cursor, maxEvents: 2);

        Assert.Equal(2, full.Events.Count);
        Assert.False(full.HasMore);
        Assert.Equal(2, page.Events.Count);
        Assert.True(page.HasMore);
    }

    /// <summary>An <c>events/list</c> the way a 2026-07-28 client sends one. Answers the body, which carries the result or the error.</summary>
    private static async Task<string> ListAsync(TestServer server)
    {
        var json = "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"events/list\",\"params\":{\"_meta\":{\"io.modelcontextprotocol/protocolVersion\":\"2026-07-28\","
            + "\"io.modelcontextprotocol/clientInfo\":{\"name\":\"events-test\",\"version\":\"1\"},"
            + "\"io.modelcontextprotocol/clientCapabilities\":{\"extensions\":{\"io.modelcontextprotocol/events\":{}}}}}}";
        var context = await server.SendAsync(c =>
        {
            c.Request.Method = "POST";
            c.Request.Path = "/";
            c.Request.Headers.Host = "localhost";
            c.Request.Headers.Accept = "application/json, text/event-stream";
            c.Request.ContentType = "application/json";
            c.Request.Headers["MCP-Protocol-Version"] = "2026-07-28";
            c.Request.Headers["Mcp-Method"] = "events/list";
            var bytes = Encoding.UTF8.GetBytes(json);
            c.Request.Body = new System.IO.MemoryStream(bytes);
            c.Request.ContentLength = bytes.Length;
            c.Connection.RemoteIpAddress = IPAddress.Loopback;
            c.Request.Headers.Authorization = $"Bearer {Token}";
        });

        using var reader = new System.IO.StreamReader(context.Response.Body);
        return await reader.ReadToEndAsync();
    }

    private sealed record Poll(IReadOnlyList<JsonNode?> Events, string? Cursor, bool HasMore, bool Truncated);

    /// <summary>A journal and its requests in memory, read through the same delegates the store fills.</summary>
    private sealed class Journal
    {
        private readonly List<InvestigationOpenedRow> _rows = [];
        private readonly Dictionary<Guid, InvestigationRequestRow> _requests = [];
        private DateTime _clock = T0;

        public Dictionary<Guid, Guid> EventIds { get; } = [];

        public void Pass(TimeSpan span) => _clock += span;

        public Guid Add(string server, int serverId, Guid? existing = null, string kind = "opened")
        {
            _clock = _clock.AddSeconds(1);
            var id = existing ?? Guid.NewGuid();
            var eventId = Guid.NewGuid();
            if (existing is null)
            {
                _requests[id] = new InvestigationRequestRow(id, 1, serverId, server, "blocking", "Blocking", _clock, _clock, 1, "open", _clock, _clock.AddHours(4), null, null, 0, null);
                EventIds[id] = eventId;
            }

            _rows.Add(new InvestigationOpenedRow(id, 1, server, "blocking", _clock) { Event = kind, EventId = eventId, EventTimeUtc = _clock });
            return id;
        }

        public async Task<Poll> PollAsync(string? cursor, string? server = null, int? maxEvents = null, long? maxAgeMs = null)
        {
            var parameters = new JsonObject { ["name"] = DarlingMcpInvestigationEvents.EventName, ["cursor"] = cursor };
            if (server is not null)
                parameters["arguments"] = new JsonObject { ["server_name"] = server };
            if (maxEvents is not null)
                parameters["maxEvents"] = maxEvents;
            if (maxAgeMs is not null)
                parameters["maxAgeMs"] = maxAgeMs;

            var result = (JsonObject)await DarlingMcpInvestigationEvents.PollAsync(
                parameters,
                (since, _, limit, _) => Task.FromResult<IReadOnlyList<InvestigationOpenedRow>>(
                    _rows.Where(r => r.CursorTimeUtc > since).OrderBy(r => r.CursorTimeUtc).Take(limit).ToList()),
                (ids, serverId, _) => Task.FromResult<IReadOnlyList<InvestigationRequestRow>>(
                    ids.Where(_requests.ContainsKey).Select(i => _requests[i]).Where(r => serverId is null || r.ServerId == serverId).ToList()),
                (name, _) => Task.FromResult(_requests.Values.FirstOrDefault(r => r.ServerName == name)?.ServerId
                    ?? throw new McpProtocolException($"server_name '{name}' matches no monitored server.", McpErrorCode.InvalidParams)),
                (json, _) => Task.FromResult(json),
                () => _clock,
                CancellationToken.None);
            return new Poll(result["events"]!.AsArray().ToList(), (string?)result["cursor"], (bool)result["hasMore"]!, (bool)result["truncated"]!);
        }
    }
}
