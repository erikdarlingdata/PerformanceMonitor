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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// #14636 on a live store: a request out of claims falls back once, a released request reaches the MCP events poll once, a route's use counts
/// what its limit counts, and the evidence read takes the section names the store writes itself.
/// </summary>
public sealed class InvestigationUnsentMessagesLiveTests
{
    private const int ServerId = 7;

    private static readonly DateTime T0 = new(DateTime.UtcNow.AddHours(-1).Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond,
        DateTimeKind.Utc);

    private DateTime _now = T0;

    private NpgsqlDataSource? _dataSource;

    private static InvestigationAlert Alert(DateTime at, string family = "resources") =>
        new(1, ServerId, "srv-7", family, "High CPU", at, Array.Empty<string>(), null, 50, 500, LeaseMinutes: 15, ExpiryMinutes: 240);

    private static readonly NotificationRoute HumanRoute = new(1, "High CPU", "https://teams.example/humans", "", "", "", "", Enabled: true)
    {
        AgentLevel = NotificationRoute.AgentLevelInvestigate, AgentMaxPerHour = 50, AgentMaxPerDay = 500,
    };

    private static InvestigationReportSubmission Report(Guid requestId, Guid claimId) =>
        new(requestId, claimId, "agent-a", 1, "real", "a long query", true, "summary", "[{\"tool\":\"get_cpu_utilization\"}]");

    private sealed class NoticeSends : IInvestigationEventSends
    {
        /// <summary>The value each notice carries: how its request ended.</summary>
        public List<string> Kinds { get; } = [];

        /// <summary>Runs while a notice is being sent.</summary>
        public Func<Task>? DuringSend { get; set; }

        public Task<string?> PostEventAsync(int routeId, string url, string payload, string eventId, CancellationToken cancellationToken) =>
            Task.FromResult<string?>(null);

        public async Task<IReadOnlyList<string>> SendNoticeAsync(
            IReadOnlyList<(string Channel, string Destination)> targets, string title, string serverName, string currentValue,
            string detail, CancellationToken cancellationToken)
        {
            Kinds.Add(currentValue);
            if (DuringSend is not null)
            {
                await DuringSend();
            }

            return targets.Select(t => t.Channel).ToList();
        }

        public Task<bool> RaiseSelfAlertAsync(Guid requestId, string serverName, int serverId, string shortMessage, string detail, CancellationToken cancellationToken) =>
            Task.FromResult(true);
    }

    [Fact]
    public async Task ARequestOutOfClaims_FallsBackOnce_AsClaimsExhausted()
    {
        await RunAsync(async (store, _, ct) =>
        {
            var sends = new NoticeSends();
            var delivery = new InvestigationEventDelivery(store, () => [HumanRoute], sends, null, NullLogger.Instance, () => _now);
            var id = (await store.OpenOrJoinAsync(Alert(T0), ct)).RequestId!.Value;
            for (var cycle = 0; cycle < 3; cycle++)
            {
                var claim = await store.ClaimAsync(id, "agent-a", ct);
                Assert.True(await store.ReleaseAsync(id, claim.ClaimId!.Value, ct));
            }

            Assert.Equal(1, (await store.SweepAsync(ct)).Expired);
            Assert.Equal(1, (await delivery.RunOnceAsync(ct)).Fallbacks);
            Assert.Equal(0, (await delivery.RunOnceAsync(ct)).Fallbacks);
            Assert.Equal(InvestigationEvents.ClaimsExhausted, Assert.Single(sends.Kinds));
        });
    }

    /// <summary>A report that comes after the last claim lapsed is an answer, so only the request without one falls back. The same holds for a
    /// report that comes while the notice of an earlier request is being sent.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ALateReport_KeepsItsRequestFromTheFallback(bool duringSend)
    {
        await RunAsync(async (store, _, ct) =>
        {
            var sends = new NoticeSends();
            var delivery = new InvestigationEventDelivery(store, () => [HumanRoute], sends, null, NullLogger.Instance, () => _now);
            var requests = new[]
            {
                (await store.OpenOrJoinAsync(Alert(T0), ct)).RequestId!.Value,
                (await store.OpenOrJoinAsync(Alert(T0, "blocking"), ct)).RequestId!.Value,
            };
            var lastClaims = new Dictionary<Guid, Guid>();
            for (var cycle = 0; cycle < 3; cycle++)
            {
                foreach (var id in requests)
                {
                    lastClaims[id] = (await store.ClaimAsync(id, "agent-a", ct)).ClaimId!.Value;
                }

                _now = _now.AddMinutes(16);
            }

            Assert.Equal(2, (await store.SweepAsync(ct)).Expired);
            /* The store lists the requests in the order in which they ended, and the second one gets the report. */
            var second = (await store.UnclaimedExpiriesAsync(T0, 10, ct))[1].RequestId;
            async Task ReportAsync() =>
                Assert.Equal(InvestigationSubmitOutcome.Reported, await store.SubmitAsync(Report(second, lastClaims[second]), ct));
            if (duringSend)
            {
                sends.DuringSend = ReportAsync;
            }
            else
            {
                await ReportAsync();
            }

            Assert.Equal(1, (await delivery.RunOnceAsync(ct)).Fallbacks);
            Assert.Single(sends.Kinds);
        });
    }

    /// <summary>Only a request an agent can still take is announced. The one that is over is not held any more, and is not announced.</summary>
    [Fact]
    public async Task ClearingAWindow_AnnouncesOnlyTheRequestStillOpen()
    {
        await RunAsync(async (store, connection, ct) =>
        {
            var windowId = await WindowAsync(connection, ct);
            _now = T0.AddMinutes(5);
            var open = (await store.OpenOrJoinAsync(Alert(_now), ct)).RequestId!.Value;
            await store.OpenOrJoinAsync(Alert(_now, "blocking") with { ExpiryMinutes = 5 }, ct);

            _now = T0.AddMinutes(12);
            await ClearAsync(windowId, ct);
            Assert.Equal(open.ToString(), await ScalarAsync(connection,
                "SELECT string_agg(request_id::text, ',') FROM config.investigation_journal WHERE event = 'hold_released'", ct));
            Assert.Equal("0", await ScalarAsync(connection,
                "SELECT count(*) FROM config.investigation_requests WHERE held_window_id IS NOT NULL AND hold_released_at IS NULL", ct));
        });
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AReleasedRequestThatIsOverBeforeThePoll_IsNotServedAsOpened(bool reported)
    {
        await RunAsync(async (store, connection, ct) =>
        {
            var windowId = await WindowAsync(connection, ct);
            var start = await PollAsync(store.OpenedSinceAsync, store, null, ct);
            _now = T0.AddMinutes(5);
            var id = (await store.OpenOrJoinAsync(Alert(_now) with { ExpiryMinutes = 10 }, ct)).RequestId!.Value;
            _now = T0.AddMinutes(10);
            await ClearAsync(windowId, ct);
            if (reported)
            {
                var claim = await store.ClaimAsync(id, "agent-a", ct);
                Assert.Equal(InvestigationSubmitOutcome.Reported, await store.SubmitAsync(Report(id, claim.ClaimId!.Value), ct));
            }
            else
            {
                _now = T0.AddMinutes(16);
            }

            var poll = await PollAsync(store.OpenedSinceAsync, store, (string?)start["cursor"], ct);
            Assert.Empty(poll["events"]!.AsArray());
        });
    }

    [Fact]
    public async Task AHeldRequest_ReachesTheEventsPollOnce_WhenItsWindowIsCleared()
    {
        await RunAsync(async (store, connection, ct) =>
        {
            var windowId = await WindowAsync(connection, ct);
            var start = await PollAsync(store.OpenedSinceAsync, store, null, ct);

            _now = T0.AddMinutes(5);
            var id = (await store.OpenOrJoinAsync(Alert(_now), ct)).RequestId!.Value;
            var held = await PollAsync(store.OpenedSinceAsync, store, (string?)start["cursor"], ct);
            Assert.Empty(held["events"]!.AsArray());

            _now = T0.AddMinutes(10);
            await ClearAsync(windowId, ct);

            var released = await PollAsync(store.OpenedSinceAsync, store, (string?)held["cursor"], ct);
            var again = await PollAsync(store.OpenedSinceAsync, store, (string?)released["cursor"], ct);
            var served = Assert.Single(released["events"]!.AsArray())!;
            Assert.Equal(DarlingMcpInvestigationEvents.EventName, (string?)served["name"]);
            Assert.Equal(id.ToString(), (string?)served["data"]!["request_id"]);
            Assert.Empty(again["events"]!.AsArray());
        });
    }

    [Fact]
    public async Task APageWithBothRowsOfARequest_ServesOneEvent()
    {
        await RunAsync(async (store, _, ct) =>
        {
            var start = await PollAsync(store.OpenedSinceAsync, store, null, ct);
            _now = T0.AddMinutes(5);
            var id = (await store.OpenOrJoinAsync(Alert(_now), ct)).RequestId!.Value;
            InvestigationOpenedRow Row(string kind, int second) =>
                new(id, 1, "srv-7", "resources", _now) { Event = kind, EventId = Guid.NewGuid(), EventTimeUtc = _now.AddSeconds(second) };
            IReadOnlyList<InvestigationOpenedRow> both = [Row(InvestigationEvents.Opened, 0), Row(InvestigationEvents.HoldReleased, 1)];

            var page = await PollAsync((_, _, _, _) => Task.FromResult(both), store, (string?)start["cursor"], ct);
            Assert.Single(page["events"]!.AsArray());
        });
    }

    /// <summary>The use an operator reads is the count the limit is checked against: a chat request and a plan check are in neither.</summary>
    [Fact]
    public async Task ARoutesUse_CountsWhatItsLimitCounts()
    {
        await RunAsync(async (store, connection, ct) =>
        {
            await store.OpenOrJoinAsync(Alert(T0), ct);
            var chat = (await store.OpenOrJoinAsync(Alert(T0, "blocking"), ct)).RequestId!.Value;
            var check = (await store.OpenOrJoinAsync(Alert(T0, "jobs"), ct)).RequestId!.Value;
            await ScalarAsync(connection, $"UPDATE config.investigation_requests SET trigger_kind = 'chat' WHERE request_id = '{chat}'", ct);
            await ScalarAsync(connection, $"UPDATE config.investigation_requests SET force_check_of = 1, force_check_no = 1 WHERE request_id = '{check}'", ct);

            await using var count = new NpgsqlCommand(InvestigationRequestStore.CountRouteSql, connection);
            count.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 1 });
            count.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = _now, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.TimestampTz });
            Assert.Equal(1L, await count.ExecuteScalarAsync(ct));
            Assert.Equal((1, 1), (await store.RouteUseAsync(ct))[1]);
        });
    }

    [Theory]
    [InlineData(InvestigationRequestStore.ForceCheckEvidenceSection)]
    [InlineData(InvestigationRequestStore.DeployEvidenceSection)]
    public async Task ASectionTheStoreWritesItself_IsReadByName_AndListed(string section)
    {
        await RunAsync(async (store, _, ct) =>
        {
            var id = (await store.OpenOrJoinAsync(Alert(T0), ct)).RequestId!.Value;
            await store.RecordEvidenceAsync(id, ServerId, [new InvestigationEvidenceWrite(section, "ready", "{\"check_no\":1}")], ct);

            var read = JsonNode.Parse(await DarlingMcpInvestigationTools.EvidenceAsync(store, McpDataDetail.Full, id.ToString(), [section], null, ct))!;
            var refused = JsonNode.Parse(await DarlingMcpInvestigationTools.EvidenceAsync(store, McpDataDetail.Full, id.ToString(), ["nonsense"], null, ct))!;
            Assert.Equal("ok", (string?)read["status"]);
            Assert.Single(read["sections"]!.AsArray());
            Assert.Equal("invalid", (string?)refused["status"]);
            Assert.Contains(section, (string?)refused["message"], StringComparison.Ordinal);
        });
    }

    private static async Task<long> WindowAsync(NpgsqlConnection connection, CancellationToken ct) =>
        long.Parse(await ScalarAsync(connection,
            $"INSERT INTO config.investigation_change_windows (server_ids, starts_at, ends_at, reason, declared_by) VALUES (NULL, '{T0:O}', '{T0.AddMinutes(20):O}', 'resize', 'test') RETURNING window_id",
            ct), CultureInfo.InvariantCulture);

    private async Task ClearAsync(long windowId, CancellationToken ct)
    {
        var operatorSeat = new DarlingAgentActionSeat(new DarlingMcpWritePolicy.Effective(true, false));
        var answer = JsonNode.Parse(await DarlingMcpChangeWindowWriteTools.ClearAsync(_dataSource!, operatorSeat, windowId, "work cancelled", _now, ct))!;
        Assert.Equal("cleared", (string?)answer["status"]);
    }

    private async Task<JsonObject> PollAsync(
        DarlingMcpInvestigationEvents.OpenedReader read, InvestigationRequestStore store, string? cursor, CancellationToken ct) =>
        (JsonObject)await DarlingMcpInvestigationEvents.PollAsync(
            new JsonObject { ["name"] = DarlingMcpInvestigationEvents.EventName, ["cursor"] = cursor },
            read, store.ListByIdsAsync, (_, _) => Task.FromResult(ServerId), (json, _) => Task.FromResult(json), () => _now, ct);

    private async Task RunAsync(Func<InvestigationRequestStore, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the unsent investigation message live tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        _dataSource = dataSource;
        await body(new InvestigationRequestStore(dataSource, 30, () => _now), connection, ct);
    }

    private static async Task<string> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) ?? "";
    }
}
