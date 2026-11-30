/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Seed = Darling.Tests.StoreConnectionsBudgetSeed;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// #10085: the settings the connections read's size depends on, every pair of their values, over a store holding a full default window of minutes.
/// The settings are the budget (cut or not), the row limit (cut or not), group_by (none or a fold) and a role or application filter (on or off).
/// The budget is the explicit one the internal overload takes: null is the web mirror's whole page, <see cref="McpResponseBudget.DefaultBytes"/>
/// is the MCP tool's, and a small number stands in for a reply that is a few minutes wide.
/// </summary>
public sealed class StoreConnectionsBudgetPairsLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the live #10085 tests (each mints its own scratch database).";

    private const int Default = McpResponseBudget.DefaultBytes;

    private static async Task WithSeededStoreAsync(Func<NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var admin = new NpgsqlConnection(scratch.ConnectionString);
            await admin.OpenAsync(ct);
            await PgMigrations.MigrateAsync(admin, ct);
            var newest = Seed.NewestMinute();
            await Seed.SeedAsync(admin, newest, ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(source, newest, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    private static async Task<Seed.Reply> ReadAsync(
        NpgsqlDataSource source, string asOf, CancellationToken ct, int limit = 60, int? budget = Default, string? role = null, string? application = null, string groupBy = "none")
    {
        var reply = Seed.Parse(await DarlingMcpStoreConnectionsTools.GetStoreConnections(source, 1, limit, role, application, groupBy, asOf, budget, ct));
        Assert.Equal("ok", reply.Root.GetProperty("status").GetString());
        return reply;
    }

    [Fact]
    public async Task TruncatedIsTheRowLimit_AndBudgetTruncatedIsTheSize_EveryPairOfTheTwo_AgainstDevPostgres()
    {
        await WithSeededStoreAsync(async (source, newest, ct) =>
        {
            var asOf = Seed.AsOf(newest);

            /* Neither: the whole window, no budget. The seeded window is over the budget, so this is the reply the budget has to cut. */
            var neither = await ReadAsync(source, asOf, ct, limit: 60, budget: null);
            Assert.False(neither.Flag("truncated"));
            Assert.False(neither.Flag("budget_truncated"));
            Assert.Null(neither.Note);
            Assert.Equal(Seed.Minutes, neither.Minutes.Length);
            Assert.True(neither.Bytes > Default, $"The seeded window is {neither.Bytes:#,0} bytes, not over the budget.");

            /* The row limit alone: five minutes fit the budget, and the window holds more than five. */
            var limitOnly = await ReadAsync(source, asOf, ct, limit: 5);
            Assert.True(limitOnly.Flag("truncated"));
            Assert.False(limitOnly.Flag("budget_truncated"));
            Assert.Null(limitOnly.Note);
            Assert.Equal(5, limitOnly.Minutes.Length);
            Assert.True(limitOnly.Bytes <= Default);

            /* The budget alone: the whole window is the row limit, and it is over the budget. */
            var budgetOnly = await ReadAsync(source, asOf, ct, limit: 60);
            Assert.False(budgetOnly.Flag("truncated"));
            Assert.True(budgetOnly.Flag("budget_truncated"));
            Assert.True(budgetOnly.Bytes <= Default);
            var budgetCounts = budgetOnly.NoteCounts();
            Assert.Equal((Seed.Minutes, budgetOnly.Minutes.Length, Seed.Minutes - budgetOnly.Minutes.Length), budgetCounts);

            /* Both: thirty minutes asked for, the window holds more, and a small budget holds fewer than thirty. */
            var both = await ReadAsync(source, asOf, ct, limit: 30, budget: 8_000);
            Assert.True(both.Flag("truncated"));
            Assert.True(both.Flag("budget_truncated"));
            Assert.True(both.Bytes <= 8_000);
            Assert.InRange(both.Minutes.Length, 1, 29);
            Assert.Equal((30, both.Minutes.Length, 30 - both.Minutes.Length), both.NoteCounts());
        });
    }

    [Fact]
    public async Task TheWebReadMirror_RunThroughItsRegistration_ReturnsEveryMinute_WithNoBudgetCut_AgainstDevPostgres()
    {
        await WithSeededStoreAsync(async (source, newest, ct) =>
        {
            /* The delegate the web /api/read dispatch calls, with the query string the page sends. */
            var context = new DefaultHttpContext { RequestAborted = ct };
            context.Request.QueryString = QueryString.Create("as_of", Seed.AsOf(newest));
            var web = Seed.Parse(await DarlingWebEndpoints.BuildReadDispatch()["get_store_connections"](context, source, null!));

            Assert.Equal("ok", web.Root.GetProperty("status").GetString());
            Assert.False(web.Flag("budget_truncated"));
            Assert.False(web.Flag("truncated"));
            Assert.Null(web.Note);
            Assert.Equal(Seed.Minutes, web.Minutes.Length);
            Assert.Equal(Seed.Minutes, web.Root.GetProperty("minutes_returned").GetInt32());
            for (var i = 0; i < web.Minutes.Length; i++)
            {
                Assert.Equal(newest.AddMinutes(-i), web.SampleTime(i));
            }

            /* The seeded window is over the MCP budget, so the page the mirror served is one the MCP tool would have cut. */
            Assert.True(web.Bytes > Default, $"The mirror's page is {web.Bytes:#,0} bytes, not over the budget.");
            var mcp = await ReadAsync(source, Seed.AsOf(newest), ct);
            Assert.True(mcp.Flag("budget_truncated"));
        });
    }

    [Fact]
    public async Task ATinyBudget_KeepsTheNewestMinutes_WhoseNoteCountsAddUp_AndTheNoteNamesTheReadOn_AgainstDevPostgres()
    {
        await WithSeededStoreAsync(async (source, newest, ct) =>
        {
            var asOf = Seed.AsOf(newest);

            var small = await ReadAsync(source, asOf, ct, budget: 12_000);
            var smaller = await ReadAsync(source, asOf, ct, budget: 6_000);
            Assert.True(small.Bytes <= 12_000);
            Assert.True(smaller.Bytes <= 6_000);
            Assert.InRange(smaller.Minutes.Length, 2, small.Minutes.Length - 1);
            Assert.InRange(small.Minutes.Length, 2, Seed.Minutes - 1);

            /* The minutes kept are the newest ones, in order, with none missing between. */
            foreach (var reply in new[] { small, smaller })
            {
                for (var i = 0; i < reply.Minutes.Length; i++)
                {
                    Assert.Equal(newest.AddMinutes(-i), reply.SampleTime(i));
                }

                Assert.True(reply.Flag("budget_truncated"));
                Assert.Equal((Seed.Minutes, reply.Minutes.Length, Seed.Minutes - reply.Minutes.Length), reply.NoteCounts());
                Assert.Equal(reply.Minutes.Length, reply.Root.GetProperty("minutes_returned").GetInt32());
            }

            /* The read on the note names: an as_of earlier than the oldest minute returned starts at the minute before it, with no repeat. */
            var oldest = small.SampleTime(small.Minutes.Length - 1);
            Assert.Contains(oldest.ToString("o", System.Globalization.CultureInfo.InvariantCulture), small.Note, StringComparison.Ordinal);
            var next = await ReadAsync(source, Seed.AsOf(oldest.AddMinutes(-1)), ct, budget: 12_000);
            Assert.Equal(oldest.AddMinutes(-1), next.SampleTime(0));

            /* A budget smaller than one minute still answers the newest minute whole, and says the rest was left off. */
            var floor = await ReadAsync(source, asOf, ct, budget: 1);
            Assert.Single(floor.Minutes);
            Assert.Equal(newest, floor.SampleTime(0));
            Assert.True(floor.Flag("budget_truncated"));
            Assert.Equal((Seed.Minutes, 1, Seed.Minutes - 1), floor.NoteCounts());
        });
    }

    [Fact]
    public async Task GroupByFold_AndTheRoleAndApplicationFilters_EachWithTheBudgetCutAndNot_AgainstDevPostgres()
    {
        await WithSeededStoreAsync(async (source, newest, ct) =>
        {
            var asOf = Seed.AsOf(newest);

            /* group_by set, budget cut: a folded minute is narrower, so the same budget holds more of them. */
            var unfolded = await ReadAsync(source, asOf, ct, budget: 6_000);
            var byRole = await ReadAsync(source, asOf, ct, budget: 6_000, groupBy: "role");
            var byState = await ReadAsync(source, asOf, ct, budget: 6_000, groupBy: "state");
            Assert.True(byRole.Minutes.Length > unfolded.Minutes.Length, $"{byRole.Minutes.Length} folded by role against {unfolded.Minutes.Length} unfolded.");
            Assert.True(byState.Minutes.Length > unfolded.Minutes.Length, $"{byState.Minutes.Length} folded by state against {unfolded.Minutes.Length} unfolded.");
            Assert.True(byRole.Bytes <= 6_000 && byState.Bytes <= 6_000);
            Assert.True(byRole.Flag("budget_truncated"));
            Assert.Equal((Seed.Minutes, byRole.Minutes.Length, Seed.Minutes - byRole.Minutes.Length), byRole.NoteCounts());

            /* group_by set, budget not hit: a fold into three states leaves at most three groups a minute, and the whole window fits a roomy budget. */
            var byStateWhole = await ReadAsync(source, asOf, ct, groupBy: "state", budget: 200_000);
            Assert.False(byStateWhole.Flag("budget_truncated"));
            Assert.Equal(Seed.Minutes, byStateWhole.Minutes.Length);
            Assert.All(byStateWhole.Minutes, m => Assert.True(m.GetProperty("groups").GetArrayLength() <= 3));

            /* A role filter on, budget not hit: only the even minutes have the role, so the limit counts thirty and the budget holds them. */
            var rare = await ReadAsync(source, asOf, ct, role: Seed.RareRole);
            Assert.False(rare.Flag("truncated"));
            Assert.False(rare.Flag("budget_truncated"));
            Assert.Equal(Seed.Minutes / 2, rare.Minutes.Length);
            Assert.All(rare.Minutes, m => Assert.All(m.GetProperty("groups").EnumerateArray(), g => Assert.Equal(Seed.RareRole, g.GetProperty("role").GetString())));

            /* A role filter on, budget cut: the newest matching minutes are kept, and the note counts the matching minutes read. */
            var rareCut = await ReadAsync(source, asOf, ct, role: Seed.RareRole, budget: 3_000);
            Assert.True(rareCut.Flag("budget_truncated"));
            Assert.False(rareCut.Flag("truncated"));
            Assert.True(rareCut.Bytes <= 3_000);
            Assert.InRange(rareCut.Minutes.Length, 1, Seed.Minutes / 2 - 1);
            for (var i = 0; i < rareCut.Minutes.Length; i++)
            {
                Assert.Equal(newest.AddMinutes(-2 * i), rareCut.SampleTime(i));
            }

            Assert.Equal((Seed.Minutes / 2, rareCut.Minutes.Length, Seed.Minutes / 2 - rareCut.Minutes.Length), rareCut.NoteCounts());

            /* An application filter on: every minute has the application, one group each, and the budget cut leaves the filtered groups whole. */
            var app = await ReadAsync(source, asOf, ct, application: "app-3", budget: null);
            Assert.False(app.Flag("budget_truncated"));
            Assert.Equal(Seed.Minutes, app.Minutes.Length);
            Assert.All(app.Minutes, m => Assert.Equal(1, m.GetProperty("groups").GetArrayLength()));

            var appCut = await ReadAsync(source, asOf, ct, application: "app-3", budget: 4_000);
            Assert.True(appCut.Flag("budget_truncated"));
            Assert.True(appCut.Bytes <= 4_000);
            Assert.Equal((Seed.Minutes, appCut.Minutes.Length, Seed.Minutes - appCut.Minutes.Length), appCut.NoteCounts());
            Assert.All(appCut.Minutes, m => Assert.Equal(1, m.GetProperty("groups").GetArrayLength()));
        });
    }
}
