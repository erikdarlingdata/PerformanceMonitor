/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12805: the Viewer's Manage Query Tags writes follow the same checks as the web page.</summary>
/* #1776 own-store: the live test migrates a scratch database of its own and reads no shared row. */
public sealed class ManageQueryTagsModelTests
{
    [Fact]
    public async Task ReadOnlyLogin_WritesNothing_AndSaysSo()
    {
        /* Port 1 refuses a connection, so a write that reached the store would throw instead of answering. */
        await using var source = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=nobody;Password=nobody;Database=nothing;Timeout=2");
        var model = new ManageQueryTagsModel(source, 5, readOnly: true);

        var outcome = await model.CreateTagAsync("alpha", null);
        var (delete, impact) = await model.DeleteTagAsync(1, confirm: true);

        Assert.False(outcome.Ok);
        Assert.Equal(ManageQueryTagsModel.ReadOnlyNote, outcome.Message);
        Assert.False(delete.Ok);
        Assert.Null(impact);
    }

    [Fact]
    public async Task Writes_RunTheSharedChecks_OnTheStore()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipUnless(!string.IsNullOrWhiteSpace(baseConnectionString), "DARLING_TEST_PG is not set.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var store = await source.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(store, ct);
        }

        var model = new ManageQueryTagsModel(source, 30, readOnly: false);

        Assert.True((await model.CreateTagAsync("alpha", null)).Ok);
        var tagId = (await model.ReadSnapshotAsync()).Tags[0].Id;

        var unknownServer = await model.AddRuleAsync(new QueryTagRuleForm(QueryTagRuleField.Login, "svc*", tagId, 100, true, 424242));
        Assert.False(unknownServer.Ok);
        Assert.Contains("is not a monitored server", unknownServer.Message, StringComparison.Ordinal);

        var badHash = await model.AssignAsync(tagId, "hash", "nonsense", null, null, null, null, null);
        Assert.False(badHash.Ok);

        Assert.True((await model.AddRuleAsync(new QueryTagRuleForm(QueryTagRuleField.Login, "svc*", tagId, 100, true, null))).Ok);
        var (held, impact) = await model.DeleteTagAsync(tagId, confirm: false);
        Assert.False(held.Ok);
        Assert.Equal(1, impact!.Rules);
        var rules = await model.ReadRulesAsync();
        Assert.Single(rules);
        Assert.Equal(" (0 hand, 1 rule)", ManageQueryTagsModel.CountsSuffix(tagId, (await model.ReadSnapshotAsync()).Assignments, rules));
        Assert.Equal(" (0 hand)", ManageQueryTagsModel.CountsSuffix(tagId, [], null));
    }
}
