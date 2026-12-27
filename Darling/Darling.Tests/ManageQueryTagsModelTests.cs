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
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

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

    /// <summary>#13504: a row that someone moved to another tag is not removed from that tag.</summary>
    [Fact]
    public async Task RemovingARowThatMovedToAnotherTag_DeletesNothing()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var model = new ManageQueryTagsModel(source, 30, readOnly: false);
        await model.CreateTagAsync("alpha", null);
        await model.CreateTagAsync("beta", null);
        var tags = (await model.ReadSnapshotAsync()).Tags;
        var alpha = tags.Single(t => t.Name == "alpha").Id;
        var beta = tags.Single(t => t.Name == "beta").Id;
        const string hash = "0x00000000000000AB";
        Assert.True((await model.AssignAsync(alpha, "hash", hash, null, null, null, null, null)).Ok);
        var shown = Assert.Single((await model.ReadSnapshotAsync()).Assignments);
        Assert.True((await model.AssignAsync(beta, "hash", hash, null, null, null, null, null)).Ok);

        var stale = await model.UnassignAsync(shown);

        Assert.False(stale.Ok);
        var moved = Assert.Single((await model.ReadSnapshotAsync()).Assignments);
        Assert.Equal(beta, moved.TagId);
        Assert.True((await model.UnassignAsync(moved)).Ok);
        Assert.Empty((await model.ReadSnapshotAsync()).Assignments);
    }

    /// <summary>#12805: an edit is written only over the rule that was opened.</summary>
    [Fact]
    public async Task ARuleSave_RefusesAnotherOrADeletedRule()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var model = new ManageQueryTagsModel(source, 30, readOnly: false);
        var opened = await SeedCommentRuleAsync(model, source, null, ct);
        var form = new QueryTagRuleForm(opened.Field, opened.Pattern, opened.TagId, 5, true, null);

        await using (var replace = source.CreateCommand(
            $"DELETE FROM config.query_tag_rules; INSERT INTO config.query_tag_rules (id, tag_id, priority, match_field, pattern, created_at, created_by) OVERRIDING SYSTEM VALUE VALUES ({opened.Id}, {opened.TagId}, 40, 'comment', 'other', now() + interval '1 minute', 'test')"))
        {
            await replace.ExecuteNonQueryAsync(ct);
        }

        var reused = await model.UpdateRuleAsync(opened, form);
        Assert.Equal((false, "This rule changed since you opened it."), (reused.Ok, reused.Message));
        Assert.Equal(40, (await model.ReadRulesAsync())[0].Priority);

        await model.DeleteRuleAsync(opened.Id);
        var deleted = await model.UpdateRuleAsync(opened, form);
        Assert.Equal((false, "That rule was already gone."), (deleted.Ok, deleted.Message));
    }

    /// <summary>#12805: a removed server has no engine to read, which does not block an edit that leaves the server alone.</summary>
    [Fact]
    public async Task ACommentRuleForARemovedServer_CanStillBeEdited()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await MigratedStoreAsync(ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var model = new ManageQueryTagsModel(source, 30, readOnly: false);
        var opened = await SeedCommentRuleAsync(model, source, 99, ct);

        var saved = await model.UpdateRuleAsync(opened, new QueryTagRuleForm(opened.Field, opened.Pattern, opened.TagId, 5, true, 99));

        Assert.True(saved.Ok, saved.Message);
        var stored = Assert.Single(await model.ReadRulesAsync());
        Assert.Equal((5, (int?)99), (stored.Priority, stored.ServerId));
    }

    private static async Task<QueryTagRuleRow> SeedCommentRuleAsync(ManageQueryTagsModel model, NpgsqlDataSource source, int? serverId, CancellationToken ct)
    {
        Assert.True((await model.CreateTagAsync("alpha", null)).Ok);
        var tagId = (await model.ReadSnapshotAsync()).Tags[0].Id;
        return await new QueryTagRuleStore(source).InsertRuleAsync(QueryTagRuleField.Comment, "app=web", 100, true, tagId, serverId, "test", ct);
    }

    private static async Task<ScratchPostgres> MigratedStoreAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipUnless(!string.IsNullOrWhiteSpace(baseConnectionString), "DARLING_TEST_PG is not set.");
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var store = new NpgsqlConnection(scratch.ConnectionString);
        await store.OpenAsync(ct);
        await PgMigrations.MigrateAsync(store, ct);
        return scratch;
    }
}
