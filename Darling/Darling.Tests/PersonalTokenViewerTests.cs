/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading.Tasks;
using System.Security.Cryptography;
using System.Windows;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/* #12805: the Viewer's MCP token window and the two commands behind it. The live fact runs on the fixture's own scratch database. */
public sealed class PersonalTokenViewerTests : IClassFixture<PersonalTokenWebStore>
{
    private readonly PersonalTokenWebStore _store;

    public PersonalTokenViewerTests(PersonalTokenWebStore store) => _store = store;

    [Fact]
    public async Task ListAndRevoke_SealTheListToTheAsker_AndKillTheTokenAtOnce()
    {
        var connectionString = _store.ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the personal token live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var source = NpgsqlDataSource.Create(connectionString!);
        var owner = new StoreOwnerSource();
        owner.Publish(source);
        using var snapshot = new DarlingPersonalTokenSnapshot();
        var settings = new PersonalTokenSettings(30, 5, McpTokenEntry.OperatorRole, null, PerformanceMonitor.Common.McpDataDetail.Full);
        var commands = new PersonalTokenCommands(settings, owner, snapshot);
        var minted = PersonalTokenFormat.Mint();
        await PersonalTokenStore.InsertAsync(source, minted.TokenId, minted.SecretSha256, "viewer-list-owner", "Viewer List Person", "viewer-list-token",
            McpTokenEntry.ReaderRole, DateTimeOffset.UtcNow, 7, 5, "mcp:test", ct);
        await snapshot.RefreshAsync(owner, NullLogger.Instance, ct);
        Assert.Equal(PersonalTokenOutcome.Live, snapshot.Check(minted.Value, DateTimeOffset.UtcNow).Outcome);

        var key = RandomNumberGenerator.GetBytes(PersonalTokenListSeal.KeyBytes);
        var listed = await commands.ListAsync(key, ct);
        /* The read-only Viewer login reads result_json: it shows no name, person or secret. */
        foreach (var hidden in new[] { "viewer-list-token", "Viewer List Person", minted.Value, Convert.ToHexString(minted.SecretSha256) })
        {
            Assert.DoesNotContain(hidden, listed.ResultJson!, StringComparison.OrdinalIgnoreCase);
        }

        PersonalTokenListAnswer Open(CommandOutcome outcome, byte[] with) => ViewerDataService.ParsePersonalTokenList(
            new CommandResult(ViewerDataService.StatusSucceeded, outcome.ResultStatus, outcome.ResultJson), with);
        var row = Assert.Single(Open(listed, key).Rows, r => r.Id == minted.TokenId);
        Assert.Equal(("viewer-list-token", "Viewer List Person", "live"), (row.Name, row.Subject, row.State));
        Assert.NotNull(Open(listed, new byte[PersonalTokenListSeal.KeyBytes]).Message);

        var revoked = await commands.RevokeAsync(minted.TokenId, "dba (viewer)", logger: null, ct);
        Assert.True(revoked.Success);
        Assert.Equal(PersonalTokenOutcome.Dead, snapshot.Check(minted.Value, DateTimeOffset.UtcNow).Outcome);
        var dead = Assert.Single(Open(await commands.ListAsync(key, ct), key).Rows, r => r.Id == minted.TokenId);
        Assert.Equal("revoked by an administrator (admin:dba (viewer))", dead.StateText);
        Assert.Equal("not_found", (await commands.RevokeAsync(minted.TokenId, "dba (viewer)", logger: null, ct)).ResultStatus);
    }

    [Fact]
    public void Commands_NeedTheirArguments_AndARequester()
    {
        static CommandPlan Plan(string type, string args, string? by) => DarlingCommandExecutor.ResolvePlan(new ClaimedCommand(1, type, null, args, by));
        var key = JsonSerializer.Serialize(new { key = Convert.ToBase64String(new byte[PersonalTokenListSeal.KeyBytes]) });
        const string id = "{\"token_id\":\"0123456789abcdef\"}";

        Assert.Equal(CommandKind.ListPersonalTokens, Plan("list_personal_tokens", key, "dba (viewer)").Kind);
        Assert.Equal(CommandKind.RevokePersonalToken, Plan("revoke_personal_token", id, "dba (viewer)").Kind);
        Assert.NotNull(Plan("list_personal_tokens", "{\"key\":\"c2hvcnQ=\"}", "dba").FailReason);
        Assert.NotNull(Plan("revoke_personal_token", "{\"token_id\":\"x\"}", "dba").FailReason);
        Assert.NotNull(Plan("revoke_personal_token", id, null).FailReason);
    }

    [Fact]
    public void ReadOnlySeat_SeesOneSentence_AndNoButtons() => StaTestThread.Run(async () =>
    {
        await using var viewer = new ViewerDataService("Host=127.0.0.1;Port=1;Username=x;Password=x;Database=x;Timeout=1");
        var window = new McpTokensWindow(viewer, readOnly: true);
        await window.LoadAsync();
        Assert.Equal("Only an administrator can list and revoke MCP tokens.", EmptyState.GetText(window.TokensGrid));
        Assert.Equal(Visibility.Collapsed, window.RevokeButton.Visibility);
        Assert.Equal(Visibility.Collapsed, window.RefreshButton.Visibility);
    });
}
