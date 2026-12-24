/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12805: the web's alert settings and service flag writes, and the section editor on the Alert Settings tab.</summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The live fact mints its own scratch database. */
public sealed class AlertSettingsWebEditTests
{
    private static JsonObject Body(string json) => (JsonObject)JsonNode.Parse(json)!;

    [Theory]
    [InlineData("{\"slack\":{\"webhook_url\":\"https://example.invalid\"}}")]
    [InlineData("{\"delivery\":{\"smtp_password\":\"x\"}}")]
    [InlineData("{\"cpu\":{\"enabled\":true},\"smtp_server\":\"mail\"}")]
    [InlineData("{\"poison_wait\":{\"threshold_ms\":5}}")]
    public async Task AFieldThePageDoesNotEdit_IsRefused_BeforeTheStoreIsTouched(string json)
    {
        /* Nothing listens here: a refusal that reached the store would answer 500. */
        await using var nowhere = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=x;Timeout=2");
        var (status, body) = await DarlingWebAlertSettings.SaveAsync(nowhere, NullLogger.Instance, Body(json), "tester");

        Assert.Equal(400, status);
        Assert.StartsWith("Unknown field: ", body["error"]!.GetValue<string>(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task AChangedFieldIsSaved_AndTheOthersStay()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the #12805 alert settings live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await new StoreConfigProvider(postgres).SeedIfEmptyAsync(new DarlingConfig(), ct);
        const string Sql = "SELECT cpu_threshold_percent || '/' || low_disk_threshold_gb FROM config.config_alert_settings WHERE id = 1";
        async Task<string> Read()
        {
            await using var command = postgres.CreateCommand(Sql);
            return (string)(await command.ExecuteScalarAsync(ct))!;
        }

        var before = (await Read()).Split('/');
        var (status, _) = await DarlingWebAlertSettings.SaveAsync(postgres, NullLogger.Instance, Body("{\"cpu\":{\"threshold_percent\":91}}"), "tester");
        Assert.Equal(200, status);
        Assert.Equal("91/" + before[1], await Read());

        (status, var answer) = await DarlingWebServiceFlags.SaveAsync(postgres, NullLogger.Instance, Body("{\"max_concurrent_sweeps\":3}"), "tester");
        Assert.Equal(200, status);
        Assert.Equal(3, answer["settings"]!["max_concurrent_sweeps"]!.GetValue<int>());
        var (readStatus, read) = await DarlingWebServiceFlags.ReadAsync(postgres, NullLogger.Instance, ct);
        Assert.Equal(200, readStatus);
        Assert.Equal(3, read["flags"]!["max_concurrent_sweeps"]!.GetValue<int>());
    }

    [Fact]
    public void TheSectionEditor_KeepsTheDraft_AndSendsOnlyTheChangedField()
    {
        var page = AdminServerEditBehaviourTests.Run("settingsEdit");

        Assert.Equal("90", page.GetProperty("afterPoll").GetString());
        Assert.Equal("90", page.GetProperty("refused").GetProperty("box").GetString());
        Assert.Equal(["The service refused that."], page.GetProperty("refused").GetProperty("status").EnumerateArray().Select(x => x.GetString()!).ToArray());
        Assert.False(page.GetProperty("open").GetBoolean());
        var writes = page.GetProperty("writes").EnumerateArray().ToArray();
        Assert.Equal(2, writes.Length);
        Assert.All(writes, w => Assert.Equal("{\"cpu\":{\"threshold_percent\":90}}", w.GetProperty("body").GetRawText()));
    }
}
