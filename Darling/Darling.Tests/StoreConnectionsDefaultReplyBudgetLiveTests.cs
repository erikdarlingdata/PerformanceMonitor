/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// A store holding a full default window of connection minutes, written straight into the two tables so the read has the shape of a live store
/// with no sampler in the way. Each minute has twelve groups over four roles, and every even minute has one more group under a role that no
/// other minute has, so a role filter keeps half the minutes.
/// </summary>
internal static class StoreConnectionsBudgetSeed
{
    /// <summary>Minutes seeded: the default window's hour at the sample's one-minute grain.</summary>
    internal const int Minutes = 60;

    /// <summary>The role only the even minutes carry.</summary>
    internal const string RareRole = "rare_role";

    private const string SeedSql = @"
INSERT INTO collect.store_connection_slots
    (sample_time, max_connections, superuser_reserved_connections, reserved_connections, backends_total, slots_available)
SELECT @newest - make_interval(mins => i), 200, 3, 0, 78, 119
FROM generate_series(0, @minutes - 1) AS i;

INSERT INTO collect.store_connection_samples (sample_time, role_name, application_name, state, wait_event_type, backends)
SELECT
    @newest - make_interval(mins => i),
    'role_' || (g % 4),
    'app-' || g,
    CASE g % 3 WHEN 0 THEN 'idle' WHEN 1 THEN 'active' ELSE 'idle in transaction' END,
    CASE WHEN g % 3 = 1 THEN 'Lock' END,
    g + 1
FROM generate_series(0, @minutes - 1) AS i
CROSS JOIN generate_series(0, 11) AS g;

INSERT INTO collect.store_connection_samples (sample_time, role_name, application_name, state, wait_event_type, backends)
SELECT @newest - make_interval(mins => i), 'rare_role', 'rare-app', 'idle', NULL, 1
FROM generate_series(0, @minutes - 1) AS i
WHERE i % 2 = 0;";

    /// <summary>The newest seeded minute: the current minute, UTC, so the window that ends there holds exactly the seeded minutes.</summary>
    internal static DateTime NewestMinute()
    {
        var now = DateTime.UtcNow;
        return new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
    }

    internal static string AsOf(DateTime newest) => newest.ToString("o", CultureInfo.InvariantCulture);

    internal static async Task SeedAsync(NpgsqlConnection admin, DateTime newest, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(SeedSql, admin);
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "newest", NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(newest, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "minutes", NpgsqlDbType = NpgsqlDbType.Integer, Value = Minutes });
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>What a read of the seeded store sends back, parsed.</summary>
    internal sealed record Reply(string Text, JsonElement Root)
    {
        internal int Bytes => Encoding.UTF8.GetByteCount(Text);

        internal bool Flag(string name) => Root.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.True;

        internal JsonElement[] Minutes => Root.GetProperty("minutes").EnumerateArray().ToArray();

        internal string? Note => Root.TryGetProperty("budget_note", out var note) && note.ValueKind == JsonValueKind.String ? note.GetString() : null;

        internal DateTime SampleTime(int index) =>
            DateTime.Parse(Minutes[index].GetProperty("sample_time").GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);

        /// <summary>The three counts in the budget note: minutes read, minutes that fit, minutes left out.</summary>
        internal (int Read, int Fit, int LeftOut) NoteCounts()
        {
            var match = Regex.Match(Note ?? string.Empty, @"TRUNCATED: ([\d,]+) minutes were read; only ([\d,]+) fit the ([\d,]+)-byte response budget .*?so ([\d,]+) (?:was|were) left out\.");
            Assert.True(match.Success, "The budget note does not have the shared page-cut shape: " + Note);
            int Count(int group) => int.Parse(match.Groups[group].Value.Replace(",", string.Empty, StringComparison.Ordinal), CultureInfo.InvariantCulture);
            return (Count(1), Count(2), Count(4));
        }
    }

    internal static Reply Parse(string text) => new(text, JsonDocument.Parse(text).RootElement);
}

/* #1776 own-store: the test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// #10085 against a real store: the default call over a full window of connection minutes is held to the 32,768-byte MCP budget, or says it was cut.
/// This class reads the tool through its public signature only.
/// </summary>
public sealed class StoreConnectionsDefaultReplyBudgetLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the live #10085 tests (each mints its own scratch database).";

    [Fact]
    public async Task TheDefaultCall_OverAFullWindow_FitsTheBudget_OrSaysItWasCut_AgainstDevPostgres()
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
            var newest = StoreConnectionsBudgetSeed.NewestMinute();
            await StoreConnectionsBudgetSeed.SeedAsync(admin, newest, ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            var reply = StoreConnectionsBudgetSeed.Parse(
                await DarlingMcpStoreConnectionsTools.GetStoreConnections(source, as_of: StoreConnectionsBudgetSeed.AsOf(newest), cancellationToken: ct));
            Assert.Equal("ok", reply.Root.GetProperty("status").GetString());

            /* The red proof: a reply over the budget has to say so. */
            Assert.True(
                reply.Bytes <= McpResponseBudget.DefaultBytes || reply.Flag("budget_truncated"),
                $"The default call returned {reply.Bytes:#,0} bytes, over the {McpResponseBudget.DefaultBytes:#,0}-byte MCP budget, and carries no budget_truncated.");

            /* The seeded window is several times the budget, so the default call is a cut one: held to the budget, newest minutes kept whole. */
            Assert.True(reply.Bytes <= McpResponseBudget.DefaultBytes, $"The default call returned {reply.Bytes:#,0} bytes.");
            Assert.True(reply.Flag("budget_truncated"));
            Assert.False(reply.Flag("truncated"), "The window holds no more minutes than the default limit, so the row limit cut nothing.");

            var minutes = reply.Minutes;
            Assert.InRange(minutes.Length, 1, StoreConnectionsBudgetSeed.Minutes - 1);
            Assert.Equal(minutes.Length, reply.Root.GetProperty("minutes_returned").GetInt32());
            for (var i = 0; i < minutes.Length; i++)
            {
                Assert.Equal(newest.AddMinutes(-i), reply.SampleTime(i));
            }

            var (read, fit, leftOut) = reply.NoteCounts();
            Assert.Equal(StoreConnectionsBudgetSeed.Minutes, read);
            Assert.Equal(minutes.Length, fit);
            Assert.Equal(StoreConnectionsBudgetSeed.Minutes - minutes.Length, leftOut);
            Assert.Equal(minutes[^1].GetProperty("sample_time").GetString(), reply.Root.GetProperty("oldest_returned_sample_time").GetString());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }
}
