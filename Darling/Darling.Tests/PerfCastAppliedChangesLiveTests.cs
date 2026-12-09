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
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10536 PR B: the applied-change record (V346, <c>record_perfcast_applied_change</c>), the hourly pass that chooses each record's control
/// set once and measures it (<see cref="PerfCastAppliedChangePass"/>), and the applied keys of <c>get_change_watches</c>. The pass's CPU
/// hours come from a test read, so each test states the cores every server used; the record, the control set, the drops and the reply
/// run on the store. #1776 own-store: each test mints its own scratch database through <see cref="ScratchPostgres"/>.
/// </summary>
public sealed class PerfCastAppliedChangesLiveTests
{
    private const int Changed = 1000;
    private const string ChangedName = "applied-changed";

    /// <summary>A whole hour, so a change applied at it starts its after window there.</summary>
    private static readonly DateTime Now = new(DateTime.UtcNow.Year, DateTime.UtcNow.Month, DateTime.UtcNow.Day, DateTime.UtcNow.Hour, 0, 0, DateTimeKind.Utc);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    private static Task WithStoreAsync(IReadOnlyList<int> serverIds, Func<NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task> body) =>
        WithStoreAsync(serverIds, (postgres, connection, _, ct) => body(postgres, connection, ct), roleToDrop: null);

    /// <summary>The store, with the scratch connection string for a test that logs in as a probe role, which the cleanup drops.</summary>
    private static async Task WithStoreAsync(
        IReadOnlyList<int> serverIds, Func<NpgsqlDataSource, NpgsqlConnection, string, CancellationToken, Task> body, string? roleToDrop)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the PerfCast applied changes live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        foreach (int id in serverIds)
        {
            await AddServerAsync(connection, id, ct);
        }

        var bodySucceeded = false;
        try
        {
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(postgres, connection, scratch.ConnectionString, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (owner, token) =>
            {
                if (roleToDrop is not null)
                {
                    await using var drop = new NpgsqlCommand($"DROP OWNED BY {roleToDrop}; DROP ROLE IF EXISTS {roleToDrop}", owner);
                    await drop.ExecuteNonQueryAsync(token);
                }
            });
        }
    }

    private static string NameOf(int id) => id == Changed ? ChangedName : "applied-control-" + id.ToString(CultureInfo.InvariantCulture);

    private static async Task AddServerAsync(NpgsqlConnection connection, int id, CancellationToken ct)
    {
        await ExecAsync(connection, ct,
            "INSERT INTO servers (server_id, server_name, display_name, is_enabled, created_date, modified_date) VALUES ($1, $2, $2, TRUE, $3, $3)",
            id, NameOf(id), DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
        await ExecAsync(connection, ct, "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1')", id, NameOf(id));
    }

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object[] args)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var arg in args)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = arg });
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection connection, CancellationToken ct, string sql, params object[] args)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var arg in args)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = arg });
        }

        return (T)(await command.ExecuteScalarAsync(ct))!;
    }

    private static Task<long> RowCountAsync(NpgsqlConnection connection, CancellationToken ct) =>
        ScalarAsync<long>(connection, ct, "SELECT count(*) FROM config.perfcast_applied_changes");

    private static async Task<(string State, int[]? Controls, DateTime? ChosenAt, string? Result)> RowAsync(NpgsqlConnection connection, long id, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT state, control_server_ids, controls_chosen_at, result::text FROM config.perfcast_applied_changes WHERE applied_change_id = $1", connection);
        command.Parameters.Add(new NpgsqlParameter { Value = id });
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetFieldValue<int[]>(1), reader.IsDBNull(2) ? null : reader.GetDateTime(2),
            reader.IsDBNull(3) ? null : reader.GetString(3));
    }

    /// <summary>The pass's reads with every server's cores from <paramref name="cores"/> (server, hour), at 8 CPUs, and no CPU count samples.</summary>
    private static PerfCastAppliedChangeReads Reads(Func<int, DateTime, double?> cores) => new()
    {
        Hours = (serverId, from, to, _) =>
        {
            var hours = new List<AppliedChangeHour>();
            for (var h = from; h < to; h = h.AddHours(1))
            {
                hours.Add(new AppliedChangeHour(h, cores(serverId, h), 8));
            }

            return Task.FromResult<IReadOnlyList<AppliedChangeHour>>(hours);
        },
        Counts = (_, _, _, _) => Task.FromResult<(IReadOnlyList<CpuCountSample>, int?)>(([], null)),
        CeilingCores = (_, _, _, _, _, _) => Task.FromResult<double?>(null),
    };

    private static Task<PerfCastAppliedChangePassResult> PassAsync(NpgsqlDataSource postgres, DateTime now, PerfCastAppliedChangeReads reads, CancellationToken ct) =>
        PerfCastAppliedChangePass.RunPassAsync(postgres, now, TimeSpan.FromSeconds(60), TimeProvider.System, NullLogger.Instance, ct, reads);

    /// <summary>A row written straight to the store, for an applied time the record tool's 7-day limit would refuse as of the wall clock.</summary>
    private static async Task<long> StoreRecordAsync(
        NpgsqlDataSource postgres, int serverId, DateTime appliedAt, CancellationToken ct, string kind = "none", string? key = null, DateTime? recordedAt = null)
    {
        var (row, inserted) = await PerfCastAppliedChangeStore.RecordAsync(
            postgres, serverId, "index", kind, key, appliedAt, recordedAt ?? appliedAt, "mcp:test", null, 30, ct);
        Assert.True(inserted);
        return row.AppliedChangeId;
    }

    private static Task<string> RecordAsync(NpgsqlDataSource postgres, CancellationToken ct, string changeClass = "index", string kind = "query",
        string? key = "0x1234ABCD", string? appliedAt = null, string? note = null) =>
        DarlingMcpPerfCastAppliedTools.RecordAsync(
            postgres, ChangedName, changeClass, kind, key, appliedAt ?? Now.AddHours(-3).ToString("o", CultureInfo.InvariantCulture), note, Now, NullLogger.Instance, ct);

    private static IReadOnlyList<int> Servers(int controls) => [Changed, .. Enumerable.Range(1, controls).Select(i => Changed + i)];

    /// <summary>25 procedure records on the changed server, an hour apart going back from an hour ago, each key over 300 characters, so
    /// the applied page is cut at 8 KB. The ids come back newest applied time first.</summary>
    private static async Task<List<long>> RecordLongKeyRowsAsync(NpgsqlDataSource postgres, CancellationToken ct, int rows = 25)
    {
        var ids = new List<long>();
        for (int i = 0; i < rows; i++)
        {
            ids.Add(await StoreRecordAsync(postgres, Changed, Now.AddHours(-(i + 1)), ct, "procedure", "db.dbo." + new string('p', 300) + i.ToString(CultureInfo.InvariantCulture)));
        }

        return ids;
    }

    /// <summary>One closed watch on the changed server of <paramref name="count"/> plan changes, one a minute from <paramref name="first"/>.</summary>
    private static async Task<Guid> RecordWatchAsync(NpgsqlConnection connection, NpgsqlDataSource postgres, DateTime first, int count, string tag, CancellationToken ct)
    {
        var store = new ChangeWatchStore(postgres, 30, () => first.AddMinutes(count));
        var changes = Enumerable.Range(0, count).Select(i => new ChangeWatchChange(
            $"plan_force:{tag}:{i:D3}", "plan_force", first.AddMinutes(i),
            $"Query Store plan forced: query {1000 + i} in database SalesDb now uses plan {5000 + i} ({tag}, change {i:D3}), forced by the plan forcing policy after a regression.",
            "SalesDb", 1000 + i, 5000 + i)).ToList();
        var watchId = await store.RecordChangesAsync(Changed, ChangedName, changes, ct);
        Assert.NotNull(watchId);
        await ExecAsync(connection, ct, "UPDATE config.change_watches SET state = 'closed', closed_at = window_ends_at, result = 'flat' WHERE watch_id = $1", watchId!.Value);
        return watchId.Value;
    }

    private static List<long> AppliedIds(JsonElement root) =>
        root.GetProperty("applied_changes").EnumerateArray().Select(e => e.GetProperty("applied_change_id").GetInt64()).ToList();

    [Fact]
    public async Task TheLadderTakesTheRung_AndARecordRefusedForEachRuleWritesNothing()
    {
        await WithStoreAsync(Servers(0), async (postgres, connection, ct) =>
        {
            Assert.Equal("perfcast-applied-changes", PgMigrations.Scripts.Single(m => m.Version == PerfCastAppliedChangeStore.Version).Name);
            Assert.True(await ScalarAsync<bool>(connection, ct, "SELECT to_regclass('config.perfcast_applied_changes') IS NOT NULL"));

            var refusals = new[]
            {
                await RecordAsync(postgres, ct, changeClass: "indexes"),
                await RecordAsync(postgres, ct, kind: "statement"),
                await RecordAsync(postgres, ct, kind: "none", key: "0x1234ABCD"),
                await RecordAsync(postgres, ct, kind: "procedure", key: null),
                await RecordAsync(postgres, ct, key: new string('k', PerfCastAppliedChangeStore.MaxConsumerKeyLength + 1)),
                await RecordAsync(postgres, ct, key: "0x12\n34"),
                await RecordAsync(postgres, ct, appliedAt: Now.AddMinutes(1).ToString("o", CultureInfo.InvariantCulture)),
                await RecordAsync(postgres, ct, appliedAt: Now.AddDays(-7).AddMinutes(-1).ToString("o", CultureInfo.InvariantCulture)),
                await RecordAsync(postgres, ct, appliedAt: "yesterday"),
                await RecordAsync(postgres, ct, note: "two\nlines"),
                await RecordAsync(postgres, ct, note: new string('n', PerfCastAppliedChangeStore.MaxNoteLength + 1)),
            };
            foreach (var answer in refusals)
            {
                Assert.Equal("invalid", Parse(answer).GetProperty("status").GetString());
            }

            Assert.Equal(0, await RowCountAsync(connection, ct));
        });
    }

    [Fact]
    public async Task ARecordAnswersTheRowItWrote()
    {
        await WithStoreAsync(Servers(0), async (postgres, connection, ct) =>
        {
            var applied = Now.AddHours(-3).AddMinutes(-20);
            var root = Parse(await RecordAsync(postgres, ct, appliedAt: applied.ToString("o", CultureInfo.InvariantCulture), note: "added the covering index"));
            Assert.Equal("recorded", root.GetProperty("status").GetString());
            var change = root.GetProperty("applied_change");
            long id = change.GetProperty("applied_change_id").GetInt64();
            Assert.Equal(id, await ScalarAsync<long>(connection, ct, "SELECT applied_change_id FROM config.perfcast_applied_changes"));
            Assert.Equal("recorded", change.GetProperty("state").GetString());
            Assert.Equal("query", change.GetProperty("consumer_kind").GetString());
            Assert.Equal("0x1234ABCD", change.GetProperty("consumer_key").GetString());
            Assert.Equal(applied, DateTime.Parse(change.GetProperty("applied_at").GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal));
            Assert.StartsWith("mcp:", change.GetProperty("recorded_by").GetString(), StringComparison.Ordinal);
            Assert.Equal("added the covering index", change.GetProperty("note").GetString());
        });
    }

    [Fact]
    public async Task ASecondIdenticalRecordWritesNoSecondRow_AndAnswersTheFirstRowsIdAndState()
    {
        await WithStoreAsync(Servers(0), async (postgres, connection, ct) =>
        {
            /* Once with a key and once with kind none, whose NULL key the constraint treats as a value. */
            foreach (var (kind, key) in new[] { ("query", (string?)"0x1234ABCD"), ("none", (string?)null) })
            {
                var first = Parse(await RecordAsync(postgres, ct, kind: kind, key: key)).GetProperty("applied_change");
                var second = Parse(await RecordAsync(postgres, ct, kind: kind, key: key));
                Assert.Equal("unchanged", second.GetProperty("status").GetString());
                Assert.Equal(first.GetProperty("applied_change_id").GetInt64(), second.GetProperty("applied_change").GetProperty("applied_change_id").GetInt64());
                Assert.Equal(first.GetProperty("state").GetString(), second.GetProperty("applied_change").GetProperty("state").GetString());
            }

            Assert.Equal(2, await RowCountAsync(connection, ct));
        });
    }

    [Fact]
    public async Task ThePassChoosesTheControlsOnce_AndASecondRunDoesNotChangeThem()
    {
        await WithStoreAsync(Servers(11), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            var reads = Reads((_, _) => 0.5);

            var first = await PassAsync(postgres, applied.AddDays(1), reads, ct);
            Assert.Equal(1, first.Started);
            var chosen = await RowAsync(connection, id, ct);
            Assert.Equal(AppliedChangeRules.StateMeasuring, chosen.State);
            Assert.Equal(Enumerable.Range(1, 11).Select(i => Changed + i).ToArray(), chosen.Controls);
            Assert.NotNull(chosen.ChosenAt);

            /* A new qualifying server with the lowest id: a second choice would take it first. */
            await AddServerAsync(connection, 900, ct);
            var second = await PassAsync(postgres, applied.AddDays(2), reads, ct);
            Assert.Equal(0, second.Started);
            var after = await RowAsync(connection, id, ct);
            Assert.Equal(AppliedChangeRules.StateMeasuring, after.State);
            Assert.Equal(chosen.Controls, after.Controls);
            Assert.Equal(chosen.ChosenAt, after.ChosenAt);
        });
    }

    [Fact]
    public async Task AControlWithItsOwnAppliedRecordInsideTheWindowIsDropped_AndTheEffectIsMeasured()
    {
        await WithStoreAsync(Servers(11), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            /* Every control flat at its own size; the changed server 20% lower after the change. */
            var reads = Reads((server, hour) => server == Changed ? (hour >= applied ? 0.4 : 0.5) : 0.2 + (server - Changed) * 0.1);
            await PassAsync(postgres, applied.AddDays(1), reads, ct);

            await StoreRecordAsync(postgres, Changed + 3, applied.AddDays(2), ct);
            var pass = await PassAsync(postgres, Now, reads, ct);
            Assert.Equal(1, pass.Measured);
            var row = await RowAsync(connection, id, ct);
            Assert.Equal(AppliedChangeRules.StateMeasured, row.State);
            Assert.Equal(11, row.Controls!.Length);

            var entry = Parse(await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct))
                .GetProperty("applied_changes").EnumerateArray().Single(e => e.GetProperty("applied_change_id").GetInt64() == id);
            Assert.Equal("measured", entry.GetProperty("state").GetString());
            Assert.Equal(10, entry.GetProperty("control_count").GetInt32());
            Assert.Equal(1, entry.GetProperty("controls_dropped").GetInt32());
            Assert.Equal(-20.0, entry.GetProperty("effect_percent").GetDouble(), 6);
            Assert.Equal(-0.1, entry.GetProperty("effect_cores").GetDouble(), 6);
            Assert.False(entry.TryGetProperty("same_engine_servers", out _));
        });
    }

    [Fact]
    public async Task AChangeWindowNamingAControlDropsIt_AndAnAllServersWindowDoesNot()
    {
        await WithStoreAsync(Servers(11), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            var reads = Reads((_, _) => 0.5);
            await PassAsync(postgres, applied.AddDays(1), reads, ct);

            await ExecAsync(connection, ct,
                "INSERT INTO config.investigation_change_windows (server_ids, starts_at, ends_at, reason, declared_by) VALUES ($1, $2, $3, 'patching', 'test')",
                new[] { Changed + 5 }, applied.AddDays(2), applied.AddDays(2).AddHours(2));
            await ExecAsync(connection, ct,
                "INSERT INTO config.investigation_change_windows (server_ids, starts_at, ends_at, reason, declared_by) VALUES (NULL, $1, $2, 'fleet patching', 'test')",
                applied.AddDays(3), applied.AddDays(3).AddHours(2));
            await PassAsync(postgres, Now, reads, ct);

            var result = Parse((await RowAsync(connection, id, ct)).Result!);
            Assert.Equal("measured", result.GetProperty("state").GetString());
            Assert.Equal(10, result.GetProperty("control_count").GetInt32());
            Assert.Equal(1, result.GetProperty("controls_dropped").GetInt32());
            Assert.Equal(1, result.GetProperty("dropped_by_reason").GetProperty(AppliedChangeRules.ExcludedChangeWindow).GetInt32());
        });
    }

    [Fact]
    public async Task TooFewControls_StatesTheServersTheStoreHasAndNeeds()
    {
        /* 10 servers of one engine, one of them too idle: 8 controls qualify and 9 are needed. */
        await WithStoreAsync(Servers(9), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            var pass = await PassAsync(postgres, applied.AddDays(1), Reads((server, _) => server == Changed + 9 ? 0.05 : 0.5), ct);
            Assert.Equal(1, pass.Unmeasured);

            var row = await RowAsync(connection, id, ct);
            Assert.Equal(AppliedChangeRules.StateUnmeasured, row.State);
            Assert.Equal(8, row.Controls!.Length);

            var entry = Parse(await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct)).GetProperty("applied_changes")[0];
            Assert.Equal(AppliedChangeRules.ReasonTooFewControls, entry.GetProperty("not_measured_reason").GetString());
            Assert.Equal(10, entry.GetProperty("same_engine_servers").GetInt32());
            Assert.Equal(10, entry.GetProperty("servers_needed").GetInt32());
            Assert.Equal(8, entry.GetProperty("control_count").GetInt32());
            Assert.Equal(9, entry.GetProperty("controls_needed").GetInt32());
            Assert.Equal(JsonValueKind.Null, entry.GetProperty("effect_cores").ValueKind);
            Assert.Contains("10 servers of this engine and Azure SQL Database flag", entry.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task GetChangeWatches_ListsAppliedChangesAndClasses_CutAt8KbWithLeftOutAndAnAppliedOffsetPage()
    {
        await WithStoreAsync(Servers(0), async (postgres, connection, ct) =>
        {
            const int rows = 25;
            var ids = await RecordLongKeyRowsAsync(postgres, ct, rows);

            var json = await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct);
            Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes);
            var root = Parse(json);
            Assert.Equal(0, root.GetProperty("watch_count").GetInt32());
            var page = root.GetProperty("applied_changes").EnumerateArray().Select(e => e.GetProperty("applied_change_id").GetInt64()).ToList();
            Assert.InRange(page.Count, 1, DarlingMcpAppliedChangesSection.PageSize - 1);
            /* Newest applied_at first: the rows were recorded an hour apart going back. */
            Assert.Equal(ids.Take(page.Count), page);
            Assert.Equal(rows - page.Count, root.GetProperty("applied_changes_left_out").GetInt32());
            Assert.Equal(page.Count, root.GetProperty("applied_next_offset").GetInt32());
            Assert.Contains("applied_offset", root.GetProperty("applied_budget_note").GetString(), StringComparison.Ordinal);
            Assert.Contains("not changed by this effect", root.GetProperty("applied_note").GetString(), StringComparison.Ordinal);
            var classes = root.GetProperty("applied_classes").EnumerateArray().Single();
            Assert.Equal("index", classes.GetProperty("class").GetString());
            Assert.Equal(rows, classes.GetProperty("applied").GetInt32());
            Assert.Equal(0, classes.GetProperty("measured").GetInt32());

            int appliedBytes = 0;
            foreach (var key in new[] { "applied_changes", "applied_changes_total", "applied_offset", "applied_classes", "applied_note", "applied_changes_left_out", "applied_next_offset", "applied_budget_note" })
            {
                appliedBytes += Encoding.UTF8.GetByteCount(root.GetProperty(key).GetRawText()) + key.Length + 4;
            }

            Assert.True(appliedBytes <= DarlingMcpAppliedChangesSection.CapBytes, $"the applied keys took {appliedBytes} bytes");

            var next = Parse(await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct, applied_offset: page.Count));
            var nextPage = next.GetProperty("applied_changes").EnumerateArray().Select(e => e.GetProperty("applied_change_id").GetInt64()).ToList();
            Assert.NotEmpty(nextPage);
            Assert.Equal(ids.Skip(page.Count).Take(nextPage.Count), nextPage);
            Assert.Equal(page.Count, next.GetProperty("applied_offset").GetInt32());
        });
    }

    [Fact]
    public async Task TheWebRoute_TakesAppliedOffset_SoTheNextPagePointerIsOneItReads()
    {
        await WithStoreAsync(Servers(0), async (postgres, connection, ct) =>
        {
            var ids = await RecordLongKeyRowsAsync(postgres, ct);
            var first = Parse(await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct));
            int next = first.GetProperty("applied_next_offset").GetInt32();
            Assert.InRange(next, 1, ids.Count - 1);

            var context = new DefaultHttpContext();
            context.Request.QueryString = new QueryString($"?server={ChangedName}&applied_offset={next}");
            var web = Parse(await DarlingWebEndpoints.BuildReadDispatch()["get_change_watches"](context, postgres, null!));
            Assert.Equal(next, web.GetProperty("applied_offset").GetInt32());
            var page = AppliedIds(web);
            Assert.NotEmpty(page);
            Assert.Equal(ids.Skip(next).Take(page.Count), page);
        });
    }

    [Fact]
    public async Task ManyWatchesBesideACutAppliedPage_StayInTheBudget_TheWatchesGivingWay()
    {
        await WithStoreAsync(Servers(0), async (postgres, connection, ct) =>
        {
            /* 40 small watches fill the budget on their own, so only the applied page's bytes taken off it keep the whole reply in. */
            var start = Now.AddHours(-60);
            for (int w = 0; w < 40; w++)
            {
                await RecordWatchAsync(connection, postgres, start.AddHours(w), 5, "w" + w.ToString(CultureInfo.InvariantCulture), ct);
            }

            await RecordLongKeyRowsAsync(postgres, ct);
            var json = await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, limit: 100, cancellationToken: ct);
            Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes, $"the reply took {Encoding.UTF8.GetByteCount(json)} bytes");
            var root = Parse(json);
            Assert.True(root.GetProperty("budget_truncated").GetBoolean());
            Assert.InRange(root.GetProperty("watch_count").GetInt32(), 1, 39);
            Assert.NotEmpty(AppliedIds(root));
            Assert.True(root.GetProperty("applied_changes_left_out").GetInt32() > 0);
        });
    }

    [Fact]
    public async Task OneWatchOverTheBudgetBesideACutAppliedPage_StaysInTheBudget()
    {
        await WithStoreAsync(Servers(0), async (postgres, connection, ct) =>
        {
            await RecordWatchAsync(connection, postgres, Now.AddHours(-30), 160, "big", ct);
            await RecordLongKeyRowsAsync(postgres, ct);
            var json = await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct);
            Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes, $"the reply took {Encoding.UTF8.GetByteCount(json)} bytes");
            var root = Parse(json);
            var watch = Assert.Single(root.GetProperty("watches").EnumerateArray());
            Assert.True(watch.GetProperty("changes_left_out").GetInt32() > 0);
            Assert.NotEmpty(AppliedIds(root));
        });
    }

    [Fact]
    public async Task AMissingAppliedTable_MarksOnlyTheAppliedSectionUnavailable_AndTheWatchesAnswer()
    {
        await WithStoreAsync(Servers(0), async (postgres, connection, ct) =>
        {
            var watchId = await RecordWatchAsync(connection, postgres, Now.AddHours(-5), 3, "w", ct);
            await ExecAsync(connection, ct, "DROP TABLE config.perfcast_applied_changes");

            var root = Parse(await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct));
            Assert.Equal(watchId, Assert.Single(root.GetProperty("watches").EnumerateArray()).GetProperty("watch_id").GetGuid());
            Assert.Equal("unavailable", root.GetProperty("applied_status").GetString());
            Assert.Contains(PerfCastAppliedChangeStore.Table, root.GetProperty("applied_unavailable_reason").GetString(), StringComparison.Ordinal);
            Assert.False(root.TryGetProperty("applied_changes", out _));
        });
    }

    [Fact]
    public async Task AServerWithNoRecord_StillShowsTheStoresClassCounts()
    {
        await WithStoreAsync(Servers(1), async (postgres, connection, ct) =>
        {
            await StoreRecordAsync(postgres, Changed + 1, Now.AddHours(-2), ct);
            var root = Parse(await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct));
            Assert.Equal(0, root.GetProperty("applied_changes_total").GetInt32());
            Assert.Empty(AppliedIds(root));
            var classes = Assert.Single(root.GetProperty("applied_classes").EnumerateArray());
            Assert.Equal("index", classes.GetProperty("class").GetString());
            Assert.Equal(1, classes.GetProperty("applied").GetInt32());
        });
    }

    /// <summary>#11110: a store with no applied-change row answers an empty applied_classes, and applied_note says nothing is recorded
    /// and names the write tool that records one. The server's one watch keeps the reply from answering status empty.</summary>
    [Fact]
    public async Task AStoreWithNoAppliedRecord_AddsTheEmptyStoreSentenceToTheNote()
    {
        await WithStoreAsync(Servers(0), async (postgres, connection, ct) =>
        {
            await RecordWatchAsync(connection, postgres, Now.AddHours(-5), 3, "w", ct);
            Assert.Equal(0L, await RowCountAsync(connection, ct));

            var root = Parse(await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct));
            Assert.Single(root.GetProperty("watches").EnumerateArray());
            Assert.Equal(0, root.GetProperty("applied_changes_total").GetInt32());
            Assert.Empty(root.GetProperty("applied_classes").EnumerateArray());
            Assert.Equal(
                DarlingMcpAppliedChangesSection.Note + " No applied change is recorded on this store yet: record_perfcast_applied_change records one, a write tool served only with mcp.allowWrites or a named operator token.",
                root.GetProperty("applied_note").GetString());
        });
    }

    /// <summary>#11110: a fresh store, whose server has no watch and no applied row, answers status empty, and the message ends with the
    /// sentence that says no applied change is recorded and names the write tool that records one.</summary>
    [Fact]
    public async Task AServerWithNoWatchOnAStoreWithNoAppliedRecord_AnswersEmptyEndingWithTheEmptyStoreSentence()
    {
        await WithStoreAsync(Servers(0), async (postgres, connection, ct) =>
        {
            Assert.Equal(0L, await RowCountAsync(connection, ct));

            var root = Parse(await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct));
            Assert.Equal("empty", root.GetProperty("status").GetString());
            var message = root.GetProperty("message").GetString();
            Assert.StartsWith("No change watch is recorded for " + ChangedName + ".", message, StringComparison.Ordinal);
            Assert.EndsWith(
                ". No applied change is recorded on this store yet: record_perfcast_applied_change records one, a write tool served only with mcp.allowWrites or a named operator token.",
                message, StringComparison.Ordinal);
        });
    }

    /// <summary>#11110: once one change is recorded on the store, applied_note is the standing note alone, on the server that holds the
    /// record and on a server that holds none.</summary>
    [Fact]
    public async Task AStoreWithOneRecordedChange_AnswersTheNoteUnchanged()
    {
        await WithStoreAsync(Servers(1), async (postgres, connection, ct) =>
        {
            await StoreRecordAsync(postgres, Changed, Now.AddHours(-2), ct);

            var holder = Parse(await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct));
            Assert.Equal(1, holder.GetProperty("applied_changes_total").GetInt32());
            Assert.Single(holder.GetProperty("applied_classes").EnumerateArray());
            Assert.Equal(DarlingMcpAppliedChangesSection.Note, holder.GetProperty("applied_note").GetString());

            var other = Parse(await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, NameOf(Changed + 1), cancellationToken: ct));
            Assert.Equal(0, other.GetProperty("applied_changes_total").GetInt32());
            Assert.Single(other.GetProperty("applied_classes").EnumerateArray());
            Assert.Equal(DarlingMcpAppliedChangesSection.Note, other.GetProperty("applied_note").GetString());
        });
    }

    /// <summary>A measured row written straight to the store on the changed server, <paramref name="hoursAgo"/> hours before now, with a
    /// ceiling of <paramref name="ceiling"/> cores (null for none) and an effect that delivers <paramref name="delivered"/> of a 2-core
    /// ceiling: effect_cores = -delivered x 2.</summary>
    private static Task MeasuredRowAsync(NpgsqlConnection connection, CancellationToken ct, string changeClass, int hoursAgo, double delivered, double? ceiling = 2.0)
    {
        var at = Now.AddHours(-hoursAgo);
        string result = "{\"effect_cores\": " + (-delivered * 2.0).ToString("R", CultureInfo.InvariantCulture) + "}";
        string ceilingSql = ceiling is double c ? c.ToString("R", CultureInfo.InvariantCulture) : "NULL";
        return ExecAsync(connection, ct,
            "INSERT INTO config.perfcast_applied_changes (server_id, change_class, consumer_kind, consumer_key, applied_at, recorded_at, recorded_by, state, ceiling_cores, control_server_ids, controls_chosen_at, measured_at, result) " +
            "VALUES ($1, $2, 'none', NULL, $3, $3, 'mcp:test', 'measured', " + ceilingSql + ", '{1001}', $3, $3, $4::jsonb)",
            Changed, changeClass, at, result);
    }

    private static async Task<JsonElement> ClassAsync(NpgsqlDataSource postgres, string changeClass, CancellationToken ct)
    {
        var root = Parse(await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct));
        return root.GetProperty("applied_classes").EnumerateArray().Single(c => c.GetProperty("class").GetString() == changeClass);
    }

    /// <summary>#10536 class record: 3 measured index changes delivering 0.1, 0.12 and 0.3 of their ceilings give a median of 0.12, under
    /// 0.25 with 3 measured, so the class is far below, and the sentence states it in those numbers.</summary>
    [Fact]
    public async Task ThreeMeasuredIndexChangesAtAMedian12PercentOfTheirCeilings_AreFarBelow_WithTheSentence()
    {
        await WithStoreAsync(Servers(1), async (postgres, connection, ct) =>
        {
            await MeasuredRowAsync(connection, ct, "index", 30, 0.1);
            await MeasuredRowAsync(connection, ct, "index", 31, 0.12);
            await MeasuredRowAsync(connection, ct, "index", 32, 0.3);

            var index = await ClassAsync(postgres, "index", ct);
            Assert.Equal(3, index.GetProperty("measured").GetInt32());
            Assert.Equal(3, index.GetProperty("measured_with_ceiling").GetInt32());
            Assert.Equal(0.12, index.GetProperty("median_delivered_fraction").GetDouble());
            Assert.True(index.GetProperty("far_below").GetBoolean());
            Assert.StartsWith("index changes here deliver a median 12% of their ceiling (3 measured). That is far below",
                index.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    /// <summary>#10536 class record: 2 measured index changes, however low, are fewer than 3, so the class is not far below.</summary>
    [Fact]
    public async Task TwoMeasuredIndexChangesWithCeilings_AreNotFarBelow()
    {
        await WithStoreAsync(Servers(1), async (postgres, connection, ct) =>
        {
            await MeasuredRowAsync(connection, ct, "index", 30, 0.1);
            await MeasuredRowAsync(connection, ct, "index", 31, 0.12);

            var index = await ClassAsync(postgres, "index", ct);
            Assert.Equal(2, index.GetProperty("measured_with_ceiling").GetInt32());
            Assert.Equal(0.11, index.GetProperty("median_delivered_fraction").GetDouble());
            Assert.False(index.GetProperty("far_below").GetBoolean());
            Assert.StartsWith("index changes here deliver a median 11% of their ceiling (2 measured). Far below needs at least 3",
                index.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    /// <summary>#10536 class record: a measured row with no ceiling is counted in measured and not in measured_with_ceiling, so 2 rows with
    /// a ceiling and 1 without are not far below.</summary>
    [Fact]
    public async Task AMeasuredRowWithNoCeiling_IsCountedMeasured_ButNotWithACeiling()
    {
        await WithStoreAsync(Servers(1), async (postgres, connection, ct) =>
        {
            await MeasuredRowAsync(connection, ct, "index", 30, 0.1);
            await MeasuredRowAsync(connection, ct, "index", 31, 0.12);
            await MeasuredRowAsync(connection, ct, "index", 32, 0.05, ceiling: null);

            var index = await ClassAsync(postgres, "index", ct);
            Assert.Equal(3, index.GetProperty("measured").GetInt32());
            Assert.Equal(2, index.GetProperty("measured_with_ceiling").GetInt32());
            Assert.Equal(0.11, index.GetProperty("median_delivered_fraction").GetDouble());
            Assert.False(index.GetProperty("far_below").GetBoolean());
        });
    }

    /// <summary>#10536 class record: 3 measured index changes at a median of 0.3 of their ceilings are at or above 0.25, so not far
    /// below.</summary>
    [Fact]
    public async Task ThreeMeasuredAtAMedian30Percent_AreNotFarBelow()
    {
        await WithStoreAsync(Servers(1), async (postgres, connection, ct) =>
        {
            await MeasuredRowAsync(connection, ct, "index", 30, 0.2);
            await MeasuredRowAsync(connection, ct, "index", 31, 0.3);
            await MeasuredRowAsync(connection, ct, "index", 32, 0.4);

            var index = await ClassAsync(postgres, "index", ct);
            Assert.Equal(3, index.GetProperty("measured_with_ceiling").GetInt32());
            Assert.Equal(0.3, index.GetProperty("median_delivered_fraction").GetDouble());
            Assert.False(index.GetProperty("far_below").GetBoolean());
            Assert.StartsWith("index changes here deliver a median 30% of their ceiling (3 measured). That is not far below",
                index.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    /// <summary>#10536 class record: the other class is counted with its median but never far below, however low its 3 rows deliver.</summary>
    [Fact]
    public async Task TheOtherClassWithThreeLowRows_IsCountedButNeverFarBelow()
    {
        await WithStoreAsync(Servers(1), async (postgres, connection, ct) =>
        {
            await MeasuredRowAsync(connection, ct, "other", 30, 0.01);
            await MeasuredRowAsync(connection, ct, "other", 31, 0.02);
            await MeasuredRowAsync(connection, ct, "other", 32, 0.03);

            var other = await ClassAsync(postgres, "other", ct);
            Assert.Equal(3, other.GetProperty("measured_with_ceiling").GetInt32());
            Assert.Equal(0.02, other.GetProperty("median_delivered_fraction").GetDouble());
            Assert.False(other.GetProperty("far_below").GetBoolean());
            Assert.EndsWith("The other class is counted but never judged far below.", other.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    /// <summary>#10536 class record: measured_with_ceiling counts exactly the rows the median reads. A measured row with a ceiling of 0 has
    /// no delivered fraction, so two rows at 0.10 and one with a ceiling of 0 are 2 with a ceiling and not far below.</summary>
    [Fact]
    public async Task ThreeMeasuredRows_OneWithACeilingOfZero_AreTwoWithACeiling_AndNotFarBelow()
    {
        await WithStoreAsync(Servers(1), async (postgres, connection, ct) =>
        {
            await MeasuredRowAsync(connection, ct, "index", 30, 0.1);
            await MeasuredRowAsync(connection, ct, "index", 31, 0.1);
            await MeasuredRowAsync(connection, ct, "index", 32, 0.1, ceiling: 0.0);

            var index = await ClassAsync(postgres, "index", ct);
            Assert.Equal(3, index.GetProperty("measured").GetInt32());
            Assert.Equal(2, index.GetProperty("measured_with_ceiling").GetInt32());
            Assert.Equal(0.1, index.GetProperty("median_delivered_fraction").GetDouble());
            Assert.False(index.GetProperty("far_below").GetBoolean());
            Assert.StartsWith("index changes here deliver a median 10% of their ceiling (2 measured). Far below needs at least 3",
                index.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    /// <summary>#10536 class record: far_below judges the median the reply shows. A median of 0.2496 shows as 0.25 and 25%, which is not
    /// under 0.25, so the class is not far below.</summary>
    [Fact]
    public async Task AMedianOf0_2496_Shows25Percent_AndIsNotFarBelow()
    {
        await WithStoreAsync(Servers(1), async (postgres, connection, ct) =>
        {
            await MeasuredRowAsync(connection, ct, "index", 30, 0.1);
            await MeasuredRowAsync(connection, ct, "index", 31, 0.2496);
            await MeasuredRowAsync(connection, ct, "index", 32, 0.4);

            var index = await ClassAsync(postgres, "index", ct);
            Assert.Equal(3, index.GetProperty("measured_with_ceiling").GetInt32());
            Assert.Equal(0.25, index.GetProperty("median_delivered_fraction").GetDouble());
            Assert.False(index.GetProperty("far_below").GetBoolean());
            Assert.StartsWith("index changes here deliver a median 25% of their ceiling (3 measured). That is not far below",
                index.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    /// <summary>#10536 class record: a median of 0.245 shows as 0.245 and 24.5% in the sentence, under 0.25 with 3 measured, so the class
    /// is far below.</summary>
    [Fact]
    public async Task AMedianOf0_245_Shows24_5Percent_AndIsFarBelow()
    {
        await WithStoreAsync(Servers(1), async (postgres, connection, ct) =>
        {
            await MeasuredRowAsync(connection, ct, "index", 30, 0.1);
            await MeasuredRowAsync(connection, ct, "index", 31, 0.245);
            await MeasuredRowAsync(connection, ct, "index", 32, 0.4);

            var index = await ClassAsync(postgres, "index", ct);
            Assert.Equal(3, index.GetProperty("measured_with_ceiling").GetInt32());
            Assert.Equal(0.245, index.GetProperty("median_delivered_fraction").GetDouble());
            Assert.True(index.GetProperty("far_below").GetBoolean());
            Assert.StartsWith("index changes here deliver a median 24.5% of their ceiling (3 measured). That is far below",
                index.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task AStartAnotherServiceWroteFirst_IsCountedApart_AndNothingIsMeasuredOverIt()
    {
        await WithStoreAsync(Servers(11), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            const string firstResult = "{\"state\": \"measuring\", \"same_engine_servers\": 12, \"first_start\": true}";
            int[] firstSet = Enumerable.Range(2, 9).Select(i => Changed + i).ToArray();
            var flat = Reads((_, _) => 0.5);
            bool raced = false;
            var reads = new PerfCastAppliedChangeReads
            {
                /* The first start writes the row while this pass reads its hours, before this pass's own start write. */
                Hours = async (serverId, from, to, token) =>
                {
                    if (!raced)
                    {
                        raced = true;
                        Assert.True(await PerfCastAppliedChangeStore.WriteStartAsync(
                            postgres, id, AppliedChangeRules.StateMeasuring, firstSet, applied.AddDays(1), null, null, firstResult, 30, token));
                    }

                    return await flat.Hours(serverId, from, to, token);
                },
                Counts = flat.Counts,
                CeilingCores = flat.CeilingCores,
            };

            var pass = await PassAsync(postgres, applied.AddDays(1), reads, ct);
            Assert.True(raced);
            Assert.Equal(0, pass.Started);
            Assert.Equal(1, pass.StartedElsewhere);
            Assert.Equal(0, pass.StillMeasuring);
            var row = await RowAsync(connection, id, ct);
            Assert.Equal(AppliedChangeRules.StateMeasuring, row.State);
            Assert.Equal(firstSet, row.Controls);
            Assert.True(Parse(row.Result!).GetProperty("first_start").GetBoolean());
        });
    }

    [Fact]
    public async Task AControlDisabledAfterItsWindowsClosed_KeepsItsHours_AndStaysInTheSet()
    {
        await WithStoreAsync(Servers(11), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            var reads = Reads((server, hour) => server == Changed ? (hour >= applied ? 0.4 : 0.5) : 0.5);
            await PassAsync(postgres, applied.AddDays(1), reads, ct);

            await ExecAsync(connection, ct, "UPDATE servers SET is_enabled = FALSE WHERE server_id = $1", Changed + 4);
            var pass = await PassAsync(postgres, Now, reads, ct);
            Assert.Equal(1, pass.Measured);
            var result = Parse((await RowAsync(connection, id, ct)).Result!);
            Assert.Equal(11, result.GetProperty("control_count").GetInt32());
            Assert.Equal(0, result.GetProperty("controls_dropped").GetInt32());
        });
    }

    [Fact]
    public async Task ARowHeldPastTheDeadline_GoesLastNextPass_SoTheRowAfterItIsReached()
    {
        await WithStoreAsync(Servers(1), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            long slow = await StoreRecordAsync(postgres, Changed, applied, ct);
            long after = await StoreRecordAsync(postgres, Changed + 1, applied.AddHours(2), ct);
            var slowBeforeStart = AppliedChangeEffectEngine.Window(applied).BeforeStartUtc;
            var flat = Reads((_, _) => 0.5);
            var reads = new PerfCastAppliedChangeReads
            {
                /* The slow row's own hours never come back: the read is held until the pass's deadline cancels it. */
                Hours = async (serverId, from, to, token) =>
                {
                    if (serverId == Changed && from == slowBeforeStart)
                    {
                        await Task.Delay(Timeout.Infinite, token);
                    }

                    return await flat.Hours(serverId, from, to, token);
                },
                Counts = flat.Counts,
                CeilingCores = flat.CeilingCores,
            };

            var budget = TimeSpan.FromSeconds(3);
            var first = await PerfCastAppliedChangePass.RunPassAsync(postgres, Now, budget, TimeProvider.System, NullLogger.Instance, ct, reads);
            Assert.True(first.DeadlineReached);
            Assert.Equal(2, first.Deferred);
            Assert.Equal(slow, first.ResumeAfterId);
            Assert.Equal(AppliedChangeRules.StateRecorded, (await RowAsync(connection, after, ct)).State);

            var second = await PerfCastAppliedChangePass.RunPassAsync(postgres, Now, budget, TimeProvider.System, NullLogger.Instance, ct, reads, first.ResumeAfterId);
            Assert.Equal(1, second.Unmeasured);
            Assert.Equal(1, second.Deferred);
            Assert.Equal(slow, second.ResumeAfterId);
            Assert.Equal(AppliedChangeRules.StateUnmeasured, (await RowAsync(connection, after, ct)).State);
            Assert.Equal(AppliedChangeRules.StateRecorded, (await RowAsync(connection, slow, ct)).State);
        });
    }

    [Fact]
    public async Task ARecordMadeAfterAMeasurementInsideItsWindows_ReopensIt_AndOneOutsideDoesNot()
    {
        await WithStoreAsync(Servers(11), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            var reads = Reads((server, hour) => server == Changed ? (hour >= applied ? 0.4 : 0.5) : 0.5);
            await PassAsync(postgres, applied.AddDays(1), reads, ct);
            await PassAsync(postgres, Now.AddHours(-3), reads, ct);
            Assert.Equal(11, Parse((await RowAsync(connection, id, ct)).Result!).GetProperty("control_count").GetInt32());

            /* Made after the measurement, at the after window's end, which the window does not hold: the measurement stands. */
            await StoreRecordAsync(postgres, Changed + 5, AppliedChangeEffectEngine.Window(applied).AfterEndUtc, ct, recordedAt: Now.AddHours(-2));
            var outside = await PassAsync(postgres, Now.AddHours(-1), reads, ct);
            Assert.Equal(0, outside.Reopened);
            Assert.Equal(11, Parse((await RowAsync(connection, id, ct)).Result!).GetProperty("control_count").GetInt32());

            /* A control's record backdated into the after window, made after the measurement: the next pass measures the change again. */
            await StoreRecordAsync(postgres, Changed + 3, applied.AddDays(2), ct, recordedAt: Now.AddMinutes(-30));
            var again = await PassAsync(postgres, Now, reads, ct);
            Assert.Equal(1, again.Reopened);
            var row = await RowAsync(connection, id, ct);
            Assert.Equal(AppliedChangeRules.StateMeasured, row.State);
            var result = Parse(row.Result!);
            Assert.Equal(10, result.GetProperty("control_count").GetInt32());
            Assert.Equal(1, result.GetProperty("controls_dropped").GetInt32());

            /* The record is now older than the measurement: a later pass reopens nothing. */
            Assert.Equal(0, (await PassAsync(postgres, Now, reads, ct)).Reopened);
        });
    }

    [Fact]
    public async Task ASecondRecordDifferingOnlyInTheNote_AnswersUnchanged_AndSaysTheNoteWasNotStored()
    {
        await WithStoreAsync(Servers(0), async (postgres, connection, ct) =>
        {
            Assert.Equal("recorded", Parse(await RecordAsync(postgres, ct, note: "first note")).GetProperty("status").GetString());
            var second = Parse(await RecordAsync(postgres, ct, note: "second note"));
            Assert.Equal("unchanged", second.GetProperty("status").GetString());
            Assert.Equal("first note", second.GetProperty("applied_change").GetProperty("note").GetString());
            Assert.Contains("was not stored", second.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Equal("first note", await ScalarAsync<string>(connection, ct, "SELECT note FROM config.perfcast_applied_changes"));

            var same = Parse(await RecordAsync(postgres, ct, note: "first note"));
            Assert.Equal("unchanged", same.GetProperty("status").GetString());
            Assert.DoesNotContain("was not stored", same.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Equal(1, await RowCountAsync(connection, ct));
        });
    }

    [Fact]
    public void AMeasuredSentenceWithNoPercent_NamesOnlyTheShareItHas()
    {
        /* What the controls predict is 0 cores, so the effect has no percent, and a non-finite effect shows none. */
        var window = AppliedChangeEffectEngine.Window(Now.AddDays(-8));
        var noPercent = DarlingMcpAppliedChangesSection.Sentence(AppliedChangeRules.StateMeasured, null, window, 168, 10, 11, -0.1, null, -1.5, -0.2, 0.05, false);
        Assert.Contains("changed by -0.100 cores (-1.5% of the box), against 10 controls", noPercent, StringComparison.Ordinal);
        var neither = DarlingMcpAppliedChangesSection.Sentence(AppliedChangeRules.StateMeasured, null, window, 168, 10, 11, -0.1, null, null, null, null, false);
        Assert.Contains("changed by -0.100 cores, against 10 controls.", neither, StringComparison.Ordinal);
        var nonFinite = DarlingMcpAppliedChangesSection.Sentence(AppliedChangeRules.StateMeasured, null, window, 168, 10, 11, null, null, null, null, null, false);
        Assert.StartsWith("Measured against 10 controls", nonFinite, StringComparison.Ordinal);
    }

    [Fact]
    public void ANonFiniteEffectIsWrittenAsNull_NeverThrown()
    {
        var window = AppliedChangeEffectEngine.Window(Now.AddDays(-8));
        var effect = new AppliedChangeEffect(
            AppliedChangeRules.StateMeasured, null, window, 11, 11, 11, [], [], 168, 168,
            BeforeMeanCores: 0.5, AfterMeanCores: 0.4, MedianRatio: 0, EffectCores: double.NaN, EffectPercent: double.PositiveInfinity,
            EffectPercentOfBox: double.NegativeInfinity, BandLowCores: double.NaN, BandHighCores: 0.1);
        var root = Parse(JsonSerializer.Serialize(PerfCastAppliedChangePass.ResultOf(effect, null)));
        Assert.Equal(JsonValueKind.Null, root.GetProperty("effect_cores").ValueKind);
        Assert.Equal(JsonValueKind.Null, root.GetProperty("effect_percent").ValueKind);
        Assert.Equal(JsonValueKind.Null, root.GetProperty("effect_percent_of_box").ValueKind);
        Assert.Equal(JsonValueKind.Null, root.GetProperty("band_low_cores").ValueKind);
        Assert.Equal(0.1, root.GetProperty("band_high_cores").GetDouble());
    }

    private static Task<string> RemoveAsync(NpgsqlDataSource postgres, long id, CancellationToken ct, string? reason = "recorded by mistake", string server = ChangedName) =>
        DarlingMcpPerfCastAppliedTools.RemoveAsync(postgres, server, id, reason, NullLogger.Instance, ct);

    private static List<long> ReopenedIds(JsonElement root) => root.GetProperty("reopened_ids").EnumerateArray().Select(e => e.GetInt64()).ToList();

    [Fact]
    public async Task RemoveRefusedForEachRule_WritesNothing()
    {
        await WithStoreAsync(Servers(1), async (postgres, connection, ct) =>
        {
            long id = await StoreRecordAsync(postgres, Changed, Now.AddHours(-2), ct);
            foreach (var answer in new[]
            {
                await RemoveAsync(postgres, 0, ct),
                await RemoveAsync(postgres, id, ct, reason: null),
                await RemoveAsync(postgres, id, ct, reason: "  "),
                await RemoveAsync(postgres, id, ct, reason: new string('r', PerfCastAppliedChangeStore.MaxNoteLength + 1)),
                await RemoveAsync(postgres, id, ct, reason: "two\nlines"),
            })
            {
                Assert.Equal("invalid", Parse(answer).GetProperty("status").GetString());
            }

            /* The id is on the changed server, so naming the control removes nothing. */
            var other = Parse(await RemoveAsync(postgres, id, ct, server: NameOf(Changed + 1)));
            Assert.Equal("unchanged", other.GetProperty("status").GetString());

            /* A twin whose display name is the changed server's name: a write refuses the clash. */
            await ExecAsync(connection, ct,
                "INSERT INTO servers (server_id, server_name, display_name, is_enabled, created_date, modified_date) VALUES ($1, $2, $3, TRUE, $4, $4)",
                900, "applied-twin", ChangedName, DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
            var clash = await RemoveAsync(postgres, id, ct);
            Assert.DoesNotContain("\"removed\"", clash, StringComparison.Ordinal);
            Assert.Contains("matches 2 monitored servers", Parse(clash).GetProperty("message").GetString(), StringComparison.Ordinal);

            Assert.Equal(1, await RowCountAsync(connection, ct));
        });
    }

    [Fact]
    public async Task RemoveDeletesTheRow_AndAnswersIt()
    {
        await WithStoreAsync(Servers(0), async (postgres, connection, ct) =>
        {
            long kept = await StoreRecordAsync(postgres, Changed, Now.AddHours(-3), ct);
            long id = await StoreRecordAsync(postgres, Changed, Now.AddHours(-2), ct);
            var before = Parse(await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct));
            Assert.Equal(2, before.GetProperty("applied_classes").EnumerateArray().Single().GetProperty("applied").GetInt32());

            var root = Parse(await RemoveAsync(postgres, id, ct, reason: "  recorded on the wrong server  "));
            Assert.Equal("removed", root.GetProperty("status").GetString());
            Assert.Equal(ChangedName, root.GetProperty("server").GetString());
            Assert.StartsWith("mcp:", root.GetProperty("removed_by").GetString(), StringComparison.Ordinal);
            Assert.Equal("recorded on the wrong server", root.GetProperty("reason").GetString());
            var change = root.GetProperty("applied_change");
            Assert.Equal(id, change.GetProperty("applied_change_id").GetInt64());
            Assert.Equal("index", change.GetProperty("change_class").GetString());
            Assert.Equal("recorded", change.GetProperty("state").GetString());
            Assert.Equal(0, root.GetProperty("reopened").GetInt32());
            Assert.Empty(ReopenedIds(root));
            var message = root.GetProperty("message").GetString();
            Assert.StartsWith("Removed. No other record was reopened. ", message, StringComparison.Ordinal);
            Assert.Contains("get_headroom_projection is unchanged", message, StringComparison.Ordinal);
            Assert.Contains("writes a new row with a new id", message, StringComparison.Ordinal);

            Assert.Equal(kept, await ScalarAsync<long>(connection, ct, "SELECT applied_change_id FROM config.perfcast_applied_changes"));
            var after = Parse(await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct));
            Assert.Equal(1, after.GetProperty("applied_classes").EnumerateArray().Single().GetProperty("applied").GetInt32());
            Assert.Equal(new[] { kept }, AppliedIds(after));
        });
    }

    [Fact]
    public async Task RemovingAControlsMistakenRecord_ReopensTheRowThatDroppedIt_AndTheNextPassCountsTheControlAgain()
    {
        await WithStoreAsync(Servers(11), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            var reads = Reads((server, hour) => server == Changed ? (hour >= applied ? 0.4 : 0.5) : 0.2 + (server - Changed) * 0.1);
            await PassAsync(postgres, applied.AddDays(1), reads, ct);
            long mistaken = await StoreRecordAsync(postgres, Changed + 3, applied.AddDays(2), ct);
            await PassAsync(postgres, Now, reads, ct);
            var dropped = Parse((await RowAsync(connection, id, ct)).Result!);
            Assert.Equal(AppliedChangeRules.StateMeasured, dropped.GetProperty("state").GetString());
            Assert.Equal(1, dropped.GetProperty("controls_dropped").GetInt32());

            var root = Parse(await RemoveAsync(postgres, mistaken, ct, server: NameOf(Changed + 3)));
            Assert.Equal("removed", root.GetProperty("status").GetString());
            Assert.Equal(1, root.GetProperty("reopened").GetInt32());
            Assert.Equal(new[] { id }, ReopenedIds(root));
            Assert.Equal(AppliedChangeRules.StateMeasuring, (await RowAsync(connection, id, ct)).State);

            var pass = await PassAsync(postgres, Now, reads, ct);
            Assert.Equal(1, pass.Measured);
            var row = await RowAsync(connection, id, ct);
            Assert.Equal(AppliedChangeRules.StateMeasured, row.State);
            var result = Parse(row.Result!);
            Assert.Equal(11, result.GetProperty("control_count").GetInt32());
            Assert.Equal(0, result.GetProperty("controls_dropped").GetInt32());
        });
    }

    [Fact]
    public async Task RemovingTheOverlappingRecord_ReopensTheRowUnmeasuredForIt()
    {
        await WithStoreAsync(Servers(11), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            var reads = Reads((server, hour) => server == Changed ? (hour >= applied ? 0.4 : 0.5) : 0.5);
            await PassAsync(postgres, applied.AddDays(1), reads, ct);
            long overlapping = await StoreRecordAsync(postgres, Changed, applied.AddDays(2), ct);
            await PassAsync(postgres, Now, reads, ct);
            var unmeasured = await RowAsync(connection, id, ct);
            Assert.Equal(AppliedChangeRules.StateUnmeasured, unmeasured.State);
            Assert.Equal(AppliedChangeRules.ReasonOverlappingChange, Parse(unmeasured.Result!).GetProperty("not_measured_reason").GetString());

            var root = Parse(await RemoveAsync(postgres, overlapping, ct));
            Assert.Equal(new[] { id }, ReopenedIds(root));
            Assert.Equal(AppliedChangeRules.StateMeasuring, (await RowAsync(connection, id, ct)).State);

            await PassAsync(postgres, Now, reads, ct);
            var row = await RowAsync(connection, id, ct);
            Assert.Equal(AppliedChangeRules.StateMeasured, row.State);
            Assert.Equal(11, Parse(row.Result!).GetProperty("control_count").GetInt32());
        });
    }

    [Fact]
    public async Task ARowUnmeasuredAtStart_AndARowWhoseWindowsMissTheRemovedTime_AreNotReopened()
    {
        /* Unmeasured at start for too few controls: it holds its 8 controls, and its measured_at is its controls_chosen_at. */
        await WithStoreAsync(Servers(9), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            await PassAsync(postgres, applied.AddDays(1), Reads((server, _) => server == Changed + 9 ? 0.05 : 0.5), ct);
            var start = await RowAsync(connection, id, ct);
            Assert.Equal(AppliedChangeRules.StateUnmeasured, start.State);
            Assert.Equal(8, start.Controls!.Length);

            /* A row the store allows with no control set, unmeasured after its start with a reason the reopen names. It cannot return to
               measuring: the measuring CHECK needs a set. */
            long noSet = await StoreRecordAsync(postgres, Changed, applied.AddHours(3), ct);
            await ExecAsync(connection, ct,
                "UPDATE config.perfcast_applied_changes SET state = 'unmeasured', controls_chosen_at = $2, measured_at = $3, result = $4::jsonb WHERE applied_change_id = $1",
                noSet, applied.AddDays(1), Now, "{\"state\": \"unmeasured\", \"not_measured_reason\": \"too_few_controls\"}");

            /* On both rows' server, inside both rows' windows. */
            long mistaken = await StoreRecordAsync(postgres, Changed, applied.AddDays(1), ct);
            var root = Parse(await RemoveAsync(postgres, mistaken, ct));
            Assert.Equal("removed", root.GetProperty("status").GetString());
            Assert.Equal(0, root.GetProperty("reopened").GetInt32());
            Assert.Equal(AppliedChangeRules.StateUnmeasured, (await RowAsync(connection, id, ct)).State);
            Assert.Equal(AppliedChangeRules.StateUnmeasured, (await RowAsync(connection, noSet, ct)).State);
        });

        /* Measured, and a record on its server just past its after window's end, which the windows do not hold. */
        await WithStoreAsync(Servers(11), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            var reads = Reads((server, hour) => server == Changed ? (hour >= applied ? 0.4 : 0.5) : 0.5);
            await PassAsync(postgres, applied.AddDays(1), reads, ct);
            await PassAsync(postgres, Now, reads, ct);
            Assert.Equal(AppliedChangeRules.StateMeasured, (await RowAsync(connection, id, ct)).State);

            long outside = await StoreRecordAsync(postgres, Changed, AppliedChangeEffectEngine.Window(applied).AfterEndUtc, ct);
            var root = Parse(await RemoveAsync(postgres, outside, ct));
            Assert.Equal("removed", root.GetProperty("status").GetString());
            Assert.Equal(0, root.GetProperty("reopened").GetInt32());
            Assert.Equal(AppliedChangeRules.StateMeasured, (await RowAsync(connection, id, ct)).State);
        });
    }

    [Fact]
    public async Task ACandidateLeftOutAtStartForTheRemovedRecord_StaysOutOfTheSet()
    {
        await WithStoreAsync(Servers(11), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            /* Recorded before the start, inside the before window: the start leaves this control's server out. */
            long earlier = await StoreRecordAsync(postgres, Changed + 3, applied.AddDays(-1), ct);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            var reads = Reads((server, hour) => server == Changed ? (hour >= applied ? 0.4 : 0.5) : 0.5);
            await PassAsync(postgres, applied.AddDays(1), reads, ct);
            await PassAsync(postgres, Now, reads, ct);
            var measured = await RowAsync(connection, id, ct);
            Assert.Equal(AppliedChangeRules.StateMeasured, measured.State);
            Assert.DoesNotContain(Changed + 3, measured.Controls!);

            var root = Parse(await RemoveAsync(postgres, earlier, ct, server: NameOf(Changed + 3)));
            Assert.Equal("removed", root.GetProperty("status").GetString());
            Assert.Equal(0, root.GetProperty("reopened").GetInt32());
            Assert.Contains("stays out", root.GetProperty("message").GetString(), StringComparison.Ordinal);

            await PassAsync(postgres, Now, reads, ct);
            var after = await RowAsync(connection, id, ct);
            Assert.Equal(AppliedChangeRules.StateMeasured, after.State);
            Assert.Equal(measured.Controls, after.Controls);
            Assert.Equal(measured.Result, after.Result);
        });
    }

    [Fact]
    public async Task RecordingTheSameChangeAfterARemove_WritesANewRow()
    {
        await WithStoreAsync(Servers(0), async (postgres, connection, ct) =>
        {
            long first = Parse(await RecordAsync(postgres, ct)).GetProperty("applied_change").GetProperty("applied_change_id").GetInt64();
            Assert.Equal("removed", Parse(await RemoveAsync(postgres, first, ct)).GetProperty("status").GetString());

            var again = Parse(await RecordAsync(postgres, ct));
            Assert.Equal("recorded", again.GetProperty("status").GetString());
            long second = again.GetProperty("applied_change").GetProperty("applied_change_id").GetInt64();
            Assert.NotEqual(first, second);
            Assert.Equal(1, await RowCountAsync(connection, ct));
        });
    }

    [Fact]
    public async Task APassWriteOnARemovedRow_UpdatesNothing()
    {
        await WithStoreAsync(Servers(11), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            await PassAsync(postgres, applied.AddDays(1), Reads((_, _) => 0.5), ct);
            Assert.Equal(AppliedChangeRules.StateMeasuring, (await RowAsync(connection, id, ct)).State);

            Assert.Equal("removed", Parse(await RemoveAsync(postgres, id, ct)).GetProperty("status").GetString());
            Assert.False(await PerfCastAppliedChangeStore.WriteMeasureAsync(
                postgres, id, AppliedChangeRules.StateMeasured, Now, "{\"state\": \"measured\"}", applied.AddDays(-8), Now, [], 30, ct));
            Assert.False(await PerfCastAppliedChangeStore.WriteStartAsync(postgres, id, AppliedChangeRules.StateMeasuring, [Changed + 1], Now, null, null, "{}", 30, ct));
            Assert.Equal(0, await RowCountAsync(connection, ct));
        });
    }

    /// <summary>The pass's reads from <paramref name="inner"/>, with <paramref name="hook"/> run once, inside the pass's first hours read: after
    /// the pass has read the window's records and before it writes, so the test acts on the store while the pass is held there.</summary>
    private static PerfCastAppliedChangeReads HeldAtFirstHours(PerfCastAppliedChangeReads inner, Func<Task> hook)
    {
        bool ran = false;
        return new PerfCastAppliedChangeReads
        {
            Hours = async (serverId, from, to, token) =>
            {
                if (!ran)
                {
                    ran = true;
                    await hook();
                }

                return await inner.Hours(serverId, from, to, token);
            },
            Counts = inner.Counts,
            CeilingCores = inner.CeilingCores,
        };
    }

    [Fact]
    public async Task ARemoveBetweenTheMeasurementsReadAndItsWrite_LeavesTheRowMeasuring_AndTheNextPassMeasuresItWithoutTheRecord()
    {
        await WithStoreAsync(Servers(11), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            var reads = Reads((server, hour) => server == Changed ? (hour >= applied ? 0.4 : 0.5) : 0.5);
            await PassAsync(postgres, applied.AddDays(1), reads, ct);
            Assert.Equal(AppliedChangeRules.StateMeasuring, (await RowAsync(connection, id, ct)).State);
            long overlapping = await StoreRecordAsync(postgres, Changed, applied.AddDays(2), ct);

            /* The pass has read the window's records, overlapping among them, when the remove lands. The row is still measuring, so the
               remove's reopen does not name it. */
            string? removed = null;
            var held = HeldAtFirstHours(reads, async () => removed = await RemoveAsync(postgres, overlapping, ct));
            var pass = await PassAsync(postgres, Now, held, ct);
            var answer = Parse(removed!);
            Assert.Equal("removed", answer.GetProperty("status").GetString());
            Assert.Equal(0, answer.GetProperty("reopened").GetInt32());

            var row = await RowAsync(connection, id, ct);
            Assert.Equal(AppliedChangeRules.StateMeasuring, row.State);
            Assert.Equal(0, pass.Unmeasured);
            Assert.Equal(0, pass.Measured);
            Assert.Equal(1, pass.StillMeasuring);

            var next = await PassAsync(postgres, Now, reads, ct);
            Assert.Equal(1, next.Measured);
            var measured = await RowAsync(connection, id, ct);
            Assert.Equal(AppliedChangeRules.StateMeasured, measured.State);
            var result = Parse(measured.Result!);
            Assert.Equal(11, result.GetProperty("control_count").GetInt32());
            Assert.Equal(JsonValueKind.Null, result.GetProperty("not_measured_reason").ValueKind);
        });
    }

    [Fact]
    public async Task ARowStartedAndMeasuredInOnePass_IsReopenedByTheRemoveOfItsOverlappingRecord()
    {
        await WithStoreAsync(Servers(11), async (postgres, connection, ct) =>
        {
            /* The first pass to reach the row runs after its week has settled, so it starts and measures it with one time. The overlapping
               record lands after the start's read, so the start chooses the full set and the measurement in the same pass finds the overlap. */
            var applied = Now.AddDays(-8);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            long overlapping = 0;
            var reads = Reads((server, hour) => server == Changed ? (hour >= applied ? 0.4 : 0.5) : 0.5);
            await PassAsync(postgres, Now, HeldAtFirstHours(reads, async () => overlapping = await StoreRecordAsync(postgres, Changed, applied.AddDays(2), ct)), ct);
            var row = await RowAsync(connection, id, ct);
            Assert.Equal(AppliedChangeRules.StateUnmeasured, row.State);
            Assert.Equal(11, row.Controls!.Length);
            Assert.Equal(AppliedChangeRules.ReasonOverlappingChange, Parse(row.Result!).GetProperty("not_measured_reason").GetString());
            Assert.True(await ScalarAsync<bool>(connection, ct,
                "SELECT measured_at = controls_chosen_at FROM config.perfcast_applied_changes WHERE applied_change_id = $1", id));

            var root = Parse(await RemoveAsync(postgres, overlapping, ct));
            Assert.Equal(new[] { id }, ReopenedIds(root));
            Assert.Equal(AppliedChangeRules.StateMeasuring, (await RowAsync(connection, id, ct)).State);
        });
    }

    [Fact]
    public async Task ALineOrParagraphSeparatorOrAFormatCharacter_IsRefusedInTheNoteAndTheReason()
    {
        await WithStoreAsync(Servers(0), async (postgres, connection, ct) =>
        {
            long id = await StoreRecordAsync(postgres, Changed, Now.AddHours(-2), ct);
            foreach (var text in new[] { "first\u2028second", "first\u2029second", "reversed \u202Etxet" })
            {
                Assert.Equal("invalid", Parse(await RecordAsync(postgres, ct, note: text)).GetProperty("status").GetString());
                Assert.Equal("invalid", Parse(await RemoveAsync(postgres, id, ct, reason: text)).GetProperty("status").GetString());
            }

            Assert.Equal(1, await RowCountAsync(connection, ct));
            Assert.Equal(id, await ScalarAsync<long>(connection, ct, "SELECT applied_change_id FROM config.perfcast_applied_changes"));
        });
    }

    [Fact]
    public async Task ARemove_ReopensOnlyRowsWhoseWindowsTheHourlyRollupStillKeeps()
    {
        await WithStoreAsync(Servers(1), async (postgres, connection, ct) =>
        {
            /* Two measured rows written straight to the store: one whose week before began 380 days ago, inside the rollup's 396 days, and
               one whose week before began 397 days ago, past them. A mistaken record sits inside each row's windows. */
            async Task<(long Row, long Mistaken)> MeasuredAsync(int daysAgo)
            {
                var applied = Now.AddDays(-daysAgo);
                long row = await StoreRecordAsync(postgres, Changed, applied, ct);
                await ExecAsync(connection, ct,
                    "UPDATE config.perfcast_applied_changes SET state = 'measured', control_server_ids = $2, controls_chosen_at = $3, measured_at = $4, result = $5::jsonb WHERE applied_change_id = $1",
                    row, new[] { Changed + 1 }, applied.AddDays(1), applied.AddDays(8), "{\"state\": \"measured\"}");
                return (row, await StoreRecordAsync(postgres, Changed, applied.AddDays(2), ct));
            }

            var kept = await MeasuredAsync(373);
            var aged = await MeasuredAsync(390);

            Assert.Equal(new[] { kept.Row }, ReopenedIds(Parse(await RemoveAsync(postgres, kept.Mistaken, ct))));
            Assert.Equal(AppliedChangeRules.StateMeasuring, (await RowAsync(connection, kept.Row, ct)).State);

            var root = Parse(await RemoveAsync(postgres, aged.Mistaken, ct));
            Assert.Equal("removed", root.GetProperty("status").GetString());
            Assert.Equal(0, root.GetProperty("reopened").GetInt32());
            Assert.Equal(AppliedChangeRules.StateMeasured, (await RowAsync(connection, aged.Row, ct)).State);
        });
    }

    /// <summary>#11179: a remove leaves a row whose week before is older than server_properties' fleet retention as it is, when that
    /// retention is shorter than the hourly rollup's 396 days: the pass would read no CPU count for those hours.</summary>
    [Fact]
    public async Task ARemove_ReopensOnlyRowsWhoseWindowsServerPropertiesStillKeeps_WhenItsRetentionIsShorterThanTheRollups()
    {
        await WithStoreAsync(Servers(1), async (postgres, connection, ct) =>
        {
            await ExecAsync(connection, ct, "DELETE FROM config.config_collector_schedules WHERE server_id IS NULL AND lower(collector_name) = 'server_properties'");
            await ExecAsync(connection, ct,
                "INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes, retention_days, enabled) VALUES (NULL, 'server_properties', 0, 100, TRUE)");

            /* Two measured rows: one whose week before began 57 days ago, inside the 100 days, and one whose week before began 117 days
               ago, inside the rollup's 396 days and past the 100. A mistaken record sits inside each row's windows. */
            async Task<(long Row, long Mistaken)> MeasuredAsync(int daysAgo)
            {
                var applied = Now.AddDays(-daysAgo);
                long row = await StoreRecordAsync(postgres, Changed, applied, ct);
                await ExecAsync(connection, ct,
                    "UPDATE config.perfcast_applied_changes SET state = 'measured', control_server_ids = $2, controls_chosen_at = $3, measured_at = $4, result = $5::jsonb WHERE applied_change_id = $1",
                    row, new[] { Changed + 1 }, applied.AddDays(1), applied.AddDays(8), "{\"state\": \"measured\"}");
                return (row, await StoreRecordAsync(postgres, Changed, applied.AddDays(2), ct));
            }

            var kept = await MeasuredAsync(50);
            var aged = await MeasuredAsync(110);

            Assert.Equal(new[] { kept.Row }, ReopenedIds(Parse(await RemoveAsync(postgres, kept.Mistaken, ct))));
            Assert.Equal(AppliedChangeRules.StateMeasuring, (await RowAsync(connection, kept.Row, ct)).State);

            var root = Parse(await RemoveAsync(postgres, aged.Mistaken, ct));
            Assert.Equal("removed", root.GetProperty("status").GetString());
            Assert.Equal(0, root.GetProperty("reopened").GetInt32());
            Assert.Equal(AppliedChangeRules.StateMeasured, (await RowAsync(connection, aged.Row, ct)).State);
        });
    }

    private static JsonElement AppliedEntryOf(JsonElement root, long id) =>
        Assert.Single(root.GetProperty("applied_changes").EnumerateArray(), e => e.GetProperty("applied_change_id").GetInt64() == id);

    /// <summary>#11179: a measured row a remove reopens answers in get_change_watches as a first-time measuring row does, its whole set in
    /// control_count, 0 dropped and no paired hours, not its last measurement's counts.</summary>
    [Fact]
    public async Task AReopenedRow_AnswersAsAFirstTimeMeasuringRow_NotWithItsLastMeasurementsCounts()
    {
        await WithStoreAsync(Servers(11), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            var reads = Reads((server, hour) => server == Changed ? (hour >= applied ? 0.4 : 0.5) : 0.2 + (server - Changed) * 0.1);
            await PassAsync(postgres, applied.AddDays(1), reads, ct);
            var first = AppliedEntryOf(Parse(await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct)), id);
            Assert.Equal(AppliedChangeRules.StateMeasuring, first.GetProperty("state").GetString());
            Assert.Equal(11, first.GetProperty("control_count").GetInt32());
            Assert.Equal(0, first.GetProperty("controls_dropped").GetInt32());
            Assert.Equal(JsonValueKind.Null, first.GetProperty("paired_hours").ValueKind);

            long mistaken = await StoreRecordAsync(postgres, Changed + 3, applied.AddDays(2), ct);
            await PassAsync(postgres, Now, reads, ct);
            var measured = AppliedEntryOf(Parse(await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct)), id);
            Assert.Equal(AppliedChangeRules.StateMeasured, measured.GetProperty("state").GetString());
            Assert.Equal(10, measured.GetProperty("control_count").GetInt32());
            Assert.Equal(1, measured.GetProperty("controls_dropped").GetInt32());
            Assert.Equal(JsonValueKind.Number, measured.GetProperty("paired_hours").ValueKind);

            Assert.Equal(new[] { id }, ReopenedIds(Parse(await RemoveAsync(postgres, mistaken, ct, server: NameOf(Changed + 3)))));
            var reopened = AppliedEntryOf(Parse(await DarlingMcpChangeWatchTools.GetChangeWatches(postgres, ChangedName, cancellationToken: ct)), id);
            Assert.Equal(AppliedChangeRules.StateMeasuring, reopened.GetProperty("state").GetString());
            foreach (var key in new[] { "control_count", "controls_dropped", "paired_hours", "not_measured_reason", "effect_cores" })
            {
                Assert.Equal(first.GetProperty(key).ToString(), reopened.GetProperty(key).ToString());
            }
        });
    }

    /// <summary>#11179: a record's insert that holds the write lock when a measure write starts makes the write wait for its commit, so the
    /// write sees the new record in the window, writes nothing, and the row stays measuring.</summary>
    [Fact]
    public async Task AMeasureWriteThatStartsWhileARecordHoldsTheLock_WaitsForIt_AndLeavesTheRowMeasuring()
    {
        await WithStoreAsync(Servers(11), async (postgres, connection, ct) =>
        {
            var applied = Now.AddDays(-8);
            long id = await StoreRecordAsync(postgres, Changed, applied, ct);
            await PassAsync(postgres, applied.AddDays(1), Reads((_, _) => 0.5), ct);
            Assert.Equal(AppliedChangeRules.StateMeasuring, (await RowAsync(connection, id, ct)).State);

            await using var held = await postgres.OpenConnectionAsync(ct);
            await using var transaction = await held.BeginTransactionAsync(ct);
            await using (var take = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended('perfcast_applied_change_write', 10536))", held, transaction))
            {
                await take.ExecuteNonQueryAsync(ct);
            }

            await using (var insert = new NpgsqlCommand(
                "INSERT INTO config.perfcast_applied_changes (server_id, change_class, consumer_kind, applied_at, recorded_at, recorded_by) VALUES ($1, 'index', 'none', $2, $2, 'mcp:test')",
                held, transaction))
            {
                insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = Changed });
                insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = applied.AddHours(1) });
                Assert.Equal(1, await insert.ExecuteNonQueryAsync(ct));
            }

            var write = PerfCastAppliedChangeStore.WriteMeasureAsync(
                postgres, id, AppliedChangeRules.StateMeasured, Now, "{\"state\": \"measured\"}", applied.AddDays(-8), Now, [], 30, ct);
            string? waitEvent = await LockWaitAsync(connection, write, ct);

            Assert.False(write.IsCompleted, "the measure write did not wait for the record's lock");
            Assert.Equal("advisory", waitEvent);
            await transaction.CommitAsync(ct);
            Assert.False(await write);
            Assert.Equal(AppliedChangeRules.StateMeasuring, (await RowAsync(connection, id, ct)).State);
        });
    }

    /// <summary>The first lock wait the store shows in this database while <paramref name="task"/> runs, its wait_event, or null once the
    /// task completes with no wait seen. The test's own connections never wait, so a wait is the task's.</summary>
    private static async Task<string?> LockWaitAsync(NpgsqlConnection connection, Task task, CancellationToken ct)
    {
        while (!task.IsCompleted)
        {
            await using var probe = new NpgsqlCommand(
                "SELECT wait_event FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' ORDER BY wait_event LIMIT 1",
                connection);
            if (await probe.ExecuteScalarAsync(ct) is string waitEvent)
            {
                return waitEvent;
            }

            await Task.Yield();
        }

        return null;
    }

    /// <summary>#11179: two removes, each removing a record the other's reopen would update, queue on the write lock instead of
    /// deadlocking. The held transaction stands in for the first remove: it takes the lock and deletes its record, the second remove
    /// waits on the lock (not on the first's row), and once the first reopens the second's row and commits, the second runs.</summary>
    [Fact]
    public async Task TwoRemovesThatEachReopenTheOthersRow_QueueOnTheWriteLock_AndBothComplete()
    {
        await WithStoreAsync(Servers(1), async (postgres, connection, ct) =>
        {
            /* Two measured rows two hours apart on one server, each inside the other's windows, so each one's remove reopens the other. */
            async Task<long> MeasuredAsync(DateTime applied)
            {
                long row = await StoreRecordAsync(postgres, Changed, applied, ct);
                await ExecAsync(connection, ct,
                    "UPDATE config.perfcast_applied_changes SET state = 'measured', control_server_ids = $2, controls_chosen_at = $3, measured_at = $4, result = $5::jsonb WHERE applied_change_id = $1",
                    row, new[] { Changed + 1 }, applied.AddDays(1), Now.AddHours(-1), "{\"state\": \"measured\"}");
                return row;
            }

            var applied = Now.AddDays(-9);
            long first = await MeasuredAsync(applied);
            long second = await MeasuredAsync(applied.AddHours(2));

            await using var held = await postgres.OpenConnectionAsync(ct);
            await using var transaction = await held.BeginTransactionAsync(ct);
            await using (var take = new NpgsqlCommand("SELECT pg_advisory_xact_lock(hashtextextended('perfcast_applied_change_write', 10536))", held, transaction))
            {
                await take.ExecuteNonQueryAsync(ct);
            }

            await using (var delete = new NpgsqlCommand("DELETE FROM config.perfcast_applied_changes WHERE applied_change_id = $1", held, transaction))
            {
                delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = first });
                Assert.Equal(1, await delete.ExecuteNonQueryAsync(ct));
            }

            var remove = RemoveAsync(postgres, second, ct);
            string? waitEvent = await LockWaitAsync(connection, remove, ct);
            Assert.False(remove.IsCompleted, "the second remove did not wait for the first remove's lock");
            Assert.Equal("advisory", waitEvent);

            /* The first remove's reopen of the second's row, which would wait on the second's DELETE if that had run. */
            await using (var reopen = new NpgsqlCommand(
                "UPDATE config.perfcast_applied_changes SET state = 'measuring', measured_at = NULL WHERE applied_change_id = $1 AND state = 'measured'", held, transaction))
            {
                reopen.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = second });
                Assert.Equal(1, await reopen.ExecuteNonQueryAsync(ct));
            }

            await transaction.CommitAsync(ct);
            var root = Parse(await remove);
            Assert.Equal("removed", root.GetProperty("status").GetString());
            Assert.Equal(second, root.GetProperty("applied_change").GetProperty("applied_change_id").GetInt64());
            Assert.Equal(0, root.GetProperty("reopened").GetInt32());
            Assert.Equal(0, await RowCountAsync(connection, ct));
        });
    }

    /// <summary>#11179: the joiners, the soft hyphen and U+FEFF are format characters that a Persian note or an emoji sequence holds, and
    /// the note and the reason accept them. The bidi isolates and marks are refused with the overrides.</summary>
    [Fact]
    public async Task AJoinerASoftHyphenOrAByteOrderMark_IsAcceptedInTheNoteAndTheReason_AndABidiIsolateOrMarkIsRefused()
    {
        await WithStoreAsync(Servers(0), async (postgres, connection, ct) =>
        {
            long id = await StoreRecordAsync(postgres, Changed, Now.AddHours(-2), ct);
            foreach (var text in new[] { "isolated \u2066text\u2069", "marked \u200Ftext", "marked \u200Etext", "embedded \u202Atext\u202C" })
            {
                Assert.Equal("invalid", Parse(await RecordAsync(postgres, ct, note: text)).GetProperty("status").GetString());
                Assert.Equal("invalid", Parse(await RemoveAsync(postgres, id, ct, reason: text)).GetProperty("status").GetString());
            }

            Assert.Equal(1, await RowCountAsync(connection, ct));

            var accepted = new[] { "می\u200Cخواهم", "family \U0001F468\u200D\U0001F469\u200D\U0001F467", "soft\u00ADhyphen", "byte\uFEFForder mark" };
            for (int i = 0; i < accepted.Length; i++)
            {
                var root = Parse(await RecordAsync(postgres, ct, appliedAt: Now.AddHours(-3 - i).ToString("o", CultureInfo.InvariantCulture), note: accepted[i]));
                Assert.Equal("recorded", root.GetProperty("status").GetString());
                Assert.Equal(accepted[i], root.GetProperty("applied_change").GetProperty("note").GetString());
            }

            Assert.Equal("removed", Parse(await RemoveAsync(postgres, id, ct, reason: accepted[1])).GetProperty("status").GetString());
            Assert.Equal(accepted.Length, await RowCountAsync(connection, ct));
        });
    }

    /// <summary>The shipped mcp grants on the applied-change table, lifted from the managed role SQL and pointed at <paramref name="role"/>.</summary>
    private static string AppliedGrantsFor(string role)
    {
        var managed = DarlingManagedRoles.BuildProvisioningSql(
            ProvisioningTestSecrets.Admin, ProvisioningTestSecrets.Viewer, ProvisioningTestSecrets.Mcp, 15);
        var statements = System.Text.RegularExpressions.Regex.Matches(managed, @"(?m)^GRANT [^\r\n]* ON config\.perfcast_applied_changes TO mcp;")
            .Select(m => m.Value.Replace(" mcp;", " " + role + ";", StringComparison.Ordinal)).ToList();
        Assert.Equal(3, statements.Count);
        return string.Join("\n", statements);
    }

    [Fact]
    public async Task TheMcpRoleCannotUpdateAnyOtherColumn()
    {
        var role = "mcp_applied_probe_" + Guid.NewGuid().ToString("N")[..8];
        /* A login role belongs to the whole cluster, so a run that cannot clean up must not leave a published password behind. */
        var rolePassword = Convert.ToHexString(System.Security.Cryptography.RandomNumberGenerator.GetBytes(16));
        await WithStoreAsync(Servers(1), async (postgres, connection, connectionString, ct) =>
        {
            /* What the mcp role reads with: SELECT on every collect, config and public relation, then the shipped grants on the table. */
            await ExecAsync(connection, ct, $@"CREATE ROLE {role} LOGIN NOSUPERUSER PASSWORD '{rolePassword}';
GRANT USAGE ON SCHEMA config, collect, public TO {role};
GRANT SELECT ON ALL TABLES IN SCHEMA config TO {role};
GRANT SELECT ON ALL TABLES IN SCHEMA collect TO {role};
GRANT SELECT ON ALL TABLES IN SCHEMA public TO {role};");
            await ExecAsync(connection, ct, AppliedGrantsFor(role));

            /* A measured row on the changed server, and a record inside its windows on the same server, as the owner writes them. */
            var applied = Now.AddDays(-8);
            long measured = await StoreRecordAsync(postgres, Changed, applied, ct);
            await ExecAsync(connection, ct,
                "UPDATE config.perfcast_applied_changes SET state = 'measured', control_server_ids = $2, controls_chosen_at = $3, measured_at = $4, result = '{}'::jsonb WHERE applied_change_id = $1",
                measured, new[] { Changed + 1 }, applied.AddDays(1), Now.AddHours(-1));
            long mistaken = await StoreRecordAsync(postgres, Changed, applied.AddDays(2), ct);

            var roleString = new NpgsqlConnectionStringBuilder(connectionString) { Username = role, Password = rolePassword, Pooling = false }.ConnectionString;
            await using var asMcp = NpgsqlDataSource.Create(roleString);
            await using var mcpConnection = await asMcp.OpenConnectionAsync(ct);

            var columns = new List<string>();
            await using (var read = new NpgsqlCommand(
                "SELECT column_name FROM information_schema.columns WHERE table_schema = 'config' AND table_name = 'perfcast_applied_changes' AND is_identity = 'NO' ORDER BY ordinal_position", connection))
            await using (var reader = await read.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    columns.Add(reader.GetString(0));
                }
            }

            Assert.Equal(14, columns.Count);
            foreach (var column in columns.Where(c => c is not "state" and not "measured_at"))
            {
                var refused = await Assert.ThrowsAsync<PostgresException>(async () =>
                {
                    await using var update = new NpgsqlCommand($"UPDATE config.perfcast_applied_changes SET {column} = {column} WHERE applied_change_id = $1", mcpConnection);
                    update.Parameters.Add(new NpgsqlParameter { Value = measured });
                    await update.ExecuteNonQueryAsync(ct);
                });
                Assert.Equal(PostgresErrorCodes.InsufficientPrivilege, refused.SqlState);
            }

            await using (var allowed = new NpgsqlCommand(
                "UPDATE config.perfcast_applied_changes SET state = state, measured_at = measured_at WHERE applied_change_id = $1", mcpConnection))
            {
                allowed.Parameters.Add(new NpgsqlParameter { Value = measured });
                Assert.Equal(1, await allowed.ExecuteNonQueryAsync(ct));
            }

            /* The tool as the role: the delete and the reopen run on the shipped grants alone. */
            var answer = await RemoveAsync(asMcp, mistaken, ct);
            Assert.True(answer.StartsWith('{'), answer);
            var root = Parse(answer);
            Assert.Equal("removed", root.GetProperty("status").GetString());
            Assert.Equal(new[] { measured }, ReopenedIds(root));
            Assert.Equal(AppliedChangeRules.StateMeasuring, (await RowAsync(connection, measured, ct)).State);
        }, roleToDrop: role);
    }
}
