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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10533 part 2: a saved projection's ceilings come from the consumers it saved. The saved rows map to the engine's request on the UTC hours
/// of the week the save keyed them on, and a consumer's CPU is a share of its kind's whole total at that hour, not of the saved top 5.
/// </summary>
public sealed class PerfCastSavedCeilingsTests
{
    /// <summary>A Sunday, so the slot arithmetic is easy to follow.</summary>
    internal static readonly DateTime Saved = new(2026, 12, 6, 9, 0, 0, DateTimeKind.Utc);

    /// <summary>The crossing hour, in the lookahead's second week: its UTC hour of the week is the slot's, a week later.</summary>
    internal static readonly DateTime Crossing = Saved.AddHours(25 + 168);

    /// <summary>The first lookahead hour with the crossing's UTC hour of the week, where the save put that hour's consumers.</summary>
    internal static readonly DateTime Slot = Saved.AddHours(25);

    internal static PerfCastSavedProjectionDetail DetailOf(
        IEnumerable<PerfCastProjectionConsumer> consumers, double crossingPoint = 85, string detail = "{}", bool withCpuRow = true,
        double queriesMultiplier = 1.0, double? reachedAtMultiplier = null, bool withReachedOn = true)
    {
        var hours = Enumerable.Range(0, 14 * 24)
            .Select(i => Saved.AddHours(i))
            .Select(h => new PerfCastProjectionHour("cpu_p95", h, h == Crossing ? crossingPoint : 50, 0, 0, 0, 0))
            .ToList();
        var header = new PerfCastSavedProjection(1, 7, Saved, "test", new PerfCastProjectionInputs("hour_of_week_median", 28, 14, null, queriesMultiplier, 8, null, Detail: detail));
        IReadOnlyList<PerfCastProjectionHeadroom> headroom = withCpuRow ? [new PerfCastProjectionHeadroom("cpu", "percent", 60, 80, reachedAtMultiplier, null, withReachedOn ? Crossing : null)] : [];
        return new PerfCastSavedProjectionDetail(header, hours, consumers.ToList(), headroom);
    }

    internal static IEnumerable<PerfCastProjectionConsumer> CpuRows(DateTime slot) =>
    [
        new(slot, "sqlserver_cpu", 1, PerfCastConsumerReader.SqlServerCpuName, 70, 0.7),
        new(slot, "other_cpu", 1, PerfCastConsumerReader.OtherCpuName, 10, 0.1),
    ];

    private static string Json(object node) => JsonSerializer.Serialize(node, McpHelpers.JsonOptions);

    private static JsonElement Parse(object node) => JsonDocument.Parse(Json(node)).RootElement;

    [Fact]
    public void Saved_ceilings_equal_the_engine_on_the_request_the_saved_rows_give()
    {
        var detail = DetailOf(CpuRows(Slot).Concat(
        new PerfCastProjectionConsumer[]
        {
            new PerfCastProjectionConsumer(Slot, "query", 1, "0xA", 900, 0.6),
            new PerfCastProjectionConsumer(Slot, "query", 2, "0xB", 30, 0.02),
            new PerfCastProjectionConsumer(Slot, "procedure", 1, "db.dbo.p", 400, 0.8),
        }));

        var saved = DarlingMcpSavedCeilings.Of("s", detail, "sqlserver", 16);

        /* The request by hand: each kind's total at the slot is the rank 1 row's value over its share (1500 and 500), and the CPU outside the
           saved rows is one Rest sample per kind. */
        var expected = CeilingsEngine.Compute(new CeilingsRequest(
            detail.Hours.Select(h => new CeilingHour(h.HourStart, h.Point)).ToList(),
            80,
            [new CeilingSplitHour(Slot, 70, 10)],
            [
                new ConsumerHourSample(Slot, "query", "0xA", "0xA", 900),
                new ConsumerHourSample(Slot, "query", "0xB", "0xB", 30),
                new ConsumerHourSample(Slot, "query", "", "", 570, Rest: true),
                new ConsumerHourSample(Slot, "procedure", "db.dbo.p", "db.dbo.p", 400),
                new ConsumerHourSample(Slot, "procedure", "", "", 100, Rest: true),
            ],
            1.0, 14));
        Assert.Equal(CeilingsEngine.StateCeilings, expected.State);
        /* A saved projection keeps no findings: links null on every consumer, with the saved links_note. */
        Assert.Equal(
            Json(DarlingMcpHeadroomCeilings.Fitted(new DarlingMcpHeadroomCeilings.CeilingsFit(expected, null, DarlingMcpSavedCeilings.LinksNote), DarlingMcpHeadroomCeilings.SectionBytes)),
            Json(saved.Node));

        var node = Parse(saved.Node);
        Assert.Equal(Crossing, node.GetProperty("crossing_utc").GetDateTime().ToUniversalTime());
        foreach (var c in node.GetProperty("consumers").EnumerateArray())
        {
            if (c.GetProperty("crossing_utc").ValueKind != JsonValueKind.Null)
            {
                Assert.True(c.GetProperty("crossing_utc").GetDateTime().ToUniversalTime() >= Crossing, "a ceiling moved the crossing earlier");
            }
        }

        Assert.Contains("top 5", saved.Note, StringComparison.Ordinal);
    }

    /// <summary>The share is of the kind's whole total: a query saved alone at 5% of its kind lowers the crossing hour by 5%, not to zero.</summary>
    [Fact]
    public void A_consumer_is_a_share_of_its_kinds_whole_total_not_of_the_saved_top_five()
    {
        var detail = DetailOf(CpuRows(Slot).Append(new PerfCastProjectionConsumer(Slot, "query", 1, "0xSmall", 75, 0.05)));

        var node = Parse(DarlingMcpSavedCeilings.Of("s", detail, "sqlserver", 16).Node);

        var only = Assert.Single(node.GetProperty("consumers").EnumerateArray());
        Assert.Equal("0xSmall", only.GetProperty("key").GetString());
        Assert.False(only.GetProperty("clears").GetBoolean());
        Assert.Equal(Crossing, only.GetProperty("crossing_utc").GetDateTime().ToUniversalTime());
    }

    /// <summary>The save keys consumers by the UTC hour of the week, at that hour's first lookahead hour: a crossing a week later is attributed to
    /// that slot, and a consumer saved at another hour of the week is not.</summary>
    [Fact]
    public void A_crossing_is_matched_to_the_slot_of_its_utc_hour_of_the_week()
    {
        var other = Slot.AddHours(5);
        var detail = DetailOf(CpuRows(Slot).Concat(CpuRows(other)).Concat(
        new PerfCastProjectionConsumer[]
        {
            new PerfCastProjectionConsumer(Slot, "query", 1, "0xAtCrossing", 900, 0.9),
            new PerfCastProjectionConsumer(other, "query", 1, "0xFiveHoursOff", 5000, 0.99),
        }));

        var keys = Parse(DarlingMcpSavedCeilings.Of("s", detail, "sqlserver", 16).Node).GetProperty("consumers").EnumerateArray()
            .Select(c => c.GetProperty("key").GetString()).ToList();

        Assert.Equal("0xAtCrossing", Assert.Single(keys));
    }

    [Fact]
    public void No_crossing_gives_nothing_to_recommend()
    {
        var detail = DetailOf(CpuRows(Slot).Append(new PerfCastProjectionConsumer(Slot, "query", 1, "0xA", 900, 0.6)), crossingPoint: 60);

        var node = Parse(DarlingMcpSavedCeilings.Of("s", detail, "sqlserver", 16).Node);

        Assert.Equal(CeilingsEngine.StateNothingToRecommend, node.GetProperty("state").GetString());
        Assert.True(node.GetProperty("nothing_to_recommend").GetBoolean());
    }

    [Fact]
    public void A_projection_saved_without_query_or_procedure_rows_says_consumers_not_saved()
    {
        var none = Parse(DarlingMcpSavedCeilings.Of("s", DetailOf(CpuRows(Slot)), "sqlserver", 16).Node);
        Assert.Equal(DarlingMcpSavedCeilings.StateConsumersNotSaved, none.GetProperty("state").GetString());
        Assert.Equal(0, none.GetProperty("consumers").GetArrayLength());

        var failedNote = JsonSerializer.Serialize(new { consumers_note = DarlingMcpPerfCastSaveTools.ConsumersNote(["query", "procedure", "wait"]) });
        var failed = DetailOf(CpuRows(Slot).Append(new PerfCastProjectionConsumer(Slot, "database_cpu", 1, "db", 900, 0.6)), detail: failedNote);
        var node = Parse(DarlingMcpSavedCeilings.Of("s", failed, "sqlserver", 16).Node);
        Assert.Equal(DarlingMcpSavedCeilings.StateConsumersNotSaved, node.GetProperty("state").GetString());
    }

    [Fact]
    public void A_postgresql_server_is_not_collected()
    {
        var detail = DetailOf(CpuRows(Slot).Append(new PerfCastProjectionConsumer(Slot, "query", 1, "0xA", 900, 0.6)));

        var node = Parse(DarlingMcpSavedCeilings.Of("s", detail, PerformanceMonitor.Collectors.MonitoredEngineKind.Postgres, null).Node);

        Assert.Equal(DarlingMcpHeadroomCeilings.StateNotCollected, node.GetProperty("state").GetString());
    }

    /// <summary>The detail a save on the server's local clock keeps: its assumptions name local_hours.</summary>
    private static string LocalClockDetail() => JsonSerializer.Serialize(new
    {
        assumptions = new[]
        {
            new { key = "counted_hours", sentence = "An hour counts when at least 45 of its minutes were sampled." },
            new { key = "local_hours", sentence = "Hours are the server's local clock." },
        },
    });

    /// <summary>#10855 case 1: on the local clock the crossing's UTC slot can hold the consumers of the local hour beside it, so a consumer saved
    /// there that would clear the crossing on a UTC server is not shown clearing it.</summary>
    [Fact]
    public void A_crossing_on_the_local_clock_shows_no_consumer_clearing_it_from_a_utc_slot()
    {
        var rows = CpuRows(Slot).Append(new PerfCastProjectionConsumer(Slot, "query", 1, "0xNextLocalHour", 900, 0.9)).ToList();

        var utc = Parse(DarlingMcpSavedCeilings.Of("s", DetailOf(rows), "sqlserver", 16).Node);
        Assert.Equal(CeilingsEngine.StateCeilings, utc.GetProperty("state").GetString());
        Assert.True(Assert.Single(utc.GetProperty("consumers").EnumerateArray()).GetProperty("clears").GetBoolean());

        var saved = DarlingMcpSavedCeilings.Of("s", DetailOf(rows, detail: LocalClockDetail()), "sqlserver", 16);
        var node = Parse(saved.Node);
        Assert.Equal(DarlingMcpSavedCeilings.StateConsumersOnUtcHours, node.GetProperty("state").GetString());
        Assert.Equal(0, node.GetProperty("consumers").GetArrayLength());
        Assert.Contains("an hour off the crossing", node.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        Assert.Null(saved.Note);
    }

    /// <summary>#10855 case 1: with no crossing the hours and limit alone answer, so the local clock keeps nothing_to_recommend.</summary>
    [Fact]
    public void No_crossing_on_the_local_clock_keeps_nothing_to_recommend()
    {
        var detail = DetailOf(CpuRows(Slot).Append(new PerfCastProjectionConsumer(Slot, "query", 1, "0xA", 900, 0.6)), crossingPoint: 60, detail: LocalClockDetail());

        var node = Parse(DarlingMcpSavedCeilings.Of("s", detail, "sqlserver", 16).Node);

        Assert.Equal(CeilingsEngine.StateNothingToRecommend, node.GetProperty("state").GetString());
    }

    /// <summary>#10855 case 2: a what-if at 0.8x on a server already at the limit today saved hours that sit under the limit. Live judged its
    /// ceilings on the 1x hours, so the section does not answer nothing_to_recommend from the scaled hours.</summary>
    [Fact]
    public void A_what_if_on_a_server_reached_today_is_not_answered_from_its_scaled_hours()
    {
        var rows = CpuRows(Slot).Append(new PerfCastProjectionConsumer(Slot, "query", 1, "0xA", 900, 0.6)).ToList();

        var node = Parse(DarlingMcpSavedCeilings.Of("s", DetailOf(rows, crossingPoint: 70, queriesMultiplier: 0.8, reachedAtMultiplier: 1.0), "sqlserver", 16).Node);

        Assert.Equal(DarlingMcpSavedCeilings.StateHoursAtWhatIf, node.GetProperty("state").GetString());
        Assert.False(node.GetProperty("nothing_to_recommend").GetBoolean());
        Assert.Contains("0.8x", node.GetProperty("sentence").GetString(), StringComparison.Ordinal);

        /* Over 1x the hours cross, but they are still not the 1x hours live judged. */
        var over = Parse(DarlingMcpSavedCeilings.Of("s", DetailOf(rows, queriesMultiplier: 1.5, reachedAtMultiplier: 1.0), "sqlserver", 16).Node);
        Assert.Equal(DarlingMcpSavedCeilings.StateHoursAtWhatIf, over.GetProperty("state").GetString());

        /* A multiplier that shows 1.0 at two places is given in full, so it never reads as today's queries. */
        var near = Parse(DarlingMcpSavedCeilings.Of("s", DetailOf(rows, crossingPoint: 70, queriesMultiplier: 0.999, reachedAtMultiplier: 1.0), "sqlserver", 16).Node);
        Assert.Contains("applied 0.999x queries", near.GetProperty("sentence").GetString(), StringComparison.Ordinal);
    }

    /// <summary>#10855 case 2: a save at 1x already at the limit today, and a what-if whose reach is with growth, keep their ceilings.</summary>
    [Fact]
    public void A_1x_save_reached_today_and_a_what_if_reached_with_growth_keep_their_ceilings()
    {
        var rows = CpuRows(Slot).Append(new PerfCastProjectionConsumer(Slot, "query", 1, "0xA", 900, 0.6)).ToList();

        var today = Parse(DarlingMcpSavedCeilings.Of("s", DetailOf(rows, reachedAtMultiplier: 1.0), "sqlserver", 16).Node);
        Assert.Equal(CeilingsEngine.StateCeilings, today.GetProperty("state").GetString());

        var growth = Parse(DarlingMcpSavedCeilings.Of("s", DetailOf(rows, queriesMultiplier: 1.3, reachedAtMultiplier: 1.21), "sqlserver", 16).Node);
        Assert.Equal(CeilingsEngine.StateCeilings, growth.GetProperty("state").GetString());
    }

    /// <summary>The detail a save keeps of its multiplier check: passed, with the 95th percentile fit holding or not.</summary>
    private static string CheckDetail(bool p95FitHolds) => JsonSerializer.Serialize(new { multiplier_check = new { passed = true, p95_fit_holds = p95FitHolds } });

    /// <summary>#10855: over 1x on a weak 95th percentile fit the saved hours carry the larger slope's upper estimate and cross, while live
    /// judges the ceilings on the 1x hours (no crossing), so the section does not answer ceilings from the scaled hours. With the fit holding
    /// the same what-if keeps its ceilings.</summary>
    [Fact]
    public void A_what_if_over_1x_on_a_weak_p95_fit_is_not_answered_from_its_scaled_hours()
    {
        var rows = CpuRows(Slot).Append(new PerfCastProjectionConsumer(Slot, "query", 1, "0xA", 900, 0.6)).ToList();

        var weak = Parse(DarlingMcpSavedCeilings.Of("s", DetailOf(rows, detail: CheckDetail(false), queriesMultiplier: 1.5), "sqlserver", 16).Node);
        Assert.Equal(DarlingMcpSavedCeilings.StateHoursAtWhatIf, weak.GetProperty("state").GetString());
        Assert.Equal(0, weak.GetProperty("consumers").GetArrayLength());
        Assert.Contains("95th percentile fit does not hold", weak.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        Assert.Contains("applied 1.5x queries", weak.GetProperty("sentence").GetString(), StringComparison.Ordinal);

        var holds = Parse(DarlingMcpSavedCeilings.Of("s", DetailOf(rows, detail: CheckDetail(true), queriesMultiplier: 1.5, reachedAtMultiplier: 1.21), "sqlserver", 16).Node);
        Assert.Equal(CeilingsEngine.StateCeilings, holds.GetProperty("state").GetString());

        /* A multiplier that 2 places would change is given in full. */
        var full = Parse(DarlingMcpSavedCeilings.Of("s", DetailOf(rows, detail: CheckDetail(false), queriesMultiplier: 1.339), "sqlserver", 16).Node);
        Assert.Contains("applied 1.339x queries", full.GetProperty("sentence").GetString(), StringComparison.Ordinal);
    }

    /// <summary>#10855: on the local clock a crossing the engine matched no consumer to (no sqlserver_cpu row, none failed) keeps the
    /// engine's consumers_not_collected, which lists no consumer, rather than saying its consumers sit an hour off the crossing.</summary>
    [Fact]
    public void A_local_clock_crossing_with_no_consumer_matched_keeps_the_engines_answer()
    {
        var rows = new[] { new PerfCastProjectionConsumer(Slot, "query", 1, "0xA", 900, 0.6) };

        var node = Parse(DarlingMcpSavedCeilings.Of("s", DetailOf(rows, detail: LocalClockDetail()), "sqlserver", 16).Node);

        Assert.Equal(CeilingsEngine.StateConsumersNotCollected, node.GetProperty("state").GetString());
    }

    /// <summary>#10855: a local-clock crossing declined as consumers_on_utc_hours still names a read that failed at save in ceilings_note
    /// (query failed, procedure rows saved).</summary>
    [Fact]
    public void A_local_clock_decline_names_a_failed_query_read()
    {
        var detail = JsonSerializer.Serialize(new
        {
            assumptions = new[] { new { key = "local_hours", sentence = "Hours are the server's local clock." } },
            consumers_note = DarlingMcpPerfCastSaveTools.ConsumersNote(["query"]),
        });
        var rows = CpuRows(Slot).Append(new PerfCastProjectionConsumer(Slot, "procedure", 1, "db.dbo.p", 900, 0.9)).ToList();

        var saved = DarlingMcpSavedCeilings.Of("s", DetailOf(rows, detail: detail), "sqlserver", 16);

        Assert.Equal(DarlingMcpSavedCeilings.StateConsumersOnUtcHours, Parse(saved.Node).GetProperty("state").GetString());
        Assert.NotNull(saved.Note);
        Assert.Contains("read failed at save: query", saved.Note, StringComparison.Ordinal);
    }

    /// <summary>#10855: under 1x on a weak 95th percentile fit the engine moves no hour, so the saved hours are the 1x hours live judges and
    /// keep their answer, reached today or not.</summary>
    [Fact]
    public void A_what_if_under_1x_on_a_weak_p95_fit_keeps_the_answer_of_its_1x_hours()
    {
        var rows = CpuRows(Slot).Append(new PerfCastProjectionConsumer(Slot, "query", 1, "0xA", 900, 0.6)).ToList();

        var reached = Parse(DarlingMcpSavedCeilings.Of("s", DetailOf(rows, detail: CheckDetail(false), queriesMultiplier: 0.8, reachedAtMultiplier: 1.0), "sqlserver", 16).Node);
        Assert.Equal(CeilingsEngine.StateCeilings, reached.GetProperty("state").GetString());
        Assert.Equal("0xA", Assert.Single(reached.GetProperty("consumers").EnumerateArray()).GetProperty("key").GetString());

        var under = Parse(DarlingMcpSavedCeilings.Of("s", DetailOf(rows, crossingPoint: 60, detail: CheckDetail(false), queriesMultiplier: 0.8), "sqlserver", 16).Node);
        Assert.Equal(CeilingsEngine.StateNothingToRecommend, under.GetProperty("state").GetString());
    }

    /// <summary>#10855: a what-if under a reach given with no date (1.205x under a 1.21x reach) does not reach the limit, and live judges hours
    /// that do not cross, so saved hours that cross are not answered with ceilings. Past the reach, with its date, the ceilings stay.</summary>
    [Fact]
    public void A_what_if_crossing_under_a_reach_with_no_date_is_not_answered_from_its_hours()
    {
        var rows = CpuRows(Slot).Append(new PerfCastProjectionConsumer(Slot, "query", 1, "0xA", 900, 0.6)).ToList();

        var window = Parse(DarlingMcpSavedCeilings.Of("s", DetailOf(rows, detail: CheckDetail(true), queriesMultiplier: 1.205, reachedAtMultiplier: 1.21, withReachedOn: false), "sqlserver", 16).Node);
        Assert.Equal(DarlingMcpSavedCeilings.StateHoursAtWhatIf, window.GetProperty("state").GetString());
        Assert.Contains("1.21x queries with no date", window.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        Assert.Contains("applied 1.205x queries", window.GetProperty("sentence").GetString(), StringComparison.Ordinal);

        var past = Parse(DarlingMcpSavedCeilings.Of("s", DetailOf(rows, detail: CheckDetail(true), queriesMultiplier: 1.21, reachedAtMultiplier: 1.21), "sqlserver", 16).Node);
        Assert.Equal(CeilingsEngine.StateCeilings, past.GetProperty("state").GetString());
    }

    /// <summary>#10855: query and procedure reads that failed at save are named, never answered as a save that looked and found none.</summary>
    [Fact]
    public void Failed_query_and_procedure_reads_are_named_not_answered_as_none_found()
    {
        var failedNote = JsonSerializer.Serialize(new { consumers_note = DarlingMcpPerfCastSaveTools.ConsumersNote(["query", "procedure"]) });

        var saved = DarlingMcpSavedCeilings.Of("s", DetailOf(CpuRows(Slot), detail: failedNote), "sqlserver", 16);

        var node = Parse(saved.Node);
        Assert.Equal(DarlingMcpSavedCeilings.StateConsumersNotSaved, node.GetProperty("state").GetString());
        Assert.Contains("procedure and query read failed", node.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        Assert.NotNull(saved.Note);
        Assert.Contains("read failed at save", saved.Note, StringComparison.Ordinal);
        Assert.Contains("procedure", saved.Note, StringComparison.Ordinal);
    }

    /// <summary>#10855: query CPU saved but the SQL Server CPU read failed at save: the missing split is named, not "no query or procedure CPU
    /// was collected".</summary>
    [Fact]
    public void A_failed_sqlserver_cpu_read_names_the_missing_split()
    {
        var failedNote = JsonSerializer.Serialize(new { consumers_note = DarlingMcpPerfCastSaveTools.ConsumersNote(["sqlserver_cpu", "other_cpu"]) });
        var rows = new[] { new PerfCastProjectionConsumer(Slot, "query", 1, "0xA", 900, 0.6) };

        var saved = DarlingMcpSavedCeilings.Of("s", DetailOf(rows, detail: failedNote), "sqlserver", 16);

        var node = Parse(saved.Node);
        Assert.Equal(DarlingMcpSavedCeilings.StateSplitNotSaved, node.GetProperty("state").GetString());
        Assert.Contains("sqlserver_cpu read failed", node.GetProperty("sentence").GetString(), StringComparison.Ordinal);
        Assert.Contains("sqlserver_cpu", saved.Note, StringComparison.Ordinal);
    }

    [Fact]
    public void A_long_list_fits_the_section_and_counts_consumers_left_off()
    {
        var label = new string('x', 900);
        var rows = Enumerable.Range(1, 5).Select(i => new PerfCastProjectionConsumer(Slot, "query", i, label + i, 100, 0.1))
            .Concat(Enumerable.Range(1, 5).Select(i => new PerfCastProjectionConsumer(Slot, "procedure", i, label + "p" + i, 100, 0.1)));
        var detail = DetailOf(CpuRows(Slot).Concat(rows));

        var node = DarlingMcpSavedCeilings.Of("s", detail, "sqlserver", 16).Node;

        Assert.True(System.Text.Encoding.UTF8.GetByteCount(Json(node)) <= DarlingMcpHeadroomCeilings.SectionBytes, "the ceilings node is over its section budget");
        var parsed = Parse(node);
        Assert.True(parsed.GetProperty("consumers_left_off").GetInt32() > 0);
        Assert.Equal(10, parsed.GetProperty("consumers").GetArrayLength() + parsed.GetProperty("consumers_left_off").GetInt32());
    }
}

/// <summary>#10533 part 2 on a store: the saved projection's detail carries its ceilings from the saved rows, and a failed ceilings read leaves
/// the rest of the detail whole. #1776 own-store: each test mints its own scratch database through <see cref="ScratchPostgres"/>.</summary>
public sealed class PerfCastSavedCeilingsLiveTests
{
    private const string Server = "darling-perfcast-saved-ceilings";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(Server);

    private static async Task WithStoreAsync(Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the PerfCast saved ceilings live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, Server, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1')", ServerId, Server);
        }

        var bodySucceeded = false;
        try
        {
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task<long> SaveAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        var detail = PerfCastSavedCeilingsTests.DetailOf(PerfCastSavedCeilingsTests.CpuRows(PerfCastSavedCeilingsTests.Slot).Concat(
        new PerfCastProjectionConsumer[]
        {
            new PerfCastProjectionConsumer(PerfCastSavedCeilingsTests.Slot, "query", 1, "0xSavedTop", 900, 0.6),
            new PerfCastProjectionConsumer(PerfCastSavedCeilingsTests.Slot, "query", 2, "0xSavedSecond", 30, 0.02),
        }));
        return await PerfCastSavedProjectionStore.SaveAsync(
            postgres, ServerId, PerfCastSavedCeilingsTests.Saved, "test", detail.Header.Inputs, detail.Hours, detail.Consumers, detail.Headroom, 30, ct);
    }

    /// <summary>The key test: after the save, the store's query CPU changes so a live read would rank another query first, both in
    /// collect.query_stats and in a later save of the same server. The saved projection's ceilings still list the queries it saved, ranked as
    /// saved.</summary>
    [Fact]
    public Task Saved_ceilings_come_from_the_saved_rows_not_todays_query_cpu() => WithStoreAsync(async (postgres, ct) =>
    {
        var id = await SaveAsync(postgres, ct);
        /* Today's data: query 0xLive holds far more CPU than either saved query at every hour of the lookback and of the day after the save,
           the crossing's UTC hour of the week included. */
        await using (var connection = await postgres.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT extract(epoch FROM t)::bigint * 10 + 1, t + interval '30 minutes', $1, $2, 'db', '0xLive', '0x01', 900000000, 900000000, 10, 3600
FROM generate_series($3::timestamp, $4::timestamp, interval '1 hour') AS t",
                ServerId, Server, DarlingMcpTestData.Naive(PerfCastSavedCeilingsTests.Saved.AddDays(-28)), DarlingMcpTestData.Naive(PerfCastSavedCeilingsTests.Saved.AddDays(1)));
            await using var count = new NpgsqlCommand("SELECT count(*) FROM collect.query_stats WHERE server_id = $1 AND query_hash = '0xLive'", connection);
            count.Parameters.AddWithValue(ServerId);
            Assert.True(Convert.ToInt64(await count.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture) > 0, "no live query_stats rows were written");
        }

        /* A later save of the same server ranks another query far ahead at the crossing's hour of the week. The first projection's read must
           not see it either. */
        var later = PerfCastSavedCeilingsTests.DetailOf(PerfCastSavedCeilingsTests.CpuRows(PerfCastSavedCeilingsTests.Slot)
            .Append(new PerfCastProjectionConsumer(PerfCastSavedCeilingsTests.Slot, "query", 1, "0xNotSaved", 9000, 0.99)));
        await PerfCastSavedProjectionStore.SaveAsync(
            postgres, ServerId, PerfCastSavedCeilingsTests.Saved.AddHours(2), "test", later.Header.Inputs, later.Hours, later.Consumers, later.Headroom, 30, ct);

        var root = JsonDocument.Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, id, () => PerfCastSavedCeilingsTests.Saved.AddDays(1), ct)).RootElement;

        var ceilings = root.GetProperty("ceilings");
        Assert.Equal(CeilingsEngine.StateCeilings, ceilings.GetProperty("state").GetString());
        Assert.Equal("0xSavedTop,0xSavedSecond", string.Join(",", ceilings.GetProperty("consumers").EnumerateArray().Select(c => c.GetProperty("key").GetString())));
        /* The save read no findings: each query consumer's links is null, not an empty list that would say none was found. */
        foreach (var c in ceilings.GetProperty("consumers").EnumerateArray())
        {
            Assert.Equal(JsonValueKind.Null, c.GetProperty("links").ValueKind);
            Assert.Equal(JsonValueKind.Null, c.GetProperty("links_left_off").ValueKind);
        }

        Assert.Equal(DarlingMcpSavedCeilings.LinksNote, ceilings.GetProperty("links_note").GetString());
        Assert.Contains("not today's data", root.GetProperty("ceilings_note").GetString(), StringComparison.Ordinal);
        Assert.True(root.GetProperty("hours_total").GetInt32() > 0);
    });

    [Fact]
    public Task A_failed_ceilings_read_leaves_the_rest_of_the_detail() => WithStoreAsync(async (postgres, ct) =>
    {
        var id = await SaveAsync(postgres, ct);

        var root = JsonDocument.Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(
            postgres, Server, id, () => PerfCastSavedCeilingsTests.Saved.AddDays(1), ct,
            ceilingsEngineRead: _ => throw new NpgsqlException("the ceilings read failed"))).RootElement;

        Assert.Equal(DarlingMcpHeadroomCeilings.StateFailed, root.GetProperty("ceilings").GetProperty("state").GetString());
        Assert.Equal(14 * 24, root.GetProperty("hours_total").GetInt32());
        Assert.Equal(id, root.GetProperty("projection").GetProperty("projection_id").GetInt64());
        Assert.Equal(1, root.GetProperty("headroom").GetArrayLength());
    });

    [Fact]
    public Task The_list_of_projections_carries_no_ceilings() => WithStoreAsync(async (postgres, ct) =>
    {
        await SaveAsync(postgres, ct);

        var root = JsonDocument.Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, () => PerfCastSavedCeilingsTests.Saved.AddDays(1), ct)).RootElement;

        Assert.False(root.TryGetProperty("ceilings", out _));
    });
}
