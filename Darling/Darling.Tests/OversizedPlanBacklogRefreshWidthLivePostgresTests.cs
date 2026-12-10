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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every test here mints its own scratch database through ScratchPostgres and touches nothing
   shared, so it needs no place in the live-postgres collection. */

/// <summary>
/// #10219: a sighting that records nothing new does not rewrite its row. <see cref="OversizedPlanBacklog.RecordSightingsAsync"/>
/// keeps a sighting only when no row is stored, the stored <c>last_seen_at</c> is more than
/// <see cref="OversizedPlanBacklog.SightingRefreshWidthMinutes"/> behind, the row is expired, the observed bytes differ, or a
/// database or query hash would change. Every time here is an explicit stamp set by the test, never the clock, and a row's version
/// is read from <c>ctid</c> and <c>xmin</c>, which move on every rewrite whether or not a value changed.
/// </summary>
public sealed class OversizedPlanBacklogRefreshWidthLivePostgresTests
{
    private const int ReferenceServer = 10231;
    private const int CurrentServer = 10232;
    private const string TestDatabase = "refresh_width_db";
    private const string SqlHandle = "0xRSQL";
    private const string Collector = OversizedPlanBacklog.QueryStatsCollectorName;

    private static readonly TimeSpan Width = TimeSpan.FromMinutes(OversizedPlanBacklog.SightingRefreshWidthMinutes);

    private static int Cap => OversizedPlanBacklogSweep.PendingRowsPerServerCap;

    private static int Limit => OversizedPlanBacklogSweep.MaxRowsDroppedPerServerPerTick;

    /// <summary>The statement as it wrote every re-sighting when none was filtered out: one execution a row, no change check.</summary>
    private const string UnfilteredUpsertSql = @"
INSERT INTO collect.oversized_plan_backlog AS b
(server_id, collector_name, plan_handle, sql_handle, statement_start_offset, statement_end_offset,
 database_name, query_hash, observed_bytes, first_seen_at, last_seen_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $10)
ON CONFLICT ON CONSTRAINT pk_oversized_plan_backlog DO UPDATE SET
    last_seen_at = EXCLUDED.last_seen_at,
    observed_bytes = EXCLUDED.observed_bytes,
    database_name = COALESCE(EXCLUDED.database_name, b.database_name),
    query_hash = COALESCE(EXCLUDED.query_hash, b.query_hash),
    expired_at = NULL;";

    private const string InsertRowSql = @"
INSERT INTO collect.oversized_plan_backlog
(server_id, collector_name, plan_handle, sql_handle, statement_start_offset, statement_end_offset,
 database_name, query_hash, observed_bytes, first_seen_at, last_seen_at, plan_xml, captured_at, expired_at, last_attempt_at)
VALUES ($1, 'query_stats', $2, '" + SqlHandle + @"', 0, 400, $3, $4, $5, $6, $7, $8, $9, $10, $11);";

    private const string ReadRowSql = @"
SELECT ctid::text, xmin::text, last_seen_at, first_seen_at, observed_bytes, database_name, query_hash, expired_at, captured_at, plan_xml
FROM collect.oversized_plan_backlog
WHERE server_id = $1
AND   collector_name = 'query_stats'
AND   plan_handle = $2;";

    /// <summary>
    /// The red proof. The same re-sighting, inside the refresh width and recording nothing new, written by the unfiltered upsert and
    /// by the sightings statement. The unfiltered upsert moves the row's <c>ctid</c> and <c>xmin</c> and its stamp. The statement
    /// leaves the row exactly as it was.
    /// </summary>
    [Fact]
    public async Task AReSightingInsideTheWidth_WritesNothing_WhereTheUnfilteredUpsertRewritesTheRow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);

        var now = WholeSecond(DateTime.UtcNow);
        var seen = now - TimeSpan.FromMinutes(10);
        var row = Seen("0xPLAN1", "HASH_1");

        foreach (var server in new[] { ReferenceServer, CurrentServer })
        {
            await StoreRowAsync(store.Postgres, server, new Stored("0xPLAN1") { QueryHash = "HASH_1", FirstSeen = seen, LastSeen = seen }, ct);
        }

        var referenceBefore = await VersionAsync(store.Postgres, ReferenceServer, "0xPLAN1", ct);
        var currentBefore = await VersionAsync(store.Postgres, CurrentServer, "0xPLAN1", ct);

        await UnfilteredUpsertAsync(store.Postgres, ReferenceServer, row, now, ct);
        await OversizedPlanBacklog.RecordSightingsAsync(
            store.Postgres, CurrentServer, Collector, new[] { row }, now, Cap, Limit, null, ct);

        var referenceAfter = await VersionAsync(store.Postgres, ReferenceServer, "0xPLAN1", ct);
        var currentAfter = await VersionAsync(store.Postgres, CurrentServer, "0xPLAN1", ct);

        Assert.NotEqual(referenceBefore!.Ctid, referenceAfter!.Ctid);
        Assert.NotEqual(referenceBefore.Xmin, referenceAfter.Xmin);
        Assert.Equal(now, referenceAfter.LastSeenAt);

        Assert.Equal(currentBefore, currentAfter);
        Assert.Equal(seen, currentAfter!.LastSeenAt);
    }

    /// <summary>
    /// A stored stamp more than the width behind the sighting moves, whatever the row is: a pending one, and one whose content is
    /// already captured (a plan still in cache keeps its stamp moving, or retention would purge it while it is live). A stamp exactly
    /// the width behind is not more than the width and stays. The captured row keeps its content.
    /// </summary>
    [Fact]
    public async Task AfterTheWidth_TheStampMoves_ForPendingAndCapturedRows_AndNotAtTheEdge()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);

        var now = WholeSecond(DateTime.UtcNow);
        var first = now - TimeSpan.FromDays(3);
        var edge = now - Width;
        var past = now - Width - TimeSpan.FromSeconds(1);

        await StoreRowAsync(store.Postgres, CurrentServer, new Stored("0xEDGE") { FirstSeen = first, LastSeen = edge }, ct);
        await StoreRowAsync(store.Postgres, CurrentServer, new Stored("0xPAST") { FirstSeen = first, LastSeen = past }, ct);
        await StoreRowAsync(
            store.Postgres,
            CurrentServer,
            new Stored("0xCAPT")
            {
                FirstSeen = first,
                LastSeen = past,
                CapturedAt = now - TimeSpan.FromHours(2),
                PlanXml = "<ShowPlanXML />",
                LastAttemptAt = now - TimeSpan.FromHours(2),
            },
            ct);

        var edgeBefore = await VersionAsync(store.Postgres, CurrentServer, "0xEDGE", ct);
        var pastBefore = await VersionAsync(store.Postgres, CurrentServer, "0xPAST", ct);
        var capturedBefore = await VersionAsync(store.Postgres, CurrentServer, "0xCAPT", ct);

        await OversizedPlanBacklog.RecordSightingsAsync(
            store.Postgres, CurrentServer, Collector, new[] { Seen("0xEDGE"), Seen("0xPAST"), Seen("0xCAPT") }, now, Cap, Limit, null, ct);

        Assert.Equal(edgeBefore, await VersionAsync(store.Postgres, CurrentServer, "0xEDGE", ct));

        var pastAfter = await VersionAsync(store.Postgres, CurrentServer, "0xPAST", ct);
        Assert.Equal(now, pastAfter!.LastSeenAt);
        Assert.NotEqual(pastBefore!.Xmin, pastAfter.Xmin);

        var capturedAfter = await VersionAsync(store.Postgres, CurrentServer, "0xCAPT", ct);
        Assert.Equal(now, capturedAfter!.LastSeenAt);
        Assert.NotEqual(capturedBefore!.Xmin, capturedAfter.Xmin);
        Assert.Equal(capturedBefore.CapturedAt, capturedAfter.CapturedAt);
        Assert.Equal("<ShowPlanXML />", capturedAfter.PlanXml);
        Assert.Equal(capturedBefore.FirstSeenAt, capturedAfter.FirstSeenAt);
    }

    /// <summary>
    /// Inside the width, a sighting that records something new still rewrites the row: changed observed bytes, a standing expiry
    /// (the sighting clears it, which is what keeps one transient miss from retiring a row), a NULL database filled, a NULL query
    /// hash filled. A sighting that names no database does not erase the stored one, and one that records nothing new writes nothing.
    /// A key with no stored row is inserted.
    /// </summary>
    [Fact]
    public async Task InsideTheWidth_AChangedByteCount_ASetExpiry_AFilledNull_StillRewriteTheRow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);

        var now = WholeSecond(DateTime.UtcNow);
        var seen = now - TimeSpan.FromMinutes(10);
        var first = now - TimeSpan.FromDays(1);

        await StoreRowAsync(store.Postgres, CurrentServer, new Stored("0xBYTES") { FirstSeen = first, LastSeen = seen, Bytes = 5000 }, ct);
        await StoreRowAsync(
            store.Postgres,
            CurrentServer,
            new Stored("0xEXPIRED") { FirstSeen = first, LastSeen = seen, ExpiredAt = seen, LastAttemptAt = seen },
            ct);
        await StoreRowAsync(store.Postgres, CurrentServer, new Stored("0xNODB") { FirstSeen = first, LastSeen = seen, Database = null }, ct);
        await StoreRowAsync(store.Postgres, CurrentServer, new Stored("0xNOHASH") { FirstSeen = first, LastSeen = seen, QueryHash = null }, ct);
        await StoreRowAsync(store.Postgres, CurrentServer, new Stored("0xSAME") { FirstSeen = first, LastSeen = seen, QueryHash = "H_SAME" }, ct);
        await StoreRowAsync(store.Postgres, CurrentServer, new Stored("0xKEEPDB") { FirstSeen = first, LastSeen = seen }, ct);

        var before = new Dictionary<string, RowVersion?>();
        foreach (var plan in new[] { "0xBYTES", "0xEXPIRED", "0xNODB", "0xNOHASH", "0xSAME", "0xKEEPDB" })
        {
            before[plan] = await VersionAsync(store.Postgres, CurrentServer, plan, ct);
        }

        var sightings = new List<OversizedPlanObservation>
        {
            Seen("0xBYTES", bytes: 6000),
            Seen("0xEXPIRED"),
            Seen("0xNODB"),
            Seen("0xNOHASH", "H_FILLED"),
            Seen("0xSAME", "H_SAME"),
            Seen("0xKEEPDB", database: null),
            Seen("0xBRANDNEW", "H_NEW", 7000),
        };
        await OversizedPlanBacklog.RecordSightingsAsync(store.Postgres, CurrentServer, Collector, sightings, now, Cap, Limit, null, ct);

        var bytes = await VersionAsync(store.Postgres, CurrentServer, "0xBYTES", ct);
        Assert.NotEqual(before["0xBYTES"]!.Xmin, bytes!.Xmin);
        Assert.Equal(6000L, bytes.ObservedBytes);
        Assert.Equal(now, bytes.LastSeenAt);

        var expired = await VersionAsync(store.Postgres, CurrentServer, "0xEXPIRED", ct);
        Assert.NotEqual(before["0xEXPIRED"]!.Xmin, expired!.Xmin);
        Assert.Null(expired.ExpiredAt);
        Assert.Equal(now, expired.LastSeenAt);

        var noDatabase = await VersionAsync(store.Postgres, CurrentServer, "0xNODB", ct);
        Assert.NotEqual(before["0xNODB"]!.Xmin, noDatabase!.Xmin);
        Assert.Equal(TestDatabase, noDatabase.DatabaseName);
        Assert.Equal(now, noDatabase.LastSeenAt);

        var noHash = await VersionAsync(store.Postgres, CurrentServer, "0xNOHASH", ct);
        Assert.NotEqual(before["0xNOHASH"]!.Xmin, noHash!.Xmin);
        Assert.Equal("H_FILLED", noHash.QueryHash);
        Assert.Equal(now, noHash.LastSeenAt);

        Assert.Equal(before["0xSAME"], await VersionAsync(store.Postgres, CurrentServer, "0xSAME", ct));
        Assert.Equal(before["0xKEEPDB"], await VersionAsync(store.Postgres, CurrentServer, "0xKEEPDB", ct));

        var inserted = await VersionAsync(store.Postgres, CurrentServer, "0xBRANDNEW", ct);
        Assert.NotNull(inserted);
        Assert.Equal(now, inserted!.FirstSeenAt);
        Assert.Equal(now, inserted.LastSeenAt);
    }

    /// <summary>
    /// While the gate ranks (a cycle that sees more rows than the cap), every sighting is written, because the in-statement trim
    /// simulation gives each incoming row the sighting time. The cap here is three, the table holds five waiting rows, and two of them
    /// are sighted again inside the width with nothing new: both are rewritten, and a row not sighted keeps its stamp.
    /// </summary>
    [Fact]
    public async Task WhileTheGateRanks_EverySightingIsWritten()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);

        var now = WholeSecond(DateTime.UtcNow);
        var seen = now - TimeSpan.FromMinutes(10);
        var first = now - TimeSpan.FromDays(1);

        for (var k = 1; k <= 5; k++)
        {
            await StoreRowAsync(
                store.Postgres, CurrentServer, new Stored("0xP" + k.ToString(CultureInfo.InvariantCulture)) { FirstSeen = first, LastSeen = seen }, ct);
        }

        var untouchedBefore = await VersionAsync(store.Postgres, CurrentServer, "0xP5", ct);
        var resightedBefore = await VersionAsync(store.Postgres, CurrentServer, "0xP1", ct);

        var sightings = new List<OversizedPlanObservation> { Seen("0xP1"), Seen("0xP2") };
        for (var k = 1; k <= 4; k++)
        {
            sightings.Add(Seen("0xNEW" + k.ToString(CultureInfo.InvariantCulture), bytes: 9000 + k));
        }

        await OversizedPlanBacklog.RecordSightingsAsync(store.Postgres, CurrentServer, Collector, sightings, now, 3, Limit, null, ct);

        var resighted = await VersionAsync(store.Postgres, CurrentServer, "0xP1", ct);
        Assert.NotEqual(resightedBefore!.Xmin, resighted!.Xmin);
        Assert.Equal(now, resighted.LastSeenAt);
        Assert.Equal(now, (await VersionAsync(store.Postgres, CurrentServer, "0xP2", ct))!.LastSeenAt);
        Assert.Equal(untouchedBefore, await VersionAsync(store.Postgres, CurrentServer, "0xP5", ct));
    }

    /// <summary>
    /// Two plans of one query that are both in cache are never told apart by the phase of their refreshes. One is sighted from the
    /// first cycle and one from the thirtieth, each cycle a minute apart, with the trim after every cycle: neither is ever dropped, each
    /// stamp is never more than the width behind its cycle, and each row is written once per width and not once per cycle.
    /// </summary>
    [Fact]
    public async Task TwoLivePlansOfOneQuery_NeverSupersedeEachOther_AcrossEveryRefreshPhase_AndAreWrittenOncePerWidth()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);

        var start = WholeSecond(DateTime.UtcNow) - TimeSpan.FromHours(4);
        var versionsOfEarly = new HashSet<string>();
        var versionsOfLate = new HashSet<string>();

        for (var minute = 0; minute <= 150; minute++)
        {
            var at = start + TimeSpan.FromMinutes(minute);
            var sightings = new List<OversizedPlanObservation> { Seen("0xEARLY", "H_ONE", 4000) };
            if (minute >= 30)
            {
                sightings.Add(Seen("0xLATE", "H_ONE", 4000));
            }

            await OversizedPlanBacklog.RecordSightingsAsync(store.Postgres, CurrentServer, Collector, sightings, at, Cap, Limit, null, ct);
            await TrimAsync(store.Postgres, CurrentServer, at, ct);

            var early = await VersionAsync(store.Postgres, CurrentServer, "0xEARLY", ct);
            Assert.NotNull(early);
            Assert.True(early!.LastSeenAt >= at - Width, "0xEARLY is more than the width behind at minute " + minute.ToString(CultureInfo.InvariantCulture));
            versionsOfEarly.Add(early.Xmin);

            if (minute >= 30)
            {
                var late = await VersionAsync(store.Postgres, CurrentServer, "0xLATE", ct);
                Assert.NotNull(late);
                Assert.True(late!.LastSeenAt >= at - Width, "0xLATE is more than the width behind at minute " + minute.ToString(CultureInfo.InvariantCulture));
                versionsOfLate.Add(late.Xmin);
            }
        }

        /* Written at minutes 0, 61 and 122, and at 30 and 91 for the later one: five writes in 151 cycles of two plans. */
        Assert.Equal(3, versionsOfEarly.Count);
        Assert.Equal(2, versionsOfLate.Count);
    }

    /// <summary>
    /// A plan whose query has a sighting more than the width later is superseded, and one within the width is not. The rule compares
    /// the stored stamp with the query's newest stamp less the width, so it only drops a plan that was not sighted for longer than
    /// the width. The second pass of the trim repeats the first and drops nothing more.
    /// </summary>
    [Fact]
    public async Task APlanNotSightedForMoreThanTheWidth_IsSuperseded_AndOneWithinTheWidthIsNot()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);

        var now = WholeSecond(DateTime.UtcNow);
        var first = now - TimeSpan.FromDays(1);

        await StoreRowAsync(store.Postgres, CurrentServer, new Stored("0xNEWEST") { QueryHash = "H_Q", FirstSeen = first, LastSeen = now }, ct);
        await StoreRowAsync(
            store.Postgres, CurrentServer, new Stored("0xINSIDE") { QueryHash = "H_Q", FirstSeen = first, LastSeen = now - Width }, ct);
        await StoreRowAsync(
            store.Postgres,
            CurrentServer,
            new Stored("0xBEYOND") { QueryHash = "H_Q", FirstSeen = first, LastSeen = now - Width - TimeSpan.FromSeconds(1) },
            ct);

        await TrimAsync(store.Postgres, CurrentServer, now, ct);

        Assert.NotNull(await VersionAsync(store.Postgres, CurrentServer, "0xNEWEST", ct));
        Assert.NotNull(await VersionAsync(store.Postgres, CurrentServer, "0xINSIDE", ct));
        Assert.Null(await VersionAsync(store.Postgres, CurrentServer, "0xBEYOND", ct));
    }

    /// <summary>
    /// Retention purges on <c>last_seen_at</c> at whole days, so it trails a stamp that is up to the width old by far more than the
    /// width: a row last refreshed the width ago is kept, and a row past the horizon is deleted by the same statement.
    /// </summary>
    [Fact]
    public async Task ThePurge_KeepsEveryRowAReaderStillTreatsAsLive_AndStillDeletesPastTheHorizon()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);

        var horizon = TimeSpan.FromDays(DarlingRetention.OversizedPlanBacklogRetentionDays);
        Assert.True(Width * 2 < horizon, "the purge horizon must trail the refresh width by more than the width");

        var now = WholeSecond(DateTime.UtcNow);
        var cutoff = now - horizon;
        var first = cutoff - TimeSpan.FromDays(5);

        await StoreRowAsync(store.Postgres, CurrentServer, new Stored("0xLIVE") { FirstSeen = first, LastSeen = now - Width }, ct);
        await StoreRowAsync(store.Postgres, CurrentServer, new Stored("0xEDGELIVE") { FirstSeen = first, LastSeen = cutoff + Width }, ct);
        await StoreRowAsync(store.Postgres, CurrentServer, new Stored("0xGONE") { FirstSeen = first, LastSeen = cutoff - TimeSpan.FromHours(1) }, ct);

        await using (var purge = store.Postgres.CreateCommand(DarlingRetention.TimeSlicedDeleteSql(OversizedPlanBacklog.TableName, "last_seen_at")))
        {
            purge.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = cutoff });
            Assert.Equal(1, await purge.ExecuteNonQueryAsync(ct));
        }

        Assert.NotNull(await VersionAsync(store.Postgres, CurrentServer, "0xLIVE", ct));
        Assert.NotNull(await VersionAsync(store.Postgres, CurrentServer, "0xEDGELIVE", ct));
        Assert.Null(await VersionAsync(store.Postgres, CurrentServer, "0xGONE", ct));
    }

    /// <summary>
    /// The tool description is a constant string, so it says the width in words (<see cref="OversizedPlanBacklog.SightingRefreshWidthWords"/>)
    /// where the payload note formats the minutes. The words are held against the width here: a width that changes fails this test
    /// until the words say the new one.
    /// </summary>
    [Fact]
    public void TheWidthInWords_IsTheWidthTheConstantHolds()
    {
        Assert.Equal(TimeSpan.FromHours(1), Width);
        Assert.Equal("an hour", OversizedPlanBacklog.SightingRefreshWidthWords);
    }

    /// <summary>
    /// The tool's note states the rule the sweep applies, with the width taken from the constant: a plan is superseded only when it was
    /// last sighted more than the width before the newest sighting of its query, and a stamp can trail a plan's latest sighting by the
    /// width, so two pending plans of one query stamped minutes apart are not a supersede that failed.
    /// </summary>
    [Fact]
    public async Task TheToolNote_SaysTheWidthTheSupersedeRuleAndTheStampUse_FromTheConstant()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);

        var now = WholeSecond(DateTime.UtcNow);
        await StoreRowAsync(
            store.Postgres, CurrentServer, new Stored("0xONE") { QueryHash = "H_ONE", FirstSeen = now - TimeSpan.FromDays(1), LastSeen = now }, ct);

        var json = await DarlingMcpOversizedPlanBacklogTools.GetOversizedPlanBacklog(store.Postgres, cancellationToken: ct);
        using var document = JsonDocument.Parse(json);
        var note = document.RootElement.GetProperty("note").GetString() ?? "";

        var width = DarlingMcpOversizedPlanBacklogTools.RefreshWidthText;
        Assert.Contains("last sighted more than " + width + " before the newest sighting of their query", note, StringComparison.Ordinal);
        Assert.Contains("last_seen_at (in by_server and in the rows) can sit up to " + width + " behind the plan's latest sighting", note, StringComparison.Ordinal);
        Assert.Contains("two pending plans of one query stamped less than " + width + " apart are not a supersede that failed", note, StringComparison.Ordinal);
    }

    /// <summary>The cap the over-cap tests run at, low enough that a cycle of five sightings makes the gate rank.</summary>
    private const int LowCap = 4;

    /// <summary>The most rows a trim drops in one pass, for the test that makes the simulation's limit tests matter.</summary>
    private const int LowLimit = 2;

    /// <summary>
    /// The in-statement simulation of the trim, which runs only while the gate ranks (a cycle that sees more rows than the cap), applies
    /// the same width as <see cref="OversizedPlanBacklog.SupersedeSql"/>. Query Q holds two plans in cache (both sighted again in this
    /// cycle) and one not sighted for longer than the width. Query R holds a plan not sighted this cycle, at an age inside the width or
    /// exactly at it, and a new plan of R that ranks past the cap. A plan inside the width is not superseded by the new one, so the
    /// trim would drop only the new plan (by the cap) and the statement leaves it out. The same sightings written without the simulation,
    /// then trimmed, leave the table the statement and its trim leave: the two live plans of Q stay and the stale one goes.
    /// </summary>
    [Theory]
    [InlineData(30, 45, 20)]
    [InlineData(60, 61, 30)]
    [InlineData(59, 31, 1)]
    public async Task WhileTheGateRanks_APlanInsideTheWidthIsNotSuperseded_ByTheSimulationOrTheTrim(
        int unsightedAgeMinutes, int firstLiveAgeMinutes, int secondLiveAgeMinutes)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);

        var now = WholeSecond(DateTime.UtcNow);
        foreach (var server in new[] { ReferenceServer, CurrentServer })
        {
            await SeedOverCapAsync(
                store.Postgres,
                server,
                now,
                new Stored("0xRPLAN") { QueryHash = "H_R", LastSeen = now - TimeSpan.FromMinutes(unsightedAgeMinutes) },
                TimeSpan.FromMinutes(firstLiveAgeMinutes),
                TimeSpan.FromMinutes(secondLiveAgeMinutes),
                ct);
        }

        var sightings = OverCapSightings();
        Assert.True(sightings.Count > LowCap, "the cycle sees more rows than the cap, so the gate ranks");

        foreach (var row in sightings)
        {
            await UnfilteredUpsertAsync(store.Postgres, ReferenceServer, row, now, ct);
        }

        await OversizedPlanBacklog.RecordSightingsAsync(store.Postgres, CurrentServer, Collector, sightings, now, LowCap, LowLimit, null, ct);

        /* The gate ranked: a re-sighting inside the width that records nothing new is written only on that path. */
        Assert.Equal(now, (await VersionAsync(store.Postgres, CurrentServer, "0xQLIVE1", ct))!.LastSeenAt);
        Assert.Equal(now, (await VersionAsync(store.Postgres, CurrentServer, "0xQLIVE2", ct))!.LastSeenAt);

        /* The new plan of R ranks past the cap and its query holds no plan beyond the width, so the trim would drop it and nothing
           else depends on it: the statement leaves it out and records that it did. The statement deletes nothing. */
        Assert.NotNull(await VersionAsync(store.Postgres, CurrentServer, "0xNEWA", ct));
        Assert.NotNull(await VersionAsync(store.Postgres, CurrentServer, "0xNEWB", ct));
        Assert.Null(await VersionAsync(store.Postgres, CurrentServer, "0xRNEW", ct));
        Assert.Equal(1L, await LeftOutAsync(store.Postgres, CurrentServer, ct));
        Assert.NotNull(await VersionAsync(store.Postgres, CurrentServer, "0xQSTALE", ct));
        Assert.NotNull(await VersionAsync(store.Postgres, CurrentServer, "0xRPLAN", ct));

        foreach (var server in new[] { ReferenceServer, CurrentServer })
        {
            await TrimAtAsync(store.Postgres, server, now, LowCap, LowLimit, ct);
        }

        var kept = new[] { "0xNEWA", "0xNEWB", "0xQLIVE1", "0xQLIVE2" };
        Assert.Equal(kept, await PlansAsync(store.Postgres, ReferenceServer, ct));
        Assert.Equal(kept, await PlansAsync(store.Postgres, CurrentServer, ct));
    }

    /// <summary>
    /// The other side of the guard in the simulation: when a plan of the newest sighting's query is beyond the width, the newest
    /// sighting is the row that supersedes it, so the statement keeps the newest sighting in (even though it ranks past the cap) and the
    /// trim then supersedes the stale plan with it. The stale plan is exactly one second past the width. The table after the trim is
    /// the one the same sightings written without the simulation leave.
    /// </summary>
    [Fact]
    public async Task WhileTheGateRanks_ANewestSighting_StaysIn_WhenAPlanOfItsQueryIsBeyondTheWidth()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.OpenAsync(ct);

        var now = WholeSecond(DateTime.UtcNow);
        foreach (var server in new[] { ReferenceServer, CurrentServer })
        {
            await SeedOverCapAsync(
                store.Postgres,
                server,
                now,
                new Stored("0xRSTALE") { QueryHash = "H_R", LastSeen = now - Width - TimeSpan.FromSeconds(1) },
                TimeSpan.FromMinutes(45),
                TimeSpan.FromMinutes(20),
                ct);
        }

        var sightings = OverCapSightings();
        foreach (var row in sightings)
        {
            await UnfilteredUpsertAsync(store.Postgres, ReferenceServer, row, now, ct);
        }

        await OversizedPlanBacklog.RecordSightingsAsync(store.Postgres, CurrentServer, Collector, sightings, now, LowCap, Limit, null, ct);

        Assert.NotNull(await VersionAsync(store.Postgres, CurrentServer, "0xRNEW", ct));
        Assert.Null(await LeftOutAsync(store.Postgres, CurrentServer, ct));

        foreach (var server in new[] { ReferenceServer, CurrentServer })
        {
            await TrimAtAsync(store.Postgres, server, now, LowCap, Limit, ct);
        }

        var kept = new[] { "0xNEWA", "0xNEWB", "0xQLIVE1", "0xQLIVE2" };
        Assert.Equal(kept, await PlansAsync(store.Postgres, ReferenceServer, ct));
        Assert.Equal(kept, await PlansAsync(store.Postgres, CurrentServer, ct));
    }

    /// <summary>
    /// Query Q: a plan not sighted for longer than the width (<c>0xQSTALE</c>) and two plans in cache (<c>0xQLIVE1</c>, <c>0xQLIVE2</c>).
    /// Query R: the plan the caller gives. All never tried, first sighted a day ago.
    /// </summary>
    private static async Task SeedOverCapAsync(
        NpgsqlDataSource postgres, int server, DateTime now, Stored queryR, TimeSpan firstLiveAge, TimeSpan secondLiveAge, CancellationToken ct)
    {
        var first = now - TimeSpan.FromDays(1);
        await StoreRowAsync(postgres, server, new Stored("0xQSTALE") { QueryHash = "H_Q", FirstSeen = first, LastSeen = now - Width - TimeSpan.FromMinutes(25) }, ct);
        await StoreRowAsync(postgres, server, new Stored("0xQLIVE1") { QueryHash = "H_Q", FirstSeen = first, LastSeen = now - firstLiveAge }, ct);
        await StoreRowAsync(postgres, server, new Stored("0xQLIVE2") { QueryHash = "H_Q", FirstSeen = first, LastSeen = now - secondLiveAge }, ct);
        await StoreRowAsync(postgres, server, queryR with { FirstSeen = first }, ct);
    }

    /// <summary>
    /// The cycle's sightings: the two plans of Q again, two new plans of queries of their own, and a new plan of R. They rank in that
    /// order (the held rows first, then the new ones by size), so the plan of R is the fifth against a cap of four.
    /// </summary>
    private static List<OversizedPlanObservation> OverCapSightings() =>
    [
        Seen("0xQLIVE1", "H_Q"),
        Seen("0xQLIVE2", "H_Q"),
        Seen("0xNEWA", "H_NEWA", 9000),
        Seen("0xNEWB", "H_NEWB", 8000),
        Seen("0xRNEW", "H_R", 7000),
    ];

    /// <summary>
    /// The two statements of <see cref="OversizedPlanBacklogSweep.TrimAsync"/> in its order, at a cap and a drop limit the test names: the
    /// supersede, then the cap when the supersede stopped short of its limit.
    /// </summary>
    private static async Task TrimAtAsync(NpgsqlDataSource postgres, int server, DateTime now, int cap, int limit, CancellationToken ct)
    {
        await using var connection = await postgres.OpenConnectionAsync(ct);

        int superseded;
        await using (var supersede = new NpgsqlCommand(OversizedPlanBacklog.SupersedeSql, connection))
        {
            supersede.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = server });
            supersede.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });
            supersede.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now - OversizedPlanBacklogSweep.DroppedRowHold });
            supersede.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = limit });
            superseded = Convert.ToInt32(await supersede.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
        }

        if (superseded < limit)
        {
            await using var overCap = new NpgsqlCommand(OversizedPlanBacklog.DropOverCapSql, connection);
            overCap.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = server });
            overCap.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });
            overCap.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now - OversizedPlanBacklogSweep.DroppedRowHold });
            overCap.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = cap });
            overCap.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = limit });
            await overCap.ExecuteScalarAsync(ct);
        }
    }

    /// <summary>The plan handles of the server's waiting rows, in order.</summary>
    private static async Task<string[]> PlansAsync(NpgsqlDataSource postgres, int server, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(@"
SELECT plan_handle
FROM collect.oversized_plan_backlog
WHERE server_id = $1
AND   collector_name = 'query_stats'
ORDER BY plan_handle;");
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = server });
        await using var reader = await command.ExecuteReaderAsync(ct);
        var plans = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            plans.Add(reader.GetString(0));
        }

        return [.. plans];
    }

    /// <summary>The number the sightings recorded as left out for the query_stats collector, or null when none is recorded.</summary>
    private static async Task<long?> LeftOutAsync(NpgsqlDataSource postgres, int server, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(@"
SELECT state_value::bigint
FROM collect.collector_state
WHERE server_id = $1
AND   collector_name = '" + OversizedPlanBacklog.LeftOutStateOwner + @"'
AND   state_key = '" + Collector + @"';");
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = server });
        var value = await command.ExecuteScalarAsync(ct);
        return value is null or DBNull ? null : Convert.ToInt64(value, CultureInfo.InvariantCulture);
    }

    private static OversizedPlanObservation Seen(string planHandle, string? queryHash = null, long bytes = 5000, string? database = TestDatabase) =>
        new(planHandle, SqlHandle, 0, 400, database, queryHash, bytes);

    /// <summary>A naive-UTC stamp on a whole second, so it reads back from a <c>timestamp</c> column unchanged.</summary>
    private static DateTime WholeSecond(DateTime utc) =>
        new(utc.Year, utc.Month, utc.Day, utc.Hour, utc.Minute, utc.Second, DateTimeKind.Unspecified);

    /// <summary>One stored row: a never-tried waiting row unless a property says otherwise.</summary>
    private sealed record Stored(string PlanHandle)
    {
        public string? Database { get; init; } = TestDatabase;

        public string? QueryHash { get; init; }

        public long Bytes { get; init; } = 5000;

        public DateTime FirstSeen { get; init; }

        public DateTime LastSeen { get; init; }

        public DateTime? ExpiredAt { get; init; }

        public DateTime? CapturedAt { get; init; }

        public string? PlanXml { get; init; }

        public DateTime? LastAttemptAt { get; init; }
    }

    private sealed record RowVersion(
        string Ctid,
        string Xmin,
        DateTime LastSeenAt,
        DateTime FirstSeenAt,
        long ObservedBytes,
        string? DatabaseName,
        string? QueryHash,
        DateTime? ExpiredAt,
        DateTime? CapturedAt,
        string? PlanXml);

    private static async Task StoreRowAsync(NpgsqlDataSource postgres, int server, Stored row, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(InsertRowSql);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = server });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = row.PlanHandle });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.Database ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.QueryHash ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = row.Bytes });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = row.FirstSeen });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = row.LastSeen });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.PlanXml ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = (object?)row.CapturedAt ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = (object?)row.ExpiredAt ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = (object?)row.LastAttemptAt ?? DBNull.Value });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<RowVersion?> VersionAsync(NpgsqlDataSource postgres, int server, string planHandle, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(ReadRowSql);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = server });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = planHandle });
        await using var reader = await command.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return null;
        }

        return new RowVersion(
            reader.GetString(0),
            reader.GetString(1),
            reader.GetDateTime(2),
            reader.GetDateTime(3),
            reader.GetInt64(4),
            reader.IsDBNull(5) ? null : reader.GetString(5),
            reader.IsDBNull(6) ? null : reader.GetString(6),
            reader.IsDBNull(7) ? null : reader.GetDateTime(7),
            reader.IsDBNull(8) ? null : reader.GetDateTime(8),
            reader.IsDBNull(9) ? null : reader.GetString(9));
    }

    private static async Task UnfilteredUpsertAsync(
        NpgsqlDataSource postgres, int server, OversizedPlanObservation row, DateTime seenAt, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(UnfilteredUpsertSql);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = server });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = Collector });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = row.PlanHandle });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = row.SqlHandle });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = row.StatementStartOffset });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = row.StatementEndOffset });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.DatabaseName ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.QueryHash ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = row.ObservedBytes });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = seenAt });
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The trim of one pass at <paramref name="now"/>: the supersede and the cap, as the sweep runs them.</summary>
    private static async Task TrimAsync(NpgsqlDataSource postgres, int server, DateTime now, CancellationToken ct)
    {
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await OversizedPlanBacklogSweep.TrimAsync(connection, server, now, null, null, ct);
    }

    /// <summary>A scratch store migrated to the current rung, with the two servers the tests write for registered.</summary>
    private sealed class Store : IAsyncDisposable
    {
        private readonly ScratchPostgres _scratch;

        private Store(ScratchPostgres scratch, NpgsqlDataSource postgres)
        {
            _scratch = scratch;
            Postgres = postgres;
        }

        public NpgsqlDataSource Postgres { get; }

        public static async Task<Store> OpenAsync(CancellationToken ct)
        {
            var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
            Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
                "Set DARLING_TEST_PG to a Postgres connection string to run the live #10219 refresh width tests (each mints its own scratch database).");

            var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);

            await using (var migrate = new NpgsqlConnection(scratch.ConnectionString))
            {
                await migrate.OpenAsync(ct);
                await PgMigrations.MigrateAsync(migrate, null, ct);

                await using var registry = new NpgsqlCommand(@"
INSERT INTO collect.servers (server_id, server_name, is_enabled)
VALUES (10231, 'refresh-width-reference-server', TRUE), (10232, 'refresh-width-current-server', TRUE);", migrate);
                await registry.ExecuteNonQueryAsync(ct);
            }

            var read = new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
            {
                SearchPath = PgSchemaGenerator.SearchPath,
            }.ConnectionString;

            return new Store(scratch, NpgsqlDataSource.Create(read));
        }

        public async ValueTask DisposeAsync()
        {
            await Postgres.DisposeAsync();
            await _scratch.DisposeAsync();
        }
    }
}
