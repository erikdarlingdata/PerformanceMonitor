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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4012: the deadlock reports, deadlock alerts and analysis findings' deadlock exemplars stored before #4005 are
/// rewritten in place, once, to #4005's rules, so a direct <c>SELECT</c> finds no literal and no hash over a raw graph
/// in any of the three tables.
///
/// <para>#4005 normalized what the collector stores and what every read returns; this pins the rewrite of what was
/// already stored (<see cref="PgDeadlockRemask"/>): only rows still raw change, they read back exactly as every read
/// showed them before (the identity aside, which becomes #4005's), a second pass changes nothing, and rows in
/// #4005's form, SQL Server alerts and alerts fired since are left as they are.</para>
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The live test reaches DARLING_TEST_PG only to
   CREATE and DROP its own database through ScratchPostgres, then works entirely inside it: the pass sweeps whole
   tables, so it must not meet another class's rows, and it cannot race the live collection. Leave it out; this
   comment is here so the next sweep does not "fix" it. */
public sealed class PgDeadlockRemaskTests
{
    private const int ServerId = 4012;
    private const string ServerName = "darling-pg-deadlock-remask-4012";

    /* A report as the collector stored it before #4005: the DETAIL block verbatim, tabs stripped, a PIN and a card
       number in each query, and a hash over that raw graph. */
    private const string LegacyGraph =
        "Process 3101 waits for ShareLock on transaction 5501; blocked by process 3102.\n"
        + "Process 3102 waits for ShareLock on transaction 5500; blocked by process 3101.\n"
        + "Process 3101: UPDATE accounts SET pin = '47Q1' WHERE card = 4111111111111111\n"
        + "Process 3102: UPDATE accounts SET pin = '90X4' WHERE card = 5500005555555559";

    private const string LegacyVictimStatement = "UPDATE accounts SET pin = '47Q1' WHERE card = 4111111111111111";

    /* #5675: each secret holds a character no clock id can hold, or an eleven-digit run. See
       EverySecretIsOneNoStoredClockCanContain. A four-digit PIN can match a clock reading, such as 17:47:21 with
       its colons dropped. */
    private static readonly string[] s_secrets = ["47Q1", "90X4", "4111111111111111", "5500005555555559", "Leak4012"];

    /* A store's log-hash key (#4004), fixed so the expected values are reproducible. */
    private static readonly PgLogHashKey s_key = new(Enumerable.Range(1, PgLogHashKey.KeyLength).Select(i => (byte)i).ToArray());

    /* ───────────────────────── pure ───────────────────────── */

    /// <summary>
    /// #5675: a planted secret must be one no stored clock can contain. The alert id is
    /// <c>at-yyyyMMddTHHmmss.ffffff-pid</c>: every character in it is a digit, <c>a</c>, <c>t</c>, <c>T</c>,
    /// <c>-</c> or <c>.</c>, and no run of its digits is longer than ten. A secret made only of those characters,
    /// with no eleven-digit run, can match the id by chance. So each secret must hold a character outside that
    /// set, or an eleven-digit run.
    /// </summary>
    [Fact]
    public void EverySecretIsOneNoStoredClockCanContain()
    {
        foreach (var secret in s_secrets)
        {
            var clockAlphabet = secret.All(c => char.IsDigit(c) || "atT-.".Contains(c));
            var longDigitRun = System.Text.RegularExpressions.Regex.IsMatch(secret, "[0-9]{11}");
            Assert.True(!clockAlphabet || longDigitRun, $"Secret '{secret}' can match a clock id by chance.");
        }
    }

    /// <summary>
    /// The raw-hash test on each statement: of the rows at one place, only the one whose hash is over its own graph is
    /// rewritten, and only such a row's text leaves the store.
    /// </summary>
    [Fact]
    public async Task OnlyARowWhoseHashIsOverItsOwnGraph_IsReadAndRewritten()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        var at = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddDays(-2);
        var rawHash = PgDeadlockLogParser.HashOf(LegacyGraph);
        var currentHash = new string('0', 32);   /* sorts before every raw hash at the place */
        foreach (var (pid, laterMinute) in new[] { (3101, 5), (3103, 1) })
        {
            await PlantAsync(connection, at.AddMinutes(1), at, pid, "raw " + pid, rawHash, LegacyVictimStatement, LegacyGraph, ct);
            await PlantAsync(connection, at.AddMinutes(1), at, pid, "current " + pid, currentHash, "SELECT current", "current graph", ct);
            await PlantAsync(connection, at.AddMinutes(laterMinute), at, pid, "other graph " + pid, rawHash, "SELECT other", "other graph", ct);
        }

        /* A report with no timestamp takes the statement that writes its own batch only. */
        await ExecuteAsync(connection, "UPDATE pg_deadlocks SET occurred_at = NULL WHERE victim_pid = 3103", ct);
        await PlantAlertAsync(connection, at, null, $$"""{"Incidents":[{"DedupKey":"{{rawHash}}"},{"DedupKey":"{{currentHash}}"}]}""", ct);

        async Task<List<(string Hash, string? Victim, string? Graph, bool Raw)>> ReadPageAsync(string sql, params NpgsqlParameter[] parameters)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            command.Parameters.AddRange(parameters);
            var page = new List<(string, string?, string?, bool)>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                if (reader["deadlock_hash"] is string hash)
                {
                    page.Add((hash, reader["victim_statement"] as string, reader["graph_text"] as string, (bool)reader["raw_hash"]));
                }
            }

            return page;
        }

        (string, string?, string?, bool) raw = (rawHash, LegacyVictimStatement, LegacyGraph, true);
        var reports = await ReadPageAsync(PgDeadlockRemask.ReportPageSql,
            new NpgsqlParameter { Value = DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp },
            new NpgsqlParameter { Value = DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer },
            new NpgsqlParameter { Value = 100L });
        Assert.Equal(6, reports.Count);
        Assert.Equal([raw, raw], reports.Where(r => r.Raw));
        Assert.All(reports.Where(r => !r.Raw), r => Assert.Equal((null, null), (r.Victim, r.Graph)));

        var alertReports = await ReadPageAsync(PgDeadlockRemask.AlertPageSql,
            new NpgsqlParameter { Value = ServerId },
            new NpgsqlParameter { Value = DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp },
            new NpgsqlParameter { Value = 100L });
        Assert.Equal([(currentHash, null, null, false), raw], alertReports.OrderBy(r => r.Hash, StringComparer.Ordinal));

        const string untouched = "SELECT resources, deadlock_hash, victim_statement, graph_text FROM pg_deadlocks WHERE resources NOT LIKE '%report raw%'";
        var before = await DumpAsync(connection, untouched, ct);
        var (_, _, rewritten, failed) = await PgDeadlockRemask.RemaskStoredReportsAsync(connection, null, null, ct);
        Assert.Equal((2, 0), (rewritten, failed));
        Assert.Equal(before, await DumpAsync(connection, untouched, ct));
        Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM pg_deadlocks WHERE {PgDeadlockLogParser.RawGraphHashSql("deadlock_hash", "graph_text")}", ct));
    }

    /// <summary>
    /// #4012's review: a write lands only on the row version the page read, so a row that took the same place since is
    /// not overwritten. And the findings page returns a finding by the chain in its story path, and no other finding.
    /// </summary>
    [Fact]
    public async Task AWrite_LandsOnlyOnTheVersionThePageRead_AndThePageTakesFindingsByTheirChain()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        var now = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddHours(12);
        var (legacyDrillDown, legacyStory) = LegacyFinding();
        await PlantFindingAsync(connection, 1, now.AddDays(-1), legacyDrillDown, legacyStory, ct, storyPath: "PG_LOCK_WAIT_RATE → " + PgTargetFactKeys.DeadlockRate);
        await PlantFindingAsync(connection, 2, now.AddDays(-1), legacyDrillDown, legacyStory, ct, storyPath: "PG_LOCK_WAIT_RATE");
        await PlantAlertAsync(connection, now.AddDays(-1), null, "{}", ct);

        var page = new List<string>();
        await using (var select = new NpgsqlCommand(PgDeadlockRemask.FindingPageSql, connection))
        {
            select.Parameters.AddWithValue("(0,0)");
            select.Parameters.AddWithValue("(1000,0)");
            await using var reader = await select.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                page.Add(reader.GetString(0));
            }
        }

        Assert.Equal([await ScalarTextAsync(connection, "SELECT ctid::text FROM analysis_findings WHERE finding_id = 1", ct)], page);

        foreach (var (table, sql, values) in new[]
        {
            ("config_alert_log", PgDeadlockRemask.AlertUpdateSql, 2),
            ("config_alert_log", PgDeadlockRemask.FindingAlertUpdateSql, 1),
            ("analysis_findings WHERE finding_id = 1", PgDeadlockRemask.FindingUpdateSql, 2),
        })
        {
            var ctid = await ScalarTextAsync(connection, "SELECT ctid::text FROM " + table, ct);
            var version = uint.Parse(await ScalarTextAsync(connection, "SELECT xmin::text FROM " + table, ct), CultureInfo.InvariantCulture);
            foreach (var (bound, landed) in new[] { (version - 1, 0), (version, 1) })
            {
                await using var update = new NpgsqlCommand(sql, connection);
                for (var i = 0; i < values; i++)
                {
                    update.Parameters.AddWithValue("{}");
                }

                update.Parameters.AddWithValue(ctid);
                update.Parameters.Add(new NpgsqlParameter { Value = bound, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Xid });
                Assert.Equal(landed, await update.ExecuteNonQueryAsync(ct));
            }
        }
    }

    /// <summary>
    /// A raw report becomes what every read already shows for it, under the identity the collector gives the same
    /// report since #4005, so the two sightings group as one. Applying it again changes nothing.
    /// </summary>
    [Fact]
    public void ARawReport_BecomesWhatEveryReadShows_UnderTheCollectorsIdentity()
    {
        var at = new DateTime(2026, 8, 26, 22, 25, 24, 100);

        var (victim, graph, hash) = PgDeadlockRemask.RemaskReport(at, 3101, LegacyGraph);

        Assert.Equal(PgDeadlockLogParser.NormalizeStatement(LegacyVictimStatement), victim);
        Assert.Equal(PgDeadlockLogParser.NormalizeGraph(LegacyGraph), graph);
        AssertNoSecret(victim);
        AssertNoSecret(graph);

        var captured = Assert.Single(PgDeadlockLogParser.Extract(Report(at, 3101, 3102)));
        Assert.Equal(captured.DeadlockHash, hash);
        Assert.Equal(captured.GraphText, graph);
        Assert.Equal(captured.VictimStatement, victim);
        Assert.NotEqual(PgDeadlockLogParser.HashOf(graph), hash);

        Assert.Equal((victim, graph, hash), PgDeadlockRemask.RemaskReport(at, 3101, graph));
    }

    /// <summary>
    /// A deadlock alert fired before #4005, in either delivery mode, takes the incident the live alert builds for
    /// its report once rewritten: its persisted context is byte for byte what that alert persists, and a per-event
    /// row's detail text is what that alert records. Read again it is left as it is.
    /// </summary>
    [Fact]
    public void ALegacyAlert_BecomesWhatTheLiveAlertPersistsForTheRewrittenReport()
    {
        var at = new DateTime(2026, 8, 26, 22, 25, 24, 100);
        var rawHash = PgDeadlockLogParser.HashOf(LegacyGraph);
        var legacy = new AlertContext
        {
            Incidents = [new AlertIncident(rawHash, [AlertContextBuilders.TruncateText(LegacyVictimStatement)])],
            SeverityOverride = AlertSeverityLevel.Warning,
        };
        var rewritten = PgDeadlockRemask.RemaskedIncident(at, 3101, 2, LegacyGraph);
        var live = new AlertContext { Incidents = [rewritten], SeverityOverride = AlertSeverityLevel.Warning };

        Assert.Equal(PgDeadlockRemask.RemaskReport(at, 3101, LegacyGraph).DeadlockHash, rewritten.DedupKey);
        Assert.Equal("UPDATE accounts SET pin = '?' WHERE card = ?", Assert.Single(rewritten.InvolvedObjects));

        PgDeadlockRemask.ResolvedReport Resolve(string key) =>
            key == rawHash
                ? new(PgDeadlockRemask.ReportState.Raw, rewritten)
                : new(PgDeadlockRemask.ReportState.Current, null);

        var summary = PgDeadlockRemask.RemaskAlert(AlertContextSerializer.Serialize(legacy), null, Resolve, s_key);
        Assert.NotNull(summary);
        Assert.Equal(Marked(AlertContextSerializer.Serialize(live), 0), summary.Value.ContextJson);
        Assert.Null(summary.Value.DetailText);

        var legacyPerEvent = Assert.Single(PerEventNotification.Split(legacy, 10)).Context;
        /* A row from before #14637 has no Victim SQL line, and the rewrite adds none. */
        var liveWithoutLine = new AlertContext { Incidents = [rewritten with { DetailFields = null }], SeverityOverride = AlertSeverityLevel.Warning };
        var livePerEvent = Assert.Single(PerEventNotification.Split(liveWithoutLine, 10)).Context;
        var perEvent = PgDeadlockRemask.RemaskAlert(
            AlertContextSerializer.Serialize(legacyPerEvent), AlertContextBuilders.ContextToDetailText(legacyPerEvent), Resolve, s_key);
        Assert.NotNull(perEvent);
        Assert.Equal(Marked(AlertContextSerializer.Serialize(livePerEvent), 0), perEvent.Value.ContextJson);
        Assert.Equal(AlertContextBuilders.ContextToDetailText(livePerEvent), perEvent.Value.DetailText);

        foreach (var text in new[] { summary.Value.ContextJson, perEvent.Value.ContextJson, perEvent.Value.DetailText })
        {
            AssertNoSecret(text);
            Assert.DoesNotContain(rawHash, text, StringComparison.Ordinal);
        }

        Assert.Null(PgDeadlockRemask.RemaskAlert(summary.Value.ContextJson, null, Resolve, s_key));
        Assert.Null(PgDeadlockRemask.RemaskAlert(perEvent.Value.ContextJson, perEvent.Value.DetailText, Resolve, s_key));
    }

    /// <summary>
    /// An overflow row carries several incidents in one detail text. With one incident's raw statement a prefix of
    /// a later one's, the text rewritten for the shorter statement first rewrote the head of the longer line and
    /// left its tail, a card number, as it was. The text is what the live alert renders for the rewritten
    /// incidents, and no literal of either survives.
    /// </summary>
    [Fact]
    public void AnOverflowRow_WithOneStatementAPrefixOfAnother_KeepsNoTail()
    {
        var at = new DateTime(2026, 8, 26, 22, 25, 24, 100);
        const string shortStatement = "UPDATE accounts SET pin = '4721'";
        const string longStatement = "UPDATE accounts SET pin = '4721' WHERE card = 5500005555555559";
        var shortGraph = GraphWithVictim(3101, 3102, shortStatement);
        var longGraph = GraphWithVictim(3201, 3202, longStatement);
        var shortHash = PgDeadlockLogParser.HashOf(shortGraph);
        var longHash = PgDeadlockLogParser.HashOf(longGraph);

        var legacy = new AlertContext { SeverityOverride = AlertSeverityLevel.Warning };
        AlertIncidentRenderer.Apply(legacy, [new AlertIncident(shortHash, [shortStatement]), new AlertIncident(longHash, [longStatement])]);
        var rewrittenShort = PgDeadlockRemask.RemaskedIncident(at, 3101, 2, shortGraph);
        var rewrittenLong = PgDeadlockRemask.RemaskedIncident(at.AddSeconds(1), 3201, 2, longGraph);
        var live = new AlertContext { SeverityOverride = AlertSeverityLevel.Warning };
        AlertIncidentRenderer.Apply(live, [rewrittenShort, rewrittenLong]);

        PgDeadlockRemask.ResolvedReport Resolve(string key) =>
            key == shortHash ? new(PgDeadlockRemask.ReportState.Raw, rewrittenShort)
            : key == longHash ? new(PgDeadlockRemask.ReportState.Raw, rewrittenLong)
            : new(PgDeadlockRemask.ReportState.Current, null);

        var legacyText = AlertContextBuilders.ContextToDetailText(legacy)!;
        Assert.Contains("5500005555555559", legacyText, StringComparison.Ordinal);

        var remasked = PgDeadlockRemask.RemaskAlert(AlertContextSerializer.Serialize(legacy), legacyText, Resolve, s_key);
        Assert.NotNull(remasked);
        Assert.Equal(AlertContextBuilders.ContextToDetailText(live), remasked.Value.DetailText);
        Assert.Equal(Marked(AlertContextSerializer.Serialize(live), 0, 1), remasked.Value.ContextJson);
        AssertNoSecret(remasked.Value.DetailText);
        AssertNoSecret(remasked.Value.ContextJson);
    }

    /// <summary>
    /// The victim statement is the re-masked graph's own, as the collector takes it from a report it reads live.
    /// Normalized on its own, the stored statement of a report cut before the victim's real head, where the cut
    /// query's literal holds a line shaped like that head, kept words of the literal that the graph withholds.
    /// A whole report reads the same either way.
    /// </summary>
    [Fact]
    public void TheVictimStatement_IsWhatTheRemaskedGraphCarries_OrWithheldWithIt()
    {
        var at = new DateTime(2026, 8, 26, 22, 25, 24, 100);
        const string cut = "Process 3102 waits for ShareLock on transaction 5501; blocked by process 3101.\n"
            + "Process 3101 waits for ShareLock on transaction 5500; blocked by process 3102.\n"
            + "Process 3102: UPDATE notes SET body = 'see log:\n"
            + "Process 3101: Jane Doe card', owner = 'Kept4012 Alice Example";
        var stored = PgDeadlockLogParser.ParseStatements(cut)[3101];
        Assert.Contains("Kept4012", PgDeadlockLogParser.NormalizeStatement(stored)!, StringComparison.Ordinal);

        var (victim, graph, _) = PgDeadlockRemask.RemaskReport(at, 3101, cut);
        Assert.DoesNotContain("Kept4012", graph, StringComparison.Ordinal);
        Assert.Equal(PgDeadlockLogParser.ParseStatements(graph).GetValueOrDefault(3101), victim);
        Assert.True(victim is null || !victim.Contains("Kept4012", StringComparison.Ordinal));

        var incident = PgDeadlockRemask.RemaskedIncident(at, 3101, 2, cut);
        Assert.DoesNotContain("Kept4012", string.Join(", ", incident.InvolvedObjects), StringComparison.Ordinal);
        Assert.Null(PgDeadlockRemask.RemaskReport(at, null, cut).VictimStatement);

        var whole = Assert.Single(PgDeadlockLogParser.Extract(Report(at, 3101, 3102)));
        Assert.Equal(whole.VictimStatement, PgDeadlockRemask.RemaskReport(at, 3101, LegacyGraph).VictimStatement);
        Assert.Equal("UPDATE accounts SET pin = '?' WHERE card = ?", whole.VictimStatement);
    }

    /// <summary>
    /// The no-SQL line the live alert writes today ("victim pid 555, 1 participant" / "3 participants", #6703) is kept
    /// as written when its report cannot be found, and does not count as text that still carries literals. The line
    /// is built by <see cref="DarlingWorker.BuildPgDeadlockIncident"/> itself, not typed here, so a change to the
    /// builder's wording that the pass's whitelist does not follow fails this test.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public void TheBuildersNoStatementLine_IsKeptAsWritten_AndNotJudgedToCarryLiterals(int participants)
    {
        var hash = PgDeadlockLogParser.HashOf("a report retention dropped, " + participants);
        var built = DarlingWorker.BuildPgDeadlockIncident(new DarlingPgDeadlockReader.PgDeadlockRow(
            new DateTime(2026, 8, 31, 0, 0, 0, DateTimeKind.Utc), 555, participants, hash, null, null, null, 1));
        var line = Assert.Single(built.InvolvedObjects);
        Assert.Equal($"victim pid 555, {participants} {(participants == 1 ? "participant" : "participants")}", line);

        var context = AlertContextSerializer.Serialize(new AlertContext { Incidents = [built] });
        static PgDeadlockRemask.ResolvedReport Gone(string key) => new(PgDeadlockRemask.ReportState.Missing, null);

        /* Before every report is rewritten, a row holding only this line has nothing to rewrite and nothing that
           would key it: a line judged to carry literals would be withheld and its key replaced here. */
        Assert.Null(PgDeadlockRemask.RemaskAlert(context, null, Gone, s_key, reportsMayBeRaw: true));

        /* With the key passed (the alert-key stage), the key is replaced and the line stays as written. */
        var keyed = PgDeadlockRemask.RemaskAlert(context, null, Gone, s_key);
        Assert.NotNull(keyed);
        Assert.True(AlertContextSerializer.TryDeserialize(keyed.Value.ContextJson, out var after));
        Assert.Equal(s_key.DeadlockAlertKey(hash), after.Incidents![0].DedupKey);
        Assert.Equal(line, Assert.Single(after.Incidents[0].InvolvedObjects));
    }

    /// <summary>
    /// An alert whose report cannot be found (retention dropped it, or the report stage already rewrote it) has its
    /// statement normalized as it stands, and its key, which may be a raw graph's hash, keyed under the store's secret
    /// (#4012's review): the same key in, the same key out, so two alerts that shared one still do, and not a report
    /// hash's shape, so a later walk leaves it alone. Its no-statement text carries no SQL and is kept. An alert built
    /// from normalized text (its report current, or named by a report identity), a SQL Server alert and a context that
    /// does not parse are all left as they are.
    /// </summary>
    [Fact]
    public void OnlyAnAlertCarryingRawText_IsRewritten()
    {
        var goneHash = PgDeadlockLogParser.HashOf("a report retention dropped");
        var raw = new AlertContext
        {
            Incidents =
            [
                new AlertIncident(goneHash, ["UPDATE creds SET pw = 'Leak4012' WHERE id = 7"]),
                new AlertIncident(goneHash[..31] + "0", ["victim pid 3101, 2 participant(s)"]),
            ],
        };
        static PgDeadlockRemask.ResolvedReport Gone(string key) => new(PgDeadlockRemask.ReportState.Missing, null);

        var gone = PgDeadlockRemask.RemaskAlert(AlertContextSerializer.Serialize(raw), null, Gone, s_key);
        Assert.NotNull(gone);
        Assert.True(AlertContextSerializer.TryDeserialize(gone.Value.ContextJson, out var context));
        Assert.Equal(s_key.DeadlockAlertKey(goneHash), context.Incidents![0].DedupKey);
        Assert.Equal(s_key.DeadlockAlertKey(goneHash[..31] + "0"), context.Incidents[1].DedupKey);
        Assert.Equal(PgLogTextRedactor.WithheldStatement, Assert.Single(context.Incidents[0].InvolvedObjects));
        Assert.Equal("victim pid 3101, 2 participant(s)", Assert.Single(context.Incidents[1].InvolvedObjects));
        AssertNoSecret(gone.Value.ContextJson);
        Assert.DoesNotContain(goneHash, gone.Value.ContextJson, StringComparison.Ordinal);
        Assert.DoesNotContain(goneHash[..31] + "0", gone.Value.ContextJson, StringComparison.Ordinal);
        Assert.Null(PgDeadlockRemask.RemaskAlert(gone.Value.ContextJson, null, Gone, s_key));

        /* Before every report is rewritten (no key passed), an unresolvable key is left as it is: it may be a raw
           report's new identity, which names nothing until that report is rewritten. Its statement is normalized. */
        var early = PgDeadlockRemask.RemaskAlert(AlertContextSerializer.Serialize(raw), null, Gone, null);
        Assert.NotNull(early);
        Assert.True(AlertContextSerializer.TryDeserialize(early.Value.ContextJson, out var earlyContext));
        Assert.Equal(goneHash, earlyContext.Incidents![0].DedupKey);
        AssertNoSecret(early.Value.ContextJson);
        Assert.Null(PgDeadlockRemask.RemaskAlert(early.Value.ContextJson, null, Gone, null));

        /* A per-event row renders the key in its detail item and its detail_text: both take the keyed one. */
        var perEvent = PerEventNotification.Split(raw, 10)[0].Context;
        var perEventGone = PgDeadlockRemask.RemaskAlert(
            AlertContextSerializer.Serialize(perEvent), AlertContextBuilders.ContextToDetailText(perEvent), Gone, s_key);
        Assert.NotNull(perEventGone);
        Assert.DoesNotContain(goneHash, perEventGone.Value.ContextJson, StringComparison.Ordinal);
        Assert.DoesNotContain(goneHash, perEventGone.Value.DetailText!, StringComparison.Ordinal);
        Assert.Contains(s_key.DeadlockAlertKey(goneHash), perEventGone.Value.DetailText!, StringComparison.Ordinal);

        /* The keyed value is the store's own: another key gives another value, and it is not the raw-line subkey's. */
        var otherKey = new PgLogHashKey(Enumerable.Repeat((byte)7, PgLogHashKey.KeyLength).ToArray());
        Assert.NotEqual(s_key.DeadlockAlertKey(goneHash), otherKey.DeadlockAlertKey(goneHash));
        Assert.NotEqual(PgLogHashKey.DeadlockAlertKeyTag + s_key.RawLineHash(goneHash), s_key.DeadlockAlertKey(goneHash));
        Assert.False(PgDeadlockRemask.IsReportHash(s_key.DeadlockAlertKey(goneHash)));

        static PgDeadlockRemask.ResolvedReport Current(string key) => new(PgDeadlockRemask.ReportState.Current, null);
        Assert.Null(PgDeadlockRemask.RemaskAlert(AlertContextSerializer.Serialize(raw), null, Current, s_key));

        var normalizedSince = new AlertContext
        {
            Incidents = [new AlertIncident(PgDeadlockLogParser.ReportIdentity(DateTime.UtcNow, 3101), ["UPDATE creds SET pw = 'Leak4012'"])],
        };
        Assert.Null(PgDeadlockRemask.RemaskAlert(AlertContextSerializer.Serialize(normalizedSince), null, Gone, s_key));

        var sqlServer = new AlertContext
        {
            Incidents = [new AlertIncident(new string('a', 64), ["UPDATE creds SET pw = 'Leak4012'"])],
        };
        Assert.Null(PgDeadlockRemask.RemaskAlert(AlertContextSerializer.Serialize(sqlServer), null, Gone, s_key));

        Assert.Null(PgDeadlockRemask.RemaskAlert("{ not json", null, Gone, s_key));
    }

    /// <summary>
    /// A finding written before #4005 is rewritten to what every read of it already showed
    /// (<see cref="PgTargetDrillDownCollector.NormalizeStoredDeadlockExemplars"/>) and stamped, so the read leaves the
    /// rewritten row as it is and a second pass finds nothing. A finding with no deadlock section is not touched.
    /// </summary>
    [Fact]
    public void ALegacyFinding_BecomesWhatEveryReadShows_AndIsStampedSo()
    {
        var (drillDown, story) = LegacyFinding();
        var read = new AnalysisFinding { DrillDown = DrillDownSerializer.Deserialize(drillDown), StoryText = story };
        Assert.True(PgTargetDrillDownCollector.NormalizeStoredDeadlockExemplars(read));

        var rewritten = PgDeadlockRemask.RemaskFinding(drillDown, story);
        Assert.NotNull(rewritten);
        foreach (var text in new[] { rewritten.Value.DrillDownJson, rewritten.Value.StoryText })
        {
            AssertNoSecret(text);
            Assert.DoesNotContain(PgDeadlockLogParser.HashOf(LegacyGraph), text, StringComparison.Ordinal);
        }

        var persisted = new AnalysisFinding { DrillDown = DrillDownSerializer.Deserialize(rewritten.Value.DrillDownJson), StoryText = rewritten.Value.StoryText };
        Assert.False(PgTargetDrillDownCollector.NormalizeStoredDeadlockExemplars(persisted));
        Assert.Equal(read.StoryText, persisted.StoryText);
        Assert.Equal(ExemplarsOf(read), ExemplarsOf(persisted));

        Assert.Null(PgDeadlockRemask.RemaskFinding(rewritten.Value.DrillDownJson, rewritten.Value.StoryText));
        Assert.Null(PgDeadlockRemask.RemaskFinding(
            DrillDownSerializer.Serialize(new Dictionary<string, object> { ["top_waits"] = JsonSerializer.SerializeToElement(new { wait = "LCK_M_X" }) })!,
            story));
    }

    /* ───────────────────────── live ───────────────────────── */

    /// <summary>
    /// Pre-#4005 reports (one seen twice, across two compressed chunks, and one with no victim statement), a report
    /// seen once raw and once since #4005, a report stored since #4005, and alerts of every kind. After the pass no
    /// literal and no raw hash is left in either table; every report reads back as it read before, under #4005's
    /// identity, and the one seen by both builds reads as one report; the rows in #4005's form, the alert fired
    /// since and the SQL Server alert are untouched; and a second pass changes nothing.
    /// </summary>
    [Fact]
    public async Task RawReportsAndAlerts_AreRewrittenOnce_ReadAsBefore_AndNothingElseChanges()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        /* Enabled on the probe's own connection (#1922), and run on a plain-PostgreSQL store too: the pass is the
           same there, only no chunk is compressed. */
        if (await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct) is var timescale && timescale)
        {
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddHours(12);
        var atA = now.AddDays(-3);
        var atB = now.AddDays(-3).AddMinutes(30);
        var atD = now.AddDays(-2);
        var atC = now.AddDays(-1);

        /* A: raw, seen twice, a day apart. B: raw, cut before its victim's statement, so it has none. D: raw, then seen
           again by this build. C: this build's. */
        var graphB = LegacyGraph.Replace("3101", "4101", StringComparison.Ordinal).Replace("3102", "4102", StringComparison.Ordinal)
            .Replace("Process 4101: UPDATE accounts SET pin = '47Q1' WHERE card = 4111111111111111\n", "", StringComparison.Ordinal);
        Assert.DoesNotContain("Process 4101:", graphB, StringComparison.Ordinal);
        var graphD = LegacyGraph.Replace("3101", "5101", StringComparison.Ordinal).Replace("3102", "5102", StringComparison.Ordinal);
        await PlantAsync(connection, atA.AddMinutes(1), atA, 3101, "A", PgDeadlockLogParser.HashOf(LegacyGraph), LegacyVictimStatement, LegacyGraph, ct);
        await PlantAsync(connection, atA.AddDays(1), atA, 3101, "A", PgDeadlockLogParser.HashOf(LegacyGraph), LegacyVictimStatement, LegacyGraph, ct);
        await PlantAsync(connection, atB.AddMinutes(1), atB, 4101, "B", PgDeadlockLogParser.HashOf(graphB), null, graphB, ct);
        await PlantAsync(connection, atD.AddMinutes(1), atD, 5101, "D", PgDeadlockLogParser.HashOf(graphD),
            "UPDATE accounts SET pin = '47Q1' WHERE card = 4111111111111111", graphD, ct);
        var capturedD = Assert.Single(PgDeadlockLogParser.Extract(Report(atD, 5101, 5102)));
        await PlantAsync(connection, atD.AddMinutes(6), atD, 5101, "D", capturedD.DeadlockHash, capturedD.VictimStatement, capturedD.GraphText, ct);
        var capturedC = Assert.Single(PgDeadlockLogParser.Extract(Report(atC, 6101, 6102)));
        await PlantAsync(connection, atC.AddMinutes(1), atC, 6101, "C", capturedC.DeadlockHash, capturedC.VictimStatement, capturedC.GraphText, ct);

        /* The alerts: the summary and per-event rows the old build wrote for A and B, one fired since for C, one
           whose report is gone, and a SQL Server deadlock alert. */
        var legacyContext = new AlertContext
        {
            Incidents =
            [
                new AlertIncident(PgDeadlockLogParser.HashOf(LegacyGraph), [AlertContextBuilders.TruncateText(LegacyVictimStatement)]),
                new AlertIncident(PgDeadlockLogParser.HashOf(graphB), ["victim pid 4101, 2 participant(s)"]),
            ],
            SeverityOverride = AlertSeverityLevel.Warning,
        };
        await PlantAlertAsync(connection, atA.AddMinutes(2), null, AlertContextSerializer.Serialize(legacyContext), ct);
        var perEventA = PerEventNotification.Split(legacyContext, 10)[0].Context;
        await PlantAlertAsync(connection, atA.AddMinutes(2), AlertContextBuilders.ContextToDetailText(perEventA), AlertContextSerializer.Serialize(perEventA), ct);
        var sinceC = new AlertContext { Incidents = [new AlertIncident(capturedC.DeadlockHash, [capturedC.VictimStatement!])] };
        await PlantAlertAsync(connection, atC.AddMinutes(2), null, AlertContextSerializer.Serialize(sinceC), ct);
        var goneHash = PgDeadlockLogParser.HashOf("a report retention dropped");
        await PlantAlertAsync(connection, atA.AddMinutes(3), null, AlertContextSerializer.Serialize(new AlertContext
        {
            Incidents = [new AlertIncident(goneHash, ["UPDATE creds SET pw = 'Leak4012' WHERE id = 7"])],
        }), ct);
        var sqlServerJson = AlertContextSerializer.Serialize(new AlertContext
        {
            Incidents = [new AlertIncident(new string('b', 64), ["UPDATE creds SET pw = 'Leak4012'"])],
        });
        await PlantAlertAsync(connection, atA.AddMinutes(4), null, sqlServerJson, ct);

        /* A finding the analysis stored before #4005, its exemplar raw, and one it stored with no deadlock section. */
        var (legacyDrillDown, legacyStory) = LegacyFinding();
        await PlantFindingAsync(connection, 1, now.AddDays(-2), legacyDrillDown, legacyStory, ct);
        var otherDrillDown = DrillDownSerializer.Serialize(new Dictionary<string, object> { ["top_waits"] = JsonSerializer.SerializeToElement(new { wait = "LCK_M_X" }) })!;
        var otherStory = FactAdvice.SerializeForStoryText(new AdviceBlock("Waits", "Investigate the lock waits.", "Fix the order."));
        await PlantFindingAsync(connection, 2, now.AddDays(-2), otherDrillDown, otherStory, ct);
        var legacyRead = new AnalysisFinding { DrillDown = DrillDownSerializer.Deserialize(legacyDrillDown), StoryText = legacyStory };
        PgTargetDrillDownCollector.NormalizeStoredDeadlockExemplars(legacyRead);

        if (timescale)
        {
            await ExecuteAsync(connection, "SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('pg_deadlocks') AS c", ct);
        }

        var readsBefore = await ReadEverythingAsync(postgres, connection, now, ct);
        var newFormatBefore = await DumpAsync(connection, $"SELECT victim_statement, graph_text, deadlock_hash FROM pg_deadlocks WHERE deadlock_hash = '{capturedC.DeadlockHash}'", ct);
        Assert.Equal(5, readsBefore.Summary.Count);

        /* The pass, as the worker runs it: the alerts to their end, then the reports, then the findings. */
        var (alertsRewritten, findingsRewritten, reportsRewritten, failed) = await RunPassAsync(connection, ct);
        /* The summary and per-event rows rebuilt, and the gone report's alert normalized and keyed in the same write
           (#4036's round-2 review, finding 3): the walk after the reports finds nothing left to key. */
        Assert.Equal(3, alertsRewritten);
        Assert.Equal(1, findingsRewritten);
        Assert.Equal(4, reportsRewritten);
        Assert.Equal(0, failed);

        /* No literal and no raw hash left in either table, whatever reads them. */
        var deadlockDump = await DumpAsync(connection, "SELECT concat_ws('|', deadlock_hash, victim_statement, graph_text) FROM pg_deadlocks", ct);
        var alertDump = await DumpAsync(connection, $"SELECT concat_ws('|', detail_text, context_json) FROM config_alert_log WHERE context_json <> '{sqlServerJson.Replace("'", "''", StringComparison.Ordinal)}'", ct);
        var findingDump = await DumpAsync(connection, "SELECT concat_ws('|', drill_down_json, story_text) FROM analysis_findings", ct);
        foreach (var text in new[] { deadlockDump, alertDump, findingDump })
        {
            AssertNoSecret(text);
            foreach (var raw in new[] { LegacyGraph, graphB, graphD })
            {
                Assert.DoesNotContain(PgDeadlockLogParser.HashOf(raw), text, StringComparison.Ordinal);
            }
        }

        /* Every report reads as it did, the identity aside. A and B take #4005's identity, and the name every read
           gave them before still finds them. D's two sightings are one report now. C is untouched. */
        var readsAfter = await ReadEverythingAsync(postgres, connection, now, ct);
        Assert.Equal(4, readsAfter.Summary.Count);
        foreach (var before in readsBefore.Summary.Where(r => r.OccurredAtUtc != atD))
        {
            var after = Assert.Single(readsAfter.Summary, r => r.OccurredAtUtc == before.OccurredAtUtc);
            Assert.Equal(before with { DeadlockHash = after.DeadlockHash }, after);
            var detailBefore = Assert.Single(readsBefore.Details[before.DeadlockHash]);
            var detailAfter = Assert.Single(readsAfter.Details[after.DeadlockHash]);
            Assert.Equal(before.DeadlockHash, detailBefore.DeadlockHash);
            Assert.Equal(detailBefore with { DeadlockHash = after.DeadlockHash }, detailAfter);
            if (before.OccurredAtUtc == atC)
            {
                Assert.Equal(before.DeadlockHash, after.DeadlockHash);
                continue;
            }

            Assert.Equal(PgDeadlockLogParser.ReportIdentity(before.OccurredAtUtc, before.VictimPid), before.DeadlockHash);
            Assert.False(PgDeadlockLogParser.TryParseReportIdentity(after.DeadlockHash, out _, out _));
            var byOldName = Assert.Single(await DarlingPgDeadlockReader.GetDeadlockDetailAsync(postgres, ServerId, before.DeadlockHash, 5, ct));
            Assert.Equal(detailAfter, byOldName);
        }

        var mergedD = Assert.Single(readsAfter.Summary, r => r.OccurredAtUtc == atD);
        Assert.Equal(capturedD.DeadlockHash, mergedD.DeadlockHash);
        Assert.Equal(2, mergedD.TimesSeen);
        Assert.Equal(capturedD.VictimStatement, mergedD.VictimStatement);

        /* The drill-down's shapes, read by its own SQL and normalized as it normalizes them, are the same: B's is
           a raw report before and a rewritten one after. Neither its report counts nor a repeated shape is compared:
           D's raw and masked sightings have two hashes and two statements until the pass makes them one. */
        Assert.Equal(readsBefore.DrillDown, readsAfter.DrillDown);
        Assert.Equal(newFormatBefore, await DumpAsync(connection, $"SELECT victim_statement, graph_text, deadlock_hash FROM pg_deadlocks WHERE deadlock_hash = '{capturedC.DeadlockHash}'", ct));

        /* The alerts carry the rewritten reports' incidents; the one fired since and the SQL Server one are as
           planted. */
        var alertsAfter = await ReadAlertsAsync(connection, ct);
        var expectedA = PgDeadlockRemask.RemaskedIncident(atA, 3101, 2, LegacyGraph);
        var expectedB = PgDeadlockRemask.RemaskedIncident(atB, 4101, 2, graphB);
        var liveContext = new AlertContext { Incidents = [expectedA, expectedB], SeverityOverride = AlertSeverityLevel.Warning };
        /* A row from before #14637 has no Victim SQL line, and the rewrite adds none. */
        var withoutLine = new AlertContext
        {
            Incidents = [expectedA with { DetailFields = null }, expectedB with { DetailFields = null }],
            SeverityOverride = AlertSeverityLevel.Warning,
        };
        var livePerEvent = PerEventNotification.Split(withoutLine, 10)[0].Context;
        Assert.Contains((Marked(AlertContextSerializer.Serialize(liveContext), 0, 1), (string?)null), alertsAfter);
        Assert.Contains((Marked(AlertContextSerializer.Serialize(livePerEvent), 0), AlertContextBuilders.ContextToDetailText(livePerEvent)), alertsAfter);
        Assert.Contains((AlertContextSerializer.Serialize(sinceC), (string?)null), alertsAfter);
        Assert.Contains((sqlServerJson, (string?)null), alertsAfter);
        /* The alert whose report is gone keeps its (keyed) incident, and its statement text is withheld whole. */
        Assert.Contains(alertsAfter, a => a.Context.Contains(s_key.DeadlockAlertKey(goneHash), StringComparison.Ordinal)
            && AlertContextSerializer.TryDeserialize(a.Context, out var gone)
            && gone.Incidents!.Any(i => i.InvolvedObjects.SequenceEqual(new[] { PgLogTextRedactor.WithheldStatement })));
        Assert.DoesNotContain(goneHash, alertDump, StringComparison.Ordinal);

        /* The finding reads as every read showed it before; the one with no deadlock section is as planted. */
        var findingsAfter = await ReadFindingsAsync(connection, ct);
        var rewrittenFinding = new AnalysisFinding { DrillDown = DrillDownSerializer.Deserialize(findingsAfter[1].DrillDown), StoryText = findingsAfter[1].Story };
        Assert.False(PgTargetDrillDownCollector.NormalizeStoredDeadlockExemplars(rewrittenFinding));
        Assert.Equal(legacyRead.StoryText, rewrittenFinding.StoryText);
        Assert.Equal(ExemplarsOf(legacyRead), ExemplarsOf(rewrittenFinding));
        Assert.Equal((otherDrillDown, otherStory), findingsAfter[2]);

        /* A second pass finds nothing to do and changes nothing. */
        var tablesBefore = await DumpTablesAsync(connection, ct);
        var second = await RunPassAsync(connection, ct);
        Assert.Equal((0, 0, 0, 0), second);
        Assert.Equal(tablesBefore, await DumpTablesAsync(connection, ct));
    }

    /// <summary>
    /// #4012's review, finding 5: what the stored text cannot say, the rewrite cannot match. The collector before
    /// #4005 took every tab out of the DETAIL, so a query's own tab is gone (`LIMIT&lt;tab&gt;50` stored as `LIMIT50`,
    /// one identifier that keeps its digits, as every read already shows it); and it kept no proof a report was whole,
    /// so after a middle query that does not read to its end the rewrite withholds the rest (fail closed) where the
    /// live read, which saw the HINT, keeps them. Both keep the old and new sightings apart rather than merge them;
    /// neither leaks a literal the reads do not already show. A report with neither reads exactly as the live one.
    /// </summary>
    [Fact]
    public void WhatTheStoredTextCannotSay_TheRewriteCannotMatch_AndStaysFailClosed()
    {
        var at = new DateTime(2026, 8, 26, 22, 25, 24, 100);

        /* A tab inside the victim's query: the live collector keeps it, the old one stored the query without it. */
        var tabbed = Report(at, 3101, 3102).Replace("WHERE card = 4111111111111111", "LIMIT\t50", StringComparison.Ordinal);
        var live = Assert.Single(PgDeadlockLogParser.Extract(tabbed));
        var storedTabless = LegacyGraph.Replace("WHERE card = 4111111111111111", "LIMIT50", StringComparison.Ordinal);
        var (_, graph, hash) = PgDeadlockRemask.RemaskReport(at, null, storedTabless);
        Assert.Contains("LIMIT50", graph, StringComparison.Ordinal);
        Assert.Contains("LIMIT ?", live.GraphText, StringComparison.Ordinal);
        Assert.NotEqual(live.DeadlockHash, hash);
        Assert.Equal(PgDeadlockLogParser.NormalizeGraph(storedTabless), graph);

        /* A middle query cut inside a literal (track_activity_query_size): the live read saw the HINT and keeps the
           query after it; the stored graph carries no such proof, so the rewrite withholds it. */
        var cut = "Process 3101 waits for ShareLock on transaction 5501; blocked by process 3102.\n"
            + "Process 3102 waits for ShareLock on transaction 5500; blocked by process 3101.\n"
            + "Process 3101: UPDATE accounts SET pin = '47\n"
            + "Process 3102: UPDATE accounts SET pin = '90X4' WHERE card = 5500005555555559";
        var (_, cutGraph, cutHash) = PgDeadlockRemask.RemaskReport(at, null, cut);
        AssertNoSecret(cutGraph);
        Assert.Equal(PgDeadlockLogParser.NormalizeGraph(cut, complete: false), cutGraph);
        Assert.NotEqual(PgDeadlockLogParser.NormalizeGraph(cut, complete: true)!.TrimEnd('\n'), cutGraph);
        Assert.NotEqual(PgDeadlockLogParser.IdentityOf(at, PgDeadlockLogParser.NormalizeGraph(cut, complete: true)!.TrimEnd('\n')), cutHash);

        /* Neither: the rewrite is the live collector's report, identity included. */
        var whole = Assert.Single(PgDeadlockLogParser.Extract(Report(at, 3101, 3102)));
        Assert.Equal(whole.DeadlockHash, PgDeadlockRemask.RemaskReport(at, 3101, LegacyGraph).DeadlockHash);
    }

    /// <summary>
    /// #4012's review, the High: the stages run alerts, then reports, then findings, page after page, and each is
    /// done only after a whole walk that rewrote nothing. An alert is rewritten while its report is still raw, so it
    /// takes the report's new identity; an alert whose report is gone, on more than one page of alerts, takes a keyed
    /// key; more than one page of reports is walked in one tick; a raw alert sitting behind the cursor of a walk that
    /// rewrote rows (where a dismissal moves one) is caught by the next walk; and a restart, fresh state, walks every
    /// table once more and changes nothing.
    /// </summary>
    [Fact]
    public async Task RunAsync_WalksEveryPage_InOrder_AndIsDoneOnlyAfterACleanWalk()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        var now = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddHours(12);

        /* More than a page of raw reports, each its own report, with a literal in each query. */
        var reportRows = PgDeadlockRemask.MaxReportRowsPerPass + 150;
        await PlantRawReportsAsync(connection, reportRows, now.AddDays(-3), ct);

        /* An alert naming the first raw report, and more than a page of alerts whose report is gone. */
        var first = await ReadFirstRawReportAsync(connection, ct);
        var named = new AlertContext { Incidents = [new AlertIncident(first.Hash, [first.Victim!])] };
        await PlantAlertAsync(connection, now.AddDays(-3), null, AlertContextSerializer.Serialize(named), ct);
        var goneHash = PgDeadlockLogParser.HashOf("a report retention dropped");
        var goneJson = AlertContextSerializer.Serialize(new AlertContext
        {
            Incidents = [new AlertIncident(goneHash, ["UPDATE creds SET pw = 'Leak4012' WHERE id = 7"])],
        });
        await PlantAlertsAsync(connection, PgDeadlockRemask.MaxAlertRowsPerPass + 20, goneJson, now.AddDays(-2), ct);

        var progress = new PgDeadlockRemask.RemaskProgress();
        await PgDeadlockRemask.RunAsync(connection, progress, s_key, NullLoggerFor(), ct);

        Assert.True(progress.Done);
        Assert.False(progress.Alerts.GaveUp || progress.Reports.GaveUp || progress.Findings.GaveUp);
        Assert.Equal(2, progress.Alerts.Walks);
        Assert.Equal(2, progress.Reports.Walks);
        /* The alert stage keyed the gone reports' alerts in its own writes (#4036's round-2 review, finding 3), so the
           alert keys find nothing to key: one clean walk. */
        Assert.Equal(1, progress.AlertKeys.Walks);
        Assert.Equal(1, progress.Findings.Walks);
        Assert.Equal(1, progress.FindingAlerts.Walks);
        Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM pg_deadlocks WHERE {PgDeadlockLogParser.RawGraphHashSql("deadlock_hash", "graph_text")}", ct));
        Assert.Equal((long)reportRows, await ScalarAsync(connection, "SELECT count(*) FROM pg_deadlocks", ct));

        /* Alerts first: the named alert took the report's new identity, not a keyed key. */
        var expected = PgDeadlockRemask.RemaskedIncident(first.OccurredAt, first.VictimPid, 2, first.Graph);
        var alertDump = await DumpAsync(connection, "SELECT concat_ws('|', detail_text, context_json) FROM config_alert_log", ct);
        var namedAfter = await ReadAlertsAsync(connection, ct);
        var namedIncident = Assert.Single(
            namedAfter.Select(a => AlertContextSerializer.TryDeserialize(a.Context, out var c) ? c.Incidents!.Single() : null),
            i => i is not null && !i.DedupKey.StartsWith(PgLogHashKey.DeadlockAlertKeyTag, StringComparison.Ordinal));
        Assert.Equal(expected.DedupKey, namedIncident!.DedupKey);
        Assert.Equal(expected.InvolvedObjects, namedIncident.InvolvedObjects);
        Assert.Equal((long)(PgDeadlockRemask.MaxAlertRowsPerPass + 20), await ScalarAsync(connection,
            $"SELECT count(*) FROM config_alert_log WHERE strpos(context_json, '{s_key.DeadlockAlertKey(goneHash)}') > 0", ct));
        AssertNoSecret(alertDump);
        Assert.DoesNotContain(goneHash, alertDump, StringComparison.Ordinal);
        Assert.DoesNotContain(first.Hash, alertDump, StringComparison.Ordinal);
        AssertNoSecret(await DumpAsync(connection, "SELECT concat_ws('|', victim_statement, graph_text) FROM pg_deadlocks", ct));

        /* A raw alert behind the cursor of a walk that has rewritten rows: planted, then the walk's state set to just
           past it, as a dismissal that moved it there would leave it. The walk ends, and the next one catches it. */
        await PlantAlertAsync(connection, now.AddDays(-1), null, goneJson, ct);
        var behind = new PgDeadlockRemask.RemaskProgress();
        behind.Alerts.WalkRewritten = 1;
        /* Just past every alert in the walk's order: the last server, its deadlock metric, the newest alert_time. */
        behind.AlertCursor = new PgDeadlockRemask.AlertLogCursor(
            int.Parse(await ScalarTextAsync(connection, "SELECT max(server_id)::text FROM config_alert_log", ct), CultureInfo.InvariantCulture),
            AlertEngine.DeadlockWatermarkMetric,
            DateTime.Parse(await ScalarTextAsync(connection, "SELECT to_char(max(alert_time), 'YYYY-MM-DD\"T\"HH24:MI:SS.US') FROM config_alert_log", ct), CultureInfo.InvariantCulture));
        await PgDeadlockRemask.RunAsync(connection, behind, s_key, NullLoggerFor(), ct);
        Assert.True(behind.Alerts.Done);
        Assert.Equal(3, behind.Alerts.Walks);
        Assert.DoesNotContain(goneHash, await DumpAsync(connection, "SELECT context_json FROM config_alert_log", ct), StringComparison.Ordinal);

        /* A restart: fresh state walks every table once, rewrites nothing, and changes nothing. */
        var tablesBefore = await DumpTablesAsync(connection, ct);
        var restarted = new PgDeadlockRemask.RemaskProgress();
        await PgDeadlockRemask.RunAsync(connection, restarted, s_key, NullLoggerFor(), ct);
        Assert.True(restarted.Done);
        Assert.Equal(1, restarted.Alerts.Walks);
        Assert.Equal(1, restarted.Reports.Walks);
        Assert.Equal(1, restarted.AlertKeys.Walks);
        Assert.Equal(1, restarted.Findings.Walks);
        Assert.Equal(1, restarted.FindingAlerts.Walks);
        Assert.Equal(tablesBefore, await DumpTablesAsync(connection, ct));
    }

    /// <summary>
    /// #4012's review: a stage that fails is logged, backs off (none, 1, then 3 ticks), and after
    /// <see cref="PgDeadlockRemask.MaxConsecutiveStageFailures"/> failures in a row stops for the process; meanwhile
    /// the stages after it run, so the reports are rewritten on the first tick although the alert stage fails on
    /// every one.
    /// </summary>
    [Fact]
    public async Task AFailingStage_BacksOff_IsCapped_AndDoesNotStarveTheOthers()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        await PlantRawReportsAsync(connection, 30, DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddDays(-2), ct);

        /* The alert stage's table is gone, so its page fails with 42P01 on every tick. */
        await ExecuteAsync(connection, "ALTER TABLE config_alert_log RENAME TO config_alert_log_away", ct);

        var logger = new CountingLogger();
        var progress = new PgDeadlockRemask.RemaskProgress();
        await TickAsTheWorkerAsync(connection, progress, s_key, logger, ct);
        Assert.Equal(1, progress.Alerts.ConsecutiveFailures);
        Assert.False(progress.Alerts.Done);
        Assert.True(progress.Findings.Done);

        /* #4036's round-2 review, finding 2: the reports wait for the alerts to be done, not merely to be waiting out
           a failure, so no report is rewritten before its alert is rebuilt. */
        Assert.False(progress.Reports.Done);
        Assert.Equal(30L, await ScalarAsync(connection, $"SELECT count(*) FROM pg_deadlocks WHERE {PgDeadlockLogParser.RawGraphHashSql("deadlock_hash", "graph_text")}", ct));

        /* Failures 2, 3 and 4 come after 0, 1 and 3 skipped ticks; the fourth stops the stage, and the reports run
           on that tick. The alert keys start only then, and give up after their own four failures. */
        var failuresByTick = new List<int>();
        var reportsDoneByTick = new List<bool>();
        for (var tick = 0; tick < 14; tick++)
        {
            await TickAsTheWorkerAsync(connection, progress, s_key, logger, ct);
            failuresByTick.Add(progress.Alerts.ConsecutiveFailures);
            reportsDoneByTick.Add(progress.Reports.Done);
        }

        Assert.Equal([2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 4, 4, 4, 4], failuresByTick);
        Assert.Equal([false, false, false, false, false, false, true, true, true, true, true, true, true, true], reportsDoneByTick);
        Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM pg_deadlocks WHERE {PgDeadlockLogParser.RawGraphHashSql("deadlock_hash", "graph_text")}", ct));
        Assert.True(progress.Alerts.Done);
        Assert.True(progress.Alerts.GaveUp);
        Assert.True(progress.AlertKeys.GaveUp);
        Assert.True(progress.FindingAlerts.GaveUp);
        Assert.Equal(3 * PgDeadlockRemask.MaxConsecutiveStageFailures, logger.Warnings);

        /* #4012's review, finding 5: a stage that gave up is not given up for the life of the process. Within the day
           it stays given up; a day after, it is tried again from its start, and with its table back it finishes.
           #4036's round-2 review, finding 1: through the worker's own gate, which must still let the tick run once
           every stage has finished or given up (Done is true then; Pending is what the worker reads). */
        await ExecuteAsync(connection, "ALTER TABLE config_alert_log_away RENAME TO config_alert_log", ct);
        Assert.True(progress.Done);
        Assert.True(progress.Pending);
        await TickAsTheWorkerAsync(connection, progress, s_key, logger, ct);
        Assert.True(progress.Alerts.GaveUp);
        foreach (var stage in progress.Stages.Where(s => s.GaveUp))
        {
            stage.GaveUpUtc = DateTime.UtcNow - PgDeadlockRemask.RetryGivenUpAfter - TimeSpan.FromMinutes(1);
        }

        await TickAsTheWorkerAsync(connection, progress, s_key, logger, ct);
        Assert.True(progress.Done);
        Assert.All(progress.Stages, stage => Assert.False(stage.GaveUp, stage.Name));
        Assert.False(progress.Pending);
    }

    /// <summary>
    /// #5634: a stage that fails twice and then succeeds logs ONE information line naming the stage and the two
    /// failed passes; the warnings stop at the last failure, so without it nothing says the stage came back.
    /// </summary>
    [Fact]
    public async Task AStageThatRecoversAfterFailures_LogsOneRecoveryLine_WithTheFailureCount()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        await PlantRawReportsAsync(connection, 5, DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddDays(-2), ct);

        /* The alert stage's table is away for two passes (the second waits one tick out), then back. */
        await ExecuteAsync(connection, "ALTER TABLE config_alert_log RENAME TO config_alert_log_away", ct);
        var logger = new CountingLogger();
        var progress = new PgDeadlockRemask.RemaskProgress();
        await TickAsTheWorkerAsync(connection, progress, s_key, logger, ct);
        await TickAsTheWorkerAsync(connection, progress, s_key, logger, ct);
        Assert.Equal(2, progress.Alerts.ConsecutiveFailures);
        Assert.DoesNotContain(logger.Informations, line => line.Contains("recovered", StringComparison.Ordinal));

        await ExecuteAsync(connection, "ALTER TABLE config_alert_log_away RENAME TO config_alert_log", ct);
        for (var tick = 0; tick < 6 && progress.Pending; tick++)
        {
            await TickAsTheWorkerAsync(connection, progress, s_key, logger, ct);
        }

        Assert.Equal(0, progress.Alerts.ConsecutiveFailures);

        /* The other two alert-table stages fail on the same missing table, so each logs its own line, once. */
        var recovered = Assert.Single(logger.Informations, line => line.Contains("stored alert rows recovered", StringComparison.Ordinal));
        Assert.Contains("2 earlier", recovered, StringComparison.Ordinal);
        Assert.All(progress.Stages, stage => Assert.True(
            logger.Informations.Count(line => line.Contains($"stored {stage.Name} rows recovered", StringComparison.Ordinal)) <= 1, stage.Name));
    }

    /// <summary>
    /// #5634: a stage that never failed logs no recovery line on a clean pass.
    /// </summary>
    [Fact]
    public async Task ACleanPassWithNoEarlierFailure_LogsNoRecoveryLine()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        await PlantRawReportsAsync(connection, 5, DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddDays(-2), ct);

        var logger = new CountingLogger();
        var progress = new PgDeadlockRemask.RemaskProgress();
        for (var tick = 0; tick < 6 && progress.Pending; tick++)
        {
            await TickAsTheWorkerAsync(connection, progress, s_key, logger, ct);
        }

        Assert.True(progress.Done);
        Assert.Equal(0, logger.Warnings);
        Assert.NotEmpty(logger.Informations);
        Assert.DoesNotContain(logger.Informations, line => line.Contains("recovered", StringComparison.Ordinal));
    }

    /// <summary>
    /// #4036's round-2 review, finding 2(b): an alert stage that fails once (no ticks skipped) must not let the
    /// reports run in that tick. A report rewritten before its alert is rebuilt leaves the alert naming a hash no
    /// report carries, and the alert-key stage then keys it: cut from its report for good. The alert must end naming
    /// its report's new identity.
    /// </summary>
    [Fact]
    public async Task AnAlertStageFailure_DoesNotLetTheReportsRunAheadOfIt()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        var now = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddHours(12);
        await PlantRawReportsAsync(connection, 5, now.AddDays(-2), ct);
        var first = await ReadFirstRawReportAsync(connection, ct);
        await PlantAlertAsync(connection, now.AddDays(-2), null, AlertContextSerializer.Serialize(
            new AlertContext { Incidents = [new AlertIncident(first.Hash, [first.Victim!])] }), ct);

        /* One failure of the alert stage: its table is away for one tick. */
        await ExecuteAsync(connection, "ALTER TABLE config_alert_log RENAME TO config_alert_log_away", ct);
        var progress = new PgDeadlockRemask.RemaskProgress();
        await TickAsTheWorkerAsync(connection, progress, s_key, NullLoggerFor(), ct);
        Assert.Equal(1, progress.Alerts.ConsecutiveFailures);
        Assert.Equal(0, progress.Alerts.SkipTicks);
        Assert.False(progress.Reports.Done);
        Assert.Equal(5L, await ScalarAsync(connection, $"SELECT count(*) FROM pg_deadlocks WHERE {PgDeadlockLogParser.RawGraphHashSql("deadlock_hash", "graph_text")}", ct));

        await ExecuteAsync(connection, "ALTER TABLE config_alert_log_away RENAME TO config_alert_log", ct);
        await TickAsTheWorkerAsync(connection, progress, s_key, NullLoggerFor(), ct);
        Assert.True(progress.Done);
        Assert.All(progress.Stages, stage => Assert.False(stage.GaveUp, stage.Name));

        var reportHash = await ScalarTextAsync(connection, $"SELECT deadlock_hash FROM pg_deadlocks WHERE victim_pid = {first.VictimPid}", ct);
        var alertKey = SingleIncidentKey(Assert.Single(await ReadAlertsAsync(connection, ct)).Context);
        Assert.Equal(PgDeadlockRemask.RemaskedIncident(first.OccurredAt, first.VictimPid, 2, first.Graph).DedupKey, reportHash);
        Assert.Equal(reportHash, alertKey);
    }

    /// <summary>
    /// #4036's round-2 review, finding 2(a): the alert-key stage waits for the reports to be rewritten by a clean
    /// walk, not for a report stage that gave up. An alert already rebuilt to its raw report's new identity finds no
    /// report by it while the report is raw, and keying it then would cut it from the report for good. Once the
    /// reports' day-later retry rewrites the report, the alert names it.
    /// </summary>
    [Fact]
    public async Task TheAlertKeys_WaitForAReportStageThatGaveUp()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        var now = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddHours(12);
        await PlantRawReportsAsync(connection, 5, now.AddDays(-2), ct);
        var first = await ReadFirstRawReportAsync(connection, ct);
        await PlantAlertAsync(connection, now.AddDays(-2), null, AlertContextSerializer.Serialize(
            new AlertContext { Incidents = [new AlertIncident(first.Hash, [first.Victim!])] }), ct);
        var newIdentity = PgDeadlockRemask.RemaskedIncident(first.OccurredAt, first.VictimPid, 2, first.Graph).DedupKey;

        /* The alerts are rebuilt (the alert names its report's new identity), then the report stage gives up with
           its reports still raw, as four failures in a row leave it. */
        var progress = new PgDeadlockRemask.RemaskProgress();
        while (!progress.Alerts.Done)
        {
            var (next, _, _, _) = await PgDeadlockRemask.RemaskStoredAlertsAsync(connection, progress.AlertCursor, null, true, null, ct);
            progress.AlertCursor = next;
            progress.Alerts.Done = next is null;
        }

        Assert.Equal(newIdentity, SingleIncidentKey(Assert.Single(await ReadAlertsAsync(connection, ct)).Context));
        progress.Reports.Done = true;
        progress.Reports.GaveUp = true;
        progress.Reports.GaveUpUtc = DateTime.UtcNow;

        await TickAsTheWorkerAsync(connection, progress, s_key, NullLoggerFor(), ct);
        Assert.Equal(0, progress.AlertKeys.Walks);
        Assert.False(progress.AlertKeys.Done);
        Assert.Equal(newIdentity, SingleIncidentKey(Assert.Single(await ReadAlertsAsync(connection, ct)).Context));

        /* A day later the reports are tried again and rewritten; the alert keys run then, and the alert still names
           its report. */
        progress.Reports.GaveUpUtc = DateTime.UtcNow - PgDeadlockRemask.RetryGivenUpAfter - TimeSpan.FromMinutes(1);
        await TickAsTheWorkerAsync(connection, progress, s_key, NullLoggerFor(), ct);
        Assert.True(progress.Done);
        Assert.All(progress.Stages, stage => Assert.False(stage.GaveUp, stage.Name));
        Assert.Equal(newIdentity, await ScalarTextAsync(connection, $"SELECT deadlock_hash FROM pg_deadlocks WHERE victim_pid = {first.VictimPid}", ct));
        Assert.Equal(newIdentity, SingleIncidentKey(Assert.Single(await ReadAlertsAsync(connection, ct)).Context));
    }

    /// <summary>
    /// #4036's round-2 review, finding 2(c): an incident the pass rebuilt from its raw report carries a marker, so a
    /// later walk never keys it, even with the key and while its report is still raw, when its new identity finds
    /// nothing. The marker is its own property: the key is the live alert's, the cooldown seed's anchored match still
    /// finds it, and every reader ignores the marker.
    /// </summary>
    [Fact]
    public void ARebuiltIncident_IsMarked_AndNoWalkKeysIt()
    {
        var at = new DateTime(2026, 8, 26, 22, 25, 24, 100);
        var rawHash = PgDeadlockLogParser.HashOf(LegacyGraph);
        var goneHash = PgDeadlockLogParser.HashOf("a report retention dropped");
        var built = PgDeadlockRemask.RemaskedIncident(at, 3101, 2, LegacyGraph);
        var legacy = new AlertContext
        {
            Incidents =
            [
                new AlertIncident(rawHash, [AlertContextBuilders.TruncateText(LegacyVictimStatement)]),
                new AlertIncident(goneHash, ["UPDATE creds SET pw = 'Leak4012' WHERE id = 7"]),
            ],
        };

        /* The report is raw: found by its raw hash, and not by its new identity. */
        PgDeadlockRemask.ResolvedReport WhileRaw(string key) =>
            key == rawHash ? new(PgDeadlockRemask.ReportState.Raw, built) : new(PgDeadlockRemask.ReportState.Missing, null);

        var first = PgDeadlockRemask.RemaskAlert(AlertContextSerializer.Serialize(legacy), null, WhileRaw, s_key, reportsMayBeRaw: true);
        Assert.NotNull(first);
        var dto = Assert.IsType<AlertContextDto>(JsonSerializer.Deserialize<AlertContextDto>(first.Value.ContextJson));
        Assert.Equal(built.DedupKey, dto.Incidents![0].DedupKey);
        Assert.Equal(s_key.DeadlockAlertKey(goneHash), dto.Incidents[1].DedupKey);
        Assert.Equal(Marked(AlertContextSerializer.Serialize(new AlertContext
        {
            Incidents = [built, new AlertIncident(s_key.DeadlockAlertKey(goneHash), [PgLogTextRedactor.WithheldStatement])],
        }), 0), first.Value.ContextJson);
        Assert.DoesNotContain(rawHash, first.Value.ContextJson, StringComparison.Ordinal);
        Assert.DoesNotContain(goneHash, first.Value.ContextJson, StringComparison.Ordinal);

        /* Dedupe is unchanged: the cooldown seed's anchored match finds the live alert's key. Readers ignore the
           marker. */
        Assert.True(AlertContextSerializer.ContextJsonContainsDedupKey(first.Value.ContextJson, built.DedupKey));
        Assert.True(AlertContextSerializer.TryDeserialize(first.Value.ContextJson, out var read));
        Assert.Equal(built.DedupKey, read.Incidents![0].DedupKey);

        /* Walked again with the key while the report is still raw, by the alert stage or the alert-key stage: the
           rebuilt incident finds nothing by its new identity, and is left as it is. */
        Assert.Null(PgDeadlockRemask.RemaskAlert(first.Value.ContextJson, null, WhileRaw, s_key, reportsMayBeRaw: true));
        Assert.Null(PgDeadlockRemask.RemaskAlert(first.Value.ContextJson, null, WhileRaw, s_key));
    }

    /// <summary>
    /// #4036's round-2 review, findings 2 and 3: #4022's pass (on dev before this one) rebuilt incidents without a
    /// marker. While a report may be raw, the alert stage keys an unresolvable key only in a row no pass has
    /// rewritten; a row #4022 rewrote may hold a still-raw report's new identity, has nothing else to rewrite, and is
    /// not written at all. The alert-key stage, after every report is rewritten, keys what is left.
    /// </summary>
    [Fact]
    public void AnUnmarkedRebuiltRow_WaitsForTheAlertKeys()
    {
        var at = new DateTime(2026, 8, 26, 22, 25, 24, 100);
        var built = PgDeadlockRemask.RemaskedIncident(at, 3101, 2, LegacyGraph);
        var rebuiltBy4022 = AlertContextSerializer.Serialize(new AlertContext { Incidents = [built] });
        static PgDeadlockRemask.ResolvedReport Missing(string key) => new(PgDeadlockRemask.ReportState.Missing, null);

        /* While a report may be raw, the key is left as it is; the statement, which nothing can be re-derived from, is
           withheld whatever rule wrote it (the repair pass rebuilds it from the report's graph once it is found). */
        var early = PgDeadlockRemask.RemaskAlert(rebuiltBy4022, null, Missing, s_key, reportsMayBeRaw: true);
        Assert.NotNull(early);
        Assert.Contains(built.DedupKey, early.Value.ContextJson, StringComparison.Ordinal);
        Assert.DoesNotContain(s_key.DeadlockAlertKey(built.DedupKey), early.Value.ContextJson, StringComparison.Ordinal);

        var keyed = PgDeadlockRemask.RemaskAlert(rebuiltBy4022, null, Missing, s_key);
        Assert.NotNull(keyed);
        Assert.Contains(s_key.DeadlockAlertKey(built.DedupKey), keyed.Value.ContextJson, StringComparison.Ordinal);
    }

    /// <summary>
    /// #4036's round-2 review, finding 3 (#4035): no re-mask write binds a raw report hash or a literal as a VALUE.
    /// A trigger records what each UPDATE of the alert log and the reports writes, which is what the statement bound
    /// (<c>SET context_json = $1, detail_text = $2</c>; the report's <c>$5</c>..<c>$7</c>): with the key, the alert
    /// stage keys an incident whose report is gone in the same write that normalizes its row, rather than binding its
    /// raw hash back and keying it on a later walk.
    /// </summary>
    [Fact]
    public async Task NoRemaskWriteBindsARawReportHashAsAValue()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        var now = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddHours(12);
        await PlantRawReportsAsync(connection, 5, now.AddDays(-2), ct);
        var first = await ReadFirstRawReportAsync(connection, ct);
        var goneHash = PgDeadlockLogParser.HashOf("a report retention dropped");
        var legacy = new AlertContext
        {
            Incidents =
            [
                new AlertIncident(first.Hash, [first.Victim!]),
                new AlertIncident(goneHash, ["UPDATE creds SET pw = 'Leak4012' WHERE id = 7"]),
            ],
        };
        await PlantAlertAsync(connection, now.AddDays(-2), null, AlertContextSerializer.Serialize(legacy), ct);
        var perEvent = PerEventNotification.Split(legacy, 10)[1].Context;
        await PlantAlertAsync(connection, now.AddDays(-2), AlertContextBuilders.ContextToDetailText(perEvent), AlertContextSerializer.Serialize(perEvent), ct);
        var rawHashes = (await DumpAsync(connection, "SELECT deadlock_hash FROM pg_deadlocks", ct))
            .Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        Assert.Equal(5, rawHashes.Length);

        await ExecuteAsync(connection, @"
CREATE TABLE remask_bound (bound text);
CREATE FUNCTION remask_bound_alert() RETURNS trigger LANGUAGE plpgsql AS $f$
BEGIN
    INSERT INTO remask_bound VALUES (concat_ws('|', NEW.context_json, NEW.detail_text));
    RETURN NEW;
END $f$;
CREATE FUNCTION remask_bound_report() RETURNS trigger LANGUAGE plpgsql AS $f$
BEGIN
    INSERT INTO remask_bound VALUES (concat_ws('|', NEW.deadlock_hash, NEW.victim_statement, NEW.graph_text));
    RETURN NEW;
END $f$;
CREATE TRIGGER remask_bound_alert BEFORE UPDATE ON config_alert_log FOR EACH ROW EXECUTE FUNCTION remask_bound_alert();
CREATE TRIGGER remask_bound_report BEFORE UPDATE ON pg_deadlocks FOR EACH ROW EXECUTE FUNCTION remask_bound_report();", ct);

        var progress = new PgDeadlockRemask.RemaskProgress();
        await TickAsTheWorkerAsync(connection, progress, s_key, NullLoggerFor(), ct);
        Assert.True(progress.Done);
        Assert.False(progress.Pending);

        Assert.True(await ScalarAsync(connection, "SELECT count(*) FROM remask_bound", ct) >= 2 + 5);
        var bound = await DumpAsync(connection, "SELECT bound FROM remask_bound", ct);
        AssertNoSecret(bound);
        Assert.DoesNotContain(goneHash, bound, StringComparison.Ordinal);
        Assert.All(rawHashes, raw => Assert.DoesNotContain(raw, bound, StringComparison.Ordinal));
        Assert.Contains(first.Hash, rawHashes);
        Assert.Contains(s_key.DeadlockAlertKey(goneHash), bound, StringComparison.Ordinal);
    }

    /// <summary>
    /// #4036's round-2 review, finding 4: a row that moves physically during a walk is still reached. A Viewer
    /// dismiss-all writes a new copy of every row, and VACUUM FULL, CLUSTER or pg_repack move every row; a copy that
    /// lands behind a <c>ctid</c> cursor during an otherwise clean walk was never read, and the stage was marked done
    /// over it. CLUSTER is the deterministic stand-in here: run after the walk's first row, it moves a raw alert that
    /// sorts after a full page of current ones to the table's first block. Paged by <c>alert_time</c>, which no
    /// UPDATE or relocation changes, the walk still reaches it.
    /// </summary>
    [Fact]
    public async Task AnAlertMovedBehindTheWalk_IsStillReached()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        var now = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddHours(12);

        /* A full page of alerts in #4005's form, then one raw alert, later than all of them, on a server whose id
           sorts first, so CLUSTER on (server_id, metric_name, alert_time) puts it in the first block. */
        var current = AlertContextSerializer.Serialize(new AlertContext
        {
            Incidents = [new AlertIncident(PgDeadlockLogParser.ReportIdentity(now.AddDays(-3), 7), ["UPDATE t SET a = $1"])],
        });
        await PlantAlertsAsync(connection, PgDeadlockRemask.MaxAlertRowsPerPass, current, now.AddDays(-2), ct);
        var goneHash = PgDeadlockLogParser.HashOf("a report retention dropped");
        await ExecuteAsync(connection, $@"
INSERT INTO config_alert_log
    (alert_time, server_id, server_name, metric_name, current_value, threshold_value, alert_sent, notification_type, muted, context_json)
VALUES ('{now.AddDays(-1):yyyy-MM-dd HH:mm:ss}', 1, 'first', '{AlertEngine.DeadlockWatermarkMetric}', 1, 1, true, 'webhook', false,
        '{AlertContextSerializer.Serialize(new AlertContext { Incidents = [new AlertIncident(goneHash, ["UPDATE creds SET pw = 'Leak4012' WHERE id = 7"])] }).Replace("'", "''", StringComparison.Ordinal)}')", ct);

        var moved = false;
        string? movedTo = null;
        var progress = new PgDeadlockRemask.RemaskProgress
        {
            RowCounted = (stage, _) =>
            {
                if (moved || stage.Name != "alert")
                {
                    return;
                }

                moved = true;
                using var mover = new NpgsqlConnection(scratch.ConnectionString);
                mover.Open();
                using var cluster = new NpgsqlCommand("CLUSTER config_alert_log USING idx_config_alert_log_time", mover);
                cluster.ExecuteNonQuery();
                using var where = new NpgsqlCommand("SELECT ctid::text FROM config_alert_log WHERE server_id = 1", mover);
                movedTo = (string?)where.ExecuteScalar();
            },
        };

        /* No key, so the alert-key stage waits and cannot rescue a row the alert stage missed: the alert stage alone
           must reach it. */
        await TickAsTheWorkerAsync(connection, progress, null, NullLoggerFor(), ct);
        Assert.True(moved);

        /* Behind every row the walk's first page read. */
        Assert.Equal("(0,1)", movedTo);
        Assert.True(progress.Alerts.Done);
        Assert.False(progress.Alerts.GaveUp);

        /* The walk that met it rewrote it, so a second, clean walk was needed; a walk that missed it is clean at once. */
        Assert.Equal(2, progress.Alerts.Walks);
        var dump = await DumpAsync(connection, "SELECT context_json FROM config_alert_log WHERE server_id = 1", ct);
        AssertNoSecret(dump);
        /* The report is gone, so the statement text is withheld whole: nothing can be re-derived from it. */
        Assert.True(AlertContextSerializer.TryDeserialize(dump, out var context));
        Assert.Equal(PgLogTextRedactor.WithheldStatement, Assert.Single(Assert.Single(context.Incidents!).InvolvedObjects));
    }

    /* The expected context of a rewritten alert: its incidents at the given positions carry the rebuilt marker,
       after their other members. */
    private static string Marked(string json, params int[] incidents)
    {
        var root = System.Text.Json.Nodes.JsonNode.Parse(json)!.AsObject();
        foreach (var index in incidents)
        {
            root["Incidents"]![index]!.AsObject()[PgDeadlockRemask.RebuiltIncidentMarker] = true;
        }

        return root.ToJsonString();
    }

    private static string SingleIncidentKey(string contextJson) =>
        Assert.Single(Assert.IsType<AlertContextDto>(JsonSerializer.Deserialize<AlertContextDto>(contextJson)).Incidents!).DedupKey;

    /* One hourly tick as DarlingWorker runs it: RunAsync behind the worker's own gate, which
       TheWorkerRunsTheRemaskWithOrWithoutAKey pins the worker to. */
    private static async Task TickAsTheWorkerAsync(
        NpgsqlConnection connection, PgDeadlockRemask.RemaskProgress progress, PgLogHashKey? key,
        Microsoft.Extensions.Logging.ILogger logger, CancellationToken ct)
    {
        if (progress.Pending)
        {
            await PgDeadlockRemask.RunAsync(connection, progress, key, logger, ct);
        }
    }

    /// <summary>
    /// #4012's review: a cancel mid-page (the tick's budget) keeps the cursor at the last row the page finished, so
    /// the next tick resumes after it rather than reading the page again; and the driver ends quietly on its cancel,
    /// leaving each cursor where it stood.
    /// </summary>
    [Fact]
    public async Task ABudgetCancel_KeepsTheCursorAtTheLastFinishedRow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        await PlantRawReportsAsync(connection, 40, DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddDays(-2), ct);

        using var budget = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var finished = new List<PgDeadlockRemask.ReportCursor>();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => PgDeadlockRemask.RemaskStoredReportsAsync(connection, null, (row, _) =>
        {
            /* Each planted report is its own batch, so every row closes one. */
            finished.Add(Assert.NotNull(row));
            if (finished.Count == 10)
            {
                budget.Cancel();
            }
        }, budget.Token));

        Assert.Equal(10, finished.Count);
        Assert.Equal(30L, await ScalarAsync(connection, $"SELECT count(*) FROM pg_deadlocks WHERE {PgDeadlockLogParser.RawGraphHashSql("deadlock_hash", "graph_text")}", ct));

        /* The driver, handed that cursor, resumes after the tenth row: the ten are not read again. */
        var progress = new PgDeadlockRemask.RemaskProgress { ReportCursor = finished[^1] };
        progress.Alerts.Done = true;
        var (_, examined, rewritten, _) = await PgDeadlockRemask.RemaskStoredReportsAsync(connection, progress.ReportCursor, null, ct);
        Assert.Equal(30, rewritten);

        /* The cursor is the last finished batch, with no hash in it (#4035), so not one of the ten is read again. */
        Assert.Equal(30, examined);

        /* Canceled before it starts, the driver returns quietly and moves no cursor. */
        using var spent = new CancellationTokenSource();
        await spent.CancelAsync();
        await PgDeadlockRemask.RunAsync(connection, progress, s_key, NullLoggerFor(), spent.Token);
        Assert.Equal(finished[^1], progress.ReportCursor);
        Assert.False(progress.Reports.Done);
    }

    /// <summary>
    /// #4012's review (#4035): no statement of the pass carries a literal or a raw report's hash, in its text or as a
    /// parameter, where <c>log_min_duration_statement</c> would write it into the store's own log. Read from the
    /// driver's log of every command the pass runs.
    /// </summary>
    [Fact]
    public async Task NoStatementOfThePass_CarriesALiteralOrARawReportHash()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        var now = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddHours(12);
        var at = now.AddDays(-2);
        await PlantRawReportsAsync(connection, 2, at, ct);
        var first = await ReadFirstRawReportAsync(connection, ct);
        await PlantAsync(connection, at, at, 3101, "timed", PgDeadlockLogParser.HashOf(LegacyGraph), LegacyVictimStatement, LegacyGraph, ct);
        var untimedGraph = LegacyGraph.Replace("accounts", "ledgers", StringComparison.Ordinal);
        await PlantAsync(connection, at, at, 3103, "untimed", PgDeadlockLogParser.HashOf(untimedGraph), LegacyVictimStatement, untimedGraph, ct);
        await ExecuteAsync(connection, "UPDATE pg_deadlocks SET occurred_at = NULL WHERE victim_pid = 3103", ct);

        var goneHash = PgDeadlockLogParser.HashOf("a report retention dropped");
        var legacy = new AlertContext
        {
            Incidents =
            [
                new AlertIncident(first.Hash, [first.Victim!]),
                new AlertIncident(goneHash, ["UPDATE creds SET pw = 'Leak4012' WHERE id = 7"]),
            ],
        };
        await PlantAlertAsync(connection, at, AlertContextBuilders.ContextToDetailText(legacy), AlertContextSerializer.Serialize(legacy), ct);
        var (legacyDrillDown, legacyStory) = LegacyFinding();
        await PlantFindingAsync(connection, 1, now.AddDays(-1), legacyDrillDown, legacyStory, ct);
        var (metric, findingContext) = LegacyFindingAlert(legacyDrillDown, legacyStory, "4012dead00000000");
        await PlantAlertAsync(connection, now.AddDays(-1), null, findingContext, ct, metric);
        var rawHashes = (await DumpAsync(connection, "SELECT deadlock_hash FROM pg_deadlocks", ct))
            .Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Append(goneHash)
            .ToList();
        Assert.Equal(5, rawHashes.Count);

        using var sent = new SentStatements();
        var builder = new NpgsqlDataSourceBuilder(scratch.ConnectionString);
        builder.UseLoggerFactory(sent);
        builder.EnableParameterLogging();
        await using (var logged = builder.Build())
        await using (var pass = await logged.OpenConnectionAsync(ct))
        {
            var progress = new PgDeadlockRemask.RemaskProgress();
            await PgDeadlockRemask.RunAsync(pass, progress, s_key, NullLoggerFor(), ct);
            Assert.True(progress.Done);
        }

        var all = string.Join("\n", sent.Messages);
        Assert.Contains(PgDeadlockRemask.ReportUpdateSql, all, StringComparison.Ordinal);
        Assert.Contains(PgDeadlockRemask.ReportUpdateOwnBatchSql, all, StringComparison.Ordinal);
        Assert.Contains(PgDeadlockRemask.AlertUpdateSql, all, StringComparison.Ordinal);
        Assert.Contains(PgDeadlockRemask.FindingUpdateSql, all, StringComparison.Ordinal);
        Assert.Contains(PgDeadlockRemask.FindingAlertUpdateSql, all, StringComparison.Ordinal);
        Assert.Contains(PgDeadlockRemask.RemaskReport(at, 3101, LegacyGraph).DeadlockHash, all, StringComparison.Ordinal);
        AssertNoSecret(all);
        Assert.All(rawHashes, hash => Assert.DoesNotContain(hash, all, StringComparison.Ordinal));
    }

    /* Keeps what the driver logs, each command's text with its parameter values. */
    private sealed class SentStatements : Microsoft.Extensions.Logging.ILoggerFactory, Microsoft.Extensions.Logging.ILogger
    {
        public System.Collections.Concurrent.ConcurrentQueue<string> Messages { get; } = new();

        public Microsoft.Extensions.Logging.ILogger CreateLogger(string categoryName) => this;

        public void AddProvider(Microsoft.Extensions.Logging.ILoggerProvider provider)
        {
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

        public void Log<TState>(Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Messages.Enqueue(formatter(state, exception));

        public void Dispose()
        {
        }
    }


    /// <summary>
    /// #4012's review, finding 1: without a log-hash key (an untrusted key directory or ACL, an unreadable key file,
    /// DPAPI after the service moved machines) the reports, alerts, findings and finding alerts are re-masked all the
    /// same; only the alert-key stage waits, says so once, and is never counted done. Given a key later, it runs.
    /// </summary>
    [Fact]
    public async Task WithoutAKey_EveryStageButTheAlertKeysRuns()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        var now = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddHours(12);

        await PlantRawReportsAsync(connection, 20, now.AddDays(-3), ct);
        var first = await ReadFirstRawReportAsync(connection, ct);
        await PlantAlertAsync(connection, now.AddDays(-3), null, AlertContextSerializer.Serialize(
            new AlertContext { Incidents = [new AlertIncident(first.Hash, [first.Victim!])] }), ct);
        var goneHash = PgDeadlockLogParser.HashOf("a report retention dropped");
        await PlantAlertAsync(connection, now.AddDays(-2), null, AlertContextSerializer.Serialize(new AlertContext
        {
            Incidents = [new AlertIncident(goneHash, ["UPDATE creds SET pw = 'Leak4012' WHERE id = 7"])],
        }), ct);
        var (legacyDrillDown, legacyStory) = LegacyFinding();
        var analysedAt = now.AddDays(-1);
        await PlantFindingAsync(connection, 1, analysedAt, legacyDrillDown, legacyStory, ct, storyPathHash: "4012abcd00000000");
        var (findingMetric, findingContext) = LegacyFindingAlert(legacyDrillDown, legacyStory, "4012abcd00000000");
        await PlantAlertAsync(connection, analysedAt.AddMinutes(2), null, findingContext, ct, findingMetric);

        var logger = new CountingLogger();
        var progress = new PgDeadlockRemask.RemaskProgress();
        await PgDeadlockRemask.RunAsync(connection, progress, null, logger, ct);
        await PgDeadlockRemask.RunAsync(connection, progress, null, logger, ct);

        Assert.True(progress.Alerts.Done && progress.Reports.Done && progress.Findings.Done && progress.FindingAlerts.Done);
        Assert.False(progress.Alerts.GaveUp || progress.Reports.GaveUp || progress.Findings.GaveUp || progress.FindingAlerts.GaveUp);
        Assert.False(progress.AlertKeys.Done);
        Assert.False(progress.AlertKeys.GaveUp);
        Assert.Equal(0, progress.AlertKeys.Walks);
        Assert.False(progress.Done);
        Assert.Equal(1, logger.Warnings);

        Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM pg_deadlocks WHERE {PgDeadlockLogParser.RawGraphHashSql("deadlock_hash", "graph_text")}", ct));
        var tables = await DumpTablesAsync(connection, ct);
        AssertNoSecret(tables);
        Assert.DoesNotContain(first.Hash, tables, StringComparison.Ordinal);
        Assert.DoesNotContain(PgDeadlockLogParser.HashOf(LegacyGraph), tables, StringComparison.Ordinal);

        /* The alert whose report is gone has its statement normalized, and keeps its key until there is one to key
           it with. */
        Assert.Contains(goneHash, tables, StringComparison.Ordinal);
        await PgDeadlockRemask.RunAsync(connection, progress, s_key, logger, ct);
        Assert.True(progress.Done);
        Assert.Equal(1, logger.Warnings);
        Assert.DoesNotContain(goneHash, await DumpTablesAsync(connection, ct), StringComparison.Ordinal);
    }

    /// <summary>
    /// #4012's review, finding 2: a page cut short loses no row's outcome. A tick canceled mid-page (as the row it was
    /// writing committed) after rewriting three reports and leaving two, then a tick that completes the walk over
    /// rows that are all current, must not take that walk for a clean one: the stage walks again, rewrites the report
    /// it left, and is done only then.
    /// </summary>
    [Fact]
    public async Task ACancelMidPage_ThenACompletedWalk_NeverLeavesTheStageDoneOverARawRow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        var from = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddDays(-2);

        /* Five raw reports; the fourth's batch also holds a raw twin (the same time and victim, another graph), which
           the rewrite tells from it by its position among the place's raw hashes; then three reports already current. */
        await PlantRawReportsAsync(connection, 5, from, ct);
        await ExecuteAsync(connection, @"
INSERT INTO pg_deadlocks
    (collection_id, collection_time, server_id, server_name, occurred_at, victim_pid, participant_count, deadlock_hash, lock_modes, resources, victim_statement, graph_text)
SELECT collection_id + 100, collection_time, server_id, server_name, occurred_at, victim_pid, participant_count,
       upper(left(encode(sha256(convert_to(graph_text || ' twin', 'UTF8')), 'hex'), 32)), lock_modes, resources, victim_statement, graph_text || ' twin'
FROM pg_deadlocks
WHERE victim_pid = 10004", ct);
        for (var i = 0; i < 3; i++)
        {
            var at = from.AddMinutes(10 + i);
            var current = Assert.Single(PgDeadlockLogParser.Extract(Report(at, 7101 + i, 7201 + i)));
            await PlantAsync(connection, at.AddMinutes(1), at, 7101 + i, "C" + i, current.DeadlockHash, current.VictimStatement, current.GraphText, ct);
        }

        /* The fifth report as the row being written when the cancel lands, its commit landing with it. */
        var fifth = await DumpAsync(connection, "SELECT occurred_at FROM pg_deadlocks WHERE victim_pid = 10005", ct);
        Assert.NotEmpty(fifth);
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var progress = new PgDeadlockRemask.RemaskProgress();
        var counted = 0;
        progress.RowCounted = (stage, _) =>
        {
            if (!ReferenceEquals(stage, progress.Reports) || ++counted != 5)
            {
                return;
            }

            using var other = new NpgsqlConnection(scratch.ConnectionString);
            other.Open();
            using var read = new NpgsqlCommand("SELECT occurred_at, graph_text FROM pg_deadlocks WHERE victim_pid = 10005", other);
            DateTime occurredAt;
            string graphText;
            using (var reader = read.ExecuteReader())
            {
                Assert.True(reader.Read());
                occurredAt = reader.GetDateTime(0);
                graphText = reader.GetString(1);
            }

            var (victim, graph, hash) = PgDeadlockRemask.RemaskReport(occurredAt, 10005, graphText);
            using var write = new NpgsqlCommand("UPDATE pg_deadlocks SET victim_statement = $1, graph_text = $2, deadlock_hash = $3 WHERE victim_pid = 10005", other);
            write.Parameters.Add(new NpgsqlParameter { Value = (object?)victim ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
            write.Parameters.AddWithValue(graph);
            write.Parameters.AddWithValue(hash);
            Assert.Equal(1, write.ExecuteNonQuery());
            budget.Cancel();
        };

        await PgDeadlockRemask.RunAsync(connection, progress, s_key, NullLoggerFor(), budget.Token);
        Assert.False(progress.Reports.Done);
        Assert.Equal(5, counted);
        /* The fourth and its twin were both rewritten before the cancel; the fifth by the callback. */
        Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM pg_deadlocks WHERE {PgDeadlockLogParser.RawGraphHashSql("deadlock_hash", "graph_text")}", ct));
        Assert.Equal(2L, await ScalarAsync(connection, "SELECT count(*) FROM pg_deadlocks WHERE victim_pid = 10004 AND graph_text NOT LIKE '%''4721''%'", ct));

        /* The next tick completes the walk over current rows. */
        progress.RowCounted = null;
        await PgDeadlockRemask.RunAsync(connection, progress, s_key, NullLoggerFor(), ct);

        Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM pg_deadlocks WHERE {PgDeadlockLogParser.RawGraphHashSql("deadlock_hash", "graph_text")}", ct));
        Assert.True(progress.Reports.Done);
        Assert.False(progress.Reports.GaveUp);
        Assert.True(progress.Reports.Walks >= 2);
    }

    /// <summary>
    /// A report walk the slice's budget cuts after a finished batch resumes at its cursor on the next tick and is
    /// not an unclean one: the stage finishes (a second walk, clean, ends it) and does not give up. A second walk
    /// that rewrites nothing and is cut at a batch boundary the same way is done after the slices that follow.
    /// </summary>
    [Fact]
    public async Task AReportWalkCutAtABatchBoundary_ResumesFinishesAndIsDone()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        await PlantRawReportsAsync(connection, PgDeadlockRemask.MaxReportRowsPerPass + 150, DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddDays(-2), ct);

        /* The budget ends the first tick part-way through the report stage's first page; each report is a batch of its own. */
        using var cut = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var progress = new PgDeadlockRemask.RemaskProgress();
        var counted = 0;
        progress.RowCounted = (stage, outcome) =>
        {
            if (ReferenceEquals(stage, progress.Reports) && outcome == PgDeadlockRemask.RowOutcome.Rewritten && ++counted == 40)
            {
                cut.Cancel();
            }
        };
        await PgDeadlockRemask.RunAsync(connection, progress, s_key, NullLoggerFor(), cut.Token);

        Assert.True(progress.Alerts.Done);
        Assert.False(progress.Reports.WalkInterrupted);
        Assert.False(progress.Reports.Done);
        Assert.NotNull(progress.ReportCursor);

        progress.RowCounted = null;
        for (var tick = 0; tick < 6 && !progress.Reports.Done; tick++)
        {
            await TickAsTheWorkerAsync(connection, progress, s_key, NullLoggerFor(), ct);
        }

        Assert.True(progress.Reports.Done);
        Assert.False(progress.Reports.GaveUp);
        Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM pg_deadlocks WHERE {PgDeadlockLogParser.RawGraphHashSql("deadlock_hash", "graph_text")}", ct));

        /* Nothing is left to rewrite: a walk cut at a batch boundary and finished over later slices is clean. */
        using var secondCut = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var second = new PgDeadlockRemask.RemaskProgress();
        var seen = 0;
        second.RowCounted = (stage, _) =>
        {
            if (ReferenceEquals(stage, second.Reports) && ++seen == 40)
            {
                secondCut.Cancel();
            }
        };
        await PgDeadlockRemask.RunAsync(connection, second, s_key, NullLoggerFor(), secondCut.Token);
        Assert.False(second.Reports.WalkInterrupted);
        Assert.False(second.Reports.Done);

        second.RowCounted = null;
        for (var tick = 0; tick < 6 && !second.Reports.Done; tick++)
        {
            await TickAsTheWorkerAsync(connection, second, s_key, NullLoggerFor(), ct);
        }

        Assert.True(second.Reports.Done);
        Assert.False(second.Reports.GaveUp);
        Assert.Equal(1, second.Reports.Walks);
    }

    /// <summary>
    /// One backend the victim of two deadlocks within a second, in a store written before the upgrade, is two raw
    /// reports at one place (server, collection time, occurred time, victim pid). The anchor names each by its
    /// position among the place's raw hashes, so both are rewritten in one walk, each with its own graph's values,
    /// and the walk fails nothing.
    /// </summary>
    [Fact]
    public async Task TwoRawReportsAtOnePlace_AreBothRewritten_EachWithItsOwnGraph()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        var at = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddDays(-2);
        var other = LegacyGraph.Replace("UPDATE accounts SET pin = '47Q1'", "UPDATE ledgers SET pin = '47Q1'", StringComparison.Ordinal);
        Assert.NotEqual(LegacyGraph, other);
        var graphs = new[] { ("T1", LegacyGraph), ("T2", other) };
        foreach (var (shape, graph) in graphs)
        {
            await PlantAsync(connection, at.AddMinutes(1), at, 3101, shape, PgDeadlockLogParser.HashOf(graph), null, graph, ct);
        }

        var (next, examined, rewritten, failed) = await PgDeadlockRemask.RemaskStoredReportsAsync(connection, null, null, ct);
        Assert.Null(next);
        Assert.Equal(2, examined);
        Assert.Equal(2, rewritten);
        Assert.Equal(0, failed);
        Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM pg_deadlocks WHERE {PgDeadlockLogParser.RawGraphHashSql("deadlock_hash", "graph_text")}", ct));

        /* Each row carries its own graph's values, told apart by the resources column the rewrite never touches. */
        var expected = string.Join("\n", graphs
            .Select(g => (g.Item1, Report: PgDeadlockRemask.RemaskReport(at, 3101, g.Item2)))
            .Select(g => $"transaction 5500, transaction 5501, report {g.Item1}|{g.Report.DeadlockHash}|{g.Report.GraphText}|{g.Report.VictimStatement}")
            .Order(StringComparer.Ordinal));
        Assert.Equal(expected, await DumpAsync(connection, "SELECT resources, deadlock_hash, graph_text, victim_statement FROM pg_deadlocks", ct));
        AssertNoSecret(await DumpAsync(connection, "SELECT victim_statement, graph_text FROM pg_deadlocks", ct));
    }

    /// <summary>
    /// #4012's review, finding 3: a finding sent as an alert before #4005 flattened its deadlock exemplars into the
    /// alert's context, a 300-character JSON prefix with the raw <c>deadlock_hash</c> and a note naming the raw victim
    /// fingerprint, and the prose it was frozen with names it too. The finding-alert stage rewrites them from the
    /// finding's normalized section while the finding is stored, and withholds them once it is gone; either way no
    /// raw hash and no literal is left, and a second pass changes nothing.
    /// </summary>
    [Fact]
    public async Task AFindingAlert_IsRewrittenFromItsFinding_OrWithheld()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        var now = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddHours(12);

        var (legacyDrillDown, legacyStory) = LegacyFinding();
        await PlantFindingAsync(connection, 1, now.AddDays(-1), legacyDrillDown, legacyStory, ct, storyPathHash: "4012abcd00000000");
        var (kept, keptContext) = LegacyFindingAlert(legacyDrillDown, legacyStory, "4012abcd00000000");
        await PlantAlertAsync(connection, now.AddDays(-1).AddMinutes(3), null, keptContext, ct, kept);
        var (gone, goneContext) = LegacyFindingAlert(legacyDrillDown, legacyStory, "4012dead00000000");
        /* Its finding is gone (no finding carries its story hash), recorded since #3721 as every such alert is. */
        await PlantAlertAsync(connection, now.AddDays(-1).AddMinutes(4), null, goneContext, ct, gone);

        /* #4036's round-2 review, finding 6: a row recorded before FindingAlertSectionSince cannot carry the section,
           and its context is not read; planted with one all the same, it is left exactly as it is. */
        var (early, earlyContext) = LegacyFindingAlert(legacyDrillDown, legacyStory, "4012e0e000000000");
        await PlantAlertAsync(connection, PgDeadlockRemask.FindingAlertSectionSince.AddMinutes(-1), null, earlyContext, ct, early);
        Assert.Contains(PgDeadlockLogParser.HashOf(LegacyGraph), keptContext, StringComparison.Ordinal);
        Assert.Contains("47Q1", keptContext, StringComparison.Ordinal);

        var progress = new PgDeadlockRemask.RemaskProgress();
        await PgDeadlockRemask.RunAsync(connection, progress, s_key, NullLoggerFor(), ct);
        Assert.True(progress.Done);
        Assert.Equal(2, progress.FindingAlerts.Walks);

        var alerts = await ReadAlertsAsync(connection, ct);
        Assert.Contains((earlyContext, (string?)null), alerts);
        alerts.Remove((earlyContext, null));
        foreach (var (context, _) in alerts)
        {
            AssertNoSecret(context);
            Assert.DoesNotContain(PgDeadlockLogParser.HashOf(LegacyGraph), context, StringComparison.Ordinal);
        }

        /* The finding is stored: the section reads as the live alert flattens the finding's normalized one. */
        var fingerprint = PgTargetDrillDownCollector.Fingerprint(PgDeadlockLogParser.NormalizeStatement(LegacyVictimStatement))!;
        var rewritten = Assert.Single(alerts, a => a.Context.Contains("{\"Label\":\"Sql Normalized\",\"Value\":\"true\"}", StringComparison.Ordinal)).Context;
        Assert.Contains(JsonSerializer.Serialize("with the victim `" + fingerprint + "`")[1..^1], rewritten, StringComparison.Ordinal);
        Assert.DoesNotContain(PgDeadlockRemask.WithheldBefore4005, rewritten, StringComparison.Ordinal);

        /* The finding is gone: withheld. */
        var withheld = Assert.Single(alerts, a => a.Context.Contains(PgDeadlockRemask.WithheldBefore4005, StringComparison.Ordinal)).Context;
        Assert.DoesNotContain("Sql Normalized", withheld, StringComparison.Ordinal);
        Assert.DoesNotContain("with the victim `", withheld, StringComparison.Ordinal);

        var tablesBefore = await DumpTablesAsync(connection, ct);
        var again = new PgDeadlockRemask.RemaskProgress();
        await PgDeadlockRemask.RunAsync(connection, again, s_key, NullLoggerFor(), ct);
        Assert.Equal(1, again.FindingAlerts.Walks);
        Assert.Equal(tablesBefore, await DumpTablesAsync(connection, ct));
    }

    /// <summary>
    /// #4036's round-2 review, finding 5: another stored run of the same story, newer than the one the alert was sent
    /// for but before the alert was recorded (an on-demand analysis, a rerun that queued no page), is the finding the
    /// page finds. Its exemplar section's other fields are counts and fixed text, which match; its Diagnosis does not.
    /// A different severity or a different window withholds the SQL rather than writing the other run's exemplars
    /// over the alert's. The same finding, window and all, is still rewritten from it.
    /// </summary>
    [Fact]
    public async Task AFindingAlert_WhoseStoryRanAgain_IsWithheld_NotRewrittenFromTheOtherRun()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        var at = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddDays(-1).AddHours(12);
        var (start, otherStart, end) = (at.AddHours(-2), at.AddHours(-3), at.AddHours(-1));
        var (legacyDrillDown, legacyStory) = LegacyFinding();

        /* abcd: the other run's severity differs. beef: its window differs. cafe: one run, the alert's own. */
        await PlantFindingAsync(connection, 1, at, legacyDrillDown, legacyStory, ct, storyPathHash: "4012abcd00000000", windowStart: start, windowEnd: end);
        await PlantFindingAsync(connection, 2, at.AddMinutes(1), legacyDrillDown, legacyStory, ct, storyPathHash: "4012abcd00000000", severity: 0.7, windowStart: start, windowEnd: end);
        await PlantFindingAsync(connection, 3, at, legacyDrillDown, legacyStory, ct, storyPathHash: "4012beef00000000", windowStart: start, windowEnd: end);
        await PlantFindingAsync(connection, 4, at.AddMinutes(1), legacyDrillDown, legacyStory, ct, storyPathHash: "4012beef00000000", windowStart: otherStart, windowEnd: end);
        await PlantFindingAsync(connection, 5, at, legacyDrillDown, legacyStory, ct, storyPathHash: "4012cafe00000000", windowStart: start, windowEnd: end);
        foreach (var hash in new[] { "4012abcd00000000", "4012beef00000000", "4012cafe00000000" })
        {
            var (metric, context) = LegacyFindingAlert(legacyDrillDown, legacyStory, hash, start, end);
            await PlantAlertAsync(connection, at.AddMinutes(3), null, context, ct, metric);
        }

        var progress = new PgDeadlockRemask.RemaskProgress();
        await TickAsTheWorkerAsync(connection, progress, s_key, NullLoggerFor(), ct);
        Assert.True(progress.Done);

        var byMetric = await DumpAsync(connection, "SELECT metric_name || '|' || context_json FROM config_alert_log ORDER BY metric_name", ct);
        var rows = byMetric.Split('\n');
        Assert.Equal(3, rows.Length);
        foreach (var row in rows)
        {
            AssertNoSecret(row);
            Assert.DoesNotContain(PgDeadlockLogParser.HashOf(LegacyGraph), row, StringComparison.Ordinal);
        }

        foreach (var withheld in rows.Where(r => r.Contains("[4012abcd]", StringComparison.Ordinal) || r.Contains("[4012beef]", StringComparison.Ordinal)))
        {
            Assert.Contains(PgDeadlockRemask.WithheldBefore4005, withheld, StringComparison.Ordinal);
            Assert.DoesNotContain("Sql Normalized", withheld, StringComparison.Ordinal);
        }

        var same = Assert.Single(rows, r => r.Contains("[4012cafe]", StringComparison.Ordinal));
        Assert.Contains("{\"Label\":\"Sql Normalized\",\"Value\":\"true\"}", same, StringComparison.Ordinal);
        Assert.DoesNotContain(PgDeadlockRemask.WithheldBefore4005, same, StringComparison.Ordinal);
    }

    /// <summary>
    /// #4012's review, finding 4: the exemplar section is attached when a deadlock fact is anywhere on the chain, not
    /// only at its root, so a finding rooted elsewhere with the deadlock fact behind it is rewritten too.
    /// </summary>
    [Fact]
    public async Task AFindingWhoseDeadlockFactIsOffTheRoot_IsRewrittenToo()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live deadlock re-mask test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = await OpenMigratedAsync(scratch.ConnectionString, ct);
        var now = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified).AddHours(12);

        var (legacyDrillDown, legacyStory) = LegacyFinding();
        await PlantFindingAsync(connection, 1, now.AddDays(-1), legacyDrillDown, legacyStory, ct,
            storyPath: "PG_LOCK_WAIT_RATE → " + PgTargetFactKeys.AnomalyDeadlockRate);

        var progress = new PgDeadlockRemask.RemaskProgress();
        await PgDeadlockRemask.RunAsync(connection, progress, s_key, NullLoggerFor(), ct);

        var (drillDown, story) = (await ReadFindingsAsync(connection, ct))[1];
        AssertNoSecret(drillDown);
        AssertNoSecret(story);
        Assert.Contains("\"sql_normalized\":true", drillDown, StringComparison.Ordinal);
    }

    /* ───────────────────────── helpers ───────────────────────── */

    /* A finding alert as the analysis sent it before #4005 for the legacy finding: the live context builder over
       that finding, so the flattened section, its note and the frozen prose carry what they carried then. */
    internal static (string Metric, string ContextJson) LegacyFindingAlert(
        string drillDown, string story, string storyPathHash, DateTime? windowStart = null, DateTime? windowEnd = null)
    {
        var finding = new AnalysisFinding
        {
            ServerId = ServerId,
            ServerName = ServerName,
            Category = "deadlocks",
            StoryPath = PgTargetFactKeys.DeadlockRate,
            StoryPathHash = storyPathHash,
            RootFactKey = PgTargetFactKeys.DeadlockRate,
            TimeRangeStart = windowStart,
            TimeRangeEnd = windowEnd,
            Severity = 0.9,
            Confidence = 1,
            FactCount = 1,
            StoryText = story,
            DrillDown = DrillDownSerializer.Deserialize(drillDown),
        };
        return (FindingMessageFormatter.MetricName(finding), AlertContextSerializer.Serialize(FindingMessageFormatter.BuildContext(finding, 0.5)));
    }


    private static Microsoft.Extensions.Logging.ILogger NullLoggerFor() => Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance;

    /* Counts the warnings the driver logs, one per failure, and keeps the information lines it logs (#5634). */
    private sealed class CountingLogger : Microsoft.Extensions.Logging.ILogger
    {
        public int Warnings { get; private set; }

        public List<string> Informations { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;

        public void Log<TState>(Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == Microsoft.Extensions.Logging.LogLevel.Warning)
            {
                Warnings++;
            }
            else if (logLevel == Microsoft.Extensions.Logging.LogLevel.Information)
            {
                Informations.Add(formatter(state, exception));
            }
        }
    }

    private static async Task<NpgsqlConnection> OpenMigratedAsync(string connectionString, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        if (await LiveTimescaleProbe.TryEnableAsync(connectionString, ct))
        {
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct);
        }

        return connection;
    }

    /* n raw reports as the collector before #4005 stored them: each its own report (its own timestamp and pids), a
       PIN in each query, the hash over the raw graph, spread a minute apart. */
    private static async Task PlantRawReportsAsync(NpgsqlConnection connection, int n, DateTime from, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO pg_deadlocks
    (collection_id, collection_time, server_id, server_name, occurred_at, victim_pid, participant_count, deadlock_hash, lock_modes, resources, victim_statement, graph_text)
SELECT $1 + g, $2 + g * interval '1 minute', $3, $4, $2 + g * interval '1 minute' - interval '5 seconds', 10000 + g, 2,
       upper(left(encode(sha256(convert_to(t.graph, 'UTF8')), 'hex'), 32)), 'ShareLock', 'transaction 5500, transaction 5501',
       'UPDATE accounts SET pin = ''47Q1'' WHERE id = ' || g, t.graph
FROM generate_series(1, $5) AS g
CROSS JOIN LATERAL (SELECT
    'Process ' || (10000 + g) || ' waits for ShareLock on transaction 5501; blocked by process ' || (20000 + g) || '.' || chr(10)
    || 'Process ' || (20000 + g) || ' waits for ShareLock on transaction 5500; blocked by process ' || (10000 + g) || '.' || chr(10)
    || 'Process ' || (10000 + g) || ': UPDATE accounts SET pin = ''47Q1'' WHERE id = ' || g || chr(10)
    || 'Process ' || (20000 + g) || ': UPDATE accounts SET pin = ''90X4'' WHERE id = ' || g AS graph) AS t", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(n);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<(string Hash, DateTime OccurredAt, int VictimPid, string? Victim, string Graph)> ReadFirstRawReportAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT deadlock_hash, occurred_at, victim_pid, victim_statement, graph_text FROM pg_deadlocks ORDER BY collection_time LIMIT 1", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetString(0), reader.GetDateTime(1), reader.GetInt32(2), reader.IsDBNull(3) ? null : reader.GetString(3), reader.GetString(4));
    }

    private static async Task PlantAlertsAsync(NpgsqlConnection connection, int n, string contextJson, DateTime at, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO config_alert_log
    (alert_time, server_id, server_name, metric_name, current_value, threshold_value, alert_sent, notification_type, send_error, muted, detail_text, context_json)
SELECT $1 + g * interval '1 second', $2, $3, $4, 1, 1, true, 'webhook', NULL, false, NULL, $5
FROM generate_series(1, $6) AS g", connection);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(AlertEngine.DeadlockWatermarkMetric);
        command.Parameters.AddWithValue(contextJson);
        command.Parameters.AddWithValue(n);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<string> ScalarTextAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    private sealed record Reads(
        List<DarlingPgDeadlockReader.PgDeadlockRow> Summary,
        Dictionary<string, List<DarlingPgDeadlockReader.PgDeadlockDetailRow>> Details,
        string DrillDown);

    /* Every product read of the reports: the summary and detail reads (get_pg_deadlocks, get_pg_deadlock_detail,
       the web dispatch, the viewer and the alert all go through them) and the analysis drill-down's own SQL, its
       columns normalized as CollectDeadlockExemplarsAsync normalizes them. */
    private static async Task<Reads> ReadEverythingAsync(NpgsqlDataSource postgres, NpgsqlConnection connection, DateTime now, CancellationToken ct)
    {
        var summary = await DarlingPgDeadlockReader.GetDeadlocksAsync(postgres, ServerId, now.AddDays(-10), now, 50, ct);
        var details = new Dictionary<string, List<DarlingPgDeadlockReader.PgDeadlockDetailRow>>();
        foreach (var row in summary)
        {
            details[row.DeadlockHash] = await DarlingPgDeadlockReader.GetDeadlockDetailAsync(postgres, ServerId, row.DeadlockHash, 5, ct);
        }

        var drill = new List<string>();
        await using var command = new NpgsqlCommand(PgTargetDrillDownCollector.PgTargetDeadlockExemplarsSql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(now.AddDays(-10));
        command.Parameters.AddWithValue(now);
        command.Parameters.AddWithValue(50);
        command.Parameters.AddWithValue(EventWindowFloor.For(now.AddDays(-10)));
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            drill.Add(string.Join("|",
                reader.GetValue(0), reader.GetValue(1), reader.GetValue(2),
                PgDeadlockLogParser.NormalizeStatement(reader.IsDBNull(9) ? null : reader.GetString(9)),
                PgDeadlockLogParser.NormalizeGraph(reader.IsDBNull(11) ? null : reader.GetString(11))));
        }

        drill.Sort(StringComparer.Ordinal);
        return new Reads(summary, details, string.Join("\n", drill.Distinct(StringComparer.Ordinal)));
    }

    private static async Task<(int Alerts, int Findings, int Reports, int Failed)> RunPassAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        int alerts = 0, findings = 0, reports = 0, failed = 0;
        PgDeadlockRemask.AlertLogCursor? alertCursor = null;
        do
        {
            var (next, _, rewritten, raced) = await PgDeadlockRemask.RemaskStoredAlertsAsync(connection, alertCursor, s_key, true, null, ct);
            Assert.Equal(0, raced);
            alerts += rewritten;
            alertCursor = next;
        }
        while (alertCursor is not null);

        PgDeadlockRemask.ReportCursor? reportCursor = null;
        do
        {
            var (next, _, rewritten, failures) = await PgDeadlockRemask.RemaskStoredReportsAsync(connection, reportCursor, null, ct);
            reports += rewritten;
            failed += failures;
            reportCursor = next;
        }
        while (reportCursor is not null);

        /* Every report rewritten: the alerts once more, keying the ones whose report cannot be found. */
        do
        {
            var (next, _, rewritten, raced) = await PgDeadlockRemask.RemaskStoredAlertsAsync(connection, alertCursor, s_key, false, null, ct);
            Assert.Equal(0, raced);
            alerts += rewritten;
            alertCursor = next;
        }
        while (alertCursor is not null);

        long? findingCursor = null;
        do
        {
            var (next, _, rewritten, raced) = await PgDeadlockRemask.RemaskStoredFindingsAsync(connection, findingCursor, null, ct);
            Assert.Equal(0, raced);
            findings += rewritten;
            findingCursor = next;
        }
        while (findingCursor is not null);

        return (alerts, findings, reports, failed);
    }

    private static async Task<List<(string Context, string? Detail)>> ReadAlertsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var rows = new List<(string, string?)>();
        await using var command = new NpgsqlCommand("SELECT context_json, detail_text FROM config_alert_log WHERE server_id = $1", connection);
        command.Parameters.AddWithValue(ServerId);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1)));
        }

        return rows;
    }

    private static async Task<string> DumpTablesAsync(NpgsqlConnection connection, CancellationToken ct) =>
        await DumpAsync(connection, "SELECT concat_ws('|', deadlock_hash, victim_statement, graph_text) FROM pg_deadlocks", ct)
        + "\n" + await DumpAsync(connection, "SELECT concat_ws('|', detail_text, context_json) FROM config_alert_log", ct)
        + "\n" + await DumpAsync(connection, "SELECT concat_ws('|', finding_id, drill_down_json, story_text) FROM analysis_findings", ct);

    private static async Task<Dictionary<long, (string DrillDown, string Story)>> ReadFindingsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var rows = new Dictionary<long, (string, string)>();
        await using var command = new NpgsqlCommand("SELECT finding_id, drill_down_json, story_text FROM analysis_findings", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows[reader.GetInt64(0)] = (reader.GetString(1), reader.GetString(2));
        }

        return rows;
    }

    /* A finding as the analysis stored it before #4005: the exemplar's statement, fingerprint and graph raw, the
       fingerprint in its prose, and a hash over the raw graph (PgTargetDeadlockDrillDownTests' shape). */
    internal static (string DrillDown, string Story) LegacyFinding()
    {
        var lastSeen = new DateTime(2026, 9, 1, 12, 30, 15, 250);
        var sentence = $"Exemplars: 1 report captured. The most frequent 2-participant shape involves ShareLock on transaction with the victim `{LegacyVictimStatement}`, seen 1 time.";
        var section = JsonSerializer.SerializeToElement(new
        {
            engine_counted = 1,
            exemplars = new[]
            {
                new
                {
                    rank = 1,
                    last_seen = lastSeen.ToString("o", CultureInfo.InvariantCulture),
                    deadlock_hash = PgDeadlockLogParser.HashOf(LegacyGraph),
                    victim_pid = 3101,
                    victim_statement_fingerprint = LegacyVictimStatement,
                    victim_statement = LegacyVictimStatement,
                    graph_text = LegacyGraph,
                },
            },
            note = sentence,
        });
        return (
            DrillDownSerializer.Serialize(new Dictionary<string, object> { [PgTargetDrillDownCollector.DeadlockExemplarsSection] = section })!,
            FactAdvice.SerializeForStoryText(new AdviceBlock("Deadlocks", "Investigate. " + sentence, "Fix the order.")));
    }

    private static string ExemplarsOf(AnalysisFinding finding)
    {
        var section = (JsonElement)finding.DrillDown![PgTargetDrillDownCollector.DeadlockExemplarsSection];
        return section.GetProperty("exemplars").GetRawText() + "\n" + section.GetProperty("note").GetString();
    }

    internal static async Task PlantFindingAsync(
        NpgsqlConnection connection, long findingId, DateTime analysisTime, string drillDown, string story, CancellationToken ct,
        string storyPath = PgTargetFactKeys.DeadlockRate, string storyPathHash = "h", double severity = 0.9,
        DateTime? windowStart = null, DateTime? windowEnd = null)
    {
        /* Severity, confidence and window as LegacyFindingAlert's alert for it reads them, unless a test says
           otherwise (#4036's round-2 review, finding 5). */
        await using var command = new NpgsqlCommand(@"
INSERT INTO analysis_findings
    (finding_id, analysis_time, server_id, server_name, severity, confidence, category, story_path, story_path_hash, story_text, root_fact_key, fact_count, drill_down_json, time_range_start, time_range_end)
VALUES ($1, $2, $3, $4, $9, 1, 'deadlocks', $7, $8, $5, split_part($7, ' → ', 1), 1, $6, $10, $11)", connection);
        command.Parameters.AddWithValue(findingId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(analysisTime, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(story);
        command.Parameters.AddWithValue(drillDown);
        command.Parameters.AddWithValue(storyPath);
        command.Parameters.AddWithValue(storyPathHash);
        command.Parameters.AddWithValue(severity);
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)windowStart ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp });
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)windowEnd ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> DumpAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        var rows = new List<string>();
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(string.Join("|", Enumerable.Range(0, reader.FieldCount).Select(i => reader.IsDBNull(i) ? "<null>" : reader.GetValue(i).ToString())));
        }

        rows.Sort(StringComparer.Ordinal);
        return string.Join("\n", rows);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    /* A report as a target writes it, with values in both queries and the HINT that proves it whole. */
    private static string Report(DateTime at, int victim, int other)
    {
        var prefix = at.ToString("yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture) + $" UTC [{victim}] ";
        return prefix + "ERROR:  deadlock detected\n"
            + prefix + $"DETAIL:  Process {victim} waits for ShareLock on transaction 5501; blocked by process {other}.\n"
            + $"\tProcess {other} waits for ShareLock on transaction 5500; blocked by process {victim}.\n"
            + $"\tProcess {victim}: UPDATE accounts SET pin = '47Q1' WHERE card = 4111111111111111\n"
            + $"\tProcess {other}: UPDATE accounts SET pin = '90X4' WHERE card = 5500005555555559\n"
            + prefix + "HINT:  See server log for query details.\n";
    }

    /* A raw graph in LegacyGraph's shape with the victim's own statement. */
    private static string GraphWithVictim(int victim, int other, string victimStatement) =>
        $"Process {victim} waits for ShareLock on transaction 5501; blocked by process {other}.\n"
        + $"Process {other} waits for ShareLock on transaction 5500; blocked by process {victim}.\n"
        + $"Process {victim}: {victimStatement}\n"
        + $"Process {other}: UPDATE accounts SET pin = '9034' WHERE card = 5500005555555559";

    private static void AssertNoSecret(string? text)
    {
        Assert.NotNull(text);
        foreach (var secret in s_secrets)
        {
            Assert.DoesNotContain(secret, text, StringComparison.Ordinal);
        }
    }

    private static async Task PlantAsync(
        NpgsqlConnection connection, DateTime collectedAt, DateTime occurredAt, int victimPid, string shape, string hash,
        string? victimStatement, string graphText, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO pg_deadlocks
    (collection_id, collection_time, server_id, server_name, occurred_at, victim_pid, participant_count, deadlock_hash, lock_modes, resources, victim_statement, graph_text)
VALUES ($1, $2, $3, $4, $5, $6, 2, $7, 'ShareLock', $10, $8, $9)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectedAt, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(occurredAt, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(victimPid);
        command.Parameters.AddWithValue(hash);
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)victimStatement ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        command.Parameters.AddWithValue(graphText);
        /* One lock shape per report, so the drill-down names each report's own latest sighting. */
        command.Parameters.AddWithValue("transaction 5500, transaction 5501, report " + shape);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task PlantAlertAsync(
        NpgsqlConnection connection, DateTime alertTime, string? detailText, string contextJson, CancellationToken ct, string? metricName = null)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO config_alert_log
    (alert_time, server_id, server_name, metric_name, current_value, threshold_value, alert_sent, notification_type, send_error, muted, detail_text, context_json)
VALUES ($1, $2, $3, $4, 1, 1, true, 'webhook', NULL, false, $5, $6)", connection);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(alertTime, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(metricName ?? AlertEngine.DeadlockWatermarkMetric);
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)detailText ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        command.Parameters.AddWithValue(contextJson);
        await command.ExecuteNonQueryAsync(ct);
    }
}
