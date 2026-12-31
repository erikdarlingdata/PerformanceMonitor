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
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10433: a Long-Running Query card delivered while one query's incident is inside its cooldown carries only the other
/// queries' session blocks, counts only those in its current value, and names the held-back key in the "Still Open"
/// footer. The other per-fingerprint cards (blocking, file growth, volume free space, PVS pressure, jobs) drop a held-back
/// incident's item the same way. The delivered value counts the session items that arrive, including one the statement
/// filter copied to redact. These drive the delivery filter over the contexts the builders produce and read what the
/// email, Teams and Slack builders print. Lite runs the same builders and filter
/// (<c>PerformanceMonitorLite.Tests.LongRunningCardHeldBackTests</c> is the twin).
/// </summary>
public sealed class LongRunningCardHeldBackTests
{
    private const string Server = "SQL2022";
    private static readonly AlertBranding Branding = new("Test Edition", null);

    private static LongRunningQueryInfo Lrq(int sessionId, long elapsedSeconds, string hash, string text) => new()
    {
        SessionId = sessionId,
        ElapsedSeconds = elapsedSeconds,
        DatabaseName = "StackOverflow",
        QueryText = text,
        CpuTimeMs = 1234,
        Reads = 10,
        Writes = 2,
        WaitType = "LCK_M_X",
        QueryHash = hash
    };

    [Fact]
    public void ASecondQuery_WhileTheFirstIsInCooldown_GetsOnlyItsOwnSessionBlock_ItsOwnCount_AndTheFirstKeyInTheFooter()
    {
        var context = AlertContextBuilders.BuildLongRunningQueryContext(Server, new List<LongRunningQueryInfo>
        {
            Lrq(71, 40 * 60, "0x9AAF0129E4E9AD07", "held_back_first_query"),
            Lrq(72, 35 * 60, "0x1111111111111111", "new_second_query")
        })!;
        var keyA = context.Incidents![0].DedupKey;
        var keyB = context.Incidents[1].DedupKey;

        var render = IncidentDeliveryFilter.ForDelivery(context, null, new[] { keyB });

        Assert.DoesNotContain(render.Context!.Details, d => d.Heading.StartsWith("Session #71", StringComparison.Ordinal));
        Assert.Contains(render.Context.Details, d => d.Heading == "Session #72: 35m 0s");
        Assert.Equal("1 query on this card (2 running over threshold), longest 35m", render.CurrentValue);

        var footer = Assert.Single(render.Context.Details, d => d.Heading == IncidentDeliveryFilter.OtherIncidentsHeading);
        Assert.Contains(footer.Fields, f => f.Value == "1 other incident still open (already reported): " + keyA);

        /* The persisted view is the caller's own context, untouched: the row keeps both sessions. */
        Assert.Contains(context.Details, d => d.Heading.StartsWith("Session #71", StringComparison.Ordinal));

        var current = render.CurrentValue!;
        var teams = WebhookAlertService.BuildTeamsPayload("Long-Running Query", Server, current, "30m", Branding, context: render.Context);
        var slack = WebhookAlertService.BuildSlackPayload("Long-Running Query", Server, current, "30m", Branding, context: render.Context);
        var (html, plain) = EmailTemplateBuilder.BuildAlertEmail(
            "Long-Running Query", Server, current, "30m", 15, Branding, render.Context, render.Prose);

        foreach (var vehicle in new[] { teams, slack, html, plain })
        {
            Assert.Contains("new_second_query", vehicle, StringComparison.Ordinal);
            Assert.DoesNotContain("held_back_first_query", vehicle, StringComparison.Ordinal);
            Assert.DoesNotContain("Session #71", vehicle, StringComparison.Ordinal);
            Assert.Contains(keyA, vehicle, StringComparison.Ordinal);
            Assert.Contains("1 query on this card (2 running over threshold)", vehicle, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void TheDeliveredCount_IsOfTheSessionsOnTheCard_AndTheLongestIsOfTheDeliveredOnes()
    {
        /* Four over threshold, three shown (the card's cap). The longest is held back, the fourth is never shown. */
        var context = AlertContextBuilders.BuildLongRunningQueryContext(Server, new List<LongRunningQueryInfo>
        {
            Lrq(71, 90 * 60, "0x9AAF0129E4E9AD07", "a"),
            Lrq(72, 35 * 60, "0x1111111111111111", "b"),
            Lrq(73, 31 * 60, "0x2222222222222222", "c"),
            Lrq(74, 30 * 60, "0x3333333333333333", "d")
        })!;

        var render = IncidentDeliveryFilter.ForDelivery(
            context, null, new[] { context.Incidents![1].DedupKey, context.Incidents[2].DedupKey });

        Assert.Contains("2 queries", render.CurrentValue, StringComparison.Ordinal);
        Assert.Contains("4 running", render.CurrentValue, StringComparison.Ordinal);
        Assert.Contains("35m", render.CurrentValue, StringComparison.Ordinal);
    }

    [Fact]
    public void NothingHeldBack_KeepsTheCardAndItsValueAsTheyWere_AndNamesNoKey()
    {
        var context = AlertContextBuilders.BuildLongRunningQueryContext(Server, new List<LongRunningQueryInfo>
        {
            Lrq(71, 40 * 60, "0x9AAF0129E4E9AD07", "a"),
            Lrq(72, 35 * 60, "0x1111111111111111", "b")
        })!;
        var keys = context.Incidents!.Select(i => i.DedupKey).ToArray();

        var all = IncidentDeliveryFilter.ForDelivery(context, null, keys);
        var unscoped = IncidentDeliveryFilter.ForDelivery(context, null, null);

        foreach (var render in new[] { all, unscoped })
        {
            Assert.Same(context, render.Context);
            Assert.Null(render.CurrentValue);
            Assert.DoesNotContain(render.Context!.Details, d => d.Heading == IncidentDeliveryFilter.OtherIncidentsHeading);
        }

        Assert.Equal("2 queries, longest 40m", AlertContextBuilders.FormatLongRunningQueryValue(2, 40));
    }

    [Theory]
    [InlineData(5, "k0, k1, k2, k3, k4")]
    [InlineData(6, "k0, k1, k2, k3, k4 and 1 more")]
    [InlineData(8, "k0, k1, k2, k3, k4 and 3 more")]
    public void TheFooterNamesUpToFiveHeldBackKeys_ThenSaysHowManyMore(int heldBack, string expectedKeys)
    {
        var context = new AlertContext();
        AlertIncidentRenderer.Apply(context,
            Enumerable.Range(0, heldBack).Select(i => new AlertIncident("k" + i, new[] { "Db.dbo.T" + i }))
                .Append(new AlertIncident("fresh", new[] { "Db.dbo.Fresh" })).ToList());

        var render = IncidentDeliveryFilter.ForDelivery(context, null, new[] { "fresh" });

        var footer = Assert.Single(render.Context!.Details, d => d.Heading == IncidentDeliveryFilter.OtherIncidentsHeading);
        Assert.Contains(footer.Fields, f => f.Value ==
            heldBack + " other incidents still open (already reported): " + expectedKeys);
    }

    [Fact]
    public void AFailedJobCard_DropsTheHeldBackJobsItem_NotJustItsIncidentItem()
    {
        var context = AlertContextBuilders.BuildFailedJobContext(Server, new List<FailedJobInfo>
        {
            new() { JobName = "NightlyBackup", JobId = "1", RunDateTime = DateTime.UtcNow, StepId = 1, StepName = "s", Message = "m" },
            new() { JobName = "IndexRebuild", JobId = "2", RunDateTime = DateTime.UtcNow, StepId = 1, StepName = "s", Message = "m" }
        })!;

        var render = IncidentDeliveryFilter.ForDelivery(context, null, new[] { context.Incidents![1].DedupKey });

        Assert.DoesNotContain(render.Context!.Details, d => d.Heading == "NightlyBackup");
        Assert.Contains(render.Context.Details, d => d.Heading == "IndexRebuild");
        Assert.Null(render.CurrentValue);
    }

    [Fact]
    public void ThePostgreSqlLongRunningCard_DropsTheHeldBackSessionsBlock_Too()
    {
        var first = new DarlingPgSessionStatesReader.LongRunningSessionRow(1001, 100, "sales", "appuser", "myapp", "SELECT", 2_400_000);
        var second = new DarlingPgSessionStatesReader.LongRunningSessionRow(1002, 101, "sales", "appuser", "myapp", "SELECT", 2_100_000);
        var context = new AlertContext
        {
            Incidents = new[] { first, second }.Select(DarlingWorker.BuildPgLongRunningQueryIncident).ToList()
        };
        context.Details.AddRange(DarlingWorker.BuildPgLongRunningSessionItems(new[] { first, second }, McpDataDetail.Full));

        var render = IncidentDeliveryFilter.ForDelivery(context, null, new[] { "1002" });

        Assert.DoesNotContain(render.Context!.Details, d => d.Heading.StartsWith("Session pid 100:", StringComparison.Ordinal));
        Assert.Contains(render.Context.Details, d => d.Heading.StartsWith("Session pid 101:", StringComparison.Ordinal));
    }

    /// <summary>A budget already spent when the filter first looks at it: the filter withholds every text it judges, so each
    /// session item it touches comes back as a copy (the same shape a redacted statement produces).</summary>
    private static SensitiveStatements.JudgeBudget SpentBudget()
    {
        var budget = new SensitiveStatements.JudgeBudget(SensitiveStatements.ReadBudget);
        budget.AddElapsed(TimeSpan.FromHours(1));
        Assert.True(budget.Spent);
        return budget;
    }

    [Fact]
    public void ARedactedSession_IsStillCountedInTheDeliveredValue_BecauseTheStatementFilterCopiesItBeforeDelivery()
    {
        var context = AlertContextBuilders.BuildLongRunningQueryContext(Server, new List<LongRunningQueryInfo>
        {
            Lrq(71, 40 * 60, "0x9AAF0129E4E9AD07", "held_back_first_query"),
            Lrq(72, 35 * 60, "0x1111111111111111", "kept_second_query")
        })!;
        var keptOriginal = context.Details.Single(d => d.Heading.StartsWith("Session #72", StringComparison.Ordinal));

        var filtered = AlertStatementFilter.ApplyCore(context, SpentBudget())!;

        /* The premise: the filter delivered a copy of the kept session, not the builder's own object. */
        Assert.NotSame(context, filtered);
        Assert.DoesNotContain(filtered.Details, d => ReferenceEquals(d, keptOriginal));

        var render = IncidentDeliveryFilter.ForDelivery(filtered, null, new[] { context.Incidents![1].DedupKey });

        Assert.Equal("1 query on this card (2 running over threshold), longest 35m", render.CurrentValue);
    }

    public static TheoryData<string> PerFingerprintCards => new() { "blocking", "file growth", "volume free space", "PVS pressure", "anomalous job" };

    private static AlertContext TwoIncidentCard(string card) => card switch
    {
        "blocking" => AlertContextBuilders.BuildBlockingContext(Server, new List<BlockedProcessAlertRow>
        {
            BlockedRow(55, "DbA", "dbo.A", "UPDATE A SET x = 1"),
            BlockedRow(56, "DbB", "dbo.B", "UPDATE B SET x = 1")
        }, Array.Empty<string>())!,
        "file growth" => AlertContextBuilders.BuildFileGrowthContext(Server, new List<DatabaseFileGrowthInfo>
        {
            new() { DatabaseName = "DbA", FileName = "a_data", TotalSizeMb = 100, GrowthMb = 50, GrowthWindowMinutes = 60 },
            new() { DatabaseName = "DbB", FileName = "b_data", TotalSizeMb = 100, GrowthMb = 50, GrowthWindowMinutes = 60 }
        })!,
        "volume free space" => AlertContextBuilders.BuildVolumeFreeSpaceContext(Server, new List<VolumeFreeSpaceInfo>
        {
            new() { MountPoint = "C:", TotalMb = 1000, FreeMb = 10 },
            new() { MountPoint = "D:", TotalMb = 1000, FreeMb = 10 }
        })!,
        "PVS pressure" => AlertContextBuilders.BuildPvsPressureContext(Server, new List<PvsPressureInfo>
        {
            new() { DatabaseName = "DbA", PvsSizeMb = 500, DatabaseDataSizeMb = 1000 },
            new() { DatabaseName = "DbB", PvsSizeMb = 500, DatabaseDataSizeMb = 1000 }
        })!,
        "anomalous job" => AlertContextBuilders.BuildAnomalousJobContext(Server, new List<AnomalousJobInfo>
        {
            new() { JobName = "NightlyBackup", JobId = "1", CurrentDurationSeconds = 600, AvgDurationSeconds = 60, P95DurationSeconds = 90, StartTime = DateTime.UtcNow },
            new() { JobName = "IndexRebuild", JobId = "2", CurrentDurationSeconds = 600, AvgDurationSeconds = 60, P95DurationSeconds = 90, StartTime = DateTime.UtcNow }
        })!,
        _ => throw new ArgumentOutOfRangeException(nameof(card))
    };

    private static BlockedProcessAlertRow BlockedRow(int blockedSpid, string database, string contentiousObject, string blockedSql) => new()
    {
        EventTime = new DateTime(2026, 7, 1, 11, 55, 0),
        DatabaseName = database,
        BlockedSpid = blockedSpid,
        BlockingSpid = blockedSpid + 100,
        WaitTimeMs = 20000,
        LockMode = "X",
        BlockedSqlText = blockedSql,
        BlockingSqlText = "BEGIN TRAN " + blockedSql,
        ContentiousObject = database + "." + contentiousObject,
        Source = BlockedProcessAlertRow.XeReportSource
    };

    [Theory]
    [MemberData(nameof(PerFingerprintCards))]
    public void APerFingerprintCard_DropsTheHeldBackIncidentsItem_AndKeepsTheOthers(string card)
    {
        var context = TwoIncidentCard(card);
        Assert.Equal(2, context.Incidents!.Count);
        var heldBackKey = context.Incidents[0].DedupKey;
        var keptKey = context.Incidents[1].DedupKey;
        Assert.Contains(context.Details, d => d.OwnerDedupKey == heldBackKey);
        Assert.Contains(context.Details, d => d.OwnerDedupKey == keptKey);

        var render = IncidentDeliveryFilter.ForDelivery(context, null, new[] { keptKey });

        Assert.DoesNotContain(render.Context!.Details, d => d.OwnerDedupKey == heldBackKey);
        Assert.Contains(render.Context.Details, d => d.OwnerDedupKey == keptKey);
    }

    [Fact]
    public void TwoHeldBackIncidentsSharingOneKey_ReadAsOneIncident_InTheFooter()
    {
        var context = new AlertContext();
        AlertIncidentRenderer.Apply(context, new List<AlertIncident>
        {
            new("same-key", new[] { "Db.dbo.A" }),
            new("same-key", new[] { "Db.dbo.B" }),
            new("fresh", new[] { "Db.dbo.Fresh" })
        });

        var render = IncidentDeliveryFilter.ForDelivery(context, null, new[] { "fresh" });

        var footer = Assert.Single(render.Context!.Details, d => d.Heading == IncidentDeliveryFilter.OtherIncidentsHeading);
        Assert.Contains(footer.Fields, f => f.Value == "1 other incident still open (already reported): same-key");
        /* The count callers log stays the incidents held back. */
        Assert.Equal(2, render.SuppressedIncidentCount);
    }

    [Fact]
    public void ThePostgreSqlCard_CountsTheDeliveredSessions_AlsoAfterTheStatementFilterCopiesThem()
    {
        var first = new DarlingPgSessionStatesReader.LongRunningSessionRow(1001, 100, "sales", "appuser", "myapp", "SELECT", 2_400_000);
        var second = new DarlingPgSessionStatesReader.LongRunningSessionRow(1002, 101, "sales", "appuser", "myapp", "SELECT", 2_100_000);
        var context = new AlertContext
        {
            Incidents = new[] { first, second }.Select(DarlingWorker.BuildPgLongRunningQueryIncident).ToList()
        };

        DarlingWorker.AddPgLongRunningSessionItems(context, new[] { first, second }, McpDataDetail.Full);

        var direct = IncidentDeliveryFilter.ForDelivery(context, null, new[] { "1002" });
        Assert.Contains("1 query", direct.CurrentValue, StringComparison.Ordinal);
        Assert.Contains("2 running", direct.CurrentValue, StringComparison.Ordinal);
        Assert.Contains("35m", direct.CurrentValue, StringComparison.Ordinal);

        var filtered = AlertStatementFilter.ApplyCore(context, SpentBudget())!;
        var viaFilter = IncidentDeliveryFilter.ForDelivery(filtered, null, new[] { "1002" });
        Assert.Equal(direct.CurrentValue, viaFilter.CurrentValue);
    }

    private static DarlingPgSessionStatesReader.LongRunningSessionRow PgSession(long backendId, int pid, int minutes) =>
        new(backendId, pid, "sales", "appuser", "myapp", "SELECT", minutes * 60_000L);

    private static AlertContext PgLongRunningCard(params DarlingPgSessionStatesReader.LongRunningSessionRow[] sessions)
    {
        var context = new AlertContext();
        DarlingWorker.AddPgLongRunningSessionItems(context, sessions, McpDataDetail.Full);
        return context;
    }

    /// <summary>#10448: four sessions over threshold, the three on the card already delivered and inside their cooldown, and a
    /// fourth newly over. The fourth is beyond the card's display cap, so no session block could name it. Were it an
    /// incident, the cooldown would approve a card for it, the delivery filter would drop the three held-back blocks, and the
    /// card would go out with no session block and the held-back longest session's duration as its headline.</summary>
    [Fact]
    public async Task ThePostgreSqlCard_NeverFiresForAFourthSession_ItDoesNotShow_WhenTheShownThreeAreInCooldown()
    {
        var cooldown = new IncidentCooldown("pg-lrq-10448", null);
        var window = TimeSpan.FromMinutes(30);

        var earlier = PgLongRunningCard(PgSession(1001, 100, 40), PgSession(1002, 101, 35), PgSession(1003, 102, 31));
        var first = await cooldown.EvaluateAsync("pg1", "Long-Running Query", earlier.Incidents, window);
        Assert.True(first.ShouldSend);
        cooldown.Stamp(first);

        var now = PgLongRunningCard(
            PgSession(1001, 100, 45), PgSession(1002, 101, 40), PgSession(1003, 102, 36), PgSession(1004, 103, 31));
        var decision = await cooldown.EvaluateAsync("pg1", "Long-Running Query", now.Incidents, window);

        Assert.False(decision.ShouldSend);

        /* The card a forced send would build (an escalation bypasses the cooldown, so every incident is deliverable) never holds an
           incident that no session block names. The unforced decision above delivers no keys, so a loop over them would run zero times. */
        var forced = await cooldown.EvaluateAsync("pg1", "Long-Running Query", now.Incidents, window, bypassCooldown: true);
        Assert.Equal(now.Incidents!.Select(i => i.DedupKey), forced.DeliverableDedupKeys);
        var render = IncidentDeliveryFilter.ForDelivery(now, null, forced.DeliverableDedupKeys);
        foreach (var incident in now.Incidents!)
        {
            Assert.Contains(render.Context!.Details, d => d.OwnerDedupKey == incident.DedupKey);
        }
    }

    /// <summary>#10448: the third session is newly over threshold while the top two are inside their cooldown. It is on the card,
    /// so the card fires for it, shows its block, and the headline is taken from it.</summary>
    [Fact]
    public async Task ThePostgreSqlCard_FiresForANewShownSession_AndShowsIt_WhenTheOthersAreInCooldown()
    {
        var cooldown = new IncidentCooldown("pg-lrq-10448-shown", null);
        var window = TimeSpan.FromMinutes(30);

        var earlier = PgLongRunningCard(PgSession(1001, 100, 40), PgSession(1002, 101, 35));
        var first = await cooldown.EvaluateAsync("pg1", "Long-Running Query", earlier.Incidents, window);
        cooldown.Stamp(first);

        var now = PgLongRunningCard(
            PgSession(1001, 100, 45), PgSession(1002, 101, 40), PgSession(1003, 102, 31), PgSession(1004, 103, 30));
        var decision = await cooldown.EvaluateAsync("pg1", "Long-Running Query", now.Incidents, window);
        Assert.True(decision.ShouldSend);
        Assert.Equal(new[] { "1003" }, decision.DeliverableDedupKeys);

        var render = IncidentDeliveryFilter.ForDelivery(now, null, decision.DeliverableDedupKeys);

        Assert.Contains(render.Context!.Details, d => d.Heading.StartsWith("Session pid 102:", StringComparison.Ordinal));
        Assert.DoesNotContain(render.Context.Details, d => d.Heading.StartsWith("Session pid 100:", StringComparison.Ordinal));
        Assert.Equal("1 query on this card (4 running over threshold), longest 31m", render.CurrentValue);
    }

    private static DarlingPgBlockingReader.PgBlockingChainRow PgRoot(long backendId, int waitMs = 25_000) => new(
        CapturedAt: new DateTime(2026, 8, 31, 0, 0, 0, DateTimeKind.Utc),
        RootBackendId: backendId,
        RootPid: (int)(100 + backendId),
        Databases: new[] { "sales" },
        RootUsername: "app",
        RootApplicationName: "webapi",
        RootState: "active",
        RootQuery: "UPDATE t SET x = " + backendId,
        RootIsIdleInTransaction: false,
        RootXactDurationMs: 5000,
        RootQueryDurationMs: 5000,
        TotalVictims: 1,
        DirectVictims: 1,
        MaxDepth: 1,
        WorstVictimWaitMs: waitMs,
        WorstVictimQuery: "SELECT " + backendId,
        SamplesAsRoot: 1,
        QueryTextMayBeTruncated: false,
        ChainMayBeTruncated: false);

    /// <summary>A blocking chain item names its incident by the Dedup Key fact, which is how the delivery filter matches it.</summary>
    private static bool NamesKey(AlertDetailItem item, string key) =>
        item.Fields.Any(f => f.Label == AlertIncidentRenderer.DedupKeyFactName && f.Value == key);

    private static List<DarlingPgBlockingReader.PgBlockingChainRow> PgRoots(int count) =>
        Enumerable.Range(1, count).Select(i => PgRoot(i)).ToList();

    /// <summary>#10448: eleven roots over threshold, the ten the card shows already delivered and inside their cooldown, and an
    /// eleventh that is new. The eleventh has no "Blocking chain n of N" item. Were it an incident, the cooldown would
    /// approve a card for it, the delivery filter would drop the ten held-back items, and the card would say only "+1 more
    /// distinct blocking chain".</summary>
    [Fact]
    public async Task ThePostgreSqlBlockingCard_NeverFiresForAnEleventhRoot_ItDoesNotShow_WhenTheShownTenAreInCooldown()
    {
        var cooldown = new IncidentCooldown("pg-blocking-10448", null);
        var window = TimeSpan.FromMinutes(30);

        var earlier = DarlingWorker.BuildPgBlockingContext(PgRoots(10));
        var first = await cooldown.EvaluateAsync("pg1", "Blocking Detected", earlier.Incidents, window);
        Assert.True(first.ShouldSend);
        cooldown.Stamp(first);

        var now = DarlingWorker.BuildPgBlockingContext(PgRoots(11));
        var decision = await cooldown.EvaluateAsync("pg1", "Blocking Detected", now.Incidents, window);

        Assert.False(decision.ShouldSend);

        /* The card a forced send would build (every incident deliverable) never holds an incident that no chain item names. The unforced
           decision above delivers no keys, so a loop over them would run zero times. */
        var forced = await cooldown.EvaluateAsync("pg1", "Blocking Detected", now.Incidents, window, bypassCooldown: true);
        Assert.Equal(now.Incidents!.Select(i => i.DedupKey), forced.DeliverableDedupKeys);
        var render = IncidentDeliveryFilter.ForDelivery(now, null, forced.DeliverableDedupKeys);
        foreach (var incident in now.Incidents!)
        {
            Assert.Contains(render.Context!.Details, d => NamesKey(d, incident.DedupKey));
        }
    }

    /// <summary>#10448: the third root is new while the first two are inside their cooldown. It is on the card, so the card fires
    /// for it and shows its chain item. The headline is the count of every root, not of the incidents, and the heading and the
    /// "+N more" line keep counting every root.</summary>
    [Fact]
    public async Task ThePostgreSqlBlockingCard_FiresForAFreshShownRoot_ShowsIt_AndTheHeadlineIsTheFullChainCount()
    {
        var cooldown = new IncidentCooldown("pg-blocking-10448-shown", null);
        var window = TimeSpan.FromMinutes(30);

        var earlier = DarlingWorker.BuildPgBlockingContext(new[] { PgRoot(1), PgRoot(2) });
        var first = await cooldown.EvaluateAsync("pg1", "Blocking Detected", earlier.Incidents, window);
        cooldown.Stamp(first);

        var roots = PgRoots(12);
        var now = DarlingWorker.BuildPgBlockingContext(roots);
        var decision = await cooldown.EvaluateAsync("pg1", "Blocking Detected", now.Incidents, window);
        Assert.True(decision.ShouldSend);
        /* Roots 3 to 10 are shown and fresh. Roots 11 and 12 are not incidents. */
        Assert.Equal(Enumerable.Range(3, 8).Select(i => i.ToString()), decision.DeliverableDedupKeys);

        var render = IncidentDeliveryFilter.ForDelivery(now, null, decision.DeliverableDedupKeys);

        Assert.Contains(render.Context!.Details, d => d.Heading == "Blocking chain 3 of 12" && NamesKey(d, "3"));
        Assert.DoesNotContain(render.Context.Details, d => NamesKey(d, "1") || NamesKey(d, "2"));
        Assert.Contains(render.Context.Details, d => d.Heading == "+2 more distinct blocking chains");

        /* The headline is the outcome's count of every root, which the filter does not override. */
        Assert.Null(render.CurrentValue);
        var outcome = DarlingWorker.PgBlockingHoldOutcome("pg1", "pg-target", roots, 3, new DateTime(2026, 8, 31, 0, 1, 0, DateTimeKind.Utc));
        Assert.Equal("12", outcome.CurrentValue);
        Assert.Equal(12, outcome.NumericCurrentValue);
        Assert.Equal(10, outcome.Context!.Incidents!.Count);
    }
}
