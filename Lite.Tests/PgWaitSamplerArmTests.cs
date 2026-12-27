/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// The service-sampler arm of <see cref="PgWaitSamplingCollector"/> (#3604) — the floor under stock
/// PostgreSQL targets without the <c>pg_wait_sampling</c> extension — and the three-tier selection that
/// decides which instrument a target gets.
///
/// <para><b>What is pinned here and why.</b> The arm's whole correctness rests on four things a live run
/// cannot cheaply prove: that the batch really re-reads <c>pg_stat_activity</c> (each snapshot is its own
/// statement behind a <c>pg_stat_clear_snapshot()</c>), that the tally it writes is CUMULATIVE across cycles
/// (the read differences newest against oldest, so a per-window count would be silently wrong), that it
/// excludes its own connections and the shared idle types, and that exactly ONE wait collector applies to
/// any PostgreSQL shape. Each is a test below driven with a fixture reader, no server.</para>
/// </summary>
public sealed class PgWaitSamplerArmTests
{
    private static readonly DateTime T0 = new(2026, 9, 18, 12, 0, 0, DateTimeKind.Utc);

    private static CollectorContext MakeContext(bool hasExtension, int major = 17, IReadOnlyDictionary<string, string>? state = null, DateTime? at = null) =>
        new()
        {
            ServerId = 42,
            ServerName = "test-server",
            CollectionTime = at ?? T0,
            Deltas = new RecordingCollectorDeltaCalculator(),
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql,
                PostgresMajorVersion = major,
                PostgresVersionNum = major * 10000,
                HasPgWaitSamplingExtension = hasExtension,
            },
            State = state ?? new Dictionary<string, string>(),
        };

    /* ───────────────────────── tier selection ───────────────────────── */

    /// <summary>
    /// The sampling collector runs on every PostgreSQL shape (#12055), and <c>pg_wait_stats</c> runs beside it on Aurora
    /// only. Asserted over the engine-capability sweep's own shapes rather than three hand-picked targets, so a fourth
    /// fact added to the gate later is swept too.
    /// </summary>
    [Fact]
    public void SamplingRunsOnEveryPostgresShape_AndWaitStatsOnlyOnAurora()
    {
        foreach (var kind in new[] { "postgres", "aurora-postgres" })
        {
            foreach (var target in CollectorEngineCapability.TargetsWithEngineKind(kind))
            {
                Assert.True(CollectorCatalog.AppliesTo("pg_wait_sampling", target),
                    $"IsAurora={target.IsAurora} HasExt={target.HasPgWaitSamplingExtension}: pg_wait_sampling must run on every PostgreSQL target");
                Assert.Equal(target.IsAurora, CollectorCatalog.AppliesTo("pg_wait_stats", target));
            }
        }
    }

    [Fact]
    public void TheArmFollowsTheExtensionFact_AndAuroraAlwaysTakesTheSampler()
    {
        var extension = PgWaitSamplingCollector.Instance.BuildQuery(MakeContext(hasExtension: true)).Text;
        var sampler = PgWaitSamplingCollector.Instance.BuildQuery(MakeContext(hasExtension: false)).Text;

        Assert.Contains("pg_wait_sampling_profile", extension, StringComparison.Ordinal);
        /* The profile query mentions pg_stat_activity in a comment; what it must not do is READ it. */
        Assert.DoesNotContain("FROM pg_stat_activity", extension, StringComparison.Ordinal);

        Assert.Contains("pg_stat_activity", sampler, StringComparison.Ordinal);
        Assert.DoesNotContain("pg_wait_sampling_profile", sampler, StringComparison.Ordinal);

        /* #12055: pg_wait_stats has no statement on Aurora, so the sampler runs there, and it takes the sampler arm whatever
           the extension fact says (the module cannot be preloaded on Aurora). */
        foreach (var hasExtension in new[] { false, true })
        {
            var aurora = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql, IsAurora = true, HasPgWaitSamplingExtension = hasExtension,
            };
            Assert.True(PgWaitSamplingCollector.Instance.AppliesTo(aurora), "the sampler must apply on Aurora");
            var text = PgWaitSamplingCollector.Instance.BuildQuery(new CollectorContext
            {
                ServerId = 42,
                ServerName = "test-server",
                CollectionTime = new DateTime(2026, 9, 18, 12, 0, 0, DateTimeKind.Utc),
                Deltas = new RecordingCollectorDeltaCalculator(),
                Target = aurora,
                State = new Dictionary<string, string>(),
            }).Text;
            Assert.Contains("pg_stat_activity", text, StringComparison.Ordinal);
            Assert.DoesNotContain("pg_wait_sampling_profile", text, StringComparison.Ordinal);
            Assert.False(PgWaitSamplingCollector.Instance.ReadsPgExtension(
                new PgExtensionDependency("pg_wait_sampling", PgExtensionInstallKind.SharedPreloadLibraries),
                new CollectorContext
                {
                    ServerId = 42, ServerName = "test-server", CollectionTime = DateTime.UtcNow,
                    Deltas = new RecordingCollectorDeltaCalculator(), Target = aurora, State = new Dictionary<string, string>(),
                }), "the Aurora sampler arm reads no extension");
        }
    }

    /// <summary>#12055: Aurora is no longer a gap for the sampling read, so a caller there is not redirected to pg_wait_stats.</summary>
    [Fact]
    public void OnAurora_TheSamplingReadIsCollected_AndIsNotRedirected()
    {
        Assert.True(CollectorEngineCapability.IsCollectedOnEngineKind("pg_wait_sampling", "aurora-postgres"));
        Assert.True(CollectorEngineCapability.IsCollectedOnEngineKind("pg_wait_sampling", "postgres"));
        Assert.Null(CollectorEngineCapability.NotCollectedMessage("db-01", 0, "aurora-postgres", "pg_wait_sampling", awsRdsKind: AwsRdsKind.None));

        /* Stock PostgreSQL still reaches the other way: pg_wait_stats is Aurora-only and pg_wait_sampling answers there. */
        var stock = CollectorEngineCapability.NotCollectedMessage("db-01", 0, "postgres", "pg_wait_stats", awsRdsKind: AwsRdsKind.None);
        Assert.NotNull(stock);
        Assert.Contains("pg_wait_sampling", stock, StringComparison.Ordinal);
    }

    /* ───────────────────────── the batch ───────────────────────── */

    [Fact]
    public void TheBatchIsOneSnapshotThenSleepClearSnapshot_RepeatedToTheConstant()
    {
        var sql = PgWaitSamplingCollector.SamplerBatchSql(hasQueryId: true);

        var snapshots = Regex.Matches(sql, @"FROM pg_stat_activity AS a").Count;
        var sleeps = Regex.Matches(sql, @"SELECT pg_sleep\(").Count;
        var clears = Regex.Matches(sql, @"SELECT pg_stat_clear_snapshot\(\)").Count;

        Assert.Equal(PgWaitSamplingCollector.SamplerSnapshotsPerCycle, snapshots);
        Assert.Equal(PgWaitSamplingCollector.SamplerSnapshotsPerCycle - 1, sleeps);
        Assert.Equal(PgWaitSamplingCollector.SamplerSnapshotsPerCycle - 1, clears);

        /* Every re-read is preceded by a clear, in that order: pg_stat_activity is cached per transaction on
           first access, and the batch is one implicit transaction, so a snapshot without a clear before it
           would return the previous instant again. */
        var statements = sql.Split(';', StringSplitOptions.RemoveEmptyEntries).Select(s => s.Trim()).ToList();
        for (var i = 1; i < statements.Count; i++)
        {
            if (statements[i].Contains("FROM pg_stat_activity", StringComparison.Ordinal))
            {
                Assert.Contains("pg_stat_clear_snapshot", statements[i - 1], StringComparison.Ordinal);
            }
        }

        /* The period the rows carry is the period the batch sleeps. */
        Assert.Contains($"pg_sleep({PgWaitSamplingCollector.SamplerPeriodMs / 1000.0})", sql, StringComparison.Ordinal);
    }

    /// <summary>The window must stay well inside the 60,000 ms body budget SweepPressureClassifier sums
    /// single-run costs against, and inside the collector's own command timeout with headroom.</summary>
    [Fact]
    public void TheWindowFitsTheBodyBudgetAndTheCommandTimeout()
    {
        var windowSeconds = (PgWaitSamplingCollector.SamplerSnapshotsPerCycle - 1) * PgWaitSamplingCollector.SamplerPeriodMs / 1000.0;
        Assert.InRange(windowSeconds, 1, 30);
        Assert.True(PgWaitSamplingCollector.Instance.CommandTimeoutSecondsOverride is { } t && t >= windowSeconds * 2,
            "the batch's results are buffered until it ends, so the command timeout must cover the whole window with headroom");
        Assert.Equal(5, CollectorScheduleDefaults.All["pg_wait_sampling"].FrequencyMinutes);
    }

    [Fact]
    public void TheSnapshotExcludesItselfItsSiblingsAndTheSharedIdleTypes_AndLabelsCpu()
    {
        var sql = PgWaitSamplingCollector.SamplerSnapshotSql(hasQueryId: true);

        Assert.Contains("a.pid <> pg_backend_pid()", sql, StringComparison.Ordinal);
        Assert.Contains($"'{PgWaitSamplingCollector.ServiceApplicationName}'", sql, StringComparison.Ordinal);
        Assert.Contains($"'{PgWaitSamplingCollector.ServiceRemediationApplicationName}'", sql, StringComparison.Ordinal);

        foreach (var type in PgWaitStatsCollector.IgnoredWaitTypes)
        {
            Assert.Contains($"'{type}'", sql, StringComparison.Ordinal);
        }

        /* Same coalesce-FIRST trap the extension arm's query documents: a NULL type is CPU and must survive
           the NOT IN. */
        Assert.Contains("coalesce(a.wait_event_type, 'CPU') NOT IN", sql, StringComparison.Ordinal);
        Assert.Contains("coalesce(a.wait_event, 'Running')", sql, StringComparison.Ordinal);
        /* Only an ACTIVE backend with no wait is on CPU; an idle one with no wait is nothing. */
        Assert.Contains("a.state = 'active'", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void QueryIdIsSelectedOnlyWhereItExists()
    {
        Assert.Contains("a.query_id", PgWaitSamplingCollector.SamplerSnapshotSql(hasQueryId: true), StringComparison.Ordinal);
        Assert.DoesNotContain("a.query_id", PgWaitSamplingCollector.SamplerSnapshotSql(hasQueryId: false), StringComparison.Ordinal);

        Assert.DoesNotContain("a.query_id", PgWaitSamplingCollector.Instance.BuildQuery(MakeContext(false, major: 13)).Text, StringComparison.Ordinal);
        Assert.Contains("a.query_id", PgWaitSamplingCollector.Instance.BuildQuery(MakeContext(false, major: 14)).Text, StringComparison.Ordinal);
        /* 0 is "unknown, assume newest" everywhere in the gates. */
        Assert.Contains("a.query_id", PgWaitSamplingCollector.Instance.BuildQuery(MakeContext(false, major: 0)).Text, StringComparison.Ordinal);
    }

    /* ───────────────────────── accumulation ───────────────────────── */

    private static object[] Snap(string type, string evt, long queryId, int pid) => new object[] { type, evt, queryId, pid };
    private static object[] SnapNoQueryId(string type, string evt, int pid) => new object[] { type, evt, DBNull.Value, pid };
    private static readonly object[][] Sleep = { new object[] { DBNull.Value } };
    private static readonly object[][] Clear = { new object[] { DBNull.Value } };

    /// <summary>
    /// Three snapshots, tallied by (type, event, query_id): a Lock held across all three by one backend, an
    /// IO seen once, CPU twice by two different backends. Sleep and clear result sets are one column and are
    /// drained, not tallied. backend_count is the WINDOW's distinct pids.
    /// </summary>
    [Fact]
    public async Task ASnapshotSequenceIsTalliedByKey_WithWindowDistinctBackends()
    {
        var reader = FakeCollectorDataReader.WithResultSets(
            new[] { Snap("Lock", "relation", 111, 10), Snap("CPU", "Running", 222, 20) },
            Sleep, Clear,
            new[] { Snap("Lock", "relation", 111, 10), Snap("IO", "DataFileRead", 333, 30) },
            Sleep, Clear,
            new[] { Snap("Lock", "relation", 111, 10), Snap("CPU", "Running", 222, 21) });

        var context = MakeContext(hasExtension: false);
        var rows = await PgWaitSamplingCollector.Instance.ReadAsync(reader, context, CancellationToken.None);

        var lock_ = Assert.Single(rows, r => r.EventType == "Lock");
        Assert.Equal(3, lock_.SampleCount);
        Assert.Equal(1, lock_.BackendCount);
        Assert.Equal(111, lock_.QueryId);
        Assert.Equal(PgWaitSamplingCollector.SamplerPeriodMs, lock_.ProfilePeriodMs);

        var cpu = Assert.Single(rows, r => r.EventType == "CPU");
        Assert.Equal(2, cpu.SampleCount);
        Assert.Equal(2, cpu.BackendCount);

        var io = Assert.Single(rows, r => r.EventType == "IO");
        Assert.Equal(1, io.SampleCount);

        /* V133 (#3691): sampled_ms is the WINDOW's observed time - three four-column snapshots were read, so
           3 x the period - counted by result-set shape like the tally (the sleep and clear sets are not
           snapshots), and the same on every row of the cycle. It is what a rate read divides the delta by
           instead of the interval: here the Lock key waited in 3 of 3,000 observed ms = 100%, which
           "3 samples x 1,000 ms over a 300,000 ms interval" would have called 1%. */
        Assert.All(rows, r => Assert.Equal(3 * PgWaitSamplingCollector.SamplerPeriodMs, r.SampledMs));

        /* Most-sampled first, like the extension arm's ORDER BY. */
        Assert.Equal("Lock", rows[0].EventType);

        Assert.Equal(PgWaitInstrument.ServiceSampled, context.PendingState[PgWaitSamplingCollector.InstrumentStateKey]);
    }

    /// <summary>
    /// What the host has stored for the collector after a cycle: the state it loaded with the cycle's pending state upserted over
    /// it, as the host saves it once the rows are written. Null starts from nothing.
    /// </summary>
    private static Dictionary<string, string> Stored(IReadOnlyDictionary<string, string>? before, CollectorContext ran)
    {
        var saved = before is null ? new Dictionary<string, string>() : new Dictionary<string, string>(before);
        foreach (var (key, value) in ran.PendingState)
        {
            saved[key] = value;
        }

        return saved;
    }

    private static async Task<(List<PgWaitSamplingCollector.Row> Rows, CollectorContext Context)> SamplerCycle(
        IReadOnlyDictionary<string, string>? stored, DateTime at, params object[][] snapshot)
    {
        var context = MakeContext(hasExtension: false, state: stored, at: at);
        var rows = await PgWaitSamplingCollector.Instance.ReadAsync(
            FakeCollectorDataReader.WithResultSets(snapshot), context, CancellationToken.None);
        return (rows, context);
    }

    private static string[] EventTypes(IEnumerable<PgWaitSamplingCollector.Row> rows) =>
        rows.Select(r => r.EventType ?? string.Empty).OrderBy(t => t, StringComparer.Ordinal).ToArray();

    /// <summary>
    /// The rows are CUMULATIVE: the tally carried in from the previous cycle is added to and goes back out whole, and a
    /// capture inside the full-capture hour writes only the series its window moved (#12233). A carried key that did not
    /// move is not written; its tally stays in state and is written by the next full capture.
    /// </summary>
    [Fact]
    public async Task TheTallyCarriesAcrossCycles_AndACarriedKeyThatDidNotMoveIsNotReEmitted()
    {
        var first = await SamplerCycle(null, T0, Snap("Lock", "relation", 111, 10), Snap("IO", "DataFileRead", 0, 30));
        var stored = Stored(null, first.Context);

        var (rows, second) = await SamplerCycle(stored, T0.AddMinutes(5), Snap("Lock", "relation", 111, 12));

        var lock_ = Assert.Single(rows);
        Assert.Equal("Lock", lock_.EventType);
        Assert.Equal(2, lock_.SampleCount);
        Assert.Equal(1, lock_.BackendCount);

        /* sampled_ms is THIS cycle's window (one snapshot), not a cumulative across cycles (V133): a consumer that wants
           two cycles' total sums the two rows' values rather than differencing them. */
        Assert.Equal(1 * PgWaitSamplingCollector.SamplerPeriodMs, lock_.SampledMs);

        var roundTrip = PgWaitSamplingCollector.ParseTally(second.PendingState[PgWaitSamplingCollector.TallyStateKey]);
        Assert.Equal(2, roundTrip[("Lock", "relation", 111)]);
        Assert.Equal(1, roundTrip[("IO", "DataFileRead", 0)]);
    }

    /// <summary>#12233: a series the window did not see is not written, and the tally still holds it.</summary>
    [Fact]
    public async Task AKeyThatDidNotMoveThisWindow_IsNotEmitted()
    {
        var first = await SamplerCycle(null, T0,
            Snap("Lock", "relation", 111, 10), Snap("Lock", "relation", 111, 11), Snap("Lock", "relation", 111, 12), Snap("IO", "DataFileRead", 333, 30));
        var stored = Stored(null, first.Context);

        var (rows, second) = await SamplerCycle(stored, T0.AddMinutes(5), Snap("IO", "DataFileRead", 333, 31));

        /* IO moved and is the lighter key, so this row is the moved series and not a heartbeat of the heaviest one. */
        var io = Assert.Single(rows);
        Assert.Equal("IO", io.EventType);
        Assert.Equal(2, io.SampleCount);
        Assert.Equal(1, io.BackendCount);

        var tally = PgWaitSamplingCollector.ParseTally(second.PendingState[PgWaitSamplingCollector.TallyStateKey]);
        Assert.Equal(2, tally.Count);
        Assert.Equal(3, tally[("Lock", "relation", 111)]);
        Assert.Equal(2, tally[("IO", "DataFileRead", 333)]);
    }

    /// <summary>
    /// #12233: the whole tally is written once the hour is up and only then. The capture at the hour writes every key and moves
    /// the recorded time, so the capture after it is back to moved keys alone.
    /// </summary>
    [Fact]
    public async Task TheHourlyFullCapture_EmitsEveryTalliedKey_AndOnlyThen()
    {
        var c1 = await SamplerCycle(null, T0, Snap("Lock", "relation", 111, 10), Snap("IO", "DataFileRead", 333, 30));
        Assert.Equal(new[] { "IO", "Lock" }, EventTypes(c1.Rows));
        var stored = Stored(null, c1.Context);
        var recorded = stored[PgWaitSamplingCollector.SamplerFullAtStateKey];

        var c2 = await SamplerCycle(stored, T0.AddMinutes(5), Snap("Lock", "relation", 111, 10));
        Assert.Equal(new[] { "Lock" }, EventTypes(c2.Rows));
        Assert.False(c2.Context.PendingState.ContainsKey(PgWaitSamplingCollector.SamplerFullAtStateKey));
        stored = Stored(stored, c2.Context);

        var c3 = await SamplerCycle(stored, T0.AddMinutes(PgWaitSamplingCollector.SamplerFullCaptureMinutes - 1), Snap("IO", "DataFileRead", 333, 30));
        Assert.Equal(new[] { "IO" }, EventTypes(c3.Rows));
        Assert.False(c3.Context.PendingState.ContainsKey(PgWaitSamplingCollector.SamplerFullAtStateKey));
        stored = Stored(stored, c3.Context);

        var hour = T0.AddMinutes(PgWaitSamplingCollector.SamplerFullCaptureMinutes);
        var c4 = await SamplerCycle(stored, hour, Snap("Lock", "relation", 111, 10));
        Assert.Equal(new[] { "IO", "Lock" }, EventTypes(c4.Rows));
        Assert.NotEqual(recorded, c4.Context.PendingState[PgWaitSamplingCollector.SamplerFullAtStateKey]);
        stored = Stored(stored, c4.Context);

        /* Five minutes after the full capture. Had the recorded time not moved to it, this capture would be the second full one. */
        var c5 = await SamplerCycle(stored, hour.AddMinutes(5), Snap("Lock", "relation", 111, 10));
        Assert.Equal(new[] { "Lock" }, EventTypes(c5.Rows));
        Assert.False(c5.Context.PendingState.ContainsKey(PgWaitSamplingCollector.SamplerFullAtStateKey));
    }

    /// <summary>
    /// #12233: the first sampler capture after an extension-arm capture writes the whole tally even inside the hour. The extension arm writes every
    /// series at every capture, so a sampler series that does not move would otherwise keep an extension-arm row as its newest row. The capture after it
    /// is back to moved keys alone.
    /// </summary>
    [Fact]
    public async Task ASamplerCaptureAfterAnExtensionArmCapture_InsideTheHour_WritesEveryTalliedKey()
    {
        var afterExtension = new Dictionary<string, string>
        {
            [PgWaitSamplingCollector.InstrumentStateKey] = PgWaitInstrument.ExtensionSampled,
            [PgWaitSamplingCollector.TallyStateKey] = "Lock\trelation\t111\t5\nIO\tDataFileRead\t333\t3\n",
            [PgWaitSamplingCollector.SamplerFullAtStateKey] = T0.ToString("O", System.Globalization.CultureInfo.InvariantCulture),
        };

        var first = await SamplerCycle(afterExtension, T0.AddMinutes(5), Snap("Lock", "relation", 111, 10));
        Assert.Equal(new[] { "IO", "Lock" }, EventTypes(first.Rows));
        Assert.Equal(PgWaitInstrument.ServiceSampled, first.Context.PendingState[PgWaitSamplingCollector.InstrumentStateKey]);
        Assert.True(first.Context.PendingState.ContainsKey(PgWaitSamplingCollector.SamplerFullAtStateKey));

        var second = await SamplerCycle(Stored(afterExtension, first.Context), T0.AddMinutes(10), Snap("Lock", "relation", 111, 10));
        Assert.Equal(new[] { "Lock" }, EventTypes(second.Rows));
        Assert.False(second.Context.PendingState.ContainsKey(PgWaitSamplingCollector.SamplerFullAtStateKey));
    }

    /// <summary>#12233: a tally with no recorded instrument cannot say the previous capture was a sampler capture, so the capture writes the whole tally.</summary>
    [Fact]
    public async Task ASamplerCaptureWithNoRecordedInstrument_InsideTheHour_WritesEveryTalliedKey()
    {
        var unknown = new Dictionary<string, string>
        {
            [PgWaitSamplingCollector.TallyStateKey] = "Lock\trelation\t111\t5\nIO\tDataFileRead\t333\t3\n",
            [PgWaitSamplingCollector.SamplerFullAtStateKey] = T0.ToString("O", System.Globalization.CultureInfo.InvariantCulture),
        };

        var (rows, _) = await SamplerCycle(unknown, T0.AddMinutes(5), Snap("Lock", "relation", 111, 10));

        Assert.Equal(new[] { "IO", "Lock" }, EventTypes(rows));
    }

    /// <summary>#12233: a tally in state with no recorded full capture (a service upgraded in place) writes the whole tally.</summary>
    [Fact]
    public async Task TheFirstCycleWithNoFullCaptureTime_EmitsEveryTalliedKey()
    {
        var upgraded = new Dictionary<string, string> { [PgWaitSamplingCollector.TallyStateKey] = "Lock\trelation\t111\t5\nIO\tDataFileRead\t333\t3\n" };

        var (rows, context) = await SamplerCycle(upgraded, T0, Snap("Lock", "relation", 111, 10));

        Assert.Equal(new[] { "IO", "Lock" }, EventTypes(rows));
        Assert.Equal(6, Assert.Single(rows, r => r.EventType == "Lock").SampleCount);
        var io = Assert.Single(rows, r => r.EventType == "IO");
        Assert.Equal(3, io.SampleCount);
        Assert.Equal(0, io.BackendCount);
        Assert.True(context.PendingState.ContainsKey(PgWaitSamplingCollector.SamplerFullAtStateKey));
    }

    /// <summary>#12233: a recorded time that does not read, or that lies after this capture, is no full capture at all.</summary>
    [Theory]
    [InlineData("not a time")]
    [InlineData("")]
    [InlineData("2026-09-18T12:30:00.0000000Z")]
    public async Task AnUnreadableOrFutureFullCaptureTime_IsTreatedAsDue(string recorded)
    {
        var stored = new Dictionary<string, string>
        {
            [PgWaitSamplingCollector.InstrumentStateKey] = PgWaitInstrument.ServiceSampled,
            [PgWaitSamplingCollector.TallyStateKey] = "Lock\trelation\t111\t5\nIO\tDataFileRead\t333\t3\n",
            [PgWaitSamplingCollector.SamplerFullAtStateKey] = recorded,
        };

        var (rows, context) = await SamplerCycle(stored, T0, Snap("Lock", "relation", 111, 10));

        Assert.Equal(new[] { "IO", "Lock" }, EventTypes(rows));
        Assert.NotEqual(recorded, context.PendingState[PgWaitSamplingCollector.SamplerFullAtStateKey]);
    }

    /// <summary>
    /// #12233: a capture where nothing moved writes the heaviest key with its stored value and backend_count 0, so no capture is
    /// empty. Equal tallies break by event type, event and query id, whichever order the state lists them in.
    /// </summary>
    [Theory]
    [InlineData("Lock\trelation\t111\t9\nIO\tDataFileRead\t333\t9\nCPU\tRunning\t0\t2\n")]
    [InlineData("CPU\tRunning\t0\t2\nIO\tDataFileRead\t333\t9\nLock\trelation\t111\t9\n")]
    public async Task ACaptureWhereNothingMoved_EmitsTheHeaviestKeyAsAHeartbeat(string tallyText)
    {
        var stored = new Dictionary<string, string>
        {
            [PgWaitSamplingCollector.InstrumentStateKey] = PgWaitInstrument.ServiceSampled,
            [PgWaitSamplingCollector.TallyStateKey] = tallyText,
            [PgWaitSamplingCollector.SamplerFullAtStateKey] = T0.ToString("O", System.Globalization.CultureInfo.InvariantCulture),
        };

        var (rows, context) = await SamplerCycle(stored, T0.AddMinutes(5), Array.Empty<object[]>());

        var heartbeat = Assert.Single(rows);
        Assert.Equal("IO", heartbeat.EventType);
        Assert.Equal("DataFileRead", heartbeat.Event);
        Assert.Equal(333, heartbeat.QueryId);
        Assert.Equal(9, heartbeat.SampleCount);
        Assert.Equal(0, heartbeat.BackendCount);
        Assert.Equal(PgWaitSamplingCollector.SamplerPeriodMs, heartbeat.ProfilePeriodMs);
        Assert.False(context.PendingState.ContainsKey(PgWaitSamplingCollector.SamplerFullAtStateKey));
        Assert.Equal(3, PgWaitSamplingCollector.ParseTally(context.PendingState[PgWaitSamplingCollector.TallyStateKey]).Count);
    }

    /// <summary>
    /// #13411: at the cap a new series takes the place of one that did not move, however few samples it has, and grows from there. A series the
    /// cap dropped is written from its new count when it is seen again (#12233).
    /// </summary>
    [Fact]
    public async Task AtTheCap_ANewSeriesReplacesAQuietOne_AndADroppedSeriesRestarts()
    {
        var tally = new Dictionary<(string, string, long?), long>();
        for (var i = 0; i < PgWaitSamplingCollector.SamplerTallyCap; i++)
        {
            tally[("Lock", "relation", i)] = 10 + i;
        }

        var stored = new Dictionary<string, string>
        {
            [PgWaitSamplingCollector.InstrumentStateKey] = PgWaitInstrument.ServiceSampled,
            [PgWaitSamplingCollector.TallyStateKey] = PgWaitSamplingCollector.SerializeTally(tally),
            [PgWaitSamplingCollector.SamplerFullAtStateKey] = T0.ToString("O", System.Globalization.CultureInfo.InvariantCulture),
        };

        var arrived = await SamplerCycle(stored, T0.AddMinutes(5), Snap("IO", "DataFileRead", 9999, 100));
        Assert.Equal((9999L, 1L), Assert.Single(arrived.Rows.Select(r => (r.QueryId!.Value, r.SampleCount))));
        stored = Stored(stored, arrived.Context);

        /* A second new series: the first one is quiet in this capture, but moved later than every carried one, so it stays. */
        var second = await SamplerCycle(stored, T0.AddMinutes(10), Snap("IO", "DataFileRead", 8888, 100));
        stored = Stored(stored, second.Context);

        var (rows, context) = await SamplerCycle(stored, T0.AddMinutes(15), Snap("IO", "DataFileRead", 9999, 100), Snap("Lock", "relation", 0, 7));

        Assert.Equal(new[] { (0L, 1L), (9999L, 2L) }, rows.Select(r => (r.QueryId!.Value, r.SampleCount)).OrderBy(r => r.Item1).ToArray());
        var after = PgWaitSamplingCollector.ParseTally(context.PendingState[PgWaitSamplingCollector.TallyStateKey]);
        Assert.Equal(PgWaitSamplingCollector.SamplerTallyCap, after.Count);
        Assert.Equal(1, after[("IO", "DataFileRead", 8888)]);
        Assert.False(after.ContainsKey(("Lock", "relation", 2)));
    }

    /// <summary>#13411: a capture that moves more series than the tally keeps writes them all and carries the cap.</summary>
    [Fact]
    public async Task ACaptureThatMovesMoreSeriesThanTheCap_WritesThemAll()
    {
        var seen = PgWaitSamplingCollector.SamplerTallyCap + 3;
        var (rows, context) = await SamplerCycle(null, T0, Enumerable.Range(0, seen).Select(i => Snap("Lock", "relation", i, i)).ToArray());

        Assert.Equal(seen, rows.Count);
        Assert.Equal(PgWaitSamplingCollector.SamplerTallyCap,
            PgWaitSamplingCollector.ParseTally(context.PendingState[PgWaitSamplingCollector.TallyStateKey]).Count);
    }

    /// <summary>
    /// #12233: the recorded full-capture time is what the host saves and loads, so the pending state of one cycle, handed back
    /// as the next cycle's state after a restart, keeps the hour.
    /// </summary>
    [Fact]
    public async Task TheFullCaptureTimeSurvivesARestart()
    {
        var c1 = await SamplerCycle(null, T0, Snap("Lock", "relation", 111, 10), Snap("IO", "DataFileRead", 333, 30));
        var reloaded = new Dictionary<string, string>(c1.Context.PendingState);

        var c2 = await SamplerCycle(reloaded, T0.AddMinutes(10), Snap("Lock", "relation", 111, 10));
        Assert.Equal(new[] { "Lock" }, EventTypes(c2.Rows));

        var c3 = await SamplerCycle(Stored(reloaded, c2.Context), T0.AddMinutes(PgWaitSamplingCollector.SamplerFullCaptureMinutes), Snap("Lock", "relation", 111, 10));
        Assert.Equal(new[] { "IO", "Lock" }, EventTypes(c3.Rows));
    }

    /// <summary>
    /// #6836: PostgreSQL 10 to 13 has no <c>pg_stat_activity.query_id</c>, so the sampler sends NULL for it. That is
    /// "not reported", which must reach the rows (and the store) as NULL and never as 0, the value that means "this
    /// wait belongs to no statement". The tally carries the NULL across cycles as an empty field.
    /// </summary>
    [Fact]
    public async Task APre14Target_ReportsNullQueryId_AndTheTallyCarriesItAcrossCycles()
    {
        var first = MakeContext(hasExtension: false, major: 13);
        var firstRows = await PgWaitSamplingCollector.Instance.ReadAsync(
            FakeCollectorDataReader.WithResultSets(new[] { SnapNoQueryId("Lock", "relation", 10), SnapNoQueryId("CPU", "Running", 11) }),
            first, CancellationToken.None);

        Assert.Equal(2, firstRows.Count);
        Assert.All(firstRows, r => Assert.Null(r.QueryId));

        var carried = new Dictionary<string, string> { [PgWaitSamplingCollector.TallyStateKey] = first.PendingState[PgWaitSamplingCollector.TallyStateKey] };
        var second = MakeContext(hasExtension: false, major: 13, state: carried);
        var secondRows = await PgWaitSamplingCollector.Instance.ReadAsync(
            FakeCollectorDataReader.WithResultSets(new[] { SnapNoQueryId("Lock", "relation", 12) }),
            second, CancellationToken.None);

        Assert.All(secondRows, r => Assert.Null(r.QueryId));
        Assert.Equal(2, Assert.Single(secondRows, r => r.EventType == "Lock").SampleCount);
        var roundTrip = PgWaitSamplingCollector.ParseTally(second.PendingState[PgWaitSamplingCollector.TallyStateKey]);
        Assert.Equal(2, roundTrip[("Lock", "relation", null)]);
        Assert.Equal(1, roundTrip[("CPU", "Running", null)]);
    }

    /// <summary>
    /// #6836: a tally an older build carried for a target without the column holds 0 for "not reported". The NULL
    /// series must continue from those counts rather than the old key freezing and being re-emitted every cycle. A
    /// target that does report the column keeps its 0 ("belongs to no statement") as it was.
    /// </summary>
    [Fact]
    public async Task ACarriedZeroQueryIdTally_FoldsIntoNullOnAPre14Target_ButStaysZeroWhereTheColumnExists()
    {
        const string carriedTally = "Lock\trelation\t0\t7\nIO\tDataFileRead\t5\t3\n";

        var old = MakeContext(hasExtension: false, major: 13, state: new Dictionary<string, string> { [PgWaitSamplingCollector.TallyStateKey] = carriedTally });
        var oldRows = await PgWaitSamplingCollector.Instance.ReadAsync(
            FakeCollectorDataReader.WithResultSets(new[] { SnapNoQueryId("Lock", "relation", 10) }), old, CancellationToken.None);

        var folded = Assert.Single(oldRows, r => r.EventType == "Lock");
        Assert.Null(folded.QueryId);
        Assert.Equal(8, folded.SampleCount);
        Assert.DoesNotContain(oldRows, r => r.QueryId == 0);

        var current = MakeContext(hasExtension: false, major: 17, state: new Dictionary<string, string> { [PgWaitSamplingCollector.TallyStateKey] = carriedTally });
        var currentRows = await PgWaitSamplingCollector.Instance.ReadAsync(
            FakeCollectorDataReader.WithResultSets(new[] { Snap("Lock", "relation", 0, 10) }), current, CancellationToken.None);

        var kept = Assert.Single(currentRows, r => r.EventType == "Lock");
        Assert.Equal(0L, kept.QueryId);
        Assert.Equal(8, kept.SampleCount);
    }

    /// <summary>
    /// #6849: a target upgraded in place from PostgreSQL 13 to 14 carries NULL keys (stored while the column was
    /// absent). Every reader differences the table per (type, event, query_id), so the property that matters is
    /// that the live 0 series steps only by what the window observed: a carried NULL key beside a carried 0 key is
    /// dropped, never added into it.
    /// </summary>
    [Fact]
    public async Task ACarriedNullKeyBesideACarriedZeroKey_IsDropped_SoTheZeroSeriesStepsOnlyByTheWindow()
    {
        const string carriedTally = "Lock\trelation\t\t7\nLock\trelation\t0\t2\nIO\tDataFileRead\t5\t4\n";

        var upgraded = MakeContext(hasExtension: false, major: 14, state: new Dictionary<string, string> { [PgWaitSamplingCollector.TallyStateKey] = carriedTally });
        var rows = await PgWaitSamplingCollector.Instance.ReadAsync(
            FakeCollectorDataReader.WithResultSets(new[] { Snap("Lock", "relation", 0, 10) }), upgraded, CancellationToken.None);

        Assert.DoesNotContain(rows, r => r.QueryId == null);
        var lockRow = Assert.Single(rows, r => r.EventType == "Lock");
        Assert.Equal(0L, lockRow.QueryId);
        Assert.Equal(3, lockRow.SampleCount);
        Assert.Equal(4, Assert.Single(rows, r => r.EventType == "IO" && r.QueryId == 5).SampleCount);

        var roundTrip = PgWaitSamplingCollector.ParseTally(upgraded.PendingState[PgWaitSamplingCollector.TallyStateKey]);
        Assert.DoesNotContain(roundTrip.Keys, k => k.QueryId == null);
    }

    /// <summary>#6849: a carried NULL key with no 0 key is a clean rename, so its series continues under the 0 key.</summary>
    [Fact]
    public async Task ACarriedNullKeyWithNoZeroKey_IsRenamedToZero_AndContinuesFromItsTotal()
    {
        const string carriedTally = "Lock\trelation\t\t7\n";

        var upgraded = MakeContext(hasExtension: false, major: 14, state: new Dictionary<string, string> { [PgWaitSamplingCollector.TallyStateKey] = carriedTally });
        var rows = await PgWaitSamplingCollector.Instance.ReadAsync(
            FakeCollectorDataReader.WithResultSets(new[] { Snap("Lock", "relation", 0, 10) }), upgraded, CancellationToken.None);

        Assert.DoesNotContain(rows, r => r.QueryId == null);
        var lockRow = Assert.Single(rows, r => r.EventType == "Lock");
        Assert.Equal(0L, lockRow.QueryId);
        Assert.Equal(8, lockRow.SampleCount);
    }

    /// <summary>
    /// #6849: a window can hold a NULL key on a target that has the column if the version crossed 14 between
    /// building the query and reading it. The window is increments, so it is added to the 0 key of the same
    /// type and event, and no NULL key is emitted or stored.
    /// </summary>
    [Fact]
    public async Task AWindowNullKeyOnATargetWithTheColumn_IsAddedToTheZeroKey()
    {
        const string carriedTally = "Lock\trelation\t0\t2\n";

        var upgraded = MakeContext(hasExtension: false, major: 14, state: new Dictionary<string, string> { [PgWaitSamplingCollector.TallyStateKey] = carriedTally });
        var rows = await PgWaitSamplingCollector.Instance.ReadAsync(
            FakeCollectorDataReader.WithResultSets(new[] { Snap("Lock", "relation", 0, 10), SnapNoQueryId("Lock", "relation", 11) }),
            upgraded, CancellationToken.None);

        Assert.DoesNotContain(rows, r => r.QueryId == null);
        var lockRow = Assert.Single(rows, r => r.EventType == "Lock");
        Assert.Equal(0L, lockRow.QueryId);
        Assert.Equal(4, lockRow.SampleCount);
        Assert.Equal(2, lockRow.BackendCount);

        var roundTrip = PgWaitSamplingCollector.ParseTally(upgraded.PendingState[PgWaitSamplingCollector.TallyStateKey]);
        Assert.DoesNotContain(roundTrip.Keys, k => k.QueryId == null);
    }

    /// <summary>#13296: a carried series of an idle worker's event is dropped, so no full capture writes it again. The other series stay.</summary>
    [Fact]
    public async Task ACarriedSeriesOfAnIdleWorker_IsDropped()
    {
        const string carriedTally = "TimeConsumed\tWalReplayWorkerWaitForLeader\t0\t900\nIPC\tBGUltraFastCachePrewarmPause\t0\t800\nTimeConsumed\tWalReplayLeaderWaitForWorkers\t0\t7\n";
        var stored = new Dictionary<string, string> { [PgWaitSamplingCollector.TallyStateKey] = carriedTally };

        var (rows, context) = await SamplerCycle(stored, T0, Snap("Lock", "relation", 111, 10));

        Assert.Equal(new[] { "Lock", "TimeConsumed" }, EventTypes(rows));
        var tally = PgWaitSamplingCollector.ParseTally(context.PendingState[PgWaitSamplingCollector.TallyStateKey]);
        Assert.Equal(2, tally.Count);
        Assert.Equal(7, tally[("TimeConsumed", "WalReplayLeaderWaitForWorkers", 0)]);
    }

    [Fact]
    public async Task AnEmptyWindowOnAnEmptyTallyWritesNothing_AndStillRecordsTheInstrument()
    {
        var context = MakeContext(hasExtension: false);
        var rows = await PgWaitSamplingCollector.Instance.ReadAsync(
            FakeCollectorDataReader.WithResultSets(Array.Empty<object[]>(), Sleep, Clear, Array.Empty<object[]>()),
            context, CancellationToken.None);

        Assert.Empty(rows);
        Assert.Equal(PgWaitInstrument.ServiceSampled, context.PendingState[PgWaitSamplingCollector.InstrumentStateKey]);
        Assert.Equal(string.Empty, context.PendingState[PgWaitSamplingCollector.TallyStateKey]);
    }

    [Fact]
    public async Task TheTallyIsCappedByDroppingTheLeastSampled()
    {
        var tally = new Dictionary<(string, string, long?), long>();
        for (var i = 0; i < PgWaitSamplingCollector.SamplerTallyCap + 10; i++)
        {
            tally[("Lock", "relation", i)] = i + 1;
        }

        var text = PgWaitSamplingCollector.SerializeTally(tally);
        var parsed = PgWaitSamplingCollector.ParseTally(text);
        Assert.Equal(tally.Count, parsed.Count);

        /* The cap is applied in ReadSamplerAsync; drive it through the read with the oversized tally carried. */
        var context = MakeContext(hasExtension: false, state: new Dictionary<string, string> { [PgWaitSamplingCollector.TallyStateKey] = text });
        var rows = await PgWaitSamplingCollector.Instance.ReadAsync(
            FakeCollectorDataReader.WithResultSets(Array.Empty<object[]>()), context, CancellationToken.None);

        Assert.Equal(PgWaitSamplingCollector.SamplerTallyCap, rows.Count);
        Assert.DoesNotContain(rows, r => r.QueryId < 10);   /* the ten least-sampled went */
        Assert.Contains(rows, r => r.QueryId == PgWaitSamplingCollector.SamplerTallyCap + 9);
    }

    [Fact]
    public void ABadTallyLineIsOneLostKey_NotALostTally()
    {
        var parsed = PgWaitSamplingCollector.ParseTally("Lock\trelation\t1\t5\ngarbage\nIO\tDataFileRead\tnotanumber\t2\nCPU\tRunning\t0\t9\n");
        Assert.Equal(2, parsed.Count);
        Assert.Equal(5, parsed[("Lock", "relation", 1)]);
        Assert.Equal(9, parsed[("CPU", "Running", 0)]);
    }

    /// <summary>The extension arm records ITS instrument too, so a target that gains the extension flips the
    /// disclosure on its next cycle rather than keeping a stale "service_sampled".</summary>
    [Fact]
    public async Task TheExtensionArmRecordsItsInstrument()
    {
        var context = MakeContext(hasExtension: true);
        var rows = await PgWaitSamplingCollector.Instance.ReadAsync(
            new FakeCollectorDataReader(new object[] { "Lock", "relation", 111L, 40L, 10, 2 }),
            context, CancellationToken.None);

        var row = Assert.Single(rows);
        Assert.Equal(PgWaitInstrument.ExtensionSampled, context.PendingState[PgWaitSamplingCollector.InstrumentStateKey]);
        /* V133 (#3691): the extension arm has no duty cycle to disclose - the module samples the whole
           interval in-engine - so sampled_ms is NULL, which a reader takes as "period x count over the row's
           whole interval": today's arithmetic, unchanged. NULL rather than the interval length because the
           collector does not know the interval; the read does. */
        Assert.Null(row.SampledMs);
        /* And it CLEARS the sampler's tally rather than leaving the last one to be resumed months later if
           the target ever falls back to the sampler arm (#3645 review) - the host persists only PendingState
           keys, so "leave it alone" would mean "keep it forever". */
        Assert.Equal(string.Empty, context.PendingState[PgWaitSamplingCollector.TallyStateKey]);
    }

    /// <summary>The whole reversion path: a tally carried from the sampler era, an extension-arm cycle, then
    /// the sampler arm again — which must start from zero, not from the carried era.</summary>
    [Fact]
    public async Task AFallbackToTheSamplerAfterTheExtensionArm_StartsFromZero()
    {
        var samplerEra = MakeContext(hasExtension: false);
        await PgWaitSamplingCollector.Instance.ReadAsync(
            FakeCollectorDataReader.WithResultSets(new[] { Snap("Lock", "relation", 111, 10), Snap("Lock", "relation", 111, 11) }),
            samplerEra, CancellationToken.None);
        Assert.Equal(2, PgWaitSamplingCollector.ParseTally(samplerEra.PendingState[PgWaitSamplingCollector.TallyStateKey])[("Lock", "relation", 111)]);

        var extensionEra = MakeContext(hasExtension: true, state: new Dictionary<string, string>(samplerEra.PendingState));
        await PgWaitSamplingCollector.Instance.ReadAsync(
            new FakeCollectorDataReader(new object[] { "Lock", "relation", 111L, 9_999L, 10, 2 }),
            extensionEra, CancellationToken.None);

        var fallback = MakeContext(hasExtension: false, state: new Dictionary<string, string>(extensionEra.PendingState));
        var rows = await PgWaitSamplingCollector.Instance.ReadAsync(
            FakeCollectorDataReader.WithResultSets(new[] { Snap("Lock", "relation", 111, 12) }),
            fallback, CancellationToken.None);

        var lock_ = Assert.Single(rows);
        Assert.Equal(1, lock_.SampleCount);
        Assert.Equal(PgWaitInstrument.ServiceSampled, fallback.PendingState[PgWaitSamplingCollector.InstrumentStateKey]);
    }

    [Fact]
    public void StateKeysDeclareEveryPiece_SoTheHostLoadsAndPersistsThem()
    {
        Assert.Equal(
            new[] { PgWaitSamplingCollector.InstrumentStateKey, PgWaitSamplingCollector.TallyStateKey, PgWaitSamplingCollector.SamplerFullAtStateKey },
            PgWaitSamplingCollector.Instance.StateKeys);
    }

    [Fact]
    public void TheInstrumentVocabularyIsExactlyThreeTokens()
    {
        Assert.True(PgWaitInstrument.IsKnown(PgWaitInstrument.EngineCumulative));
        Assert.True(PgWaitInstrument.IsKnown(PgWaitInstrument.ExtensionSampled));
        Assert.True(PgWaitInstrument.IsKnown(PgWaitInstrument.ServiceSampled));
        Assert.False(PgWaitInstrument.IsKnown("Service_Sampled"));
        Assert.False(PgWaitInstrument.IsKnown(null));
        Assert.Contains("FLOOR", PgWaitInstrument.ServiceSampledCaveat, StringComparison.Ordinal);
    }
}
