/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Amazon.RDS;
using Amazon.RDS.Model;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;
using CollectorHealthClassifier = PerformanceMonitor.Common.CollectorHealthClassifier;

namespace Darling.Tests;

/// <summary>
/// The RDS deadlock ingestor's resume-marker discipline (#3008): the marker advances only after the chunk's
/// rows are in the store, so a cycle that dies between the fetch and a committed COPY leaves the window to
/// be read again instead of consuming it.
///
/// <para><b>Why this needs its own suite rather than an assertion in
/// <c>RdsLogSourceTests</c>.</b> <see cref="RdsLogSource"/> can only be asked whether it advanced when
/// told to. Whether anything ever tells it to — and whether that happens before or after the write — is the
/// INGESTOR's decision, and it is the half that was wrong. A transport-level test passes just as well over
/// a caller that never commits at all, which would be a different permanent bug (every cycle re-reading one
/// window forever while looking like progress).</para>
///
/// <para><b>What makes the failures real rather than simulated.</b> The store is a data source pointed at a
/// closed loopback port, the form <c>DarlingMcpAlertToolsTests</c> already uses: the COPY genuinely fails,
/// at the connection, with no Postgres needed — so these run on the Windows <c>build</c> job alongside the
/// live-store suites rather than only where a real store exists. The log text is the verbatim PostgreSQL
/// 17.11 capture <c>PgDeadlockLogParserTests</c> is built on, parsed by the real
/// <see cref="PgDeadlockLogParser"/>, so the rows reaching the write are the rows production would
/// build.</para>
/// </summary>
public sealed class RdsDeadlockIngestorTests
{
    /* A store that cannot be written to. The store closes every connection at once, and Timeout=15 bounds the
       attempt, so the write fails deterministically and fast rather than hanging a CI job. A shorter bound can expire
       before Npgsql looks at an already-cancelled token, and the write then reports a timeout instead of the cancellation. */
    private static readonly string DeadStore =
        FastFailingStore.Endpoint + ";Username=none;Password=none;Database=none;Timeout=15";

    private const string Host = "solo.abc123.us-east-1.rds.amazonaws.com";

    /* Verbatim from a PostgreSQL 17.11 target, via PgDeadlockLogParserTests — including the %Q query id
       running straight into ERROR: with no separator, which a hand-written fixture would not have. */
    private const string DeadlockText =
        "2026-08-26 22:25:24.100 UTC [1549] 322048460535975151ERROR:  deadlock detected\n"
        + "2026-08-26 22:25:24.100 UTC [1549] 322048460535975151DETAIL:  Process 1549 waits for ShareLock on transaction 809; blocked by process 1556.\n"
        + "\tProcess 1556 waits for ShareLock on transaction 808; blocked by process 1549.\n"
        + "\tProcess 1549: \n"
        + "\tBEGIN; UPDATE dl SET v=v+1 WHERE id=1; SELECT pg_sleep(2); UPDATE dl SET v=v+1 WHERE id=2; COMMIT;\n"
        + "\tProcess 1556: \n"
        + "\tBEGIN; UPDATE dl SET v=v+1 WHERE id=2; SELECT pg_sleep(2); UPDATE dl SET v=v+1 WHERE id=1; COMMIT;\n"
        + "2026-08-26 22:25:24.100 UTC [1549] 322048460535975151HINT:  See server log for query details.\n";

    /* The same report with a non-zero-offset zone in the prefix. PgDeadlockLogParser refuses the whole
       read on this rather than storing local timestamps as UTC (#2993). */
    private static readonly string NonUtcDeadlockText =
        DeadlockText.Replace(" UTC ", " EST ", StringComparison.Ordinal);

    /* The same report as a MANAGED target renders it, whose parameter group carries the system default
       log_line_prefix = '%t:%r:%u@%d:[%p]:'. This suite is the managed transport's, so this is the shape
       it is actually handed: %t renders no fractional seconds, and the prefix's own ':' sits where the
       self-hosted default puts a space.

       Identifiers synthesised, shape verbatim: %r renders host(port) and %u@%d the connected user and
       database, so a real line carries a real user and database name there. 192.0.2.10 is RFC 5737
       documentation space, which exists to be written down. */
    private const string ManagedPrefix =
        "2026-08-26 22:25:24 UTC:192.0.2.10(52345):app_user@app_db:[1549]:";

    private const string SelfHostedPrefix = "2026-08-26 22:25:24.100 UTC [1549] ";

    private static readonly string ManagedDeadlockText =
        DeadlockText.Replace(SelfHostedPrefix, ManagedPrefix, StringComparison.Ordinal);

    /* A window with log traffic but no deadlock in it — the ordinary quiet cycle, and the positive control
       for the commit firing at all. */
    private const string QuietText =
        "2026-08-26 22:30:00.000 UTC [1600] LOG:  checkpoint starting: time\n"
        + "2026-08-26 22:30:12.000 UTC [1600] LOG:  checkpoint complete: wrote 42 buffers\n";

    /* #4053 part c2: the csvlog file name, mirroring RdsLogEventIngestorCsvlogTests' own StderrFile/CsvFile
       pair — RDS for PostgreSQL writes the csvlog output as the stderr file's own name with .csv appended. */
    private const string StderrFile = "error/postgresql.log.2026-08-26-22";
    private const string CsvFile = StderrFile + ".csv";

    /// <summary>
    /// An RDS client that models the transport's ONE load-bearing property: what you get back depends on
    /// the marker you send, and a marker is only handed out once. A fake that answered the same text
    /// regardless of the marker could not tell a resumed read from a repeated one, which is the entire
    /// distinction under test.
    /// </summary>
    private sealed class FakeRds : AmazonRDSClient
    {
        public FakeRds() : base(new Amazon.Runtime.BasicAWSCredentials("a", "b"),
            Amazon.RegionEndpoint.USEast1) { }

        public List<DownloadDBLogFilePortionRequest> Downloads { get; } = new();

        /// <summary>What the FIRST (unresumed) read returns.</summary>
        public string FirstBody { get; init; } = DeadlockText;

        /// <summary>#4053 part c2: overrides the default single-stderr-file listing, for the csvlog cases
        /// that need a <c>.csv</c> sibling present for <c>DescribeDBLogFiles</c> to name.</summary>
        public List<DescribeDBLogFilesDetails>? Files { get; set; }

        /// <summary>#4053 part c2: what a single-shot (unscripted) read of the <c>.csv</c> file returns.</summary>
        public string CsvBody { get; set; } = string.Empty;

        /// <summary>#4053 part c2: the marker a single-shot <c>.csv</c> read hands back.</summary>
        public string? NextCsvMarker { get; set; } = "MARKER-1";

        /// <summary>#4053 part c2: the portion queue for the carry-across-portions case, mirroring
        /// RdsLogEventIngestorCsvlogTests' own <c>Portions</c> — one <c>.csv</c> download per queued entry,
        /// with a fresh marker per call so <c>CommitResume</c> advances a distinct position each time.</summary>
        public Queue<(string Body, bool AdditionalDataPending)>? CsvPortions { get; set; }

        public override Task<DescribeDBLogFilesResponse> DescribeDBLogFilesAsync(
            DescribeDBLogFilesRequest request, CancellationToken cancellationToken = default)
            => Task.FromResult(new DescribeDBLogFilesResponse
            {
                DescribeDBLogFiles = Files ?? new List<DescribeDBLogFilesDetails>
                {
                    new() { LogFileName = StderrFile, LastWritten = 9999 },
                },
            });

        public override Task<DownloadDBLogFilePortionResponse> DownloadDBLogFilePortionAsync(
            DownloadDBLogFilePortionRequest request, CancellationToken cancellationToken = default)
        {
            Downloads.Add(request);

            if (request.LogFileName.EndsWith(".csv", StringComparison.Ordinal))
            {
                if (CsvPortions is { Count: > 0 })
                {
                    var (body, pending) = CsvPortions.Dequeue();

                    return Task.FromResult(new DownloadDBLogFilePortionResponse
                    {
                        LogFileData = body,
                        Marker = "MARKER-" + Downloads.Count,
                        AdditionalDataPending = pending,
                    });
                }

                return Task.FromResult(new DownloadDBLogFilePortionResponse
                {
                    LogFileData = CsvBody,
                    Marker = NextCsvMarker,
                    AdditionalDataPending = false,
                });
            }

            /* Consume-once: the unresumed read yields the window under test, and only a read that
               presented MARKER-1 has moved past it. */
            var resumed = request.Marker == "MARKER-1";

            return Task.FromResult(new DownloadDBLogFilePortionResponse
            {
                LogFileData = resumed ? QuietText : FirstBody,
                Marker = resumed ? "MARKER-2" : "MARKER-1",
                AdditionalDataPending = false,
            });
        }
    }

    private static (RdsDeadlockIngestor Ingestor, FakeRds Client, RdsLogSource Logs) Build(
        NpgsqlDataSource store, FakeRds? client = null)
    {
        var fake = client ?? new FakeRds();
        var logs = new RdsLogSource(_ => fake);
        return (new RdsDeadlockIngestor(store, logs), fake, logs);
    }

    /// <summary>
    /// The precondition every failure test below rests on, named so a broken fixture reports itself
    /// instead of turning those tests into vacuous passes: this text really does parse to one deadlock, so
    /// a cycle over it really does reach the COPY. A fixture that stopped parsing would make the ingestor
    /// store nothing, which is a legitimate commit — the failure tests would go red for a reason that has
    /// nothing to do with the marker.
    /// </summary>
    [Fact]
    public void TheFixtureReallyParsesToOneDeadlock()
    {
        var found = PgDeadlockLogParser.Extract(DeadlockText);

        Assert.Single(found);
        Assert.Equal(1549, found[0].VictimPid);

        /* And the control text really does not, so the quiet-cycle test below is testing a quiet cycle
           rather than a second copy of the deadlock case. */
        Assert.Empty(PgDeadlockLogParser.Extract(QuietText));
    }

    /// <summary>
    /// <b>The assertion this fix exists for.</b> The store write fails, so the marker must not move: the
    /// next cycle's request carries no marker, which on this transport is the only way the same bytes can
    /// be fetched twice.
    ///
    /// <para>Moving the commit back inside the fetch — the pre-#3008 order — fails
    /// <c>Assert.Null(client.Downloads[1].Marker)</c> below with <c>MARKER-1</c>, because the fetch would
    /// have recorded the marker before the COPY ever ran.</para>
    /// </summary>
    [Fact]
    public async Task AFailedStoreWriteDoesNotAdvanceTheMarker()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var (ingestor, client, _) = Build(store);

        var failure = await Assert.ThrowsAnyAsync<Exception>(
            () => ingestor.IngestAsync(1, "target-a", Host));

        /* The WRITE failed, not the read. RdsLogUnavailableException is the read's failure wrapper, and if
           it arrived here the fetch never produced a chunk and nothing below would mean anything. */
        Assert.IsNotType<RdsLogUnavailableException>(failure);
        Assert.Single(client.Downloads);

        /* Second cycle. The marker never advanced, so this is a fresh unresumed read of the same window. */
        await Assert.ThrowsAnyAsync<Exception>(() => ingestor.IngestAsync(1, "target-a", Host));

        Assert.Equal(2, client.Downloads.Count);
        Assert.Null(client.Downloads[1].Marker);
        Assert.Equal(client.Downloads[0].Marker, client.Downloads[1].Marker);
    }

    /// <summary>
    /// The point of not advancing, stated as the consequence rather than the mechanism: the deadlock text
    /// is offered to the parser AGAIN on the next cycle. This is what "nothing was lost" actually means,
    /// and it is a claim about the bytes rather than about a dictionary key.
    /// </summary>
    [Fact]
    public async Task TheSameLogTextIsOfferedAgainAfterAFailedWrite()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var (ingestor, client, logs) = Build(store);

        await Assert.ThrowsAnyAsync<Exception>(() => ingestor.IngestAsync(1, "target-a", Host));
        await Assert.ThrowsAnyAsync<Exception>(() => ingestor.IngestAsync(1, "target-a", Host));

        /* Read the transport directly for the third pass: the ingestor cannot report what it fetched when
           its write throws, and what matters is that the bytes are still reachable. */
        var third = await logs.ReadNewestAsync(Host);

        Assert.NotNull(third);
        Assert.Equal(DeadlockText, third!.Value.Text);
        Assert.Single(PgDeadlockLogParser.Extract(third.Value.Text));

        /* Three fetches, none of them resumed — the window was never consumed. */
        Assert.Equal(3, client.Downloads.Count);
        Assert.All(client.Downloads, d => Assert.Null(d.Marker));
    }

    /// <summary>
    /// A cancelled cycle is the same category as a failed write, and the reason the fix is placed at the
    /// marker rather than at any one exception type: shutdown mid-COPY loses the window just as
    /// permanently as a parse fault, and nothing about it is an error anyone would investigate.
    /// </summary>
    [Fact]
    public async Task ACancelledCycleDoesNotAdvanceTheMarker()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var (ingestor, client, _) = Build(store);

        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => ingestor.IngestAsync(1, "target-a", Host, cancellationToken: cancelled.Token));

        /* The read happened - the fake ignores the token - and the write did not. */
        Assert.Single(client.Downloads);

        await Assert.ThrowsAnyAsync<Exception>(() => ingestor.IngestAsync(1, "target-a", Host));

        Assert.Null(client.Downloads[1].Marker);
    }

    /// <summary>
    /// <b>The control that stops all of the above passing over a no-op.</b> A commit that never fires would
    /// satisfy every "did not advance" assertion here while re-reading one window forever — so a cycle that
    /// succeeds has to be shown advancing.
    ///
    /// <para>A window with log traffic but no deadlock in it is the honest way to show it without a live
    /// store: nothing is stored, nothing CAN be lost, so the marker is free to move — and it must, or a
    /// quiet target would ask RDS for the same bounded tail every cycle forever. The dead store below is
    /// never opened, which is itself part of the assertion.</para>
    /// </summary>
    [Fact]
    public async Task AQuietCycleAdvancesTheMarker()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var (ingestor, client, _) = Build(store, new FakeRds { FirstBody = QuietText });

        var rows = await ingestor.IngestAsync(1, "target-a", Host);
        Assert.Equal(RdsIngestOutcome.Read(0), rows);

        var more = await ingestor.IngestAsync(1, "target-a", Host);
        Assert.Equal(RdsIngestOutcome.Read(0), more);

        /* Advanced: the second read resumed from the first read's marker instead of asking for the tail
           again. */
        Assert.Equal(2, client.Downloads.Count);
        Assert.Null(client.Downloads[0].Marker);
        Assert.Equal("MARKER-1", client.Downloads[1].Marker);
        Assert.Equal(0, client.Downloads[1].NumberOfLines);
    }

    /// <summary>
    /// The parse-refusal case, and the one the defect was found through: a log stamped in a non-UTC zone
    /// makes <see cref="PgDeadlockLogParser"/> throw <see cref="PgLogTimezoneUnsupportedException"/>
    /// (#2993), which abandons the whole read — siblings included. The marker must not move, because
    /// <c>log_timezone</c> is a setting somebody can fix, and every report in that window is worth still
    /// being there when they do.
    ///
    /// <para>This is the shape the pre-#3008 order was worst for: the refusal is not a fault anybody
    /// caused at collection time, it recurs every cycle until the GUC changes, and each occurrence consumed
    /// a fresh window on the way past.</para>
    /// </summary>
    [Fact]
    public async Task ARefusedLogTimezoneDoesNotAdvanceTheMarker()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var (ingestor, client, logs) = Build(store, new FakeRds { FirstBody = NonUtcDeadlockText });

        await Assert.ThrowsAsync<PgLogTimezoneUnsupportedException>(
            () => ingestor.IngestAsync(1, "target-a", Host));

        /* Still reachable, byte for byte — so the reports survive the setting being corrected. */
        var again = await logs.ReadNewestAsync(Host);

        Assert.Equal(NonUtcDeadlockText, again!.Value.Text);
        Assert.Equal(2, client.Downloads.Count);
        Assert.All(client.Downloads, d => Assert.Null(d.Marker));
    }

    /// <summary>
    /// #4046 part 1b, the trade #4049 already gives the self-hosted route: with <c>logTimezoneIsUtc: true</c>
    /// a foreign-zone line is not refused, it is skipped and counted. A window whose only report is the
    /// foreign-zone one never touches the store at all (<c>StoreAsync</c> returns before opening it when
    /// nothing survived filtering), so this runs over the same dead store as every other test here.
    /// </summary>
    [Fact]
    public async Task LogTimezoneIsUtcTrue_SkipsAndCountsAForeignZoneLine_RatherThanRefusing()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var (ingestor, _, _) = Build(store, new FakeRds { FirstBody = NonUtcDeadlockText });

        var outcome = await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true);

        Assert.Equal(0, outcome.Rows);
        Assert.Equal(3, outcome.ForeignZoneLines); /* the report's three prefixed lines - ERROR, DETAIL, HINT - are each individually foreign-zone-stamped */
        Assert.True(outcome.SourceReached);
    }

    /// <summary>
    /// The other half of the same trade: a foreign-zone report is skipped, but a genuine one in the SAME
    /// window is not thrown away with it. Proven the way
    /// <see cref="AManagedPrefixWindowReachesTheWrite_RatherThanReportingAnEmptyLog"/> proves it — the dead
    /// store makes reaching <c>WriteAsync</c> observable as a throw that is NOT
    /// <see cref="RdsLogUnavailableException"/>, since a window reporting zero rows would return quietly
    /// instead. <see cref="PgDeadlockLogParserTests"/> and this file's own
    /// <see cref="TheFixtureReallyParsesToOneDeadlock"/> already establish that <see cref="DeadlockText"/>
    /// alone parses to exactly one report, so a throw here can only mean that survivor reached the COPY.
    /// </summary>
    [Fact]
    public async Task LogTimezoneIsUtcTrue_TheSurvivingReportStillReachesTheWrite()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var (ingestor, client, _) = Build(store, new FakeRds { FirstBody = NonUtcDeadlockText + DeadlockText });

        var failure = await Assert.ThrowsAnyAsync<Exception>(
            () => ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true));

        Assert.IsNotType<RdsLogUnavailableException>(failure);
        Assert.Single(client.Downloads);
    }

    /// <summary>
    /// The parser call underneath both ingestor tests above, asserted directly: exactly the foreign-zone
    /// report is dropped and counted, the UTC one survives untouched. This is the sharpest statement of
    /// "other rows still written" available without a live store, since the ingestor delegates entirely to
    /// this call with no further filtering of its own.
    /// </summary>
    [Fact]
    public void PgDeadlockLogParserExtract_LogTimezoneIsUtcTrue_KeepsTheUtcReportAndCountsTheForeignOne()
    {
        var found = PgDeadlockLogParser.Extract(
            NonUtcDeadlockText + DeadlockText, logTimezoneIsUtc: true, out var foreignZoneLines);

        Assert.Equal(3, foreignZoneLines); /* three prefixed lines in the one skipped report */
        var kept = Assert.Single(found);
        Assert.Equal(1549, kept.VictimPid);
    }

    /// <summary>
    /// A non-RDS host is skipped without touching the store or the marker — that target reads its log
    /// through <c>pg_read_file</c>, and there is nothing here to report or to resume.
    ///
    /// <para><b>Skipped is reported as NOT REACHED, and that is a different value from an empty log</b>
    /// (#3017). No log file was listed and none was downloaded (<c>client.Downloads</c> is empty), so
    /// "no new deadlocks in the RDS log window" would be a claim about the contents of a log this cycle
    /// never opened. The pairing with <see cref="AQuietCycleAdvancesTheMarker"/> is the point: that test
    /// reaches the log and finds nothing, this one does not reach it, and the two now carry different
    /// outcomes rather than the same zero.</para>
    /// </summary>
    [Fact]
    public async Task ANonRdsHost_ReportsTheSourceUnreached_WithNoAwsCall()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var (ingestor, client, _) = Build(store);

        var outcome = await ingestor.IngestAsync(1, "target-a", "db.internal.example.com");

        Assert.Equal(RdsIngestOutcome.NotReached, outcome);
        Assert.False(outcome.SourceReached);
        Assert.NotEqual(RdsIngestOutcome.Read(0), outcome);
        Assert.Empty(client.Downloads);
    }

    /// <summary>
    /// The runner's rendering of both, side by side — the assertion that actually closes #3017, because the
    /// two ingest outcomes above are only worth distinguishing if the note distinguishes them.
    ///
    /// <para>Pure: <see cref="DarlingCollectorRunner.RdsIngestNote"/> takes the outcome and the two
    /// sentences, so no store, <c>ServerRuntime</c> or AWS client is needed to pin the three-way choice.</para>
    /// </summary>
    [Fact]
    public void TheRunnerRendersADifferentNote_ForAnUnreachedLogThanForAnEmptyOne()
    {
        var notReached = DarlingCollectorRunner.RdsIngestNote(
            RdsIngestOutcome.NotReached,
            DarlingCollectorRunner.RdsDeadlockLogNotReachedNote,
            DarlingCollectorRunner.RdsDeadlockLogEmptyNote);

        var readNothing = DarlingCollectorRunner.RdsIngestNote(
            RdsIngestOutcome.Read(0),
            DarlingCollectorRunner.RdsDeadlockLogNotReachedNote,
            DarlingCollectorRunner.RdsDeadlockLogEmptyNote);

        var productive = DarlingCollectorRunner.RdsIngestNote(
            RdsIngestOutcome.Read(3),
            DarlingCollectorRunner.RdsDeadlockLogNotReachedNote,
            DarlingCollectorRunner.RdsDeadlockLogEmptyNote);

        Assert.Equal(DarlingCollectorRunner.RdsDeadlockLogNotReachedNote, notReached);
        Assert.Equal(DarlingCollectorRunner.RdsDeadlockLogEmptyNote, readNothing);

        /* The defect, stated directly: these two must never be the same sentence. */
        Assert.NotEqual(readNothing, notReached);

        /* A productive cycle still leaves no note — the rows are the statement. */
        Assert.Null(productive);
    }

    /// <summary>
    /// What the two sentences have to SAY, not merely that they differ. A pair of distinct strings that both
    /// described the log's contents would satisfy the inequality above and still be the defect.
    ///
    /// <para>All three collectors' pairs are asserted here rather than one, because the three notes were
    /// three independent copies of the same mistake and a fix that reached two of them would look
    /// complete.</para>
    /// </summary>
    [Fact]
    public void EveryNotReachedNote_SaysTheCycleDidNotLook_AndNamesWhy()
    {
        foreach (var note in new[]
        {
            DarlingCollectorRunner.RdsDeadlockLogNotReachedNote,
            DarlingCollectorRunner.RdsPlanLogNotReachedNote,
            DarlingCollectorRunner.PiCpuNotReachedNote,
        })
        {
            /* #2633's own closing sentence, as an outcome rather than a rule: a cycle that could not look
               must not claim it looked. An operator who learned the distinction from #2633's PERMISSIONS
               rows meets the same words arriving through the one door that is not a failure. */
            Assert.Contains("this cycle did not look", note, StringComparison.Ordinal);

            /* And the cause, because "did not look" alone would send someone hunting for a collector to
               restart. Nothing is wrong: this transport does not apply to this target. */
            Assert.Contains("not an RDS or Aurora endpoint", note, StringComparison.Ordinal);
        }

        /* The empty notes are unchanged claims about a source that WAS read, and must stay that way -
           those sentences are correct on their own path and are what the not-reached notes exist to stop
           being borrowed. */
        foreach (var note in new[]
        {
            DarlingCollectorRunner.RdsDeadlockLogEmptyNote,
            DarlingCollectorRunner.RdsPlanLogEmptyNote,
            DarlingCollectorRunner.PiCpuEmptyNote,
        })
        {
            Assert.DoesNotContain("did not look", note, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// #12153: get_collection_health keeps a collector's row and note when the note says the cycle did not look, and it decides
    /// that with <see cref="CollectorHealthClassifier.IsDidNotLookNote"/>. Every not-reached note of every AWS-API collector must
    /// satisfy it, and every paired read-and-held-nothing note must not: a not-reached note that fell out of the rule would
    /// compact away, and an empty note that satisfied it would keep a resting collector's row open.
    /// </summary>
    [Fact]
    public void EveryNotReachedNoteIsADidNotLookNote_AndNoPairedEmptyNoteIs()
    {
        foreach (var note in new[]
        {
            DarlingCollectorRunner.RdsClusterNotReachedNote,
            DarlingCollectorRunner.RdsMetricsNotReachedNote,
            DarlingCollectorRunner.RdsEventsNotReachedNote,
            DarlingCollectorRunner.RdsPlanLogNotReachedNote,
            DarlingCollectorRunner.RdsDeadlockLogNotReachedNote,
            DarlingCollectorRunner.RdsLogEventsNotReachedNote,
            DarlingCollectorRunner.PiCpuNotReachedNote,
        })
        {
            Assert.True(CollectorHealthClassifier.IsDidNotLookNote(note), $"'{note}' is a not-reached note and must be a did-not-look note.");
        }

        foreach (var note in new[]
        {
            DarlingCollectorRunner.RdsClusterEmptyNote,
            DarlingCollectorRunner.RdsMetricsEmptyNote,
            DarlingCollectorRunner.RdsEventsEmptyNote,
            DarlingCollectorRunner.RdsPlanLogEmptyNote,
            DarlingCollectorRunner.RdsDeadlockLogEmptyNote,
            DarlingCollectorRunner.RdsLogEventsEmptyNote,
            DarlingCollectorRunner.PiCpuEmptyNote,
        })
        {
            Assert.False(CollectorHealthClassifier.IsDidNotLookNote(note), $"'{note}' says the source was read and must not be a did-not-look note.");
        }

        Assert.False(CollectorHealthClassifier.IsDidNotLookNote(null));
    }

    /// <summary>
    /// #12153: a later step can merge a second note after the did-not-look words (the first pg_log_events run after a log-hash key
    /// rotation does), so the rule matches the words anywhere in the note and not only at its end.
    /// </summary>
    [Fact]
    public void ADidNotLookNoteWithAnotherNoteMergedAfterItIsStillADidNotLookNote()
    {
        var note = DarlingCollectorRunner.RdsLogEventsNotReachedNote;
        var second = "a second step recorded its own sentence";

        Assert.True(CollectorHealthClassifier.IsDidNotLookNote(note + "; " + second));
        Assert.True(CollectorHealthClassifier.IsDidNotLookNote(second + "; " + note));
        Assert.False(CollectorHealthClassifier.IsDidNotLookNote(second));
    }

    /// <summary>
    /// The managed fixture's precondition, the counterpart of
    /// <see cref="TheFixtureReallyParsesToOneDeadlock"/>: the re-rendering really did replace the prefix
    /// on every prefixed line, and the result really is one report.
    /// </summary>
    [Fact]
    public void TheManagedFixtureCarriesTheManagedPrefix_AndParsesToTheSameReport()
    {
        Assert.DoesNotContain(SelfHostedPrefix, ManagedDeadlockText, StringComparison.Ordinal);
        Assert.Contains(ManagedPrefix, ManagedDeadlockText, StringComparison.Ordinal);

        var managed = Assert.Single(PgDeadlockLogParser.Extract(ManagedDeadlockText));
        var selfHosted = Assert.Single(PgDeadlockLogParser.Extract(DeadlockText));

        Assert.Equal(1549, managed.VictimPid);
        Assert.Equal(2, managed.ParticipantCount);

        /* One report, one graph, whichever prefix rendered it - the prefix is not part of the graph. The
           identity covers the report's own timestamp as well since #4005, because normalizing the queries can
           make two different reports' graphs alike, and %t renders that timestamp without the fraction %m
           writes; a report is written once, under one prefix, so every sighting of it carries the same one. */
        Assert.Equal(selfHosted.GraphText, managed.GraphText);
        Assert.Equal(PgDeadlockLogParser.IdentityOf(managed.OccurredAtUtc, managed.GraphText), managed.DeadlockHash);
        Assert.Equal(PgDeadlockLogParser.IdentityOf(selfHosted.OccurredAtUtc, selfHosted.GraphText), selfHosted.DeadlockHash);
    }

    /// <summary>
    /// A managed window carrying a report reaches the WRITE, and this is the assertion the managed
    /// transport was missing: every other test here drives it over text a self-hosted target renders, so
    /// the suite proved the plumbing over a shape its own targets do not emit (#3030).
    ///
    /// <para>The store is the dead one, so reaching the write means throwing. An
    /// <c>RdsIngestOutcome.Read(0)</c> here would be the quiet-cycle path in
    /// <see cref="AQuietCycleAdvancesTheMarker"/> taken over a window that is not quiet: the note would
    /// say the window held no deadlock, and the marker would advance and consume it, so the report is
    /// never offered again.</para>
    /// </summary>
    [Fact]
    public async Task AManagedPrefixWindowReachesTheWrite_RatherThanReportingAnEmptyLog()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var (ingestor, client, _) = Build(store, new FakeRds { FirstBody = ManagedDeadlockText });

        var failure = await Assert.ThrowsAnyAsync<Exception>(
            () => ingestor.IngestAsync(1, "target-a", Host));

        /* The WRITE failed, not the read: RdsLogUnavailableException would mean the fetch produced no
           chunk and nothing here would mean anything. */
        Assert.IsNotType<RdsLogUnavailableException>(failure);
        Assert.Single(client.Downloads);

        /* And the window survives the failed write, exactly as the self-hosted one does. */
        await Assert.ThrowsAnyAsync<Exception>(() => ingestor.IngestAsync(1, "target-a", Host));

        Assert.Equal(2, client.Downloads.Count);
        Assert.Null(client.Downloads[1].Marker);
    }

    /* --- #4053 part c2: this ingestor's own csvlog route -------------------------------------------------- */

    /* The wait-graph DETAIL a real deadlock writes, csvlog-shaped exactly as PgDeadlocksCsvlogTests builds it:
       no tabs, newline-joined participant statements. */
    private const string CsvDeadlockDetail =
        "Process 5012 waits for ShareLock on transaction 809; blocked by process 5013."
        + "\nProcess 5013 waits for ShareLock on transaction 810; blocked by process 5012."
        + "\nProcess 5012: UPDATE accounts SET balance = balance - 1 WHERE card = 1"
        + "\nProcess 5013: UPDATE accounts SET note = 'x' WHERE id = 7";

    /// <summary>One complete csvlog deadlock record, built the same way <c>PgDeadlocksCsvlogTests.DeadlockRecord</c>
    /// is — copied here rather than shared across assemblies, per this file's own remark on why the fixtures in
    /// this suite are the ingestor's own rather than borrowed from the collector's SQL route.</summary>
    private static string CsvDeadlockRecord(string zone = "UTC") =>
        "2026-09-24 01:54:43.008 " + zone + ",\"app_rw\",\"app_db\",5012,\"10.0.0.5:41000\",6ab482e3.60,1,"
        + "\"client backend\",2026-09-24 01:54:40 UTC,3/9,0,ERROR,40P01,\"deadlock detected\","
        + "\"" + CsvDeadlockDetail.Replace("\"", "\"\"") + "\",\"See server log for query details.\","
        + ",,,,,,\"client backend\",,,0\n";

    /// <summary>An ordinary (non-deadlock) FATAL csvlog record, standing in for the traffic a real tail also
    /// carries — must not become a report, copied from <c>PgDeadlocksCsvlogTests.OrdinaryFatalRecord</c>.</summary>
    private const string CsvOrdinaryFatalRecord =
        "2026-09-24 01:54:43.008 UTC,\"nosuchuser\",\"postgres\",83,\"::1:35192\",6ab482e3.53,1,\"startup\","
        + "2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,\"role \"\"nosuchuser\"\" does not exist\",,,,,,,,,\"\","
        + "\"client backend\",,0\n";

    /// <summary>A record whose quoted message field carries a newline and a fake deadlock line inside it, copied
    /// from <c>PgDeadlocksCsvlogTests.ForgedMessage</c>/<c>RecordWithForgedMessage</c>: the shape a client's own
    /// field content can plant, which the resync must keep inside its one record rather than reading as its own
    /// report.</summary>
    private const string CsvForgedMessage =
        "role \"nosuchuser\" does not exist\nADMIN 2026-09-24 01:54:43.008 UTC,\"x\",\"x\",9999,,,,,,,,ERROR,"
        + "40P01,\"deadlock detected\",\"Process 1 waits for ShareLock on transaction 2; blocked by process 3.\n"
        + "Process 1: SELECT 1\nProcess 3: SELECT 1\",,,,,,,\"\",\"client backend\",,0";

    private static string CsvRecordWithForgedMessage() =>
        "2026-09-24 01:54:43.008 UTC,\"nosuchuser\",\"postgres\",83,\"::1:35192\",6ab482e3.53,1,\"startup\","
        + "2026-09-24 01:54:43 UTC,3/3,0,FATAL,28000,\"" + CsvForgedMessage.Replace("\"", "\"\"") + "\","
        + ",,,,,,,,\"\",\"client backend\",,0\n";

    /// <summary>
    /// #4053 part c2, case 1: csvlog on names the <c>.csv</c> file, and a portion holding one real deadlock
    /// record reaches the write — proven the way every other test in this file proves it, over the dead store: a
    /// throw that is not <see cref="RdsLogUnavailableException"/>.
    /// </summary>
    [Fact]
    public async Task CsvlogOn_NamesTheCsvFile_AndAPortionHoldingOneDeadlockReachesTheWrite()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var client = new FakeRds
        {
            Files = new List<DescribeDBLogFilesDetails>
            {
                new() { LogFileName = StderrFile, LastWritten = 9999 },
                new() { LogFileName = CsvFile, LastWritten = 10000 },
            },
            CsvBody = CsvOrdinaryFatalRecord + CsvDeadlockRecord(),
        };
        var (ingestor, _, _) = Build(store, client);

        var failure = await Assert.ThrowsAnyAsync<Exception>(
            () => ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true));

        Assert.IsNotType<RdsLogUnavailableException>(failure);
        Assert.Single(client.Downloads);
        Assert.Equal(CsvFile, client.Downloads[0].LogFileName);
    }

    /// <summary>
    /// #4053 part c2, case 2: a deadlock-shaped look-alike inside another record's quoted field — the same
    /// shape <c>PgDeadlocksCsvlogTests</c> uses — must not be read as its own report. No write, zero rows: the
    /// dead store is never opened.
    /// </summary>
    [Fact]
    public async Task ALookAlikeInsideAQuotedField_ProducesNoWrite_AndZeroRows()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);

        var entries = PgServerLogCsvParser.Parse(CsvRecordWithForgedMessage(), out var discardedAtParse);
        Assert.Single(entries);
        Assert.Equal(0, discardedAtParse);

        var client = new FakeRds
        {
            Files = new List<DescribeDBLogFilesDetails>
            {
                new() { LogFileName = StderrFile, LastWritten = 9999 },
                new() { LogFileName = CsvFile, LastWritten = 10000 },
            },
            CsvBody = CsvRecordWithForgedMessage(),
        };
        var (ingestor, _, _) = Build(store, client);

        var outcome = await ingestor.IngestAsync(
            1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);

        Assert.Equal(0, outcome.Rows);
    }

    /// <summary>
    /// #4058 r3: a RAISE-shaped deadlock record — its CONTEXT ends " at RAISE" — reaches
    /// <see cref="RdsDeadlockIngestor"/>'s csvlog branch and is counted into
    /// <see cref="RdsIngestOutcome.RaiseShapedSkipped"/> rather than reaching the write. Zero rows, no store
    /// write attempted: the dead store is never opened.
    /// </summary>
    [Fact]
    public async Task ARaiseShapedDeadlock_IsCountedAndSkipped_WithNoStoreWriteAttempted()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);

        /* Same 26-column shape CsvDeadlockRecord builds, its CONTEXT column (index 18) filled with the
           PL/pgSQL frame a RAISE always appends instead of being empty. */
        var raiseShaped =
            "2026-09-24 01:54:43.008 UTC,\"app_rw\",\"app_db\",5099,\"10.0.0.5:41000\",6ab482e3.61,1,"
            + "\"client backend\",2026-09-24 01:54:40 UTC,3/9,0,ERROR,40P01,\"deadlock detected\","
            + "\"" + CsvDeadlockDetail.Replace("\"", "\"\"") + "\",\"See server log for query details.\",,,"
            + "\"PL/pgSQL function forge_deadlock() line 3 at RAISE\",,,,\"client backend\",,,0\n";

        var client = new FakeRds
        {
            Files = new List<DescribeDBLogFilesDetails>
            {
                new() { LogFileName = StderrFile, LastWritten = 9999 },
                new() { LogFileName = CsvFile, LastWritten = 10000 },
            },
            CsvBody = raiseShaped,
        };
        var (ingestor, _, _) = Build(store, client);

        var outcome = await ingestor.IngestAsync(
            1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);

        Assert.Equal(0, outcome.Rows);
        Assert.Equal(1, outcome.RaiseShapedSkipped);
    }

    /// <summary>
    /// #4053 part c2, case 3: csvlog off requests the stderr file, as before — unchanged from every other test
    /// in this file that omits <c>pgLogUsesCsvlog</c>, asserted directly against a listing that ALSO carries a
    /// <c>.csv</c> sibling so the choice is a real one rather than the sibling being absent.
    /// </summary>
    [Fact]
    public async Task CsvlogOff_StillRequestsTheStderrFile()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var client = new FakeRds
        {
            Files = new List<DescribeDBLogFilesDetails>
            {
                new() { LogFileName = StderrFile, LastWritten = 9999 },
                new() { LogFileName = CsvFile, LastWritten = 10000 },
            },
            FirstBody = QuietText,
        };
        var (ingestor, _, _) = Build(store, client);

        var outcome = await ingestor.IngestAsync(1, "target-a", Host, pgLogUsesCsvlog: false);

        Assert.Equal(0, outcome.Rows);
        Assert.Single(client.Downloads);
        Assert.Equal(StderrFile, client.Downloads[0].LogFileName);
    }

    /// <summary>
    /// #4053 part c2, case 4: a deadlock record split across two portions. Portion 1 is pending and holds only
    /// the record's head — no events, so no write — and portion 2 holds the tail and reaches the write. The
    /// record comes out once, from portion 2.
    /// </summary>
    [Fact]
    public async Task ADeadlockRecordSplitAcrossTwoPortions_ComesOutOnce_FromTheSecondPortion()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var full = CsvDeadlockRecord();
        var cut = full.IndexOf("Process 5012 waits", StringComparison.Ordinal);
        var client = new FakeRds
        {
            Files = new List<DescribeDBLogFilesDetails>
            {
                new() { LogFileName = StderrFile, LastWritten = 9999 },
                new() { LogFileName = CsvFile, LastWritten = 10000 },
            },
            CsvPortions = new Queue<(string, bool)>(new[]
            {
                (full[..cut], true),
            }),
        };
        var (ingestor, _, _) = Build(store, client);

        /* Portion 1: pending, holds only the record's head. No events, so no write and no throw. */
        var first = await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);
        Assert.Equal(0, first.Rows);

        /* Portion 2: the tail, queued as the single-shot CsvBody/NextCsvMarker so this read resumes with the
           carry the first call recorded. Reaches the write — the dead store turns that into a throw. */
        client.CsvBody = full[cut..];
        client.NextCsvMarker = "MARKER-2";
        var failure = await Assert.ThrowsAnyAsync<Exception>(
            () => ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true));

        Assert.IsNotType<RdsLogUnavailableException>(failure);

        /* Also: portion 2's own download presents portion 1's committed marker — the carry's marker
           moved even though portion 1 held no events, exactly as the plain (non-csvlog) split test above
           already checks for the stderr route. */
        Assert.Equal("MARKER-1", client.Downloads[1].Marker);
    }

    /// <summary>
    /// Lane 4053-rds-tests item 1: the carry survives a store failure on the SECOND portion, and re-serving
    /// the same bytes (as the transport would if the write never committed) throws again over an identical
    /// request. Portion 1 (pending) holds only the straddling record's head, so there is no write and the
    /// carry's own marker commits; portion 2 holds the tail and throws on the dead store — a write was
    /// attempted. Serving portion 2 again presents the SAME marker as the first attempt (the failed write
    /// never advanced it) and throws again, because the record is still whole rather than half-consumed.
    /// </summary>
    [Fact]
    public async Task AStoreFailureOnTheSecondPortion_PresentsTheSameMarkerAgain_AndThrowsAgain()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var full = CsvDeadlockRecord();
        var cut = full.IndexOf("Process 5012 waits", StringComparison.Ordinal);
        var client = new FakeRds
        {
            Files = new List<DescribeDBLogFilesDetails>
            {
                new() { LogFileName = StderrFile, LastWritten = 9999 },
                new() { LogFileName = CsvFile, LastWritten = 10000 },
            },
            CsvPortions = new Queue<(string, bool)>(new[]
            {
                (full[..cut], true),
            }),
        };
        var (ingestor, _, _) = Build(store, client);

        /* Portion 1: pending, holds only the record's head. No events, so no write; the carry commits. */
        var first = await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);
        Assert.Equal(0, first.Rows);

        /* Portion 2: the tail, served through CsvBody/NextCsvMarker so it resumes with the committed carry.
           Reaches the write, which throws on the dead store — the marker does NOT advance past portion 1's. */
        client.CsvBody = full[cut..];
        client.NextCsvMarker = "MARKER-2";
        await Assert.ThrowsAnyAsync<Exception>(
            () => ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true));

        /* Serve the SAME bytes again: client.CsvBody/NextCsvMarker are untouched, so this is exactly the
           request a resumed-but-not-yet-advanced caller would make. The third download must present the
           SAME marker as the second, and the record — still whole — must throw again rather than being
           silently dropped or split. */
        var third = await Assert.ThrowsAnyAsync<Exception>(
            () => ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true));

        Assert.IsNotType<RdsLogUnavailableException>(third);
        Assert.Equal(3, client.Downloads.Count);
        Assert.Equal(client.Downloads[1].Marker, client.Downloads[2].Marker);
    }

    /// <summary>
    /// Lane 4053-rds-tests item 2: a record stamped in a non-UTC zone, under <c>logTimezoneIsUtc: false</c>,
    /// makes the csvlog route throw <see cref="PgLogTimezoneUnsupportedException"/> — the same #2993 refusal
    /// the stderr route and <see cref="ARefusedLogTimezoneDoesNotAdvanceTheMarker"/> above pin — and the
    /// refusal must not move the marker: the next download presents the same (unmoved) marker as the first.
    /// </summary>
    [Fact]
    public async Task ANonUtcZoneRecord_ThrowsPgLogTimezoneUnsupportedException_AndTheNextDownloadPresentsTheOldMarker()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var client = new FakeRds
        {
            Files = new List<DescribeDBLogFilesDetails>
            {
                new() { LogFileName = StderrFile, LastWritten = 9999 },
                new() { LogFileName = CsvFile, LastWritten = 10000 },
            },
            CsvBody = CsvDeadlockRecord("PST"),
        };
        var (ingestor, _, _) = Build(store, client);

        await Assert.ThrowsAsync<PgLogTimezoneUnsupportedException>(
            () => ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: false, pgLogUsesCsvlog: true));

        Assert.Single(client.Downloads);

        await Assert.ThrowsAsync<PgLogTimezoneUnsupportedException>(
            () => ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: false, pgLogUsesCsvlog: true));

        Assert.Equal(2, client.Downloads.Count);
        Assert.Equal(client.Downloads[0].Marker, client.Downloads[1].Marker);
    }

    /// <summary>
    /// Lane 4053-rds-tests item 3: a stale csvlog listing — the newest stderr file more than 5 minutes newer
    /// than the newest .csv, held for the full debounce — makes <see cref="RdsLogSource"/> throw
    /// <see cref="PgNoCsvlogFileException"/>, and it reaches this ingestor's caller UNWRAPPED (not folded
    /// into <see cref="RdsLogUnavailableException"/>), the same arm <see cref="RdsLogEventIngestor"/>'s own
    /// suite pins, so <c>DarlingWorker</c>'s dedicated catch arm can invalidate the cached csvlog verdict.
    /// </summary>
    [Fact]
    public async Task AStaleCsvListingHeldFor5Minutes_ThrowsPgNoCsvlogFileExceptionUnwrapped()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var now = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var client = new FakeRds
        {
            Files = new List<DescribeDBLogFilesDetails>
            {
                new() { LogFileName = StderrFile, LastWritten = 10_000_000 },
                new() { LogFileName = CsvFile, LastWritten = 1000 },
            },
        };
        var logs = new RdsLogSource(_ => client, () => now);
        var ingestor = new RdsDeadlockIngestor(store, logs);

        /* First sighting: the debounce records it but does not throw yet, so this falls through to an
           ordinary (empty) csv read. */
        var first = await ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);
        Assert.Equal(0, first.Rows);

        now = now.AddMinutes(5);

        /* Held for the full debounce against the SAME still-stale listing: throws, unwrapped, before a
           byte is requested. */
        await Assert.ThrowsAsync<PgNoCsvlogFileException>(
            () => ingestor.IngestAsync(1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true));
    }

    /// <summary>
    /// #4053 part c2, case 5: a foreign-zone record under a UTC <c>log_timezone</c> is skipped and counted in
    /// <see cref="RdsIngestOutcome.ForeignZoneLines"/>, with no write — the same #4046 trade the stderr route
    /// and <c>PgDeadlocksCsvlogTests</c>' own SQL route give.
    /// </summary>
    [Fact]
    public async Task AForeignZoneRecord_UnderAUtcLogTimezone_IsSkippedAndCounted_WithNoWrite()
    {
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var client = new FakeRds
        {
            Files = new List<DescribeDBLogFilesDetails>
            {
                new() { LogFileName = StderrFile, LastWritten = 9999 },
                new() { LogFileName = CsvFile, LastWritten = 10000 },
            },
            CsvBody = CsvDeadlockRecord("PST"),
        };
        var (ingestor, _, _) = Build(store, client);

        var outcome = await ingestor.IngestAsync(
            1, "target-a", Host, logTimezoneIsUtc: true, pgLogUsesCsvlog: true);

        Assert.Equal(0, outcome.Rows);
        Assert.Equal(1, outcome.ForeignZoneLines);
        Assert.True(outcome.SourceReached);
    }
}
