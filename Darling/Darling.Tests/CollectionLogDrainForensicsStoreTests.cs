/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Data.Common;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The V109 rung - what an abandoned collection cycle was DOING (#2864).
///
/// <para><b>Why it exists.</b> A cycle the #2673 wall-clock budget abandons records <c>ABANDONED</c> with
/// <c>rows_collected = 0</c>, and that zero is rows STORED - which an abandoned cycle never does. So the row
/// could not separate a target that sent nothing from one that sent 149 rows and went silent: a stalled
/// target and a stalled stream, wanting different fixes. V108 made the phases queryable and the first
/// production capture read <c>open:104ms drain:119,945ms rows=0</c>, proving the time was in the drain and
/// unable to say whether the drain was slow or empty.</para>
/// </summary>
public class CollectionLogDrainForensicsStoreTests
{
    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        var versions = PgMigrations.Scripts.Select(s => s.Version).ToList();

        Assert.Equal("collection-log-drain-forensics", PgMigrations.Scripts.Single(s => s.Version == 109).Name);
        Assert.Equal(versions.Count, versions.Distinct().Count());
    }

    /// <summary>
    /// The rung adds all five columns AND refreshes the passthrough view. The view half is not decoration:
    /// Postgres freezes a view's <c>SELECT *</c> column list at CREATE, so without the refresh an UPGRADED
    /// store would keep serving the pre-V109 list forever while a fresh one worked - the V14/V80/V108 lesson,
    /// and the failure mode that is invisible until someone upgrades rather than installs.
    /// </summary>
    [Fact]
    public void TheRungAddsEveryColumnAndRefreshesThePassthroughView()
    {
        var sql = PgMigrations.Scripts.Single(s => s.Version == 109).Sql;

        foreach (var column in new[]
                 {
                     "drain_rows_read", "drain_bytes_read", "drain_last_read_ms",
                     "target_session_id", "sweep_peer_max_ms",
                 })
        {
            Assert.Contains(column, sql, StringComparison.Ordinal);
        }

        Assert.Contains("ADD COLUMN IF NOT EXISTS", sql, StringComparison.Ordinal);
        Assert.Contains("CREATE OR REPLACE VIEW collect.v_collection_log", sql, StringComparison.Ordinal);

        /* Nullable with no DEFAULT, deliberately: a catalog-only change stays instant on a large compressed
           hypertable, and a row written before this rung genuinely does not know any of this. A DEFAULT 0
           would claim a measured drain that delivered nothing on every historical row. */
        Assert.DoesNotContain("NOT NULL", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("DEFAULT", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// The viewer's connect-time gate must map a fully-migrated store to EXACTLY this rung. A sentinel added
    /// without its own arm would leave a V109 store reporting 108 and the viewer showing an upgrade banner
    /// against a store that is current.
    /// </summary>
    [Fact]
    public void TheViewerProbeSentinelAndTopArmAreBothPresent()
    {
        var viewer = ReadSource("Darling/PerformanceMonitor.Darling.Viewer/ViewerDataService.cs");

        Assert.Contains("column_name = 'drain_last_read_ms'", viewer, StringComparison.Ordinal);
        Assert.Contains("hasCollectionLogDrainForensics", viewer, StringComparison.Ordinal);

        Assert.Equal(StorageVersion.SchemaVersion, ViewerDataService.RequiredStoreSchemaVersion);

        var method = typeof(ViewerDataService)
            .GetMethod("MapProbedSchemaVersion", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static)!;
        var all = Enumerable.Repeat((object)true, method.GetParameters().Length).ToArray();
        Assert.Equal(StorageVersion.SchemaVersion, (int)method.Invoke(null, all)!);
    }

    /// <summary>The MCP read has to actually select the columns, or the rung is invisible where it is read.</summary>
    [Fact]
    public void TheMcpCollectionLogReadSelectsTheForensics()
    {
        foreach (var column in new[]
                 {
                     "drain_rows_read", "drain_bytes_read", "drain_last_read_ms",
                     "target_session_id", "sweep_peer_max_ms",
                 })
        {
            Assert.Contains(column, DarlingDataReader.CollectionLogSql, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// The counting reader reports what the drain delivered. This is the whole mechanism: 66 collectors write
    /// their own read loop, so the count comes from decorating the reader rather than editing every one.
    /// </summary>
    [Fact]
    public async Task TheCountingReaderRecordsRowsBytesAndTheLastReadReading()
    {
        var watch = Stopwatch.StartNew();
        var counting = new DrainCountingDataReader(new FakeRowReader(["alpha", "beta"]), watch);

        Assert.Equal(-1, counting.LastReadElapsedMs);
        Assert.Equal(0, counting.RowsRead);

        while (await counting.ReadAsync(CancellationToken.None))
        {
            _ = counting.GetString(0);
        }

        Assert.Equal(2, counting.RowsRead);

        /* UTF-16 bytes off the string getter: "alpha" + "beta" = 9 chars = 18 bytes. Not the wire size, and
           the column name says so - see the type's remarks for why the honest scope is also the useful one. */
        Assert.Equal(18, counting.PayloadBytes);

        Assert.True(counting.LastReadElapsedMs >= 0, "a successful read must stamp the drain reading");
    }

    /// <summary>
    /// A reader that returns no row leaves the last-read reading at -1, NOT 0.
    ///
    /// <para>This is the distinction the whole change turns on. 0 is a real, reachable answer - row 1 arrived
    /// instantly - so a sentinel that collided with it would let "nothing ever arrived" read as "everything
    /// arrived at once", which is the opposite diagnosis. The production capture this was written for read
    /// zero rows across a 119,945 ms drain.</para>
    /// </summary>
    [Fact]
    public async Task ADrainThatDeliveredNothingIsNotADrainThatDeliveredInstantly()
    {
        var counting = new DrainCountingDataReader(new FakeRowReader([]), Stopwatch.StartNew());

        Assert.False(await counting.ReadAsync(CancellationToken.None));
        Assert.Equal(0, counting.RowsRead);
        Assert.Equal(-1, counting.LastReadElapsedMs);
        Assert.NotEqual(0, counting.LastReadElapsedMs);
    }

    /// <summary>
    /// The worker classifies a run it has only the NAME of, so the "is this one of the heavy budgeted
    /// collectors" question is answered from the DEFINITION rather than a name list kept beside it. A list
    /// would be correct today and silently wrong the moment a fifth collector earned a budget.
    /// </summary>
    [Fact]
    public void TheBudgetedHeaviesAreDerivedFromTheCatalogNotAHardcodedList()
    {
        Assert.True(CollectorCatalog.HasWallClockBudget(ProcedureStatsCollector.Instance.Name));
        Assert.True(CollectorCatalog.HasWallClockBudget(QueryStatsCollector.Instance.Name));

        /* wait_stats is the archetypal peer: it is what "were the ordinary collectors in this body slow too"
           is asking about, and it must never be excluded from the mark as though it were a heavy. */
        Assert.False(CollectorCatalog.HasWallClockBudget("wait_stats"));

        /* An unknown name is not one of the budgeted heavies, and reading it as light degrades gracefully. */
        Assert.False(CollectorCatalog.HasWallClockBudget("no_such_collector"));
    }

    /// <summary>
    /// The forensics travel as ONE value gated on the same MEASURED flag as the phases, so a caller cannot
    /// persist a row count without the last-read reading that makes it meaningful.
    /// </summary>
    [Fact]
    public void TheForensicsAreAbsentUnlessThePathMeasuredThem()
    {
        Assert.Null(new CollectorRunResult(0, 0, 0, CollectorContext.NoMeasurements).Drain);

        var measured = new CollectorRunResult(
            0, 120051, 0, CollectorContext.NoMeasurements, Abandoned: true, ServerPhasesMeasured: true,
            ServerOpenMs: 104, ServerDrainMs: 119945,
            ServerRowsRead: 0, ServerBytesRead: 0, ServerLastReadMs: -1, TargetSessionId: 77);

        var drain = Assert.NotNull(measured.Drain) is var _ ? measured.Drain!.Value : default;
        Assert.Equal(0, drain.RowsRead);
        Assert.Equal(-1, drain.LastReadMs);
        Assert.Equal(77, drain.TargetSessionId);
    }

    /// <summary>
    /// The in-memory -1 sentinel must never reach the store as a literal (#2864 review).
    ///
    /// <para>The reachable case is not exotic: the wall-clock budget can fire INSIDE
    /// <c>ExecuteReaderAsync</c>, before the counting reader is constructed at all. The abandon arm then
    /// returns with the phases MEASURED (the open was stamped from its own finally) but the counts still at
    /// their -1 default. Unguarded, that writes a literal -1 into a bigint column and breaks this rung's own
    /// documented invariant - that a stored count is always a real non-negative number, and -1 is a value no
    /// real count can take. Every figure is guarded, not just the last-read one.</para>
    /// </summary>
    [Fact]
    public void TheUnmeasuredSentinelIsNeverWrittenAsALiteral()
    {
        /* Exactly the shape the abandon-during-open path produces. */
        var openStall = new CollectorRunResult(
            0, 120051, 0, CollectorContext.NoMeasurements, Abandoned: true, ServerPhasesMeasured: true,
            ServerOpenMs: 120051, ServerDrainMs: 0);

        var drain = openStall.Drain!.Value;
        Assert.Equal(-1, drain.RowsRead);
        Assert.Equal(-1, drain.BytesRead);
        Assert.Equal(-1, drain.LastReadMs);

        /* Each of the three is guarded independently at the write, so none can leak. */
        var writer = ReadSource("Darling/PerformanceMonitor.Darling.Service/DarlingObservability.cs");
        foreach (var guard in new[]
                 {
                     "drain.Value.RowsRead >= 0", "drain.Value.BytesRead >= 0", "drain.Value.LastReadMs >= 0",
                     /* #2884: the session-id twin. 0 is the provider's not-populated state, never a real
                        SPID or backend pid, and unguarded it wrote as a real-looking id no join could land. */
                     "drain.Value.TargetSessionId is int spid && spid > 0",
                 })
        {
            Assert.Contains(guard, writer, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// The session id is resolved right after the target connection opens and BEFORE any reader exists on
    /// it, through the per-connection cache (#5132). Under MultipleActiveResultSets
    /// <c>SqlConnection.ServerProcessId</c> is 0 at every point, so the old capture after
    /// <c>ExecuteReaderAsync</c> recorded nothing; the open-time lookup is the only source. The ordering and
    /// the single call site are source properties, pinned here.
    /// </summary>
    [Fact]
    public void TheSessionIdIsResolvedRightAfterTheOpen_BeforeAnyReader()
    {
        var runner = RepoFile.ReadRepoFile("Darling/PerformanceMonitor.Darling.Service/DarlingCollectorRunner.cs");

        const string openCall = "await targetConnection.OpenAsync(cancellationToken);";
        const string captureCall = "await TargetSessionIdCache.Shared.ResolveAsync(targetConnection";
        var open = runner.IndexOf(openCall, StringComparison.Ordinal);
        var capture = runner.IndexOf(captureCall, StringComparison.Ordinal);

        Assert.True(open >= 0, "the server-scoped open call moved; re-anchor this pin");
        Assert.True(capture > open, "the session-id lookup must follow the open");

        /* BOTH reader call sites on the connection come after the capture: the enumerated path's list
           reader and the plain path's reader. */
        foreach (var readerCall in new[] { "ExecuteReaderAsync(cancellationToken)", "opened = await command.ExecuteReaderAsync(itemToken)" })
        {
            var reader = runner.IndexOf(readerCall, open, StringComparison.Ordinal);
            Assert.True(reader > 0, $"the reader call '{readerCall}' moved; re-anchor this pin");
            Assert.True(capture < reader, $"the session-id lookup must precede '{readerCall}'");
        }

        Assert.Equal(capture, runner.LastIndexOf(captureCall, StringComparison.Ordinal));

        /* The reconnect check sits right after the plain path's first reader, never before it. */
        var plainReader = runner.IndexOf("opened = await command.ExecuteReaderAsync(itemToken)", StringComparison.Ordinal);
        var discard = runner.IndexOf("TargetSessionIdCache.Shared.DiscardIfReplaced(", StringComparison.Ordinal);
        Assert.True(discard > plainReader && plainReader > 0, "the replaced-connection check must follow the first reader's open");
    }

    /// <summary>
    /// A string read through the indexer counts once, not zero times (#2864 review). "A collector cannot
    /// forget to count" is this decorator's whole claim, and forwarding the indexer straight to the inner
    /// reader would have made it quietly false for the first collector that used the idiomatic syntax.
    /// </summary>
    [Fact]
    public async Task TheIndexerCountsTheSameAsTheTypedGetter()
    {
        var byOrdinal = new DrainCountingDataReader(new FakeRowReader(["abcd"]), Stopwatch.StartNew());
        await byOrdinal.ReadAsync(CancellationToken.None);
        _ = byOrdinal[0];
        Assert.Equal(8, byOrdinal.PayloadBytes);

        var byName = new DrainCountingDataReader(new FakeRowReader(["abcd"]), Stopwatch.StartNew());
        await byName.ReadAsync(CancellationToken.None);
        _ = byName["value"];
        Assert.Equal(8, byName.PayloadBytes);
    }

    /// <summary>
    /// The peer mark is captured at DISPATCH and handed to the run, never re-read at completion.
    ///
    /// <para><c>query_store</c> and <c>plan_correction</c> are dispatched fire-and-forget and run for
    /// 100-230s, while the 15s sweep resets and rebuilds the mark several times over. Reading it at
    /// completion attributes those rows to an unrelated later tick - and those two are among the very
    /// heavies this diagnostic exists to explain, so the late read is wrong exactly where it matters most.</para>
    /// </summary>
    [Fact]
    public void ThePeerMarkIsCapturedAtDispatchNotAtCompletion()
    {
        var worker = ReadSource("Darling/PerformanceMonitor.Darling.Service/DarlingWorker.cs");

        Assert.Contains("var peerMaxAtDispatchMs = PeerMaxOrNull(server);", worker, StringComparison.Ordinal);
        Assert.Contains("RunDetachedAsync(server, runner, name, peerMaxAtDispatchMs, cancellationToken", worker, StringComparison.Ordinal);

        /* The write uses the captured parameter. Re-reading live server state here is the defect.

           The positive literal names the argument BEFORE the mark, so it moves whenever one is inserted
           there - V110 (#2860) put result.FetchPhases between result.Drain and the mark, and this is the
           second literal that had to follow the call's shape rather than its claim.

           The negative form was narrowed to what the DEFECT actually looks like instead: a live re-read at
           the write site puts PeerMaxOrNull(server) immediately before _logger, whatever precedes it. The
           old spelling was anchored on result.Drain, so V110's insertion would have made it un-matchable and
           it would have gone on passing while guarding nothing - a pin that cannot fail, which is worse than
           no pin. This form is adjacency-independent on the left and still pinned on the right. */
        Assert.Contains("result.FetchPhases, peerMaxAtDispatchMs, _logger", worker, StringComparison.Ordinal);
        Assert.DoesNotContain("PeerMaxOrNull(server), _logger", worker, StringComparison.Ordinal);

        /* #5320: the statement text refresh is not a scheduled body either - it rides the statistics collector's run and
           writes its own failure and success rows from outside RunOneAsync, with no dispatch mark to carry and no
           drain to describe. The counts below are about the rows RunOneAsync writes, so that method is cut out of
           the text they read; the live-re-read pin above still reads the whole file. */
        var refreshStart = worker.IndexOf("private async Task TryRefreshPgStatementTextAsync(", StringComparison.Ordinal);
        var refreshEnd = worker.IndexOf("internal static async Task<(List<long> QueryIds", refreshStart, StringComparison.Ordinal);
        Assert.True(refreshStart > 0 && refreshEnd > refreshStart, "#5320: the text refresh method moved; update this carve-out");
        worker = worker.Remove(refreshStart, refreshEnd - refreshStart);

        /* The two callers that are not a scheduled body pass null rather than folding a previous body's
           bookkeeping into their rows. */
        Assert.Equal(2, Regex.Matches(worker, @"peerMaxAtDispatchMs: null").Count);

        /* Every LogCollectionAsync inside RunOneAsync carries the body's mark, including the early-return
           YIELDED / PERMISSIONS / ERROR / SESSION_MISSING arms (#2864 review). Those are exactly the rows
           where "were this body's other collectors also slow" is useful - a lock-timeout yield during a
           sweep-wide slowdown is a different finding from one on a healthy body - and the column's own
           rationale is that a ratio needs a denominator from ordinary rows, not only from failures. */
        Assert.DoesNotContain("sweepPeerMaxMs: null", worker, StringComparison.Ordinal);

        /* The rule, with no arm count to move (a new early-return arm broke the old count in #10202): a run row that passes
           drain: null (nothing was drained) passes fetchPhases: null too (no item completed, so no fetch was performed), and the
           other way round, so no failure row carries another run's fetch. */
        var calls = LogCalls(worker);
        var nullDrain = calls.Where(c => Regex.IsMatch(c, @"\bdrain: null")).ToList();
        var nullFetch = calls.Where(c => Regex.IsMatch(c, @"\bfetchPhases: null")).ToList();
        Assert.True(nullDrain.Count > 0, "no LogRunAsync or LogCollectionAsync call passes drain: null, so this check reads nothing");

        var drainWithoutFetch = nullDrain.Where(c => !nullFetch.Contains(c)).Select(Describe).ToList();
        Assert.True(drainWithoutFetch.Count == 0,
            "passes drain: null without fetchPhases: null: " + string.Join(" | ", drainWithoutFetch));

        var fetchWithoutDrain = nullFetch.Where(c => !nullDrain.Contains(c)).Select(Describe).ToList();
        Assert.True(fetchWithoutDrain.Count == 0,
            "passes fetchPhases: null without drain: null: " + string.Join(" | ", fetchWithoutDrain));
    }

    /// <summary>The call's first line and the start of the next, which holds the status word, so a failure points at the arm.</summary>
    private static string Describe(string call) =>
        Regex.Replace(call.Length > 160 ? call[..160] : call, @"\s+", " ");

    /// <summary>
    /// The text of every <c>LogRunAsync(</c> and <c>LogCollectionAsync(</c> call, from its name to the matching close paren.
    /// Parens inside string and char literals and comments do not count.
    /// </summary>
    private static List<string> LogCalls(string text)
    {
        var calls = new List<string>();
        foreach (Match m in Regex.Matches(text, @"\b(?:LogRunAsync|LogCollectionAsync)\("))
        {
            var depth = 1;
            var i = m.Index + m.Length;
            while (i < text.Length && depth > 0)
            {
                var ch = text[i];
                if (ch == '/' && i + 1 < text.Length && text[i + 1] == '/')
                {
                    var eol = text.IndexOf('\n', i);
                    i = eol < 0 ? text.Length : eol;
                }
                else if (ch == '/' && i + 1 < text.Length && text[i + 1] == '*')
                {
                    var end = text.IndexOf("*/", i + 2, StringComparison.Ordinal);
                    i = end < 0 ? text.Length : end + 2;
                }
                else if (ch == '"')
                {
                    var verbatim = (i > 0 && text[i - 1] == '@') || (i > 1 && text[i - 1] == '$' && text[i - 2] == '@');
                    i++;
                    while (i < text.Length)
                    {
                        if (verbatim && text[i] == '"' && i + 1 < text.Length && text[i + 1] == '"')
                        {
                            i += 2;
                        }
                        else if (!verbatim && text[i] == '\\')
                        {
                            i += 2;
                        }
                        else if (text[i] == '"')
                        {
                            i++;
                            break;
                        }
                        else
                        {
                            i++;
                        }
                    }
                }
                else if (ch == '\'')
                {
                    i += i + 1 < text.Length && text[i + 1] == '\\' ? 4 : 3;
                }
                else
                {
                    if (ch == '(')
                    {
                        depth++;
                    }
                    else if (ch == ')')
                    {
                        depth--;
                    }

                    i++;
                }
            }

            Assert.True(depth == 0, "no matching close paren for the call starting " + Describe(text[m.Index..]));
            calls.Add(text[m.Index..i]);
        }

        return calls;
    }

    private static string ReadSource(string relativePath)
    {
        var dir = AppContext.BaseDirectory;
        while (dir is not null && !File.Exists(Path.Combine(dir, relativePath)))
        {
            dir = Directory.GetParent(dir)?.FullName;
        }

        Assert.NotNull(dir);
        return RepoFile.ReadRepoFile(Path.Combine(dir!, relativePath));
    }

    /// <summary>A minimal one-string-column reader, so the decorator is exercised without a live provider.</summary>
    private sealed class FakeRowReader(string[] rows) : DbDataReader
    {
        private int _index = -1;

        public override bool Read() => ++_index < rows.Length;
        public override Task<bool> ReadAsync(CancellationToken cancellationToken) => Task.FromResult(Read());
        public override string GetString(int ordinal) => rows[_index];
        public override object GetValue(int ordinal) => rows[_index];
        public override int FieldCount => 1;
        public override bool HasRows => rows.Length > 0;
        public override bool IsClosed => false;
        public override int Depth => 0;
        public override int RecordsAffected => 0;
        public override object this[int ordinal] => GetValue(ordinal);
        public override object this[string name] => GetValue(0);
        public override bool GetBoolean(int ordinal) => throw new NotSupportedException();
        public override byte GetByte(int ordinal) => throw new NotSupportedException();
        public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) => 0;
        public override char GetChar(int ordinal) => throw new NotSupportedException();
        public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length) => 0;
        public override string GetDataTypeName(int ordinal) => "text";
        public override DateTime GetDateTime(int ordinal) => throw new NotSupportedException();
        public override decimal GetDecimal(int ordinal) => throw new NotSupportedException();
        public override double GetDouble(int ordinal) => throw new NotSupportedException();
        public override IEnumerator GetEnumerator() => throw new NotSupportedException();
        public override Type GetFieldType(int ordinal) => typeof(string);
        public override float GetFloat(int ordinal) => throw new NotSupportedException();
        public override Guid GetGuid(int ordinal) => throw new NotSupportedException();
        public override short GetInt16(int ordinal) => throw new NotSupportedException();
        public override int GetInt32(int ordinal) => throw new NotSupportedException();
        public override long GetInt64(int ordinal) => throw new NotSupportedException();
        public override string GetName(int ordinal) => "value";
        public override int GetOrdinal(string name) => 0;
        public override int GetValues(object[] values) => 0;
        public override bool IsDBNull(int ordinal) => false;
        public override bool NextResult() => false;
    }
}
