/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;
using Xunit.v3;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// The analysis pass's token has to reach the reads, not just the gaps between them (#2443).
///
/// <para>#2419 armed a per-pass budget and put a checkpoint ahead of every store-touching stage, which
/// closed the user-visible defect in #2412: a wedged server became loudly stuck instead of silently
/// skipped forever. What it did not do was hand the token to the store layer — its own diff touched no
/// store file — so abandonment happened BETWEEN stages. A collector that had already started ran to
/// completion, and the pass that had given up went on holding the read lock and the connection it was
/// no longer waiting for.</para>
///
/// <para>The threading is mechanical; this file is the part that lasts. A sweep of 203 call sites only
/// stays swept if something counts it, and the failure mode it guards against is specific: adding
/// <c>CancellationToken cancellationToken = default</c> to signatures and stopping there, which leaves
/// every call site passing <see cref="CancellationToken.None"/> while LOOKING threaded. So the pin is on
/// the CALL, not the signature — a no-argument <c>ExecuteReaderAsync()</c> is what goes red, and no
/// default can hide it. The Darling twin is <c>AnalysisPassTokenThreadingTests</c> in Darling.Tests.</para>
///
/// <para>The class runs alone (<c>Lite.Tests.StoreLockRendezvousCollection</c>): one of its tests holds the process-wide write lock for as
/// long as it takes to abandon a reader's wait, and every class that reads through that one lock queues behind it while it does.</para>
/// </summary>
[Collection(global::Lite.Tests.StoreLockRendezvousCollection.Name)]
public sealed class AnalysisPassTokenThreadingTests
{
    /// <summary>
    /// The runner's own record of this test's collection says it runs alone (no attribute is read), so the class cannot leave
    /// <see cref="global::Lite.Tests.StoreLockRendezvousCollection"/> without this failing, whatever else stays in the collection.
    /// </summary>
    [Fact]
    public void TheClass_RunsInACollectionThatRunsAlone()
    {
        var test = Assert.IsAssignableFrom<IXunitTest>(TestContext.Current.Test);

        Assert.True(test.TestCase.TestCollection.DisableParallelization, "the class runs beside other classes: its write-lock hold delays every reader of the process");
    }

    /// <summary>
    /// The no-argument overloads, plus the read lock. Each has a token-taking sibling, so the empty
    /// parentheses are the whole tell. <c>AcquireReadLock()</c> belongs on this list and not on a list
    /// of its own: every store read on the pass takes that lock BEFORE it opens its connection, so a
    /// pass that reached the reads with a token and the lock without one would still be uninterruptible
    /// behind an archival — which is exactly the gap #2443 called out as Lite-only.
    /// </summary>
    private static readonly Regex s_untokenedStoreCall = new(
        @"\.(?:ExecuteReaderAsync|ExecuteNonQueryAsync|ExecuteScalarAsync|ReadAsync|OpenAsync)\(\s*\)|AcquireReadLock\(\s*\)",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// A member declaration, used only to attribute a call to the method that makes it. Deliberately
    /// crude — it needs to name the enclosing method, not parse C#. The <c>[^=;()]*</c> is what keeps
    /// field initializers and expression-bodied properties out.
    /// </summary>
    private static readonly Regex s_memberDeclaration = new(
        @"^\s*(?:public|private|internal|protected)[^=;()]*\s(?<name>[A-Za-z_][A-Za-z0-9_]*)\s*\(",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private const string ExemptionMarker = "#2443 exempt";

    /// <summary>
    /// Every method allowed to make an untokened store call, and the reason it is allowed to — the same
    /// five the Darling twin exempts, for the same two reasons. This is an enumeration and not a
    /// wildcard on purpose: the exemption list this repo spent a day removing was a wildcard, and the
    /// way that one grew was that nobody ever had to name a new entry.
    ///
    /// <para>The four read-back surfaces are OFF the pass — the viewer, the MCP and the retention sweep
    /// have no per-pass budget and no wedged analysis to abandon, so there is no token to thread.
    /// <c>InsertFindingAsync</c> is the other kind: ON the pass, token deliberately withheld, because a
    /// finding set cut in half is an outcome that reads like a healthy one (see
    /// <see cref="TheFindingInsertIsAbandonedBeforeItStartsOrNotAtAll"/>).</para>
    /// </summary>
    private static readonly Dictionary<string, string> s_exempt = new(StringComparer.Ordinal)
    {
        ["GetRecentFindingsAsync"] = "read-back: the recommendations reader + MCP findings read",
        ["GetStoryPathsAsync"] = "read-back: the analysis page hold's wider-path seed (#8012)",
        ["GetLatestFindingsAsync"] = "read-back: the viewer's latest-run findings",
        ["MuteStoryAsync"] = "off-pass write: the MCP/viewer mute verb",
        ["CleanupOldFindingsAsync"] = "off-pass write: the retention sweep, its own lifetime",
        ["InsertFindingAsync"] = "on-pass write, token withheld: a half-written finding set must not exist"
    };

    /// <summary>
    /// The sweep, and the thing that keeps it swept. Scanned over the whole analysis directory rather
    /// than a file list, because a file list is a thing a seventh <c>DuckDbFactCollector</c> partial can
    /// be added outside of.
    /// </summary>
    [Fact]
    public void NoStoreCallOnTheAnalysisPassRunsWithoutThePassToken()
    {
        var offenders = new List<string>();

        foreach (var (file, code, source) in AnalysisSources())
        {
            var enclosing = string.Empty;

            for (var i = 0; i < code.Length; i++)
            {
                var declaration = s_memberDeclaration.Match(code[i]);
                if (declaration.Success)
                {
                    enclosing = declaration.Groups["name"].Value;
                }

                if (!s_untokenedStoreCall.IsMatch(code[i]))
                {
                    continue;
                }

                if (s_exempt.ContainsKey(enclosing)
                    && DocBlockAbove(source, IndexOfDeclaration(code, i)).Contains(ExemptionMarker, StringComparison.Ordinal))
                {
                    continue;
                }

                offenders.Add($"{file}:{i + 1} in {enclosing}(): {source[i].Trim()}");
            }
        }

        Assert.True(offenders.Count == 0,
            "These store calls run without the pass's cancellation token, so the pass can be abandoned "
            + "around them but never inside one. Pass context.CancellationToken (or the method's own token "
            + $"parameter). If the call genuinely must complete, add its method to {nameof(s_exempt)} and put a "
            + $"'{ExemptionMarker}' note in its doc comment saying why:\n"
            + string.Join("\n", offenders));
    }

    /// <summary>
    /// The other half of the agreement: an exemption that no longer corresponds to an untokened call is
    /// a claim the code stopped making, and it must not be allowed to sit there authorising the next one.
    /// </summary>
    [Fact]
    public void EveryExemptionIsStillEarningItsPlace()
    {
        var untokenedBy = new Dictionary<string, int>(StringComparer.Ordinal);
        var markedMethods = new HashSet<string>(StringComparer.Ordinal);

        foreach (var (_, code, source) in AnalysisSources())
        {
            var enclosing = string.Empty;
            var enclosingAt = -1;

            for (var i = 0; i < code.Length; i++)
            {
                var declaration = s_memberDeclaration.Match(code[i]);
                if (declaration.Success)
                {
                    enclosing = declaration.Groups["name"].Value;
                    enclosingAt = i;
                    if (DocBlockAbove(source, enclosingAt).Contains(ExemptionMarker, StringComparison.Ordinal))
                    {
                        markedMethods.Add(enclosing);
                    }
                }

                if (s_untokenedStoreCall.IsMatch(code[i]) && enclosingAt >= 0)
                {
                    untokenedBy[enclosing] = untokenedBy.TryGetValue(enclosing, out var n) ? n + 1 : 1;
                }
            }
        }

        Assert.Equal(s_exempt.Keys.OrderBy(k => k, StringComparer.Ordinal), markedMethods.OrderBy(k => k, StringComparer.Ordinal));
        Assert.Equal(s_exempt.Keys.OrderBy(k => k, StringComparer.Ordinal), untokenedBy.Keys.OrderBy(k => k, StringComparer.Ordinal));

        /* Stated so a NEW untokened call inside an already-exempt method cannot ride in on the
           exemption: 18 read-back calls across five methods, plus the one finding INSERT. */
        Assert.Equal(19, untokenedBy.Values.Sum());
        Assert.Equal(1, untokenedBy["InsertFindingAsync"]);
    }

    /// <summary>
    /// The fact collector is where the token would have been silently useless. Its per-query catches were
    /// bare <c>catch { }</c> — deliberately, so a missing table degrades to "no facts" — which meant an
    /// armed token produced 27 swallowed cancellations and a pass that carried on collecting under a
    /// token that had already fired. Every catch there now lets an abandonment through, which is what
    /// turns the threaded token into an exit rather than 27 wasted lock acquisitions.
    /// </summary>
    [Fact]
    public void EveryCatchOnTheFactCollectorLetsAnAbandonmentThrough()
    {
        var bare = new List<string>();
        var opensCatch = new Regex(@"^\s*catch\b", RegexOptions.Compiled | RegexOptions.CultureInvariant);
        var classified = new Regex(
            @"^\s*catch\s*\(\s*Exception\s+ex\s*\)\s*when\s*\(\s*!AnalysisAbandon\.IsExpected\(",
            RegexOptions.Compiled | RegexOptions.CultureInvariant);

        foreach (var (file, code, source) in AnalysisSources())
        {
            if (!Path.GetFileName(file).StartsWith("DuckDbFactCollector.", StringComparison.Ordinal))
            {
                continue;
            }

            for (var i = 0; i < code.Length; i++)
            {
                if (opensCatch.IsMatch(code[i]) && !classified.IsMatch(code[i]))
                {
                    bare.Add($"{file}:{i + 1}: {source[i].Trim()}");
                }
            }
        }

        Assert.True(bare.Count == 0,
            "A fact-collector catch that does not classify swallows the abandonment the token was armed for, "
            + "and the pass keeps collecting under a fired token:\n" + string.Join("\n", bare));

        /* 27 collect methods guard their read this way; the number is stated so deleting one is a
           decision. The other four have no catch at all and never had one — their reads propagate
           straight to the pass, which is the same outcome by a shorter route.
           29 since #5631: the plan-input check adds two (the plan comparison and the plan fetch), each letting the
           pass's own abandonment through and swallowing a fault so the candidate stays, counted unverified.
           30 since #6267: the failure read of the plan-regression pass is one more; it lets the abandonment through and
           records any other fault as a collection caveat.
           31 since #6640: the spill ranking read that names the queries behind QUERY_SPILLS is one more; it lets the
           abandonment through and drops the names on any other fault, so the fact stays without them.
           32 since #7675: the QUERY_STORE_ERROR read of the newest query_store_health capture is one more; it lets the
           abandonment through and reports any other fault as a collection failure, as the DB_CONFIG read beside it does.
           33 since #8883: the TEMPDB_FILE_SETUP read of the newest tempdb file list is one more; it lets the
           abandonment through and reports any other fault as a collection failure.
           34 since #9957: the plan regression cost window read is one more; it lets the abandonment through and
           reports any other fault without marking the family unread, since the read keeps its exact window.
           35 since #9994: a compare's two-window cost read is one more; it lets the abandonment through and reports any
           other fault without marking the family unread, so each window's own read still runs.
           36 since #9994: the compare's one read of both windows' failures, which runs beside the cost read, is one more; it
           lets the abandonment through and reports any other fault without marking the family unread, so each window's own
           read still runs. The cost read awaits that read with no catch of its own, so the abandonment it ends with reaches the pass.
           37 since #9994: the background plan-regression bucket build is one more; it lets the abandonment through and
           logs any other fault, so the buckets built so far stay kept and no fault reaches the pass.
           38 since #11406: the first-row stamp the query and procedure families take at the start of their own reads is one
           more (one helper); it lets the abandonment through and reports any other fault without marking a family unread, since it only withholds a claim.
           39 since #11484: the compare's read by day replaces its two catches with this one; it lets the abandonment through, answers a planned
           decline with an Info line, and reports any other fault without marking the family unread, since the keyed read still answers.
           40 since #11484: the read of a day file's rows lets the abandonment through and takes any other fault as a file it cannot read, so
           the day is read as intervals. */
        Assert.Equal(40, AnalysisSources()
            .Where(s => Path.GetFileName(s.File).StartsWith("DuckDbFactCollector.", StringComparison.Ordinal))
            .SelectMany(s => s.Code)
            .Count(line => classified.IsMatch(line)));
    }

    /// <summary>
    /// The decision #2443 asked to be made explicitly rather than assumed: what a cancelled PERSIST
    /// means. Every row shares one <c>analysis_time</c> and the latest-findings read takes the newest
    /// <c>analysis_time</c>, so a batch cut in half does not read as truncated; it reads as a complete
    /// analysis that found fewer problems, and the server looks HEALTHIER for having been abandoned.
    /// The lock and the connection open are therefore the last abandonment points: before the first
    /// row, or not at all.
    ///
    /// <para>#2448 closed the other half of that. #2443 could only reason about the CANCELLATION path,
    /// and the same truncated set was still reachable from an ordinary store fault mid-batch, where no
    /// amount of token discipline reaches. The batch is now one transaction, so it is all-or-nothing
    /// against a fault as well. Deliberately the same answer as the Darling twin's, pinned the same
    /// way, because a divergence here would be a parity bug rather than a local choice.</para>
    /// </summary>
    [Fact]
    public void TheFindingInsertIsAbandonedBeforeItStartsOrNotAtAll()
    {
        var store = File.ReadAllText(Path.Combine(AnalysisDirectory(), "FindingStore.cs"))
            .Replace("\r\n", "\n", StringComparison.Ordinal);

        var insertBatch = Between(store,
            "public async Task<List<AnalysisFinding>> InsertFindingsAsync(",
            "public async Task<List<AnalysisFinding>> SaveFindingsAsync(");

        /* The abandonment points: both the lock wait and the connection open observe the pass token. */
        Assert.Contains("_duckDb.AcquireReadLock(context.CancellationToken)", insertBatch, StringComparison.Ordinal);
        Assert.Contains("await connection.OpenAsync(context.CancellationToken)", insertBatch, StringComparison.Ordinal);

        /* And nothing after them does. A ThrowIfCancellationRequested between rows would MAKE the
           partial set rather than prevent it, which is why there is none. */
        Assert.DoesNotContain("ThrowIfCancellationRequested", insertBatch, StringComparison.Ordinal);

        /* #2448: the batch is one transaction and the rows join it. That is behaviour-tested by
           FindingStoreTests.AFaultedBatch_PersistsNothing_RatherThanATruncatedSetThatReadsAsComplete. */
    }

    /// <summary>
    /// The classifier's truth table. Both halves of the predicate are load-bearing and the TYPE half
    /// especially so: since #2419 this token fires on an ordinary timeout, so it is signalled during
    /// perfectly normal running, and a filter that asked only "has the token fired?" would relabel any
    /// genuine fault landing after the budget elapsed as an abandonment — swallowing the one line of
    /// evidence it left, at forty-odd catch sites at once.
    /// </summary>
    [Fact]
    public void AnAbandonmentIsAFiredTokenAndACancellationShape_NeverOneWithoutTheOther()
    {
        var fired = new CancellationToken(canceled: true);

        Assert.True(AnalysisAbandon.IsExpected(new OperationCanceledException(), fired));
        Assert.True(AnalysisAbandon.IsExpected(new TaskCanceledException(), fired));

        /* A fault that merely coincides with the budget expiring is still a fault. */
        Assert.False(AnalysisAbandon.IsExpected(new InvalidOperationException("store"), fired));
        Assert.False(AnalysisAbandon.IsExpected(new TimeoutException("deadline"), fired));

        /* And a cancellation shape with nothing cancelled means something threw it for another
           reason, which must keep its error. */
        Assert.False(AnalysisAbandon.IsExpected(new OperationCanceledException(), CancellationToken.None));
    }

    /// <summary>
    /// The Lite-only half of #2443, and the one place cancellation genuinely could not be replaced by
    /// reporting. Every store read on the pass takes the read lock BEFORE opening its connection, and
    /// <c>AcquireReadLock()</c> had no timeout and no token while its <c>AcquireWriteLock(TimeSpan?)</c>
    /// sibling had one — so a pass queued behind a long archival sat in an uninterruptible
    /// <c>EnterReadLock()</c> however carefully its reads were threaded.
    ///
    /// <para>Held behind a real write lock on another thread, which is what an archival looks like from
    /// here. The old overload would block for the full hold; the token'd one gives up when asked.</para>
    ///
    /// <para><b>Both waits below are signalled, never timed.</b> This used to arm a
    /// <c>CancellationTokenSource(TimeSpan.FromMilliseconds(250))</c> and trust that 250ms was enough for
    /// the read-lock attempt to already be polling by the time it fired. That delay cancels through a
    /// <see cref="System.Threading.Timer"/> callback, which the CLR ThreadPool has to schedule — and under
    /// a loaded runner (a parallel run of the rest of this suite queues real work onto that same
    /// ThreadPool, and <c>s_dbLock</c> inside <see cref="DuckDbInitializer"/> is one static field every
    /// test in the process contends for) that scheduling can lag the 250ms mark by seconds. The lock's own
    /// poll was never the slow part — <see cref="DuckDbInitializer.AcquireReadLock(CancellationToken)"/>
    /// only checks its token between 50ms <c>TryEnterReadLock</c> attempts, so it reacts within about one
    /// interval of the token actually firing. What flaked was getting the token to fire promptly at all.
    /// So the reader now cancels explicitly, from the thread that already knows it is waiting, instead of
    /// hoping a background timer beats a race it does not control: the writer signals once it holds the
    /// lock, the reader signals once it is about to call <c>AcquireReadLock</c> — but that signal alone
    /// fires before <c>AcquireReadLock</c> is even called, so cancelling on it alone would usually race
    /// ahead of the read-lock attempt and catch nothing but an already-cancelled first check, never a
    /// genuine abandonment. So the test also spins on the lock's own <c>WaitingReadCount</c> — but
    /// that count is one for the whole process and says nothing of whose reader it counts: it turns positive
    /// while this test's own reader has not even reached <c>AcquireReadLock</c> yet if any reader waits on
    /// this same static <c>s_dbLock</c>. <c>WaitingReadCount</c> alone cannot tell this
    /// test's reader apart from another's, so the spin also captures this reader's own
    /// <see cref="Thread"/> and waits for IT to enter <see cref="ThreadState.WaitSleepJoin"/> — a state it
    /// can only reach after making its own check (real or regressed) and blocking inside
    /// <c>TryEnterReadLock</c> or <c>EnterReadLock</c>. Only once both are true does the test call
    /// <c>Cancel()</c> itself. Because the writer still holds its exclusive lock at that point — nothing
    /// releases it before the <c>finally</c> below — and this reader's own thread is already parked past
    /// its check, the cancellation lands on a reader that is genuinely blocked waiting on the writer, not
    /// merely about to make a check it has not tried yet. The one wall-clock number left, on the final
    /// wait, is a generous backstop against a genuine hang, not a budget this test is trying to meet.</para>
    /// </summary>
    [Fact]
    public async Task TheReadLockWaitIsAbandonableWhileAWriterHoldsIt()
    {
        using var initializer = new DuckDbInitializer(Path.Combine(Path.GetTempPath(), $"pm-lock-{Guid.NewGuid():N}.db"));

        var writerHasIt = new ManualResetEventSlim(false);
        var releaseWriter = new ManualResetEventSlim(false);
        var readerIsWaiting = new ManualResetEventSlim(false);
        using var cts = new CancellationTokenSource();

        var writer = Task.Run(() =>
        {
            using var write = initializer.AcquireWriteLock();
            writerHasIt.Set();
            releaseWriter.Wait(TimeSpan.FromSeconds(30));
        });

        try
        {
            /* Generous: a hang backstop, not a timing budget. s_dbLock is one static field shared by
               every DuckDbInitializer in the process, so this writer queues behind any hold of the same lock. */
            Assert.True(writerHasIt.Wait(TimeSpan.FromSeconds(30)), "the writer never took the lock");

            Thread? readerThread = null;

            /* No token passed to Task.Run itself — only to AcquireReadLock below — so a thrown
               OperationCanceledException faults this task rather than putting it in the Canceled state,
               and awaiting it rethrows that same exception instead of a wrapping TaskCanceledException. */
            var reader = Task.Run(() =>
            {
                readerThread = Thread.CurrentThread;  // published by readerIsWaiting.Set()'s barrier below
                readerIsWaiting.Set();
                using var read = initializer.AcquireReadLock(cts.Token);
            });

            Assert.True(readerIsWaiting.Wait(TimeSpan.FromSeconds(30)), "the reader never started waiting");

            /* readerIsWaiting only proves the reader TASK has started, not that it has reached the
               poll loop inside AcquireReadLock yet — cancelling right here would usually race ahead of
               that call and throw out of the loop's very first ThrowIfCancellationRequested() check,
               which passes even for a "check once, then block uncancellably" regression that never
               truly abandons a wait. Spinning on the lock's own WaitingReadCount alone does not close
               that gap either: s_dbLock is one static field every reader in the process takes, so any
               reader can tick WaitingReadCount to 1 while this test's own reader is still sitting on a
               ThreadPool queue and has not made its own check yet. Cancelling on that count alone can land
               before this test's reader ever
               checks its token — which a "check once, then block" regression survives anyway, since
               ThrowIfCancellationRequested() sees an already-cancelled token on its one and only look.
               So the spin also waits for THIS reader's own captured Thread to enter
               ThreadState.WaitSleepJoin, a state it can only reach after making its check (real or
               regressed) and blocking inside TryEnterReadLock or EnterReadLock. Only once this thread is
               genuinely parked AND a reader is counted waiting does the test call Cancel(): a "check
               once" regression is by then already past its one check and blocked uncancellably, so it
               can no longer pass by accident, while the correct implementation keeps re-checking its
               token every ReadLockPollInterval and still observes the cancellation. */
            var dbLock = (ReaderWriterLockSlim)typeof(DuckDbInitializer)
                .GetField("s_dbLock", BindingFlags.NonPublic | BindingFlags.Static)!.GetValue(null)!;
            Assert.True(SpinWait.SpinUntil(
                () => dbLock.WaitingReadCount >= 1 && (readerThread!.ThreadState & ThreadState.WaitSleepJoin) != 0,
                TimeSpan.FromSeconds(30)),
                "this test's reader never blocked on the lock");

            /* Explicit and synchronous — Cancel() runs on this thread, not a delay-timer callback that
               needs its own ThreadPool slot, so nothing races the reader's start-up anymore. */
            cts.Cancel();

            /* The 10s bound is the one wall-clock number left, and it is a hang backstop: a cancelled
               poll should return within about one 50ms interval, so this only matters if the lock stopped
               observing its token, in which case WaitAsync's TimeoutException fails this assertion just
               as loudly as a wrong exception type would. */
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => reader.WaitAsync(TimeSpan.FromSeconds(10)));
        }
        finally
        {
            releaseWriter.Set();
            await writer.WaitAsync(TimeSpan.FromSeconds(30));
        }

        /* And once the writer is gone it is an ordinary read lock again, token or no token. */
        using var after = initializer.AcquireReadLock(CancellationToken.None);
        Assert.NotNull(after);
    }

    private static string Between(string source, string start, string end)
    {
        var from = source.IndexOf(start, StringComparison.Ordinal);
        Assert.True(from >= 0, $"anchor not found: {start}");
        var to = source.IndexOf(end, from, StringComparison.Ordinal);
        Assert.True(to > from, $"anchor not found after {start}: {end}");
        return source[from..to];
    }

    /// <summary>The declaration line a call at <paramref name="callLine"/> belongs to (scanning up).</summary>
    private static int IndexOfDeclaration(string[] lines, int callLine)
    {
        for (var i = callLine; i >= 0; i--)
        {
            if (s_memberDeclaration.IsMatch(lines[i]))
            {
                return i;
            }
        }

        return 0;
    }

    /// <summary>The contiguous <c>///</c> block immediately above a declaration, as one string. Reads the
    /// file AS WRITTEN, not the walked code: the exemption marker lives in a comment, so stripping comments
    /// is exactly what must not happen here. The <c>///</c> prefix is the right test for the same reason —
    /// a doc comment is prefixed on every line by definition, which is what a block comment's body in this
    /// codebase is not.</summary>
    private static string DocBlockAbove(string[] lines, int declarationLine)
    {
        var doc = new List<string>();
        for (var i = declarationLine - 1; i >= 0 && lines[i].TrimStart().StartsWith("///", StringComparison.Ordinal); i--)
        {
            doc.Add(lines[i]);
        }

        return string.Join("\n", doc);
    }

    /// <summary>
    /// Two views of each file, line-for-line aligned. <c>Code</c> is
    /// <c>CSharpSourceWalker.StripCommentsAndStrings</c>'s output and is what every regex here reads, so a
    /// commented-out call and a doc comment naming <c>ReadAsync()</c> are neither offenders nor counted.
    /// <c>Source</c> is the file as written, and exists for the two things that are ABOUT the prose:
    /// <see cref="DocBlockAbove"/>, which reads the exemption marker out of a doc comment, and the offender
    /// messages, which should quote what someone will find when they open the file.
    ///
    /// <para>The alignment is what makes one index serve both: the walk blanks comments and literal text to
    /// spaces and leaves every newline in place, so line <c>i</c> is line <c>i</c> in either view.</para>
    /// </summary>
    private static IEnumerable<(string File, string[] Code, string[] Source)> AnalysisSources()
    {
        var files = Directory.GetFiles(AnalysisDirectory(), "*.cs", SearchOption.TopDirectoryOnly);
        Assert.NotEmpty(files);

        foreach (var file in files.OrderBy(f => f, StringComparer.Ordinal))
        {
            /* The working copy is CRLF; split on the LF so a line never carries a stray CR. */
            var source = File.ReadAllText(file).Replace("\r\n", "\n", StringComparison.Ordinal);

            yield return (
                Path.GetFileName(file),
                CSharpSourceWalker.StripCommentsAndStrings(source).Split('\n'),
                source.Split('\n'));
        }
    }

    private static string AnalysisDirectory() => Path.Combine(RepoRoot(), "Lite", "Analysis");

    private static string RepoRoot([CallerFilePath] string thisFile = "")
    {
        var dir = Path.GetDirectoryName(thisFile)!;
        while (dir is not null && !File.Exists(Path.Combine(dir, "PerformanceMonitor.sln")) && !Directory.Exists(Path.Combine(dir, ".git")))
        {
            dir = Path.GetDirectoryName(dir);
        }

        Assert.NotNull(dir);
        return dir!;
    }
}
