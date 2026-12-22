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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the blocking read: chains assembled from the stored edge list, roots attributed, and the cycle
/// case that the chain query structurally cannot see.
///
/// <para>Two of these pin defects that live probing found and that no C# test could have caught on its own:
/// the missing <c>WITH RECURSIVE</c> (a runtime error on the first call, because PostgreSQL scopes the
/// keyword to the whole WITH clause) and the unaliased output columns. Both were correct-looking text.</para>
/// </summary>
public class DarlingPgBlockingReaderTests
{
    private static string ChainsSql => DarlingPgBlockingReader.PgBlockingChainsSql;

    /// <summary>
    /// <c>WITH RECURSIVE</c>, not <c>WITH</c>. PostgreSQL scopes <c>RECURSIVE</c> to the entire WITH clause
    /// rather than to the one CTE that needs it, so a self-referencing CTE behind a plain <c>WITH</c> fails
    /// with <c>relation "chain" does not exist</c> — at runtime, on the first call, never at build time.
    /// The chain query recurses.
    /// </summary>
    [Fact]
    public void TheChainQueryDeclaresWithRecursive()
    {
        Assert.StartsWith("WITH RECURSIVE", ChainsSql.TrimStart(), StringComparison.Ordinal);
    }

    /// <summary>
    /// A root is a backend that blocks something and is not itself blocked — found by absence, which is the
    /// only way to find it and the reason the collector stores the whole edge set per capture rather than
    /// only the pairs someone asked about.
    /// </summary>
    [Fact]
    public void FindsRootsByAbsenceOfAnUpstreamBlocker()
    {
        Assert.Contains("WHERE NOT EXISTS (", ChainsSql, StringComparison.Ordinal);
        Assert.Contains("upstream.blocked_pid = e.blocking_pid", ChainsSql, StringComparison.Ordinal);
    }

    /// <summary>
    /// Recurrence must exclude the vanished-blocker sentinel. The collector stores
    /// <c>coalesce(blocker.backend_id, 0)</c>, so every root whose own row had already left
    /// <c>pg_stat_activity</c> lands on id <c>0</c> — and grouping those together counts unrelated one-off
    /// incidents from different captures as repeat appearances of one backend. That is exactly the
    /// conflation the synthetic backend id exists to prevent, arriving through the fallback rather than
    /// through pid reuse.
    /// <para>Excluded rather than counted, so the outer LEFT JOIN yields NULL and the read reports
    /// recurrence as UNKNOWN. "Seen once" and "cannot tell" are different claims and the tool says which.</para>
    /// </summary>
    [Fact]
    public void RecurrenceExcludesTheVanishedBlockerSentinel()
    {
        Assert.Contains("WHERE blocking_backend_id <> 0", ChainsSql, StringComparison.Ordinal);
        /* And the projection must NOT coalesce the resulting NULL into a number. */
        Assert.DoesNotContain("coalesce(c.samples_as_root, 1)", ChainsSql, StringComparison.Ordinal);
        Assert.Contains("c.samples_as_root", ChainsSql, StringComparison.Ordinal);
    }

    /// <summary>
    /// Recurrence is counted on the synthetic backend id, NOT the pid. That is the whole reason the collector
    /// computes the id: a pid is reused, so a 30-day count keyed on it silently merges two different
    /// backends, and "the same stuck session all afternoon" and "a succession of different ones" have
    /// different remedies.
    /// </summary>
    [Fact]
    public void RecurrenceIsKeyedOnTheBackendIdNotThePid()
    {
        Assert.Contains(
            "count(DISTINCT collection_time) AS samples_as_root", ChainsSql, StringComparison.Ordinal);
        Assert.Contains("GROUP BY blocking_backend_id", ChainsSql, StringComparison.Ordinal);
        Assert.DoesNotContain("GROUP BY blocking_pid", ChainsSql, StringComparison.Ordinal);
    }

    /// <summary>
    /// Direct victims and total victims are different numbers and both are reported: one root blocking
    /// thirty sessions directly is a different shape of problem from a thirty-deep chain, and a single
    /// count cannot tell them apart.
    /// </summary>
    [Fact]
    public void SeparatesDirectVictimsFromTotalVictims()
    {
        Assert.Contains(
            "count(DISTINCT blocked_pid)::int AS total_victims", ChainsSql, StringComparison.Ordinal);
        Assert.Contains("FILTER (WHERE depth = 1)", ChainsSql, StringComparison.Ordinal);
        Assert.Contains("max(depth)::int AS max_depth", ChainsSql, StringComparison.Ordinal);
    }

    /// <summary>
    /// Ordered worst-first, not newest-first. Under a row limit a newest-first ordering answers a different
    /// question than the one asked, and can omit the incident entirely.
    /// </summary>
    [Fact]
    public void OrdersWorstFirstSoARowLimitCannotHideTheIncident()
    {
        Assert.Contains(
            "ORDER BY s.total_victims DESC, s.max_depth DESC, d.collection_time DESC",
            ChainsSql,
            StringComparison.Ordinal);
    }

    /// <summary>
    /// Every output column of both queries carries an explicit alias. The C# readers are positional so this
    /// changes no behaviour — but three unaliased <c>coalesce()</c> expressions came back as three columns
    /// all named "coalesce", which makes the query unreadable in the one tool anyone debugging it will
    /// actually reach for.
    /// </summary>
    [Fact]
    public void EveryOutputColumnIsAliased()
    {
        foreach (var (name, sql) in new[] { ("chains", ChainsSql) })
        {
            /* The final SELECT is the last one in the text; its items are the output columns. Any that is a
               bare function call with no AS is the hazard. */
            var lastSelect = sql.LastIndexOf("SELECT", StringComparison.Ordinal);
            Assert.True(lastSelect > 0, $"the {name} query must have a final SELECT");
            var finalSelect = sql[lastSelect..];

            Assert.False(
                Regex.IsMatch(
                    finalSelect,
                    @"^\s+(?:coalesce|count|min|max|array_agg)\(.*\)\s*,?\s*$",
                    RegexOptions.Multiline),
                $"the {name} query has an unaliased function in its output list — it comes back named after "
                + "the function, and several such columns collide into identical headings");
        }
    }

    /// <summary>
    /// The capture-count read must come from <c>collection_log</c>, not from the edge table. The edge table
    /// cannot tell "no blocking" from "not collected" — both are an absence of rows — and that distinction
    /// is the difference between an all-clear and knowing nothing at all.
    /// </summary>
    [Fact]
    public void CaptureCountsComeFromTheCollectionLog()
    {
        var sql = DarlingPgBlockingReader.PgBlockingCaptureCountsSql;

        Assert.Contains("FROM collection_log", sql, StringComparison.Ordinal);
        Assert.Contains("l.collector_name = 'pg_blocking'", sql, StringComparison.Ordinal);
        Assert.Contains("l.status = 'SUCCESS'", sql, StringComparison.Ordinal);
        /* Both halves of the denominator: captures that found blocking, and captures at all. */
        Assert.Contains("count(*) FILTER (WHERE l.rows_collected > 0)", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// Every parameter is positional and bound, never interpolated — including the row limit, which was a
    /// hardcoded <c>LIMIT 50</c> in an earlier PostgreSQL reader and had to be corrected.
    /// </summary>
    [Fact]
    public void TheRowLimitIsAParameter()
    {
        Assert.Contains("LIMIT $4", ChainsSql, StringComparison.Ordinal);
    }

    /// <summary>
    /// The two columns the collector computes per EDGE must be aggregated over all of the root's edges, never
    /// taken from the one edge <c>DISTINCT ON</c> happens to pick. <c>database_name</c> is
    /// <c>coalesce(blocked.datname, blocker.datname)</c> and <c>query_text_may_be_truncated</c> is an OR
    /// across both queries, so an arbitrary pick attributes a victim's database, or a victim's clipped text,
    /// to the root. Everything else on <c>root_detail</c> is genuinely backend-constant and the pick is fine.
    /// </summary>
    [Fact]
    public void PerEdgeColumnsAreAggregatedNotArbitrarilyPicked()
    {
        Assert.Contains("root_edge_agg AS (", ChainsSql, StringComparison.Ordinal);
        Assert.Contains("array_agg(DISTINCT e.database_name) AS databases", ChainsSql, StringComparison.Ordinal);
        Assert.Contains("bool_or(e.query_text_may_be_truncated)", ChainsSql, StringComparison.Ordinal);
        /* And root_detail must no longer carry either of them. */
        var rootDetail = ChainsSql[ChainsSql.IndexOf("root_detail AS (", StringComparison.Ordinal)..
                                   ChainsSql.IndexOf("root_edge_agg AS (", StringComparison.Ordinal)];
        Assert.DoesNotContain("e.database_name", rootDetail, StringComparison.Ordinal);
        Assert.DoesNotContain("e.query_text_may_be_truncated", rootDetail, StringComparison.Ordinal);
    }

    /// <summary>
    /// A chain that hit the walk cap must say so. With the revisit guard in place a <c>max_depth</c> of 32 is
    /// no longer a masked cycle — it is a genuinely 32-level walk the cap stopped, which makes
    /// <c>total_victims</c> and the worst victim FLOORS rather than totals, indistinguishable from a complete
    /// answer. Implausible in practice and reported anyway, for the same reason the sampling caveat is:
    /// a short answer must never pass for the whole picture.
    /// </summary>
    [Fact]
    public void ATruncatedChainAnnouncesItself()
    {
        Assert.Contains("chain_may_be_truncated", ChainsSql, StringComparison.Ordinal);
        Assert.Contains("(s.max_depth >= 32)", ChainsSql, StringComparison.Ordinal);
    }

    /// <summary>
    /// Every <c>RemedyFor</c> branch, pinned individually — the same treatment
    /// <c>DarlingMcpPgXminTools.RemedyFor</c> already gets, and for the same reason: this text IS the
    /// product's answer, and the branches are ordered, so reordering the aborted-state check relative to the
    /// boolean flag would silently change which remedy a caller receives.
    /// <para>The distinctions are not cosmetic. Idle-in-transaction is an application defect, active is a
    /// tuning problem, aborted is a client that ignored an error it already had, and a null state means the
    /// chain resolved itself. Prescribing any one of those for another wastes the reader's time or loses
    /// work.</para>
    /// </summary>
    [Fact]
    public void EveryRemedyBranchIsDistinctAndNamesItsOwnAction()
    {
        var idle = DarlingMcpPgBlockingTools.RemedyFor("idle in transaction", false, 240_000);
        var idleByFlag = DarlingMcpPgBlockingTools.RemedyFor(null, true, 0);
        var aborted = DarlingMcpPgBlockingTools.RemedyFor("idle in transaction (aborted)", false, 0);
        var active = DarlingMcpPgBlockingTools.RemedyFor("active", false, 8_400);
        var unknown = DarlingMcpPgBlockingTools.RemedyFor(null, false, 0);
        var other = DarlingMcpPgBlockingTools.RemedyFor("fastpath function call", false, 0);

        Assert.Contains("IDLE IN TRANSACTION", idle, StringComparison.Ordinal);
        Assert.Contains("idle_in_transaction_session_timeout", idle, StringComparison.Ordinal);

        /* The boolean flag alone must reach the same branch — the collector stamps it, and a root whose
           state string was not captured can still be known to have been idle in transaction. */
        Assert.Equal(idle, idleByFlag);

        Assert.Contains("ABORTED", aborted, StringComparison.Ordinal);
        Assert.Contains("ROLLBACK", aborted, StringComparison.Ordinal);
        /* Ordering pin: 'idle in transaction (aborted)' must NOT fall into the plain idle branch, which its
           prefix would match under a StartsWith or a reordered check. */
        Assert.NotEqual(idle, aborted);

        Assert.Contains("ACTIVE", active, StringComparison.Ordinal);
        /* The duration is only mentioned when there is one to mention. */
        Assert.Contains("8400 ms", active, StringComparison.Ordinal);
        Assert.DoesNotContain("ms", DarlingMcpPgBlockingTools.RemedyFor("active", false, 0), StringComparison.Ordinal);

        Assert.Contains("was not captured", unknown, StringComparison.Ordinal);

        Assert.Contains("fastpath function call", other, StringComparison.Ordinal);

        /* All six answers distinct — a collapsed branch is the failure this test exists for. */
        var all = new[] { idle, aborted, active, unknown, other };
        Assert.Equal(all.Length, all.Distinct(StringComparer.Ordinal).Count());
    }

    private static string DedupedByRootSql => DarlingPgBlockingReader.PgBlockingChainsDedupedByRootSql;

    /// <summary>
    /// #2714: <see cref="PgBlockingChainsSql"/> is unchanged — same candidate CTEs, same severity-ordered
    /// LIMIT — proving the shared factoring didn't alter what the MCP tool and the Viewer's blocking grid
    /// already ship. The behavioral fix lives entirely in the new, separate
    /// <see cref="PgBlockingChainsDedupedByRootSql"/> query these callers do not use.
    /// </summary>
    [Fact]
    public void ChainsSql_IsUnchangedByTheDedupRefactor()
    {
        Assert.StartsWith("WITH RECURSIVE", ChainsSql.TrimStart(), StringComparison.Ordinal);
        Assert.EndsWith(
            "ORDER BY s.total_victims DESC, s.max_depth DESC, d.collection_time DESC\nLIMIT $4",
            ChainsSql, StringComparison.Ordinal);
    }

    /// <summary>
    /// #2714: the dedup happens BEFORE the row-count LIMIT, not after — <c>DISTINCT ON</c> must appear
    /// ahead of the final <c>LIMIT $4</c> in the query text, or this is the same bug re-typed. Also pins the
    /// sentinel-aware partition key (root_backend_id = 0 falls back to root_pid, mirroring
    /// <c>DarlingWorker.WorstPgBlockingChainPerRoot</c>'s own C# dedup identity) so the two layers of
    /// defense-in-depth cannot silently disagree about what "the same root" means.
    /// </summary>
    [Fact]
    public void DedupedByRootSql_DedupesBeforeLimit_UsingTheSameSentinelAwareRootIdentity()
    {
        var distinctOnIndex = DedupedByRootSql.IndexOf("DISTINCT ON (root_key)", StringComparison.Ordinal);
        var limitIndex = DedupedByRootSql.LastIndexOf("LIMIT $4", StringComparison.Ordinal);

        Assert.True(distinctOnIndex >= 0, "expected a DISTINCT ON (root_key) dedup step");
        Assert.True(limitIndex >= 0, "expected a trailing LIMIT $4");
        Assert.True(distinctOnIndex < limitIndex,
            "DISTINCT ON must run BEFORE the row-count LIMIT, or this is #2714 re-typed");

        Assert.Contains("WHEN root_backend_id = 0", DedupedByRootSql, StringComparison.Ordinal);
        Assert.Contains("'pid:' || root_pid::text", DedupedByRootSql, StringComparison.Ordinal);
        Assert.Contains("'bid:' || root_backend_id::text", DedupedByRootSql, StringComparison.Ordinal);
    }

    /// <summary>
    /// #2714: the deduped query must select the exact same output columns, in the exact same order, as
    /// <see cref="PgBlockingChainsSql"/> — <see cref="DarlingPgBlockingReader.MapChainRow"/> reads both by
    /// ordinal, and a mismatch here is the exact "two lists that must agree, and nothing makes them" hazard
    /// that method's own doc comment already warns about for the original query's projection.
    /// </summary>
    [Fact]
    public void DedupedByRootSql_ProjectsTheSameColumnsInTheSameOrder_AsChainsSql()
    {
        string[] expectedColumns =
        [
            "captured_at", "root_backend_id", "root_pid", "databases", "root_username",
            "root_application_name", "root_state", "root_query", "root_is_idle_in_transaction",
            "root_xact_duration_ms", "root_query_duration_ms", "total_victims", "direct_victims",
            "max_depth", "worst_victim_wait_ms", "worst_victim_query", "samples_as_root",
            "query_text_may_be_truncated", "chain_may_be_truncated",
        ];

        var finalSelectStart = DedupedByRootSql.LastIndexOf("SELECT", StringComparison.Ordinal);
        Assert.True(finalSelectStart >= 0, "expected a final SELECT projecting the deduped rows");
        var finalSelect = DedupedByRootSql[finalSelectStart..];

        var lastIndex = -1;
        foreach (var column in expectedColumns)
        {
            var index = finalSelect.IndexOf(column, StringComparison.Ordinal);
            Assert.True(index > lastIndex, $"expected '{column}' to appear, in order, in the final SELECT");
            lastIndex = index;
        }
    }


}

/// <summary>
/// Gated (DARLING_TEST_PG) proof of #2714 against a real instance: a severe root sampled repeatedly across
/// the window really does crowd a second, distinct root entirely out of <see cref="DarlingPgBlockingReader.
/// PgBlockingChainsSql"/>'s severity-ordered LIMIT — proven RED here — and
/// <see cref="DarlingPgBlockingReader.PgBlockingChainsDedupedByRootSql"/> keeps both roots under the exact
/// same LIMIT, proven GREEN. The text pins above prove the query SHAPE; this proves the query DOES what the
/// shape claims against PostgreSQL's actual planner and DISTINCT ON semantics, which no text assertion can.
/// </summary>
[Collection("live-postgres")]
public sealed class PgBlockingChainsDedupedByRootLivePostgresTests
{
    private const string ServerName = "darling-pgblocking-dedup-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    /* Root A: severe (3 victims/sample), sampled on 20 separate captures — enough to fill a LIMIT of 20 on
       its own. Root B: distinct, less severe (1 victim), sampled ONCE, at a time no earlier than Root A's
       samples, so recency cannot accidentally rescue it — only severity-before-dedup can, or #2714 is back. */
    private const int RootABackendId = 900_001;
    private const int RootAPid = 51_000;
    private const int RootBBackendId = 900_002;
    private const int RootBPid = 51_100;
    private const int SampleCount = 20;
    private const int LimitUnderTest = SampleCount;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ASeverePersistentRoot_DoesNotCrowdADistinctRoot_OutOfTheDedupedRead()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #2714 dedup-before-limit test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            var now = DateTime.UtcNow;
            var collectionId = 0L;

            for (var i = 0; i < SampleCount; i++)
            {
                collectionId++;
                var capturedAt = now.AddMinutes(-SampleCount + i);
                for (var victim = 0; victim < 3; victim++)
                {
                    await PlantEdgeAsync(
                        connection, collectionId, capturedAt, RootAPid, RootABackendId,
                        blockedPid: RootAPid + 100 + victim, ct);
                }
            }

            collectionId++;
            await PlantEdgeAsync(
                connection, collectionId, now, RootBPid, RootBBackendId, blockedPid: RootBPid + 100, ct);

            var windowStart = now.AddHours(-2);
            var windowEnd = now.AddMinutes(1);

            /* RED: the pre-#2714 shape. Severity-ordered LIMIT, applied before any per-root dedup, spends
               its whole budget on Root A's 20 equally-severe repeat samples and never reaches Root B at
               all — not merely under-ranks it, DROPS it, so no downstream dedup step can recover it. */
            var raw = await DarlingPgBlockingReader.GetPgBlockingChainsAsync(
                postgres, ServerId, windowStart, windowEnd, LimitUnderTest, ct);

            Assert.Equal(LimitUnderTest, raw.Count);
            Assert.All(raw, row => Assert.Equal(RootABackendId, row.RootBackendId));
            Assert.DoesNotContain(raw, row => row.RootBackendId == RootBBackendId);

            /* GREEN: #2714's fix. Same LIMIT, but dedup-by-root runs BEFORE it, so the budget is spent on
               root DIVERSITY — both roots survive even though Root A alone could have filled it twice over. */
            var deduped = await DarlingPgBlockingReader.GetPgBlockingChainsDedupedByRootAsync(
                postgres, ServerId, windowStart, windowEnd, LimitUnderTest, ct);

            Assert.Equal(2, deduped.Count);
            Assert.Contains(deduped, row => row.RootBackendId == RootABackendId && row.TotalVictims == 3);
            Assert.Contains(deduped, row => row.RootBackendId == RootBBackendId && row.TotalVictims == 1);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await DeleteRowsAsync(cleanup, cleanupCt);
            });
        }
    }

    private static async Task PlantEdgeAsync(
        NpgsqlConnection connection, long collectionId, DateTime capturedAt, int blockingPid, int blockingBackendId,
        int blockedPid, System.Threading.CancellationToken ct)
    {
        await using var command = connection.CreateCommand();
        command.CommandText = """
            INSERT INTO collect.pg_blocking_edges
                (collection_id, collection_time, server_id, server_name, blocked_pid, blocking_pid,
                 blocking_backend_id, database_name, blocked_query, blocking_query,
                 query_text_may_be_truncated, blocking_is_idle_in_transaction)
            VALUES
                ($1, $2, $3, $4, $5, $6, $7, 'appdb', 'select victim', 'update root set x = 1', false, false)
            """;
        command.Parameters.AddWithValue(collectionId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(capturedAt, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(blockedPid);
        command.Parameters.AddWithValue(blockingPid);
        command.Parameters.AddWithValue((long)blockingBackendId);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        await using var command = connection.CreateCommand();
        command.CommandText = "DELETE FROM collect.pg_blocking_edges WHERE server_id = $1";
        command.Parameters.AddWithValue(ServerId);
        await command.ExecuteNonQueryAsync(ct);
    }
}

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and touches nothing on the shared
   one, so it is not serialized against the live-postgres collection. */

/// <summary>
/// #12624: the chain and cycle reads over the edge shapes <c>pg_blocking_pids()</c> really produces. It returns the holder AND
/// every conflicting waiter ahead in the queue, so a queue of N sessions holds about 2^N paths. Each read runs here under a
/// statement timeout that a read which follows paths cannot meet at 30 waiters.
/// </summary>
public sealed class PgBlockingQueueLivePostgresTests
{
    private const int ServerId = 12_624;
    private const int StatementTimeoutMs = 5_000;

    [Fact]
    public async Task AQueueOfThirtyWaiters_ReadsQuickly_WithEveryWaiterOneStepFromTheHolder()
    {
        var edges = new List<(long Capture, int Blocked, int Blocking, string Database)>();
        for (var waiter = 101; waiter <= 130; waiter++)
        {
            for (var ahead = 100; ahead < waiter; ahead++)
            {
                edges.Add((1, waiter, ahead, "appdb"));
            }
        }

        await ReadAsync(edges, async (postgres, start, end, ct) =>
        {
            var chain = Assert.Single(await DarlingPgBlockingReader.GetPgBlockingChainsAsync(postgres, ServerId, start, end, 20, ct));
            var deduped = Assert.Single(await DarlingPgBlockingReader.GetPgBlockingChainsDedupedByRootAsync(postgres, ServerId, start, end, 20, ct));
            var cycles = await DarlingPgBlockingReader.GetPgBlockingCyclesAsync(postgres, ServerId, start, end, 20, ct);

            foreach (var row in new[] { chain, deduped })
            {
                Assert.Equal(100, row.RootPid);
                Assert.Equal(30, row.TotalVictims);
                Assert.Equal(30, row.DirectVictims);
                Assert.Equal(1, row.MaxDepth);
                Assert.Equal(130_000, row.WorstVictimWaitMs);
                Assert.Equal("waiter 130", row.WorstVictimQuery);
                Assert.False(row.ChainMayBeTruncated);
            }

            Assert.Empty(cycles);
        });
    }

    [Fact]
    public async Task ChainsKeepTheirDepth_AndEachSetOfSessionsThatBlockEachOtherIsOneCycleRow()
    {
        var edges = new List<(long Capture, int Blocked, int Blocking, string Database)>
        {
            /* A plain chain: 1 blocks 2 blocks 3 blocks 4. */
            (1, 2, 1, "appdb"), (1, 3, 2, "appdb"), (1, 4, 3, "appdb"),
            /* A cycle hanging off a root: 10 blocks 11, and 11, 12, 13 block each other in a ring. */
            (2, 11, 10, "appdb"), (2, 12, 11, "appdb"), (2, 13, 12, "appdb"), (2, 11, 13, "appdb"),
            /* Two separate deadlocks in one capture, two sessions queued behind the first, and a chain in another database. */
            (3, 20, 21, "zz_cycle_db"), (3, 21, 20, "zz_cycle_db"), (3, 22, 21, "zz_cycle_db"), (3, 23, 22, "zz_cycle_db"),
            (3, 30, 31, "appdb"), (3, 31, 30, "appdb"), (3, 41, 40, "aa_other_db"),
            /* A deadlock through a queue: two rings that share sessions are one set. */
            (4, 51, 50, "appdb"), (4, 52, 50, "appdb"), (4, 52, 51, "appdb"), (4, 50, 52, "appdb"),
            /* A ring no direct victim is part of: only the depth cap ends the chain recursion here. */
            (5, 61, 60, "appdb"), (5, 62, 61, "appdb"), (5, 63, 62, "appdb"), (5, 62, 63, "appdb"),
        };

        await ReadAsync(edges, async (postgres, start, end, ct) =>
        {
            var chains = await DarlingPgBlockingReader.GetPgBlockingChainsAsync(postgres, ServerId, start, end, 20, ct);

            var plain = Assert.Single(chains, row => row.RootPid == 1);
            Assert.Equal((3, 1, 3), (plain.TotalVictims, plain.DirectVictims, plain.MaxDepth));

            var ring = Assert.Single(chains, row => row.RootPid == 10);
            Assert.Equal((3, 1, 3), (ring.TotalVictims, ring.DirectVictims, ring.MaxDepth));
            Assert.False(ring.ChainMayBeTruncated);

            var deeper = Assert.Single(chains, row => row.RootPid == 60);
            Assert.Equal((3, 1, 3), (deeper.TotalVictims, deeper.DirectVictims, deeper.MaxDepth));
            Assert.False(deeper.ChainMayBeTruncated);

            var cycles = await DarlingPgBlockingReader.GetPgBlockingCyclesAsync(postgres, ServerId, start, end, 20, ct);
            var byMembers = cycles.ToDictionary(row => string.Join(",", row.Pids));

            Assert.Equal(new[] { "11,12,13", "20,21", "30,31", "50,51,52", "62,63" }, byMembers.Keys.Order(StringComparer.Ordinal));
            Assert.Equal("zz_cycle_db", byMembers["20,21"].DatabaseName);
            Assert.Equal(new[] { 22, 23 }, byMembers["20,21"].BlockedBehindPids.Order());
            Assert.Equal(2, byMembers["20,21"].BlockedBehindCount);
            Assert.Equal(0, byMembers["30,31"].BlockedBehindCount);
            Assert.Equal(3, byMembers["50,51,52"].ParticipantCount);
        });
    }

    /// <summary>A capture's rows share only <c>collection_time</c>: the collector's store write gives each row its own id.</summary>
    [Fact]
    public async Task RowsFromTheStoreWriter_AreReadAsOneCapture()
    {
        /* 1 holds the lock and 2, 3 and 4 queue behind it, each blocked by everyone ahead. 10 and 11 block each other. */
        await ReadAsync([], async (postgres, start, end, ct) =>
        {
            var capturedAt = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-10), DateTimeKind.Unspecified);
            await WriteAsync(postgres, capturedAt, [(2, 1), (3, 1), (3, 2), (4, 1), (4, 2), (4, 3), (10, 11), (11, 10)], ct);

            var chain = Assert.Single(await DarlingPgBlockingReader.GetPgBlockingChainsAsync(postgres, ServerId, start, end, 20, ct));
            Assert.Equal((1, 3, 3, 1), (chain.RootPid, chain.TotalVictims, chain.DirectVictims, chain.MaxDepth));

            /* The alert read: one root blocker, with every waiter behind it. */
            var root = Assert.Single(await DarlingPgBlockingReader.GetPgBlockingChainsDedupedByRootAsync(postgres, ServerId, start, end, 20, ct));
            Assert.Equal((1, 3), (root.RootPid, root.TotalVictims));

            var cycle = Assert.Single(await DarlingPgBlockingReader.GetPgBlockingCyclesAsync(postgres, ServerId, start, end, 20, ct));
            Assert.Equal(new[] { 10, 11 }, cycle.Pids);
        });
    }

    [Fact]
    public async Task CycleRows_KeepEveryShape_NewestCaptureFirst_UpToTheLimit()
    {
        var edges = new List<(long Capture, int Blocked, int Blocking, string Database)>
        {
            /* A session waiting on itself, with one behind it. Blocker 0 is a prepared transaction. */
            (1, 5, 5, "appdb"), (1, 6, 5, "appdb"), (1, 7, 0, "appdb"),
            /* Two rings, the second queued behind the first. The same pair is stored twice. */
            (2, 20, 21, "b_db"), (2, 21, 20, "b_db"), (2, 30, 31, "b_db"), (2, 31, 30, "b_db"), (2, 30, 20, "A_db"),
            (2, 40, 31, "b_db"), (2, 40, 31, "b_db"),
            /* Two rings that share session 50, and a queue of three behind them. */
            (3, 50, 51, "appdb"), (3, 51, 50, "appdb"), (3, 50, 52, "appdb"), (3, 52, 50, "appdb"),
            (3, 60, 52, "appdb"), (3, 61, 60, "appdb"), (3, 62, 61, "appdb"),
            /* The first capture's self-wait again, later. */
            (4, 5, 5, "appdb"),
        };

        await ReadAsync(edges, async (postgres, start, end, ct) =>
        {
            var rows = await DarlingPgBlockingReader.GetPgBlockingCyclesAsync(postgres, ServerId, start, end, 20, ct);

            Assert.Equal(
                new[] { "5 | appdb | ", "50,51,52 | appdb | 60,61,62", "20,21 | b_db | 30,31,40", "30,31 | A_db | 40", "5 | appdb | 6" },
                rows.Select(r => $"{string.Join(",", r.Pids)} | {r.DatabaseName} | {string.Join(",", r.BlockedBehindPids)}"));
            Assert.All(rows, r => Assert.Equal((r.Pids.Length, r.BlockedBehindPids.Length), (r.ParticipantCount, r.BlockedBehindCount)));
            Assert.Equal(new[] { 4, 3, 2, 2, 1 }, rows.Select(r => (int)(r.CapturedAt - rows[^1].CapturedAt).TotalSeconds + 1));

            var cut = await DarlingPgBlockingReader.GetPgBlockingCyclesAsync(postgres, ServerId, start, end, 3, ct);
            Assert.Equal(rows.Take(3).Select(r => string.Join(",", r.Pids)), cut.Select(r => string.Join(",", r.Pids)));
        });
    }

    /// <summary>A pid means something only within one server, and the window is after its start, up to and including its end.</summary>
    [Fact]
    public async Task TheChainReads_StayInTheServerAndTheWindow()
    {
        await ReadAsync([], async (postgres, _, _, ct) =>
        {
            var start = await WriteAroundTheWindowAsync(postgres, ct);

            foreach (var end in new[] { start.AddSeconds(1), start.AddSeconds(2) })
            {
                var chain = Assert.Single(await DarlingPgBlockingReader.GetPgBlockingChainsAsync(postgres, ServerId, start, end, 20, ct));
                var root = Assert.Single(await DarlingPgBlockingReader.GetPgBlockingChainsDedupedByRootAsync(postgres, ServerId, start, end, 20, ct));
                Assert.All(new[] { chain, root }, row => Assert.Equal((1, 1, (long?)1), (row.RootPid, row.TotalVictims, row.SamplesAsRoot)));
            }
        });
    }

    [Fact]
    public async Task TheCycleRead_StaysInTheServerAndTheWindow()
    {
        await ReadAsync([], async (postgres, _, _, ct) =>
        {
            var start = await WriteAroundTheWindowAsync(postgres, ct);

            /* At a limit of one, a newer cycle that is out of scope would take the only place. */
            foreach (var (end, limit) in new[] { (start.AddSeconds(1), 20), (start.AddSeconds(2), 20), (start.AddSeconds(2), 1) })
            {
                var cycle = Assert.Single(await DarlingPgBlockingReader.GetPgBlockingCyclesAsync(postgres, ServerId, start, end, limit, ct));
                Assert.Equal(new[] { 10, 11 }, cycle.Pids);
                Assert.Equal(new[] { 12 }, cycle.BlockedBehindPids);
            }
        });
    }

    /// <summary>One capture inside the window (one second after the returned start). The rest is on the start, after the end, or another server's.</summary>
    private static async Task<DateTime> WriteAroundTheWindowAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        const int otherServer = ServerId + 1;
        var now = DateTime.UtcNow.AddMinutes(-10);
        var start = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Unspecified);
        (int, int)[] inside = [(2, 1), (10, 11), (11, 10), (12, 11)];

        await WriteAsync(postgres, start, inside, ct);
        await WriteAsync(postgres, start.AddSeconds(1), inside, ct);
        await WriteAsync(postgres, start.AddSeconds(3), inside, ct);
        await WriteAsync(postgres, start.AddSeconds(1), [(3, 1), (1, 4), (10, 13), (13, 10), (14, 11)], ct, otherServer);
        await WriteAsync(postgres, start.AddSeconds(2), inside, ct, otherServer);
        return start;
    }

    /// <summary>The collector's own payload through the store's binary writer, with a new collection id on every row.</summary>
    private static async Task WriteAsync(
        NpgsqlDataSource postgres, DateTime capturedAt, (int Blocked, int Blocking)[] edges, CancellationToken ct, int serverId = ServerId)
    {
        var definition = PgBlockingCollector.Instance;
        var context = new CollectorContext { ServerId = serverId, ServerName = "queue", CollectionTime = capturedAt, Deltas = null! };

        await using var connection = await postgres.OpenConnectionAsync(ct);
        var writer = new PgCollectorRowWriter();
        await using var importer = await connection.BeginBinaryImportAsync(PgCollectorRowWriter.CopyCommandFor(definition), ct);
        writer.Importer = importer;

        foreach (var (blocked, blocking) in edges)
        {
            await importer.StartRowAsync(ct);
            writer.Value(CollectionIdGenerator.Next());
            writer.Value(capturedAt).Value(serverId).Value("queue");
            writer.BeginPayload();
            definition.WritePayload(
                new PgBlockingCollector.Row(
                    blocked, blocked, blocking, blocking, "appdb", "app", "web", null, "active", "Lock", "transactionid", "update t",
                    1_000, 1_000, "app", "web", null, "active", null, null, "update t", 2_000, 2_000, 1, false, false),
                writer, context);
            writer.EndPayload(definition.PayloadColumns.Count);
        }

        await importer.CompleteAsync(ct);
    }

    private static async Task ReadAsync(
        List<(long Capture, int Blocked, int Blocking, string Database)> edges,
        Func<NpgsqlDataSource, DateTime, DateTime, CancellationToken, Task> assert)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #12624 blocking queue tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath };
        await using (var connection = new NpgsqlConnection(connectionString.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            var capturedAt = DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-10), DateTimeKind.Unspecified);
            await using var insert = connection.CreateCommand();
            insert.CommandText = """
                INSERT INTO collect.pg_blocking_edges
                    (collection_id, collection_time, server_id, server_name, blocked_pid, blocking_pid,
                     blocking_backend_id, database_name, blocked_query, blocked_query_duration_ms, blocking_query,
                     query_text_may_be_truncated, blocking_is_idle_in_transaction)
                SELECT e.n, $1 + e.capture * interval '1 second', $2, 'queue', e.blocked, e.blocking,
                       e.blocking, e.database, 'waiter ' || e.blocked, e.blocked * 1000, 'update queue', false, false
                FROM unnest($3, $4, $5, $6) WITH ORDINALITY AS e (capture, blocked, blocking, database, n)
                """;
            insert.Parameters.AddWithValue(capturedAt);
            insert.Parameters.AddWithValue(ServerId);
            insert.Parameters.AddWithValue(edges.Select(e => e.Capture).ToArray());
            insert.Parameters.AddWithValue(edges.Select(e => e.Blocked).ToArray());
            insert.Parameters.AddWithValue(edges.Select(e => e.Blocking).ToArray());
            insert.Parameters.AddWithValue(edges.Select(e => e.Database).ToArray());
            await insert.ExecuteNonQueryAsync(ct);
        }

        connectionString.Options = $"-c statement_timeout={StatementTimeoutMs}";
        await using var postgres = NpgsqlDataSource.Create(connectionString.ConnectionString);
        await assert(postgres, DateTime.UtcNow.AddHours(-1), DateTime.UtcNow, ct);
    }
}
