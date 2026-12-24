using System.Security.Cryptography;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// `query_snapshots` checks its first-in-run plan keys and feature digests against the state store in batches, not one
/// call per key (the per-key calls cost tens of seconds of an export with a million-plus state keys). These tests prove the batch
/// path (1) calls the state store a bounded number of times and (2) decides exactly as the per-key check does, for every
/// combination of IgnoreState, pending core keys, pending core digests and state-known keys.
/// </summary>
public sealed class QuerySnapshotsBatchTests
{
    private const int FeatureVersion = 8;

    private sealed record Outcome(List<string> Written, List<string> Parsed, int KeyCalls, int DigestCalls);

    /// <summary><paramref name="bytes"/> is what the batcher counts: managed bytes of plan text, two a char.</summary>
    private static PlanCandidateBatcher.Candidate Cand(int i, string server = "srv1", int digest = -1, int bytes = 100) =>
        new(server, $"0x{i:X4}", new DateTime(2026, 10, 22, 11, 0, 0, DateTimeKind.Utc).AddMinutes(i),
            "d" + (digest < 0 ? i : digest), new string('p', Math.Max(1, bytes / 2)), Math.Max(1, bytes / 2));

    private static string Label(PlanCandidateBatcher.Candidate c) => $"{c.ServerName}|{c.QueryPlanHash}|{c.DigestHex}";

    /// <summary>The per-key check the exporter used before batching: one filter call per key, one per digest.</summary>
    private static Outcome PerKey(
        IReadOnlyList<PlanCandidateBatcher.Candidate> candidates, bool ignoreState,
        HashSet<(string?, string)> pendingKeys, HashSet<(string, int)> pendingDigests,
        HashSet<(string?, string)> stateKeys, HashSet<string> stateDigests)
    {
        var written = new List<string>();
        var parsed = new List<string>();
        var keyCalls = 0;
        var digestCalls = 0;
        foreach (var c in candidates)
        {
            var key = (c.ServerName, c.QueryPlanHash);
            keyCalls++;
            var keyIsKnown = stateKeys.Contains(key);
            if (!ignoreState && (keyIsKnown || pendingKeys.Contains(key)))
            {
                continue;
            }

            written.Add(Label(c));
            digestCalls++;
            var alreadyParsed = !ignoreState &&
                (pendingDigests.Contains((c.DigestHex, FeatureVersion)) || stateDigests.Contains(c.DigestHex));
            if (!alreadyParsed)
            {
                parsed.Add(Label(c));
            }
        }

        return new Outcome(written, parsed, keyCalls, digestCalls);
    }

    private static Outcome Batched(
        IReadOnlyList<PlanCandidateBatcher.Candidate> candidates, bool ignoreState,
        HashSet<(string?, string)> pendingKeys, HashSet<(string, int)> pendingDigests,
        HashSet<(string?, string)> stateKeys, HashSet<string> stateDigests, long flushBytes)
    {
        var written = new List<string>();
        var parsed = new List<string>();
        var keyCalls = 0;
        var digestCalls = 0;
        var batcher = new PlanCandidateBatcher(
            ignoreState, pendingKeys, pendingDigests, FeatureVersion,
            keys => { keyCalls++; return keys.Where(k => !stateKeys.Contains(k)).ToHashSet(); },
            digests => { digestCalls++; return digests.Where(d => !stateDigests.Contains(d)).ToHashSet(StringComparer.Ordinal); },
            c => written.Add(Label(c)),
            c => parsed.Add(Label(c)),
            flushBytes);
        foreach (var c in candidates)
        {
            batcher.Add(c);
        }

        batcher.Flush();
        return new Outcome(written, parsed, keyCalls, digestCalls);
    }

    /// <summary>
    /// 40 candidates: keys 0-9 known to the state, 10-14 pending from the core phase; digests of 20-24 pending and of
    /// 25-29 known to the state; keys 30-34 repeat the digest of 35 under a different server (a shared plan text).
    /// </summary>
    private static (List<PlanCandidateBatcher.Candidate> Candidates, HashSet<(string?, string)> PendingKeys,
        HashSet<(string, int)> PendingDigests, HashSet<(string?, string)> StateKeys, HashSet<string> StateDigests) Fixture()
    {
        var candidates = new List<PlanCandidateBatcher.Candidate>();
        for (var i = 0; i < 40; i++)
        {
            candidates.Add(i is >= 30 and <= 34 ? Cand(i, server: "srv2", digest: 35) : Cand(i));
        }

        var pendingKeys = Enumerable.Range(10, 5).Select(i => ((string?)"srv1", $"0x{i:X4}")).ToHashSet();
        var pendingDigests = Enumerable.Range(20, 5).Select(i => ("d" + i, FeatureVersion)).ToHashSet();
        var stateKeys = Enumerable.Range(0, 10).Select(i => ((string?)"srv1", $"0x{i:X4}")).ToHashSet();
        var stateDigests = Enumerable.Range(25, 5).Select(i => "d" + i).ToHashSet(StringComparer.Ordinal);
        return (candidates, pendingKeys, pendingDigests, stateKeys, stateDigests);
    }

    [Theory]
    [InlineData(false, 100, true)]
    [InlineData(false, 100, false)]
    [InlineData(false, 100_000, true)]
    [InlineData(false, 1, true)]
    [InlineData(true, 100, true)]
    [InlineData(true, 100_000, false)]
    [InlineData(true, 1, true)]
    public void Batching_decides_the_same_as_one_call_per_key(bool ignoreState, long flushBytes, bool withPending)
    {
        var (candidates, pendingKeys, pendingDigests, stateKeys, stateDigests) = Fixture();
        if (!withPending)
        {
            pendingKeys = [];
            pendingDigests = [];
        }

        var expected = PerKey(candidates, ignoreState, pendingKeys, pendingDigests, stateKeys, stateDigests);
        var actual = Batched(candidates, ignoreState, pendingKeys, pendingDigests, stateKeys, stateDigests, flushBytes);

        Assert.Equal(expected.Written, actual.Written);
        Assert.Equal(expected.Parsed, actual.Parsed);
        if (!ignoreState)
        {
            // The case every row of the fixture exercises: plans are written, some are skipped, and some are not parsed.
            Assert.NotEmpty(actual.Written);
            Assert.True(actual.Parsed.Count < actual.Written.Count);
        }
    }

    [Fact]
    public void A_shared_digest_under_two_keys_is_parsed_once_per_key_as_before()
    {
        var (candidates, _, _, _, _) = Fixture();
        var actual = Batched(candidates, false, [], [], [], [], 100_000);

        // Keys 30-34 (srv2) and key 35 (srv1) carry digest d35: six keys, six parses, as the per-key check did,
        // because nothing is recorded until the run's files are delivered.
        Assert.Equal(6, actual.Parsed.Count(l => l.EndsWith("|d35", StringComparison.Ordinal)));
    }

    [Fact]
    public void One_batch_calls_each_filter_once_and_a_size_cap_splits_it_into_bounded_batches()
    {
        var (candidates, _, _, _, _) = Fixture();

        var single = Batched(candidates, false, [], [], [], [], 1_000_000);
        Assert.Equal(1, single.KeyCalls);
        Assert.Equal(1, single.DigestCalls);

        // 40 candidates of 100 bytes with a 1,000-byte cap: a flush every 10 candidates, so 4 batches. The calls
        // follow the bytes held (ceil(total / cap)), not the number of keys.
        var capped = Batched(candidates, false, [], [], [], [], 1_000);
        Assert.Equal(4, capped.KeyCalls);
        Assert.Equal(4, capped.DigestCalls);
        Assert.Equal(single.Written, capped.Written);
        Assert.Equal(single.Parsed, capped.Parsed);
    }

    [Fact]
    public void Many_keys_make_a_handful_of_calls_not_one_per_key()
    {
        var candidates = Enumerable.Range(0, 5_000).Select(i => Cand(i, bytes: 58_000)).ToList();

        // 5,000 plans of 58 KB (290 MB) at the 32 MB default cap: 9 batches.
        var actual = Batched(candidates, false, [], [], [], [], PlanCandidateBatcher.DefaultFlushBytes);

        Assert.Equal(5_000, actual.Written.Count);
        Assert.Equal(9, actual.KeyCalls);
        Assert.Equal(9, actual.DigestCalls);
    }

    [Fact]
    public void Held_plan_text_never_exceeds_the_cap_plus_the_plan_that_crossed_it()
    {
        var held = 0L;
        var maxHeld = 0L;
        var batcher = new PlanCandidateBatcher(
            false, [], [], FeatureVersion,
            keys => { held = 0; return keys.ToHashSet(); },
            digests => digests.ToHashSet(StringComparer.Ordinal),
            _ => { },
            _ => { },
            flushBytes: 1_000);
        for (var i = 0; i < 500; i++)
        {
            held += 300;
            maxHeld = Math.Max(maxHeld, held);
            batcher.Add(Cand(i, bytes: 300));
        }

        Assert.True(maxHeld <= 1_000 + 300, $"held {maxHeld} bytes");
    }

    [Fact]
    public void A_pending_key_is_dropped_before_any_state_call()
    {
        var candidates = new List<PlanCandidateBatcher.Candidate> { Cand(1), Cand(2) };
        var keyCalls = 0;
        var batcher = new PlanCandidateBatcher(
            false, new HashSet<(string?, string)> { ("srv1", "0x0001"), ("srv1", "0x0002") }, [], FeatureVersion,
            keys => { keyCalls++; return keys.ToHashSet(); },
            digests => digests.ToHashSet(StringComparer.Ordinal),
            _ => Assert.Fail("a pending key was written"),
            _ => { },
            1_000_000);
        foreach (var c in candidates) { batcher.Add(c); }
        batcher.Flush();

        Assert.Equal(0, keyCalls);
    }

    // ---- end to end, against a throwaway PostgreSQL (Docker); with no Docker the test returns without asserting ----

    [Trait("Category", "Slow")]
    public sealed class StoreTests : IClassFixture<StoreTests.StoreFixture>
    {
        private static readonly string[] Columns = ["collection_time", "server_name", "session_id"];

        public sealed class StoreFixture : IDisposable
        {
            public GenericRawTableEquivalenceTests.GenericPgFixture Pg { get; } = new();

            public StoreFixture()
            {
                if (Pg.Builder is null) { return; }
                // 60 plans on srv1, each read twice (a repeated key), and plans 1-5 again on srv2 (the same text, so the
                // same digest under a different key).
                var plan = "format('<ShowPlanXML><StmtSimple QueryPlanHash=\"0x%s\" /></ShowPlanXML>', lpad(to_hex(g), 4, '0'))";
                var r = Pg.Psql(
                    "CREATE SCHEMA IF NOT EXISTS collect;" +
                    "CREATE SCHEMA timescaledb_information;" +
                    "CREATE VIEW timescaledb_information.chunks AS SELECT NULL::text AS chunk_name, NULL::boolean AS is_compressed, " +
                    "NULL::text AS hypertable_schema, NULL::text AS hypertable_name, NULL::timestamp AS range_start, NULL::timestamp AS range_end WHERE false;" +
                    "CREATE TABLE collect.query_snapshots (server_name text, collection_time timestamp, session_id int, query_plan text, live_query_plan text);" +
                    "INSERT INTO collect.query_snapshots SELECT 'srv1', '2026-10-22 11:00:00'::timestamp + (g * 10 + r) * interval '1 second', g, " +
                    plan + ", NULL FROM generate_series(1, 60) g, generate_series(1, 2) r;" +
                    "INSERT INTO collect.query_snapshots SELECT 'srv2', '2026-10-22 11:30:00'::timestamp + g * interval '1 second', g, " +
                    plan + ", NULL FROM generate_series(1, 5) g;");
                Assert.True(r.code == 0, r.output);
            }

            public void Dispose() => Pg.Dispose();
        }

        private readonly GenericRawTableEquivalenceTests.GenericPgFixture _pg;

        public StoreTests(StoreFixture store) => _pg = store.Pg;

        private static string Sha(string path) => Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(path)));

        private async Task<(QuerySnapshotsExportResult Result, QuerySnapshotsExporter.QuerySnapshotsBatchProbe Probe, string[] Hashes)> RunAsync(
            string root, string store, bool ignoreState, long? flushBytes)
        {
            var options = ExportOptions.Validate(
                store, "2026-10-22T11:00:00Z", "2026-10-22T12:00:00Z", Path.Combine(root, "out"), null,
                "127.0.0.1", 5641, "darling", "darling", null, 600, false, false,
                new DateTime(2026, 10, 22, 15, 0, 0, DateTimeKind.Utc),
                stateDir: Path.Combine(root, "state"), ignoreState: ignoreState, alsoCsv: "query_snapshots");
            var probe = new QuerySnapshotsExporter.QuerySnapshotsBatchProbe { FlushBytes = flushBytes };
            var result = await QuerySnapshotsExporter.ExportAsync(_pg.Builder!, options, Columns, CancellationToken.None, probe);
            var hashes = new[]
            {
                result.FactOutputPath, result.PlanOutputPath, result.FeaturesOutputPath, result.WarningsOutputPath, result.MissingIndexesOutputPath,
            }.Select(Sha).ToArray();
            return (result, probe, hashes);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task One_big_batch_and_many_small_batches_write_the_same_files_and_the_calls_follow_the_batches(bool ignoreState)
        {
            if (_pg.Builder is null) { return; }
            var root = Path.Combine(Path.GetTempPath(), "qs-batch-" + Guid.NewGuid().ToString("N"));
            try
            {
                // Keys 1-20 of srv1 are in the state already, with the digests of 1-10.
                if (!ignoreState)
                {
                    using var state = StateStore.Open(Path.Combine(root, "state"));
                    var known = Enumerable.Range(1, 20).Select(g => ((string?)"srv1", $"0x{g:X4}")).ToList();
                    var digests = Enumerable.Range(1, 10).Select(g =>
                        (DimensionContent.ToHexDigest(QuerySnapshotsExporter.DarlingDigest(
                            $"<ShowPlanXML><StmtSimple QueryPlanHash=\"0x{g:X4}\" /></ShowPlanXML>")), PlanFeatureExtractor.FeatureVersion)).ToList();
                    state.RecordExportedKeys("batch_store", known, [], digests);
                }

                var one = await RunAsync(root, "batch_store", ignoreState, null);
                var many = await RunAsync(root, "batch_store", ignoreState, 1_500); // 64 chars = 128 managed bytes a plan: a flush every 12 plans, so 6 batches

                Assert.Equal(one.Hashes, many.Hashes);
                Assert.Equal(one.Result.PlanRowCount, many.Result.PlanRowCount);
                Assert.Equal(one.Result.FeatureRowCount, many.Result.FeatureRowCount);
                Assert.Equal(one.Result.NewPlanKeys, many.Result.NewPlanKeys);
                Assert.Equal(one.Result.NewFeatureDigests, many.Result.NewFeatureDigests);
                Assert.Equal(120 + 5, one.Result.FactRowCount);

                if (ignoreState)
                {
                    Assert.Equal(65, one.Result.PlanRowCount); // 60 srv1 keys + 5 srv2 keys, none skipped
                    Assert.Equal(0, many.Probe.PlanKeyCalls);
                    Assert.Equal(0, many.Probe.DigestCalls);
                }
                else
                {
                    Assert.Equal(45, one.Result.PlanRowCount);          // 65 keys - 20 in the state
                    Assert.Equal(1, one.Probe.PlanKeyCalls);
                    Assert.Equal(1, one.Probe.DigestCalls);
                    Assert.InRange(many.Probe.PlanKeyCalls, 2, 8);      // bounded by the batches, far below the 65 keys
                    Assert.InRange(many.Probe.DigestCalls, 2, 8);
                }
            }
            finally
            {
                try { Directory.Delete(root, recursive: true); } catch (IOException) { }
            }
        }
    }
}
