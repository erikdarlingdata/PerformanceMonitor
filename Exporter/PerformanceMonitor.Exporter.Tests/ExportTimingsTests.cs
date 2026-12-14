using System.Text.Json;
using PerformanceMonitor.Exporter;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

public class ExportTimingsTests
{
    private static ContentFetchPacer NoSleepPacer() =>
        new(sleep: (_, _) => Task.CompletedTask);

    [Fact]
    public async Task Pacer_TotalSleepMs_adds_up_every_sleep_without_changing_the_math()
    {
        var ticks = 0L;
        var slept = new List<int>();
        var pacer = new ContentFetchPacer(
            timestampNow: () => ticks,
            sleep: (ms, _) => { slept.Add(ms); return Task.CompletedTask; });

        Assert.Equal(0, pacer.TotalSleepMs);

        await pacer.RunAsync(() => { ticks += System.Diagnostics.Stopwatch.Frequency / 10; return Task.FromResult(1); }, CancellationToken.None); // 100 ms
        await pacer.RunAsync(() => Task.FromResult(1), CancellationToken.None); // instant call: the 50 ms floor

        Assert.Equal([100, 50], slept);
        Assert.Equal(150, pacer.TotalSleepMs);
    }

    [Fact]
    public async Task PacedContentFetch_counts_calls_rows_and_raw_bytes_and_paces_once_per_call()
    {
        var pacer = NoSleepPacer();
        var timings = new ExportTimings(pacer);
        var gz = new byte[] { 1, 2, 3, 4 };

        var result = await timings.PacedContentFetchAsync(pacer, () => Task.FromResult(new Dictionary<string, (string?, byte[]?)>
        {
            ["aa"] = ("héllo", null), // 6 UTF-8 bytes
            ["bb"] = (null, gz),      // 4 raw column bytes
        }), CancellationToken.None);
        await timings.PacedContentFetchAsync(pacer, () => Task.FromResult(new Dictionary<string, (string?, byte[]?)>()), CancellationToken.None);

        Assert.Equal(2, result.Count);
        var snap = timings.Snapshot(includeParse: false, includeWindowCache: false);
        Assert.Equal(2, snap.ContentFetchCalls);
        Assert.Equal(2, snap.ContentRowsFetched);
        Assert.Equal(10, snap.ContentBytesFetched);
        Assert.Equal(100, snap.PaceSleepMs); // two calls, 50 ms floor each
        Assert.Null(snap.ParseMs);
        Assert.Null(snap.WindowCacheBuildMs);
    }

    [Fact]
    public async Task StoreReadAsync_and_Parse_accumulate_separately()
    {
        var timings = new ExportTimings();
        await timings.StoreReadAsync(async () => { await Task.Delay(30); return 0; });
        timings.Parse(() => { Thread.Sleep(20); return 0; });

        var snap = timings.Snapshot(includeParse: true, includeWindowCache: true);
        Assert.True(snap.StoreReadMs >= 25, $"store_read_ms {snap.StoreReadMs}");
        Assert.True(snap.ParseMs >= 15, $"parse_ms {snap.ParseMs}");
        Assert.True(snap.ParseMs < snap.StoreReadMs + 20);
        Assert.Null(snap.PaceSleepMs); // no pacer given
        Assert.Equal(0, snap.WindowCacheBuildMs);
    }

    [Fact]
    public async Task ProcedurePlan_example_fetch_goes_through_the_pacer_once_per_digest()
    {
        var pacer = NoSleepPacer();
        var timings = new ExportTimings(pacer);
        var fetchCalls = 0;
        var digestA = new byte[] { 0xAA };
        var digestB = new byte[] { 0xBB };

        Task<Dictionary<string, (string?, byte[]?)>> Fetch(List<byte[]> digests)
        {
            fetchCalls++;
            var hex = DimensionContent.ToHexDigest(digests.Single());
            return Task.FromResult(new Dictionary<string, (string?, byte[]?)> { [hex] = ("<ShowPlanXML/>", null) });
        }

        var a = await ProcedurePlanExporter.FetchExampleContentAsync(timings, pacer, Fetch, digestA, CancellationToken.None);
        var b = await ProcedurePlanExporter.FetchExampleContentAsync(timings, pacer, Fetch, digestB, CancellationToken.None);

        Assert.Equal("<ShowPlanXML/>", a);
        Assert.Equal("<ShowPlanXML/>", b);
        Assert.Equal(2, fetchCalls);
        // One pacer sleep (the 50 ms floor) per fetch: the example fetch is paced.
        Assert.Equal(2 * ContentFetchPacer.MinSleepMs, pacer.TotalSleepMs);
        Assert.Equal(2, timings.Snapshot(includeParse: true, includeWindowCache: false).ContentFetchCalls);
    }

    [Fact]
    public async Task ProcedurePlan_example_fetch_returns_null_when_the_store_has_no_content()
    {
        var pacer = NoSleepPacer();
        var timings = new ExportTimings(pacer);

        var content = await ProcedurePlanExporter.FetchExampleContentAsync(
            timings, pacer, _ => Task.FromResult(new Dictionary<string, (string?, byte[]?)>()), [0x01], CancellationToken.None);

        Assert.Null(content);
        Assert.Equal(ContentFetchPacer.MinSleepMs, pacer.TotalSleepMs);
    }

    [Fact]
    public async Task WindowCaches_record_build_time_only_on_the_call_that_built()
    {
        var qs = new QueryStatsWindowCache(async _ => { await Task.Delay(40); return "qs.duckdb"; });
        var first = new ExportTimings();
        var second = new ExportTimings();

        await qs.GetOrBuildAsync(first, CancellationToken.None);
        await qs.GetOrBuildAsync(second, CancellationToken.None);

        Assert.Equal(1, qs.BuildCount);
        Assert.True(first.Snapshot(false, true).WindowCacheBuildMs >= 30);
        Assert.Equal(0, second.Snapshot(false, true).WindowCacheBuildMs);

        var raw = new QueryStoreRawWindowCache(async _ => { await Task.Delay(40); return "qsr.duckdb"; });
        var rawTimings = new ExportTimings();
        await raw.GetOrBuildAsync(rawTimings, CancellationToken.None);
        Assert.True(rawTimings.Snapshot(false, true).WindowCacheBuildMs >= 30);

        var proc = new ProcedureStatsWindowCache(async _ => { await Task.Delay(40); return "ps.duckdb"; });
        var procTimings = new ExportTimings();
        await proc.GetOrBuildAsync(procTimings, CancellationToken.None);
        await proc.GetOrBuildAsync(new ExportTimings(), CancellationToken.None);
        Assert.True(procTimings.Snapshot(false, true).WindowCacheBuildMs >= 30);
    }

    [Fact]
    public void Phases_accumulate_by_name_and_a_snapshot_without_phases_has_none()
    {
        var timings = new ExportTimings();
        Assert.Null(timings.Snapshot(includeParse: false, includeWindowCache: false).PhaseMs);

        var result = timings.Phase(ExportPhases.StateFilterMs, () => { Thread.Sleep(20); return 7; });
        timings.Phase(ExportPhases.StateFilterMs, () => { Thread.Sleep(20); return 0; });
        timings.AddPhase(ExportPhases.KeyMergeMs, System.Diagnostics.Stopwatch.Frequency); // exactly 1 s

        var phases = timings.Snapshot(includeParse: false, includeWindowCache: false).PhaseMs!;
        Assert.Equal(7, result);
        Assert.Equal(2, phases.Count);
        Assert.True(phases[ExportPhases.StateFilterMs] >= 30, phases[ExportPhases.StateFilterMs].ToString());
        Assert.Equal(1000, phases[ExportPhases.KeyMergeMs], 3);
    }

    [Fact]
    public async Task A_phase_is_timed_when_the_work_throws_and_an_async_phase_is_awaited()
    {
        var timings = new ExportTimings();
        Assert.Throws<InvalidOperationException>(() => timings.Phase<int>(ExportPhases.Sha256Ms, () => throw new InvalidOperationException()));
        await timings.PhaseAsync(ExportPhases.ContentResolveMs, async () => await Task.Delay(30));

        var phases = timings.PhaseSnapshot()!;
        Assert.True(phases.ContainsKey(ExportPhases.Sha256Ms));
        Assert.True(phases[ExportPhases.ContentResolveMs] >= 25, phases[ExportPhases.ContentResolveMs].ToString());
    }

    [Fact]
    public async Task ManifestWriter_writes_each_phase_under_its_own_snake_case_name_and_upload_ms()
    {
        var snap = new ExportTimingSnapshot(
            StoreReadMs: 1, StoreConnectMs: null, WindowCacheBuildMs: null, PaceSleepMs: null, ParseMs: null,
            ContentFetchCalls: null, ContentRowsFetched: null, ContentBytesFetched: null,
            PhaseMs: new Dictionary<string, double> { [ExportPhases.KeyMergeMs] = 12.5, [ExportPhases.RowAppendMs] = 3 });
        var entry = Entry(snap);
        entry.UploadMs = 42.25;

        var json = await WriteEntry(entry);

        Assert.Equal(12.5, json.GetProperty("key_merge_ms").GetDouble());
        Assert.Equal(3, json.GetProperty("row_append_ms").GetDouble());
        Assert.Equal(42.25, json.GetProperty("upload_ms").GetDouble());
        Assert.Equal(1, json.GetProperty("store_read_ms").GetDouble()); // the older fields are unchanged

        var plain = await WriteEntry(Entry(new ExportTimingSnapshot(1, null, null, null, null, null, null, null)));
        foreach (var key in new[] { "key_merge_ms", "state_filter_ms", "row_append_ms", "content_loop_ms", "sha256_ms", "upload_ms" })
        {
            Assert.False(plain.TryGetProperty(key, out _), key);
        }
    }

    [Fact]
    public async Task The_query_store_window_phases_are_written_on_the_query_store_stats_entry()
    {
        var report = new QueryStoreSourceReport { Mode = QueryStoreSourceMode.Wide };
        Assert.Null(report.ToStats().PhaseMs);
        report.AddPhase(QueryStoreSourcePhases.WideGateMs, 10);
        report.AddPhase(QueryStoreSourcePhases.WideGateMs, 5);
        report.AddPhase(QueryStoreSourcePhases.WideNameMs, 2);
        var withSource = new ManifestTableEntry
        {
            Table = "query_store_stats", OutputFile = "x", RowCount = 1, ByteSize = 1, Sha256 = "a", Columns = [],
            StoreQueryElapsedMs = 1, WriteElapsedMs = 1, MissingContentCount = 0, QueryStoreSource = report.ToStats(),
        };

        var json = await WriteEntry(withSource);

        Assert.Equal(15, json.GetProperty("wide_gate_ms").GetDouble());
        Assert.Equal(2, json.GetProperty("wide_name_ms").GetDouble());
        Assert.False(json.TryGetProperty("wide_validate_ms", out _));
    }

    [Fact]
    public void A_manifest_move_that_fails_twice_is_retried_and_then_succeeds()
    {
        var calls = 0;
        var log = new List<string>();

        var replaced = ExportRunner.ReplaceManifestFile(
            "m.tmp", "m.json", (_, _, _) => { if (++calls < 3) throw new IOException("in use"); }, log.Add, attempts: 3, delay: TimeSpan.Zero);

        Assert.True(replaced);
        Assert.Equal(3, calls);
        Assert.Empty(log);
    }

    [Fact]
    public void A_manifest_move_denied_access_is_retried_like_an_IO_error()
    {
        var calls = 0;
        var log = new List<string>();

        var replaced = ExportRunner.ReplaceManifestFile(
            "m.tmp", "m.json", (_, _, _) => { if (++calls < 2) throw new UnauthorizedAccessException("denied"); }, log.Add, attempts: 3, delay: TimeSpan.Zero);

        Assert.True(replaced);
        Assert.Equal(2, calls);
        Assert.Empty(log);
    }

    [Fact]
    public void A_manifest_move_that_keeps_failing_keeps_the_first_manifest_logs_one_line_and_does_not_throw()
    {
        var dir = Path.Combine(Path.GetTempPath(), "manifest-move-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        try
        {
            var manifest = Path.Combine(dir, "m.json");
            var temp = manifest + ".tmp";
            File.WriteAllText(manifest, "first");
            File.WriteAllText(temp, "second");
            var calls = 0;
            var log = new List<string>();

            var replaced = ExportRunner.ReplaceManifestFile(
                temp, manifest, (_, _, _) => { calls++; throw new IOException("in use"); }, log.Add, attempts: 3, delay: TimeSpan.Zero);

            Assert.False(replaced);
            Assert.Equal(3, calls);
            Assert.Equal("first", File.ReadAllText(manifest));
            Assert.False(File.Exists(temp));
            Assert.Single(log);
            Assert.Contains("without them", log[0]);
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public void A_manifest_move_that_works_the_first_time_is_called_once()
    {
        var dir = Path.Combine(Path.GetTempPath(), "manifest-move-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        try
        {
            var manifest = Path.Combine(dir, "m.json");
            var temp = manifest + ".tmp";
            File.WriteAllText(manifest, "first");
            File.WriteAllText(temp, "second");

            Assert.True(ExportRunner.ReplaceManifestFile(temp, manifest, File.Move, _ => Assert.Fail("logged"), attempts: 3, delay: TimeSpan.Zero));

            Assert.Equal("second", File.ReadAllText(manifest));
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    private static ManifestTableEntry Entry(ExportTimingSnapshot? timings) => new()
    {
        Table = "t", OutputFile = "t/x.parquet", RowCount = 1, ByteSize = 1, Sha256 = "ab", Columns = [],
        StoreQueryElapsedMs = 10, WriteElapsedMs = 1, MissingContentCount = 0, Timings = timings,
    };

    private static async Task<JsonElement> WriteEntry(ManifestTableEntry entry)
    {
        var manifest = new Manifest
        {
            Store = "s", FromUtc = DateTime.UnixEpoch, ToUtc = DateTime.UnixEpoch.AddHours(1),
            ExporterVersion = "t", DarlingSchemaVersion = null, Tables = [entry],
        };
        var path = Path.Combine(Path.GetTempPath(), $"manifest-timings-{Guid.NewGuid()}.json");
        try
        {
            await ManifestWriter.WriteAsync(manifest, path, CancellationToken.None);
            using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(path));
            return doc.RootElement.GetProperty("tables")[0].Clone();
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public async Task ManifestWriter_omits_timing_fields_when_none_were_measured()
    {
        var json = await WriteEntry(Entry(null));
        foreach (var key in new[] { "store_read_ms", "store_connect_ms", "window_cache_build_ms", "pace_sleep_ms", "parse_ms", "content_fetch_calls", "content_rows_fetched", "content_bytes_fetched" })
        {
            Assert.False(json.TryGetProperty(key, out _), key);
        }

        Assert.Equal(10, json.GetProperty("store_query_elapsed_ms").GetDouble()); // kept as is
    }

    [Fact]
    public async Task ManifestWriter_writes_the_measured_timing_fields_and_skips_null_ones()
    {
        var json = await WriteEntry(Entry(new ExportTimingSnapshot(
            StoreReadMs: 5.5, StoreConnectMs: 2.5, WindowCacheBuildMs: null, PaceSleepMs: 100, ParseMs: null,
            ContentFetchCalls: 3, ContentRowsFetched: 40, ContentBytesFetched: 999)));

        Assert.Equal(5.5, json.GetProperty("store_read_ms").GetDouble());
        Assert.Equal(2.5, json.GetProperty("store_connect_ms").GetDouble());
        Assert.Equal(100, json.GetProperty("pace_sleep_ms").GetDouble());
        Assert.Equal(3, json.GetProperty("content_fetch_calls").GetInt64());
        Assert.Equal(40, json.GetProperty("content_rows_fetched").GetInt64());
        Assert.Equal(999, json.GetProperty("content_bytes_fetched").GetInt64());
        Assert.False(json.TryGetProperty("window_cache_build_ms", out _));
        Assert.False(json.TryGetProperty("parse_ms", out _));
        Assert.Equal(10, json.GetProperty("store_query_elapsed_ms").GetDouble());
    }

    [Fact]
    public void CoreTableMetadata_WithMetadata_keeps_the_timing_fields()
    {
        var snap = new ExportTimingSnapshot(1, 2, 3, 4, 5, 6, 7, 8);
        var kept = CoreTableMetadata.WithMetadata(Entry(snap));
        Assert.Equal(snap, kept.Timings);
    }

    [Fact]
    public void The_preflight_line_names_every_step_with_its_time()
    {
        var line = ExportRunner.PreflightTimingLine(8123.4, 61.2, 12.6, 2400.5, 3);
        Assert.Equal("Pre-flight: process start to export 8123 ms, straggler guard 61 ms, schema version 13 ms, chunk guard 2400 ms (3 table(s))", line);
        Assert.Contains("process start to export unknown,", ExportRunner.PreflightTimingLine(null, 1, 2, 3, 0));
    }

    [Fact]
    public async Task The_state_open_phase_is_written_on_the_table_entry_when_measured()
    {
        var timings = new ExportTimings();
        using (var _ = timings.Phase(ExportPhases.StateOpenMs, () => new System.IO.MemoryStream())) { }
        var json = await WriteEntry(Entry(timings.Snapshot(includeParse: false, includeWindowCache: false)));
        Assert.True(json.TryGetProperty("state_open_ms", out var v) && v.GetDouble() >= 0);
    }
}
