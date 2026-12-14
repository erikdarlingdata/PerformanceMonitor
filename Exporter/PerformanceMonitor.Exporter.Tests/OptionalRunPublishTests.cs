using PerformanceMonitor.Exporter.Tests.Upload;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// The optional run's `pg_statement_text` keys are recorded only after the optional manifest is published. A failed
/// upload leaves them unknown, so the next run fetches that text again instead of skipping it as already exported.
/// </summary>
public sealed class OptionalRunPublishTests : IDisposable
{
    private static readonly (string? ServerName, long QueryId)[] Keys = [("srv1", 101L), ("srv1", 102L)];
    private readonly string _root = UploadTestSupport.TempDir();

    private string OutDir => Path.Combine(_root, "out");
    private string StateDir => Path.Combine(_root, "state");

    private ExportOptions Options(string? upload) => ExportOptions.Validate(
        "store_a", "2026-09-26T08:00:00Z", "2026-09-26T09:00:00Z", OutDir, null,
        "127.0.0.1", 5641, "darling", "darling", null, 600, false, false, new DateTime(2026, 9, 26, 12, 0, 0, DateTimeKind.Utc),
        upload: upload, stateDir: StateDir, alsoCsv: "pg_statement_stats,pg_statement_text");

    /// <summary>One pg_statement_text part on disk, its manifest entry, and two keys the run fetched for it.</summary>
    private OptionalRunResult Run()
    {
        var (manifest, _) = UploadTestSupport.WriteRun(OutDir, "store_a", "pg_statement_text");
        return new OptionalRunResult(manifest.Tables.ToList(), [], [], 0, Keys.ToList());
    }

    private HashSet<(string? ServerName, long QueryId)> Unknown()
    {
        using var store = StateStore.Open(StateDir);
        return store.FilterUnknownPgTextKeys("store_a", Keys);
    }

    [Fact]
    public async Task A_failed_optional_upload_records_no_pg_text_keys_so_the_next_run_still_sees_them_as_unknown()
    {
        var uploader = new FakeUploader { FailureFor = (_, _) => new IOException("destination refused"), Permanent = _ => true };

        await Assert.ThrowsAsync<IOException>(() => ExportRunner.PublishOptionalRunAsync(
            Options(Path.Combine(_root, "landing")), Run(), TextWriter.Null, CancellationToken.None, _ => uploader));

        Assert.Equal(Keys.ToHashSet(), Unknown());
    }

    [Fact]
    public async Task The_keys_are_recorded_after_the_last_upload_not_before_it()
    {
        var unknownDuringUploads = new List<int>();
        var uploader = new FakeUploader
        {
            FailureFor = (_, _) =>
            {
                unknownDuringUploads.Add(Unknown().Count);
                return null;
            },
        };

        await ExportRunner.PublishOptionalRunAsync(
            Options(Path.Combine(_root, "landing")), Run(), TextWriter.Null, CancellationToken.None, _ => uploader);

        // The part and then the manifest went up, and both times every key was still unknown.
        Assert.Equal(2, uploader.Keys.Count);
        Assert.Equal([Keys.Length, Keys.Length], unknownDuringUploads);
        Assert.Empty(Unknown());
    }

    [Fact]
    public async Task Without_an_upload_the_keys_are_recorded_once_the_manifest_is_written()
    {
        await ExportRunner.PublishOptionalRunAsync(Options(null), Run(), TextWriter.Null, CancellationToken.None);

        Assert.Empty(Unknown());
    }

    [Fact]
    public async Task A_run_with_no_new_keys_records_nothing()
    {
        var (manifest, _) = UploadTestSupport.WriteRun(OutDir, "store_a", "pg_statement_text");

        await ExportRunner.PublishOptionalRunAsync(Options(null), new OptionalRunResult(manifest.Tables.ToList(), [], []), TextWriter.Null, CancellationToken.None);

        Assert.Equal(Keys.ToHashSet(), Unknown());
    }

    private static readonly DateTime Day = new(2026, 9, 26, 0, 0, 0, DateTimeKind.Utc);
    private static readonly (string? ServerName, string QueryPlanHash)[] PlanKeys = [("srv1", "0xAAAA"), (null, "0xBBBB")];
    private static readonly (string PlanDigest, int FeatureVersion)[] FeatureDigests = [("d1", 1)];

    /// <summary>One part on disk, a daily-snapshot marker, and query_snapshots plan keys and digests the run produced.</summary>
    private OptionalRunResult RunWithSnapshotState()
    {
        var (manifest, _) = UploadTestSupport.WriteRun(OutDir, "store_a", "pg_statement_text");
        return new OptionalRunResult(manifest.Tables.ToList(), [], [])
        {
            DailySnapshots = [("index_object_stats", Day)],
            QuerySnapshotPlanKeys = [.. PlanKeys],
            QuerySnapshotFeatureDigests = [.. FeatureDigests],
        };
    }

    private (bool DayRecorded, int UnknownPlanKeys, int UnknownDigests) SnapshotState()
    {
        using var store = StateStore.Open(StateDir);
        return (
            store.HasDailySnapshot("store_a", "index_object_stats", Day),
            store.FilterUnknownPlanKeys("store_a", PlanKeys).Count,
            store.FilterUnknownFeatureDigests("store_a", FeatureDigests.Select(d => d.PlanDigest), 1).Count);
    }

    [Fact]
    public async Task A_failed_upload_records_no_daily_snapshot_marker_and_no_query_snapshots_keys()
    {
        var uploader = new FakeUploader { FailureFor = (_, _) => new IOException("destination refused"), Permanent = _ => true };

        await Assert.ThrowsAsync<IOException>(() => ExportRunner.PublishOptionalRunAsync(
            Options(Path.Combine(_root, "landing")), RunWithSnapshotState(), TextWriter.Null, CancellationToken.None, _ => uploader));

        Assert.Equal((false, PlanKeys.Length, FeatureDigests.Length), SnapshotState());
    }

    [Fact]
    public async Task A_successful_upload_records_the_daily_snapshot_marker_and_the_query_snapshots_keys()
    {
        var uploader = new FakeUploader();

        await ExportRunner.PublishOptionalRunAsync(
            Options(Path.Combine(_root, "landing")), RunWithSnapshotState(), TextWriter.Null, CancellationToken.None, _ => uploader);

        Assert.Equal((true, 0, 0), SnapshotState());
    }

    [Fact]
    public async Task The_optional_manifest_carries_the_store_schema_version()
    {
        var (manifest, _) = UploadTestSupport.WriteRun(OutDir, "store_a", "pg_statement_text");

        await ExportRunner.PublishOptionalRunAsync(
            Options(null), new OptionalRunResult(manifest.Tables.ToList(), [], []), TextWriter.Null, CancellationToken.None, darlingSchemaVersion: 312);

        var written = Directory.EnumerateFiles(OutDir, "*.json", SearchOption.AllDirectories)
            .Where(f => f.Contains("_manifests", StringComparison.Ordinal))
            .Select(f => System.Text.Json.JsonDocument.Parse(File.ReadAllText(f)))
            .Where(d => d.RootElement.TryGetProperty("darling_schema_version", out var v) && v.ValueKind == System.Text.Json.JsonValueKind.Number && v.GetInt32() == 312);
        Assert.NotEmpty(written);
    }

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch (IOException) { }
    }
}
