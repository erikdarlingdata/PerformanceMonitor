namespace PerformanceMonitor.Exporter.Upload;

/// <summary>
/// Uploads a finished local export: every Parquet file first, the manifest last, so a manifest at the destination means
/// every file it lists is there. The first failed file stops the run before the manifest. Never logs a credential.
/// </summary>
public static class RunUpload
{
    /// <summary>
    /// Uploads every Parquet file named in the manifest, then the manifest. Throws on the first failure (after the retries
    /// in <see cref="UploadRetry"/>) and does not upload the manifest. <paramref name="retryDelay"/> is for tests.
    /// Each entry gets its wall time in <see cref="ManifestTableEntry.UploadMs"/>. <paramref name="beforeManifest"/> runs
    /// after the last file and before the manifest, so the caller can rewrite the manifest with those times.
    /// </summary>
    public static async Task UploadRunAsync(
        IUploader uploader, UploadLayout layout, ExportOptions options, Manifest manifest, string manifestPath, TextWriter output,
        CancellationToken ct, Func<int, TimeSpan>? retryDelay = null, Func<CancellationToken, Task>? beforeManifest = null)
    {
        foreach (var table in manifest.Tables)
        {
            var localPath = Path.Combine(options.OutDir, options.Store, table.OutputFile.Replace('/', Path.DirectorySeparatorChar));
            var key = layout.ParquetKey(options.Store, table.OutputFile);

            output.WriteLine($"Uploading {table.Table} -> {uploader.Describe(key)}");
            var start = System.Diagnostics.Stopwatch.GetTimestamp();
            await UploadRetry.WithRetryAsync(() => uploader.UploadFileAsync(localPath, key, ct), key, output, ct, uploader.IsPermanent, retryDelay).ConfigureAwait(false);
            table.UploadMs = System.Diagnostics.Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        }

        if (beforeManifest is not null)
        {
            await beforeManifest(ct).ConfigureAwait(false);
        }

        var manifestKey = layout.ManifestKey(options.Store, Path.GetFileName(manifestPath));

        output.WriteLine($"Uploading manifest -> {uploader.Describe(manifestKey)}");
        await UploadRetry.WithRetryAsync(() => uploader.UploadFileAsync(manifestPath, manifestKey, ct), manifestKey, output, ct, uploader.IsPermanent, retryDelay).ConfigureAwait(false);
    }
}
