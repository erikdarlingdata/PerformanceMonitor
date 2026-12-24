namespace PerformanceMonitor.Exporter.Upload;

/// <summary>The per-file retry policy.</summary>
public static class UploadRetry
{
    /// <summary>
    /// Attempts per file. TransferUtility does not retry a failed multipart part and aborts the whole upload, and a single
    /// bad part (checksum error) once failed an export that then succeeded elsewhere. Re-uploading is safe: it overwrites the
    /// same key and the manifest goes last.
    /// </summary>
    public const int MaxUploadAttempts = 3;

    /// <summary>The wait after a failed attempt: 10 s after the first, 30 s after the second.</summary>
    public static TimeSpan DefaultDelay(int failedAttempt) => TimeSpan.FromSeconds(failedAttempt == 1 ? 10 : 30);

    /// <summary>
    /// Runs <paramref name="upload"/> up to <see cref="MaxUploadAttempts"/> times, waiting between attempts.
    /// It does not retry on cancellation or on an exception <paramref name="isPermanent"/> accepts. The last failure is thrown.
    /// </summary>
    public static async Task WithRetryAsync(
        Func<Task> upload, string key, TextWriter output, CancellationToken ct, Func<Exception, bool> isPermanent, Func<int, TimeSpan>? delayForAttempt = null)
    {
        delayForAttempt ??= DefaultDelay;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await upload().ConfigureAwait(false);
                return;
            }
            catch (Exception ex) when (attempt < MaxUploadAttempts && !ct.IsCancellationRequested && !isPermanent(ex))
            {
                var delay = delayForAttempt(attempt);
                output.WriteLine($"  upload attempt {attempt} of {MaxUploadAttempts} for {key} failed ({ex.GetType().Name}: {ex.Message.Trim()}); retrying in {delay.TotalSeconds:F0}s");
                await Task.Delay(delay, ct).ConfigureAwait(false);
            }
        }
    }
}
