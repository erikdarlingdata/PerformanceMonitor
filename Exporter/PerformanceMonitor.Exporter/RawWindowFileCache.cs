namespace PerformanceMonitor.Exporter;

/// <summary>
/// The shared part of the run-scoped window caches: builds one raw-window DuckDB temp file at most once, on the first call,
/// and deletes it once in <see cref="Dispose"/>. Each derived class says which window the file holds.
/// </summary>
public abstract class RawWindowFileCache : IDisposable
{
    private readonly Func<CancellationToken, Task<string>> _buildRawWindow;
    private string? _tempDbPath;

    /// <summary>How many times the underlying raw-window build actually ran. Test-visible; production code never reads it.</summary>
    public int BuildCount { get; private set; }

    protected RawWindowFileCache(Func<CancellationToken, Task<string>> buildRawWindow)
    {
        _buildRawWindow = buildRawWindow;
    }

    /// <summary>
    /// Returns the cached raw-window temp file path, building it on the first call. Every
    /// later call in the same run returns the same path without touching the store again.
    /// </summary>
    public Task<string> GetOrBuildAsync(CancellationToken ct) => GetOrBuildAsync(null, ct);

    /// <summary>
    /// Same as <see cref="GetOrBuildAsync(CancellationToken)"/>, and when THIS call runs the build, adds its wall time to
    /// <paramref name="timings"/> (<c>window_cache_build_ms</c>). A call that finds the window already built adds nothing.
    /// </summary>
    public async Task<string> GetOrBuildAsync(ExportTimings? timings, CancellationToken ct)
    {
        if (_tempDbPath is not null)
        {
            return _tempDbPath;
        }

        var start = System.Diagnostics.Stopwatch.GetTimestamp();
        _tempDbPath = await _buildRawWindow(ct).ConfigureAwait(false);
        BuildCount++;
        timings?.AddWindowCacheBuild(System.Diagnostics.Stopwatch.GetTimestamp() - start);
        return _tempDbPath;
    }

    /// <summary>Deletes the temp file if it was ever built. Safe to call whether or not any consumer used the cache.</summary>
    public void Dispose()
    {
        if (_tempDbPath is not null)
        {
            DuckDbSession.DeleteTempDatabase(_tempDbPath);
            _tempDbPath = null;
        }
    }
}
