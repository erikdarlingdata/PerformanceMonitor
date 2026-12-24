namespace PerformanceMonitor.Exporter.Upload;

/// <summary>
/// Builds the keys an export uploads to. Keys are joined with '/' only, never <c>Path.Combine</c>, which on Windows
/// emits a backslash that S3 treats as a literal character in the key.
/// </summary>
/// <param name="Prefix">Leading key segment. May be empty (the segment is then omitted). A trailing '/' is stripped.</param>
/// <param name="HiveStoreFolder">When true the store folder is <c>store=&lt;store&gt;</c> instead of <c>&lt;store&gt;</c>.</param>
public sealed record UploadLayout(string Prefix, bool HiveStoreFolder = false)
{
    /// <summary>
    /// The key for one table's Parquet file: <c>&lt;prefix&gt;/&lt;store&gt;/&lt;relativePath&gt;</c>, where relativePath is
    /// the manifest's portable, always-forward-slash <c>OutputPaths.RelativeParquetPath</c> value.
    /// </summary>
    public string ParquetKey(string store, string relativeParquetPath) => Join(StoreSegment(store), relativeParquetPath);

    /// <summary>The key for a run manifest: <c>&lt;prefix&gt;/&lt;store&gt;/_manifests/&lt;fileName&gt;</c>.</summary>
    public string ManifestKey(string store, string manifestFileName) => Join(StoreSegment(store), "_manifests", manifestFileName);

    private string StoreSegment(string store) => HiveStoreFolder ? "store=" + store : store;

    private string Join(params string[] tail)
    {
        var trimmed = (Prefix ?? "").TrimEnd('/');
        var parts = new List<string>();
        if (trimmed.Length > 0)
        {
            parts.Add(trimmed);
        }
        parts.AddRange(tail);
        return string.Join('/', parts);
    }
}
