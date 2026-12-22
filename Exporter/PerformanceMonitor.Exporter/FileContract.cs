namespace PerformanceMonitor.Exporter;

/// <summary>
/// The version of the file contract (Parquet layout, file names, manifest shape) a consumer reads.
/// <see cref="ManifestWriter"/> writes it first (<c>contract_version</c>). A manifest without it counts as version 1.
/// Adding a column, table or manifest field does NOT bump it. Removing, renaming or retyping a column, changing a column's
/// units or meaning, the key layout, file names or an existing manifest field's meaning does.
/// </summary>
public static class FileContract
{
    /// <summary>The current file-contract version. Bump it by the rules on <see cref="FileContract"/>.</summary>
    public const int Version = 1;
}
