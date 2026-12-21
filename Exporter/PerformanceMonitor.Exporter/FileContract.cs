namespace PerformanceMonitor.Exporter;

/// <summary>
/// The version of the file contract (Parquet layout, file names, manifest shape) a consumer reads.
/// <see cref="ManifestWriter"/> writes it as the first key (<c>contract_version</c>) of every manifest. A manifest with
/// none counts as version 1.
/// Does NOT bump it: adding a column, table or manifest field.
/// Bumps it: removing, renaming or retyping a column, changing a column's units or meaning, the key layout or file
/// names, or what an existing manifest field means.
/// </summary>
public static class FileContract
{
    /// <summary>The current file-contract version. Bump it by the rules on <see cref="FileContract"/>.</summary>
    public const int Version = 1;
}
