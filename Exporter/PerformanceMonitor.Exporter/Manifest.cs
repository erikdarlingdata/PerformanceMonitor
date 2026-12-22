namespace PerformanceMonitor.Exporter;

/// <summary>One table's entry inside a run manifest.</summary>
public sealed class ManifestTableEntry
{
    public required string Table { get; init; }
    public required string OutputFile { get; init; }
    public required long RowCount { get; init; }
    public required long ByteSize { get; init; }
    public required string Sha256 { get; init; }
    public required List<ManifestColumn> Columns { get; init; }
    public required double StoreQueryElapsedMs { get; init; }
    public required double WriteElapsedMs { get; init; }

    /// <summary>
    /// The split of <see cref="StoreQueryElapsedMs"/> (store reads, connect, window-cache build, pacing, parsing, content).
    /// Null for a table that does not measure it, and each inner field is null when not measured.
    /// </summary>
    public ExportTimingSnapshot? Timings { get; init; }

    /// <summary>
    /// Wall time to upload this entry's file to the destination, set by <see cref="Upload.RunUpload"/> after the file
    /// is uploaded and before the manifest is uploaded. Null when the run does not upload, or the entry was not uploaded.
    /// </summary>
    public double? UploadMs { get; set; }

    /// <summary>
    /// Count of keys whose content (plan XML or query text) is NULL because the dimension row was purged or never written.
    /// Zero outside the two content dimension tables.
    /// </summary>
    public required long MissingContentCount { get; init; }

    /// <summary>
    /// Count of dimension keys (plan_shape / query_text) skipped because the local state store already recorded them for this
    /// source_store. Zero outside the two content dimension tables and under --ignore-state.
    /// </summary>
    public long KnownKeysSkipped { get; init; }

    /// <summary>
    /// `plan_shape` entry only, when the plan-fetch gate ran (not under --ignore-state or --plan-fetch-all): keys held back
    /// because accumulated executions are under 5 and accumulated CPU under 1 s. Their plan XML is fetched later if they cross.
    /// </summary>
    public long? BelowThresholdDeferred { get; init; }

    /// <summary>
    /// Set on the `plan_shape` entry only, and only when the plan-fetch gate ran: keys that qualified this run
    /// after being held back in an earlier hour (their plan_shape row arrives later than their first stats rows).
    /// </summary>
    public long? DeferredNowFetched { get; init; }

    /// <summary>Set on the `plan_features` entry only: distinct plan digests parsed by this run (not already known).</summary>
    public long? FeatureDigestsParsed { get; init; }

    /// <summary>Set on the `plan_features` entry only: distinct plan digests skipped because a prior run already parsed them at the same feature_version.</summary>
    public long? FeatureDigestsSkipped { get; init; }

    /// <summary>
    /// Set on the `procedure_plan` entry only: count of procedure_stats rows in the window with no plan digest
    /// and no inline XML, but a byte size recorded -- rows over Darling's plan-capture size cap.
    /// </summary>
    public long? OversizedPlanRows { get; init; }

    /// <summary>
    /// Set on the `procedure_plan` entry only, and only when procedure plan reuse ran in `shadow` or `on`. Null when
    /// the mode is off, so the entry keeps its old JSON shape.
    /// </summary>
    public ProcedurePlanReuseStats? ProcedurePlanReuse { get; init; }

    /// <summary>
    /// Set on the `query_store_stats` entry only, and only when `--query-store-source` is `wide` or `compare`. Null in
    /// raw mode, so the entry keeps its old JSON shape.
    /// </summary>
    public QueryStoreSourceStats? QueryStoreSource { get; init; }

    /// <summary>
    /// The column this table's rows are filtered and ordered by. Null only for a dimension table with no per-row time column.
    /// For a core table it equals <see cref="CoreTableMetadata.TimeColumn"/>, fixed by the file contract.
    /// </summary>
    public string? TimeColumn { get; init; }

    /// <summary>`window`, `snapshot` or `dimension`. Defaults to `window`; every exporter's entry is corrected to its
    /// real kind by <see cref="CoreTableMetadata.WithMetadata"/> or by the optional-table path before it lands in a
    /// manifest.</summary>
    public string Kind { get; init; } = "window";

    /// <summary>The dimension key columns for a `dimension`-kind table, in the loader's key order. Null for `window`/`snapshot` tables.</summary>
    public IReadOnlyList<string>? KeyColumns { get; init; }

    /// <summary>
    /// `query_snapshots` optional-manifest entry only: rows in the window whose `query_plan` text was present but whose
    /// `QueryPlanHash` could not be extracted (malformed XML).
    /// </summary>
    public long? UnparsedPlanRows { get; init; }

    /// <summary>
    /// Set on the `pg_statement_text` entry only: count of keys whose `server_name` did not resolve to a
    /// `collect.servers` row. These keys are dropped rather than failing the table. Null for every other table.
    /// </summary>
    public long? UnresolvedKeys { get; init; }

    /// <summary>
    /// `pg_statement_text` only: keys dropped this run by the fetch threshold (calls &gt;= 2 or total exec time
    /// &gt;= 100 ms). Null for every other table, and when the gate was off for the run.
    /// </summary>
    public long? BelowThresholdSkipped { get; init; }

    /// <summary>
    /// The <see cref="TablePolicy.Version"/> applied by <see cref="ColumnPolicies.For"/>. Null for core tables and optional
    /// tables without a policy. A loader may refuse a manifest missing it for job_history, config_alert_log, pg_log_events
    /// or analysis_findings.
    /// </summary>
    public int? PolicyVersion { get; init; }

    /// <summary>The grain this entry belongs to (e.g. `daily`, `change`, `hourly`). Null for tables that predate the grains split.</summary>
    public string? Grain { get; init; }

    /// <summary>The store-side source table this entry was read from, when it differs from <see cref="Table"/>. Null otherwise.</summary>
    public string? SourceTable { get; init; }

    /// <summary>The inclusive lower bound of the window actually read for this table. Null when the entry has no per-table window of its own.</summary>
    public DateTime? ReadFrom { get; init; }

    /// <summary>The exclusive upper bound of the window actually read for this table. Null when the entry has no per-table window of its own.</summary>
    public DateTime? ReadTo { get; init; }

    /// <summary>Count of servers missing from this daily entry's expected set. Null outside the daily grain.</summary>
    public long? DailyMissingServers { get; init; }

    /// <summary>The change-tracking key columns used to detect row changes for this table. Null outside the change grain.</summary>
    public IReadOnlyList<string>? ChangeKeyColumns { get; init; }

    /// <summary>True when this entry is a full-baseline change-grain export rather than an incremental delta. Null outside the change grain.</summary>
    public bool? ChangeBaseline { get; init; }

    /// <summary>Count of change-grain rows suppressed by dedup/collapse logic. Null outside the change grain.</summary>
    public long? ChangeRowsSuppressed { get; init; }

    /// <summary>The rollup version applied when this entry was produced by an hourly rollup. Null otherwise.</summary>
    public int? RollupVersion { get; init; }

    /// <summary>A fingerprint of this table's source schema at export time, used to detect drift. Null when not computed.</summary>
    public string? SchemaFingerprint { get; init; }
}

/// <summary>One column's name and DuckDB type, as recorded in the manifest for a table.</summary>
public sealed class ManifestColumn
{
    public required string Name { get; init; }
    public required string DuckDbType { get; init; }

    /// <summary>
    /// Reads a written Parquet file's columns back, in file order, for its manifest entry, so the list cannot drift
    /// from the file. An entry whose file was never written gets an empty list.
    /// </summary>
    public static List<ManifestColumn> OfParquetFile(string absolutePath)
    {
        var columns = new List<ManifestColumn>();
        if (!File.Exists(absolutePath))
        {
            return columns;
        }

        using var connection = new DuckDB.NET.Data.DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet('{absolutePath.Replace("'", "''")}'))";
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            columns.Add(new ManifestColumn { Name = reader.GetString(0), DuckDbType = reader.GetString(1) });
        }

        return columns;
    }
}

/// <summary>
/// The run manifest, written once per (store, window) after every requested table exported. A failed table means no
/// manifest: its existence is the downstream loader's success signal.
/// </summary>
public sealed class Manifest
{
    public required string Store { get; init; }
    public required DateTime FromUtc { get; init; }
    public required DateTime ToUtc { get; init; }
    public required string ExporterVersion { get; init; }
    public required int? DarlingSchemaVersion { get; init; }
    public required List<ManifestTableEntry> Tables { get; init; }

    /// <summary>
    /// The straggler guard's last count of open writing transactions that started before the window's collection cutoff.
    /// 0 when the first check found none or the run needed no check (dry-run). Never fails a run.
    /// </summary>
    public long StragglerWarning { get; init; }

    /// <summary>Total seconds the straggler guard spent waiting (0, 60, 120, ... up to 240; never more than 5 minutes).</summary>
    public double StragglerWaitSeconds { get; init; }

    /// <summary>
    /// The `--also`/`--tables` optional names skipped rather than exported: an unknown registry name, or a table absent on
    /// this store (`to_regclass(...) IS NULL`). Written on the SEPARATE optional manifest, because the core manifest can be
    /// uploaded before any optional table is attempted.
    /// </summary>
    public List<SkippedOptionalTable>? SkippedOptional { get; init; }

    /// <summary>
    /// Optional tables that were requested and attempted but failed. Recorded on the optional manifest, alongside the
    /// tables that succeeded. Null when no optional table failed.
    /// </summary>
    public List<FailedOptionalTable>? FailedOptional { get; init; }
}

/// <summary>One `--also`/`--tables` optional name the exporter declined to run.</summary>
public sealed class SkippedOptionalTable
{
    public required string Table { get; init; }

    /// <summary>`unknown` (not in the registry) or `absent` (not on this store).</summary>
    public required string Reason { get; init; }
}

/// <summary>One optional table that ran but failed. It gets no output file.</summary>
public sealed class FailedOptionalTable
{
    public required string Table { get; init; }
    public required string Error { get; init; }
}
