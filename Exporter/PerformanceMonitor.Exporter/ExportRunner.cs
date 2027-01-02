using System.Reflection;
using Npgsql;
using PerformanceMonitor.Exporter.Upload;

namespace PerformanceMonitor.Exporter;

/// <summary>Runs a full export for one (store, window): every requested table, then the manifest.</summary>
public sealed class ExportRunner
{
    /// <summary>
    /// Runs the export. Dry-run prints each table's SQL and does not read data (raw tables still connect once to discover columns).
    /// The manifest is written last, only if every table succeeded.
    /// </summary>
    public static async Task<int> RunAsync(ExportOptions options, TextWriter output, CancellationToken ct)
    {
        // Defense in depth for options built without ExportOptions.Validate: a sub-hour window never reaches the
        // store for an hourly-only table (see SubHourTables).
        if (SubHourTables.IsSubHourWindow(options.FromUtc, options.ToUtc))
        {
            var hourlyOnly = SubHourTables.FirstHourlyOnlyTable(options.Tables.Concat(options.Also));
            if (hourlyOnly is not null)
            {
                throw new ArgumentException($"{hourlyOnly} needs a whole-hour window");
            }
        }

        if (options.DryRun)
        {
            return await RunDryRunAsync(options, output, ct).ConfigureAwait(false);
        }

        var connectionStringBuilder = StoreConnectionFactory.Build(options);

        // The pre-flight below runs before the first table's log line and used to be untimed: one line with each
        // step's wall time (and the time since process start) shows where a slow start goes.
        var sinceStartMs = MsSinceProcessStart();
        double stragglerMs = 0, schemaVersionMs = 0, chunkGuardMs = 0;
        var chunkGuardTables = 0;
        var preflightStep = 0;
        StragglerGuardResult stragglerResult;
        int? darlingSchemaVersion;
        var stepStart = System.Diagnostics.Stopwatch.GetTimestamp();
        // A step that throws still gets its time in the line (the slow start is the case this line is for); a step that
        // did not run shows 0.
        try
        {
            stragglerResult = await RunStragglerGuardAsync(connectionStringBuilder, options, output, ct).ConfigureAwait(false);
            stragglerMs = System.Diagnostics.Stopwatch.GetElapsedTime(stepStart).TotalMilliseconds;
            preflightStep = 1;

            stepStart = System.Diagnostics.Stopwatch.GetTimestamp();
            darlingSchemaVersion = await ReadDarlingSchemaVersionAsync(connectionStringBuilder, ct).ConfigureAwait(false);
            schemaVersionMs = System.Diagnostics.Stopwatch.GetElapsedTime(stepStart).TotalMilliseconds;
            preflightStep = 2;

            // the chunk guard now runs as a pre-flight, before ANY store read of a core table's data. This replaces
            // the per-read guard calls inside the window caches / TableExporter / OptionalTableRunner's core-table path;
            // there is exactly one guard call per requested core hypertable now, run here, before the schema-version
            // read's connection is even reused for data.
            stepStart = System.Diagnostics.Stopwatch.GetTimestamp();
            chunkGuardTables = await RunChunkGuardPreflightAsync(connectionStringBuilder, options, ct).ConfigureAwait(false);
            chunkGuardMs = System.Diagnostics.Stopwatch.GetElapsedTime(stepStart).TotalMilliseconds;
        }
        catch
        {
            // preflightStep is the step that threw: 0 straggler guard, 1 schema version read, 2 chunk guard
            var failedStepMs = System.Diagnostics.Stopwatch.GetElapsedTime(stepStart).TotalMilliseconds;
            if (preflightStep == 0)
            {
                stragglerMs = failedStepMs;
            }
            else if (preflightStep == 1)
            {
                schemaVersionMs = failedStepMs;
            }
            else
            {
                chunkGuardMs = failedStepMs;
            }

            output.WriteLine(PreflightTimingLine(sinceStartMs, stragglerMs, schemaVersionMs, chunkGuardMs, chunkGuardTables));
            throw;
        }

        output.WriteLine(PreflightTimingLine(sinceStartMs, stragglerMs, schemaVersionMs, chunkGuardMs, chunkGuardTables));

        // A registry optional name given to --tables is an optional table: it runs through OptionalTableRunner below,
        // with its column policy, schema gate and chunk guard, and lands in the optional manifest. Only core names run
        // through the core exporters here and land in the core manifest.
        var (coreTables, optionalNames) = SplitTables(options);

        var tableEntries = new List<ManifestTableEntry>();

        // one run-scoped Query Store raw-window cache, built at most once, lazily, by
        // whichever of query_store_stats/plan_shape/query_text touches it first. Deleted in
        // `finally` below regardless of whether it was ever built.
        using var rawWindowCache = QueryStoreRawWindowCache.Create(connectionStringBuilder, options);

        // same pattern for query_stats -- one run-scoped raw-window cache, built at most
        // once, lazily, by whichever of query_stats_hourly/plan_shape/query_text (origin
        // query_stats or both) touches it first.
        using var queryStatsWindowCache = QueryStatsWindowCache.Create(connectionStringBuilder, options);

        // same pattern for procedure_stats -- one run-scoped raw-window cache, built at
        // most once, lazily, by whichever of procedure_stats_hourly/procedure_plan touches it
        // first.
        using var procedureStatsWindowCache = ProcedureStatsWindowCache.Create(connectionStringBuilder, options);

        // Every requested system_health table is produced by one pass over the store, so they
        // are pulled out of the per-table loop below and handled once, up front, in whatever
        // order they were requested.
        var (requestedSystemHealthTables, otherCoreTables) = SplitSystemHealth(coreTables);
        if (requestedSystemHealthTables.Length > 0)
        {
            output.WriteLine($"Exporting {string.Join(", ", requestedSystemHealthTables)}...");
            var systemHealthEntries = await SystemHealthExporter.ExportAsync(
                connectionStringBuilder, options, requestedSystemHealthTables, output, ct).ConfigureAwait(false);
            foreach (var entry in systemHealthEntries)
            {
                tableEntries.Add(entry);
                output.WriteLine($"  {entry.RowCount} rows, {entry.ByteSize} bytes -> {entry.OutputFile}");
            }
        }

        foreach (var table in otherCoreTables)
        {
            output.WriteLine($"Exporting {table}...");

            if (table == DimensionTables.PlanShape)
            {
                var planShapeEntries = await DimensionTableExporter.ExportPlanShapeAsync(connectionStringBuilder, rawWindowCache, queryStatsWindowCache, options, ct).ConfigureAwait(false);
                tableEntries.AddRange(planShapeEntries);
                foreach (var planShapeEntry in planShapeEntries)
                {
                    output.WriteLine($"  {planShapeEntry.RowCount} rows, {planShapeEntry.ByteSize} bytes -> {planShapeEntry.OutputFile}");
                }
                continue;
            }

            if (table == DimensionTables.ProcedurePlan)
            {
                var procedurePlanEntries = await ProcedurePlanExporter.ExportAsync(connectionStringBuilder, procedureStatsWindowCache, options, ct).ConfigureAwait(false);
                tableEntries.AddRange(procedurePlanEntries);
                foreach (var procedurePlanEntry in procedurePlanEntries)
                {
                    output.WriteLine($"  {procedurePlanEntry.RowCount} rows, {procedurePlanEntry.ByteSize} bytes -> {procedurePlanEntry.OutputFile}");
                }
                continue;
            }

            ManifestTableEntry entry;
            if (table == DimensionTables.QueryText)
            {
                entry = await DimensionTableExporter.ExportQueryTextAsync(connectionStringBuilder, rawWindowCache, queryStatsWindowCache, options, ct).ConfigureAwait(false);
            }
            else if (table == QueryStoreTables.QueryStoreStats)
            {
                entry = await QueryStoreStatsExporter.ExportAsync(rawWindowCache, options, ct).ConfigureAwait(false);
            }
            else if (table == HourlyTables.QueryStatsHourly)
            {
                entry = await QueryStatsHourlyExporter.ExportAsync(queryStatsWindowCache, options, ct).ConfigureAwait(false);
            }
            else if (table == HourlyTables.ProcedureStatsHourly)
            {
                entry = await ProcedureStatsHourlyExporter.ExportAsync(procedureStatsWindowCache, options, ct).ConfigureAwait(false);
            }
            else
            {
                List<string> rawColumns;
                await using (var discoveryConnection = await StoreConnectionFactory.OpenAsync(connectionStringBuilder, ct).ConfigureAwait(false))
                {
                    rawColumns = await RawColumnDiscovery.DiscoverAsync(discoveryConnection, table, ct).ConfigureAwait(false);
                }

                entry = await TableExporter.ExportAsync(connectionStringBuilder, options, table, rawColumns, ct).ConfigureAwait(false);
            }

            tableEntries.Add(entry);

            output.WriteLine($"  {entry.RowCount} rows, {entry.ByteSize} bytes -> {entry.OutputFile}");
        }

        // The core loop above is the windows' last reader. Release them now (Dispose is idempotent, so the `using`
        // disposals at the end of the run do nothing), so their memory is free for the manifest, the upload and the
        // optional tables' own DuckDB instances.
        rawWindowCache.Dispose();
        queryStatsWindowCache.Dispose();
        procedureStatsWindowCache.Dispose();

        // A --tables list of optional names only has no core export, so no core manifest: the optional manifest below
        // is the run's record.
        if (coreTables.Length > 0)
        {
            // Core tables get their time_column/kind/key_columns from the loader-mirrored map, not from the optional
            // registry -- every entry above came from a core exporter.
            var coreTableEntries = tableEntries.Select(CoreTableMetadata.WithMetadata).ToList();

            var manifest = new Manifest
            {
                Store = options.Store,
                FromUtc = options.FromUtc,
                ToUtc = options.ToUtc,
                ExporterVersion = ExporterVersion.Current,
                DarlingSchemaVersion = darlingSchemaVersion,
                Tables = coreTableEntries,
                StragglerWarning = stragglerResult.LastCount,
                StragglerWaitSeconds = stragglerResult.WaitSeconds,
            };

            // The core manifest is written -- and uploaded, if requested -- before any optional table starts. A broken
            // optional table can never block or corrupt the core export's own record of success.
            var manifestPath = OutputPaths.ManifestFilePath(options.OutDir, options.Store, options.FromUtc, options.ToUtc, coreTables, options.DimensionOrigin);
            await ManifestWriter.WriteAsync(manifest, manifestPath, ct).ConfigureAwait(false);
            output.WriteLine($"Manifest written to {manifestPath}");

            if (options.UploadTarget() is { } settings)
            {
                await using var uploader = UploaderFactory.Create(settings);
                await RunUpload.UploadRunAsync(uploader, settings.Layout, options, manifest, manifestPath, output, ct, beforeManifest: c => RewriteManifestWithUploadTimesAsync(manifest, manifestPath, output, c)).ConfigureAwait(false);
                output.WriteLine($"Uploaded to {settings.Display}");
            }

        }

        var exitCode = optionalNames.Length == 0
            ? 0
            : await RunOptionalTablesAsync(connectionStringBuilder, options, optionalNames, output, darlingSchemaVersion, ct).ConfigureAwait(false);

        // A run that throws partway records no dimension keys, so the retry rewrites the files with them. An optional
        // table failure (exit 3) does not hold the keys back, because the core files are already published.
        if (coreTables.Length > 0)
        {
            RecordExportedDimensionKeys(options);
        }

        return exitCode;
    }

    /// <summary>
    /// Rewrites the manifest with each entry's <see cref="ManifestTableEntry.UploadMs"/>, which exists only after upload.
    /// A temp file keeps a crash from leaving a half-written manifest. If the move keeps failing
    /// (see <see cref="ReplaceManifestFile"/>) the first-written manifest stays and the upload goes on.
    /// </summary>
    private static async Task RewriteManifestWithUploadTimesAsync(Manifest manifest, string manifestPath, TextWriter output, CancellationToken ct)
    {
        var temp = manifestPath + ".tmp";
        await ManifestWriter.WriteAsync(manifest, temp, ct).ConfigureAwait(false);
        ReplaceManifestFile(temp, manifestPath, File.Move, output.WriteLine, attempts: 3, delay: TimeSpan.FromMilliseconds(200));
    }

    /// <summary>
    /// Moves <paramref name="temp"/> over <paramref name="manifestPath"/>, retrying <paramref name="attempts"/> times
    /// <paramref name="delay"/> apart: on Windows a scanner or reader can hold the manifest open, so the move throws
    /// <see cref="IOException"/> or <see cref="UnauthorizedAccessException"/>. If every attempt fails the temp file is
    /// deleted, one line is logged and the first-written manifest stays. Returns whether the manifest was replaced.
    /// </summary>
    internal static bool ReplaceManifestFile(
        string temp, string manifestPath, Action<string, string, bool> move, Action<string> log, int attempts, TimeSpan delay)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                move(temp, manifestPath, true);
                return true;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                if (attempt < attempts)
                {
                    Thread.Sleep(delay);
                    continue;
                }

                try { File.Delete(temp); } catch (IOException) { } catch (UnauthorizedAccessException) { }
                log($"Manifest upload times not written ({ex.GetType().Name}: {ex.Message}); uploading the manifest without them.");
                return false;
            }
        }
    }

    /// <summary>
    /// Splits a run's tables into core names (<see cref="ExportOptions.AllTables"/>) and optional names: every `--also` name
    /// plus every registry name given to `--tables`, which is routed like `--also` (column policy, schema gate, chunk guard).
    /// </summary>
    public static (string[] CoreTables, string[] OptionalNames) SplitTables(ExportOptions options)
    {
        var optionalNames = OptionalNames(options.Tables, options.Also);
        var coreTables = options.Tables.Where(t => !optionalNames.Contains(t)).ToArray();
        return (coreTables, optionalNames);
    }

    /// <summary>
    /// Splits the core tables in the order a run reads them: first every system_health table, all filled by one store read,
    /// then the others one at a time. The run and --dry-run both use it.
    /// </summary>
    private static (string[] SystemHealth, string[] Others) SplitSystemHealth(string[] coreTables) =>
        (coreTables.Where(SystemHealthTables.All.Contains).ToArray(), coreTables.Where(t => !SystemHealthTables.All.Contains(t)).ToArray());

    /// <summary>
    /// Every `--also` name, then every optional-registry name in `--tables`, each once. The optional manifest is named by
    /// this set (<see cref="OutputPaths.ManifestFilePath(string, string, DateTime,
    /// DateTime, IReadOnlyCollection{string}, string?)"/>), so the scheduler rebuilds it from the arguments after an exit 3.
    /// </summary>
    public static string[] OptionalNames(IEnumerable<string> tables, IEnumerable<string> also)
    {
        var optionalInTables = tables.Where(t => !ExportOptions.AllTables.Contains(t) && OptionalTables.TryGet(t) is not null);
        return also.Concat(optionalInTables).Distinct(StringComparer.Ordinal).ToArray();
    }

    /// <summary>
    /// Runs every optional table (<paramref name="optionalNames"/>) one at a time in registry order, after the core manifest
    /// exists, and writes the separate optional manifest (see <see cref="OutputPaths.TableSetTag"/>). Returns 3 when a
    /// requested optional table failed, otherwise 0.
    /// </summary>
    private static async Task<int> RunOptionalTablesAsync(
        NpgsqlConnectionStringBuilder connectionStringBuilder, ExportOptions options, string[] optionalNames, TextWriter output, int? darlingSchemaVersion, CancellationToken ct)
    {
        var (known, unknown) = OptionalTableRunner.Resolve(optionalNames, OptionalTables.TryGet);
        var runResult = await OptionalTableRunner.RunAsync(connectionStringBuilder, options, known, unknown, output, ct, darlingSchemaVersion).ConfigureAwait(false);
        await PublishOptionalRunAsync(options, runResult, output, ct, optionalNames: optionalNames, darlingSchemaVersion: darlingSchemaVersion).ConfigureAwait(false);
        return runResult.Failed.Count > 0 || runResult.DeniedCount > 0 ? 3 : 0;
    }

    /// <summary>
    /// Writes the optional manifest, uploads when `--upload` is set and a table produced a file, and only then records what
    /// the files cover (`pg_statement_text` keys, `query_snapshots` plan keys and digests, daily-snapshot markers), so a
    /// failed upload records nothing and the next run resends.
    /// <paramref name="darlingSchemaVersion"/> is stamped on the manifest as on a core one.
    /// <paramref name="createUploader"/> is for tests. <paramref name="optionalNames"/> names the manifest (default: `--also` alone).
    /// </summary>
    public static async Task PublishOptionalRunAsync(
        ExportOptions options, OptionalRunResult runResult, TextWriter output, CancellationToken ct,
        Func<UploadSettings, IUploader>? createUploader = null, IReadOnlyCollection<string>? optionalNames = null,
        int? darlingSchemaVersion = null)
    {
        var optionalManifest = new Manifest
        {
            Store = options.Store,
            FromUtc = options.FromUtc,
            ToUtc = options.ToUtc,
            ExporterVersion = ExporterVersion.Current,
            DarlingSchemaVersion = darlingSchemaVersion,
            Tables = runResult.Entries,
            SkippedOptional = runResult.Skipped.Count > 0 ? runResult.Skipped : null,
            FailedOptional = runResult.Failed.Count > 0 ? runResult.Failed : null,
        };

        var optionalManifestPath = OutputPaths.ManifestFilePath(
            options.OutDir, options.Store, options.FromUtc, options.ToUtc, optionalNames ?? options.Also, dimensionOrigin: null);
        await ManifestWriter.WriteAsync(optionalManifest, optionalManifestPath, ct).ConfigureAwait(false);
        output.WriteLine($"Optional manifest written to {optionalManifestPath}");

        if (runResult.Entries.Count > 0 && options.UploadTarget() is { } settings)
        {
            await using var uploader = createUploader is null ? UploaderFactory.Create(settings) : createUploader(settings);
            await RunUpload.UploadRunAsync(uploader, settings.Layout, options, optionalManifest, optionalManifestPath, output, ct, beforeManifest: c => RewriteManifestWithUploadTimesAsync(optionalManifest, optionalManifestPath, output, c)).ConfigureAwait(false);
        }

        var hasPgTextKeys = runResult.PgTextKeys is { Count: > 0 };
        var hasDailySnapshots = runResult.DailySnapshots is { Count: > 0 };
        var hasPlanKeys = runResult.QuerySnapshotPlanKeys is { Count: > 0 } || runResult.QuerySnapshotFeatureDigests is { Count: > 0 };
        if (!hasPgTextKeys && !hasDailySnapshots && !hasPlanKeys)
        {
            return;
        }

        using var stateStore = StateStore.Open(options.StateDir);
        if (hasPgTextKeys)
        {
            stateStore.RecordPgTextKeys(options.Store, runResult.PgTextKeys!);
        }

        if (hasPlanKeys)
        {
            stateStore.RecordExportedKeys(
                options.Store, runResult.QuerySnapshotPlanKeys ?? [], [], runResult.QuerySnapshotFeatureDigests ?? []);
        }

        foreach (var (table, day) in runResult.DailySnapshots ?? [])
        {
            stateStore.RecordDailySnapshot(options.Store, table, day);
        }
    }

    private static void RecordExportedDimensionKeys(ExportOptions options)
    {
        var hasPlanKeys = PendingKeyRecorder.PendingPlanKeys.TryGetValue(options.Store, out var planKeys);
        var hasTextKeys = PendingKeyRecorder.PendingTextKeys.TryGetValue(options.Store, out var textKeys);
        var hasFeatureDigests = PendingKeyRecorder.PendingFeatureDigests.TryGetValue(options.Store, out var featureDigests);
        var hasProcedurePlanKeys = PendingKeyRecorder.PendingProcedurePlanKeys.TryGetValue(options.Store, out var procedurePlanKeys);
        var hasProcedureDigests = PendingKeyRecorder.PendingProcedureDigests.TryGetValue(options.Store, out var procedureDigests);
        var hasProcedureIdentities = PendingProcedurePlanIdentities.Has(options.Store);
        if (!hasPlanKeys && !hasTextKeys && !hasFeatureDigests && !hasProcedurePlanKeys && !hasProcedureDigests && !hasProcedureIdentities)
        {
            return;
        }

        using var stateStore = StateStore.Open(options.StateDir);
        stateStore.RecordExportedKeys(
            options.Store,
            planKeys ?? [],
            textKeys ?? [],
            featureDigests ?? [],
            procedurePlanKeys ?? [],
            procedureDigests ?? [],
            newProcedurePlanIdentities: PendingProcedurePlanIdentities.Take(options.Store));

        PendingKeyRecorder.PendingPlanKeys.Remove(options.Store);
        PendingKeyRecorder.PendingTextKeys.Remove(options.Store);
        PendingKeyRecorder.PendingFeatureDigests.Remove(options.Store);
        PendingKeyRecorder.PendingProcedurePlanKeys.Remove(options.Store);
        PendingKeyRecorder.PendingProcedureDigests.Remove(options.Store);
    }

    private static async Task<int> RunDryRunAsync(ExportOptions options, TextWriter output, CancellationToken ct)
    {
        NpgsqlConnectionStringBuilder? connectionStringBuilder = null;
        var (coreTables, optionalNames) = SplitTables(options);
        var (systemHealthTables, otherCoreTables) = SplitSystemHealth(coreTables);
        var dryRunSql = new DryRunSql(options, DateTime.UtcNow);

        if (systemHealthTables.Length > 0)
        {
            output.WriteLine($"-- {string.Join(", ", systemHealthTables)}");
            output.WriteLine(SystemHealthExporter.WindowSql);
        }

        foreach (var table in otherCoreTables)
        {
            output.WriteLine($"-- {table}");

            if (HourlyTables.All.Contains(table) || DimensionTables.All.Contains(table) || QueryStoreTables.All.Contains(table))
            {
                foreach (var line in await dryRunSql.LinesAsync(table, ct).ConfigureAwait(false))
                {
                    output.WriteLine(line);
                }

                continue;
            }

            // Raw tables need a column list, which requires connecting once to discover it
            // (dry-run may connect to discover columns; it just never reads data rows).
            connectionStringBuilder ??= StoreConnectionFactory.Build(options);

            await using var connection = await StoreConnectionFactory.OpenAsync(connectionStringBuilder, ct).ConfigureAwait(false);
            var rawColumns = await RawColumnDiscovery.DiscoverAsync(connection, table, ct).ConfigureAwait(false);
            output.WriteLine(SqlBuilder.BuildRawSelect(table, rawColumns));
        }

        // --dry-run prints every optional table's SQL too (--also names and registry names given to --tables), with
        // the table's column policy applied to its discovered columns, exactly as the optional runner sends it.
        foreach (var name in optionalNames)
        {
            output.WriteLine($"-- {name} (optional)");
            var table = OptionalTables.TryGet(name);
            if (table is null)
            {
                output.WriteLine($"-- unknown optional table '{name}'");
                continue;
            }

            connectionStringBuilder ??= StoreConnectionFactory.Build(options);
            await using var optionalConnection = await StoreConnectionFactory.OpenAsync(connectionStringBuilder, ct).ConfigureAwait(false);
            await using var command = new NpgsqlCommand(SqlBuilder.OptionalColumnDiscoverySqlFor(table), optionalConnection);
            command.Parameters.AddWithValue("schema", table.Schema);
            command.Parameters.AddWithValue("table", table.Name);
            var columns = new List<DiscoveredColumn>();
            await using var reader = await command.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                columns.Add(new DiscoveredColumn(reader.GetString(0), reader.GetString(1), reader.GetString(2)));
            }

            if (columns.Count == 0)
            {
                output.WriteLine($"-- '{name}' has no exportable columns (absent, or every column excluded)");
                continue;
            }

            output.WriteLine(table.Name == "query_snapshots"
                ? QuerySnapshotsExporter.BuildSelect(columns.Select(c => c.Name).ToList())
                : SqlBuilder.BuildOptionalSelect(table, columns, ColumnPolicies.For(table.Name)));
        }

        return 0;
    }

    private static async Task<int?> ReadDarlingSchemaVersionAsync(NpgsqlConnectionStringBuilder connectionStringBuilder, CancellationToken ct)
    {
        await using var connection = await StoreConnectionFactory.OpenAsync(connectionStringBuilder, ct).ConfigureAwait(false);
        await using var command = new NpgsqlCommand("/* darling-export:schema_version */ SELECT max(version) FROM collect.darling_schema_version", connection);
        var result = await command.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return result is null or DBNull ? null : Convert.ToInt32(result);
    }

    /// <summary>
    /// Compressed-chunk check for every requested core hypertable, run BEFORE any store read of table data, on one shared
    /// connection. If a core table has a compressed chunk in its scan window and `--allow-compressed` is not set, this throws
    /// one exception naming every (table, chunk) pair and nothing is read or written. `query_store_stats` checks `to + 2h`,
    /// the margin <see cref="QueryStoreWindow.BuildRawWindowFileAsync"/> reads. Tables with no entry in
    /// <see cref="CoreGuardTargets"/> are skipped.
    /// </summary>
    private static async Task<int> RunChunkGuardPreflightAsync(
        NpgsqlConnectionStringBuilder connectionStringBuilder, ExportOptions options, CancellationToken ct)
    {
        var targets = CoreGuardTargets(options);
        if (targets.Count == 0)
        {
            return 0;
        }

        await using var connection = await StoreConnectionFactory.OpenAsync(connectionStringBuilder, ct).ConfigureAwait(false);

        var offenders = new List<(string Table, string ChunkName)>();
        foreach (var (table, scanTo) in targets)
        {
            var chunks = await StoreCapabilities.CompressedChunksInWindowAsync(
                connection, "collect", table, options.FromUtc, scanTo, ct).ConfigureAwait(false);
            foreach (var compressed in chunks.Where(c => c.IsCompressed))
            {
                offenders.Add((table, compressed.ChunkName));
            }
        }

        if (offenders.Count == 0 || options.AllowCompressed)
        {
            return targets.Count;
        }

        throw new StoreCapabilities.CompressedChunkException(offenders);
    }

    /// <summary>Wall ms from this process's start to now, or null when the OS will not say.</summary>
    private static double? MsSinceProcessStart()
    {
        try
        {
            using var self = System.Diagnostics.Process.GetCurrentProcess();
            return (DateTime.Now - self.StartTime).TotalMilliseconds;
        }
        catch (Exception ex) when (ex is InvalidOperationException or NotSupportedException or System.ComponentModel.Win32Exception)
        {
            return null;
        }
    }

    /// <summary>The one log line that times the run's pre-flight steps, before the first table is read.</summary>
    internal static string PreflightTimingLine(double? sinceStartMs, double stragglerMs, double schemaVersionMs, double chunkGuardMs, int chunkGuardTables) =>
        string.Create(System.Globalization.CultureInfo.InvariantCulture,
            $"Pre-flight: process start to export {(sinceStartMs is { } s ? $"{s:F0} ms" : "unknown")}, straggler guard {stragglerMs:F0} ms, " +
            $"schema version {schemaVersionMs:F0} ms, chunk guard {chunkGuardMs:F0} ms ({chunkGuardTables} table(s))");

    /// <summary>
    /// The (table, scanTo) pairs the pre-flight guard checks: requested raw tables (<see cref="RawTables"/>),
    /// `query_stats`/`procedure_stats` for their hourly rollup or dimension origin, `query_store_stats` or a Query Store
    /// dimension origin, and `system_health_events` for any <see cref="SystemHealthTables"/> table. Each uses `to`, except
    /// `query_store_stats` at `to + 2h` (the margin <see cref="QueryStoreWindow.BuildRawWindowFileAsync"/> reads).
    /// </summary>
    private static List<(string Table, DateTime ScanTo)> CoreGuardTargets(ExportOptions options)
    {
        var targets = new List<(string Table, DateTime ScanTo)>();

        foreach (var table in options.Tables)
        {
            if (RawTables.All.Contains(table))
            {
                targets.Add((table, options.ToUtc));
            }
        }

        var dimensionReadsQueryStats = options.DimensionOrigin is DimensionOrigins.QueryStats or DimensionOrigins.Both;
        var dimensionReadsQueryStore = options.DimensionOrigin is DimensionOrigins.QueryStore or DimensionOrigins.Both;
        var touchesDimension = options.Tables.Contains(DimensionTables.PlanShape) || options.Tables.Contains(DimensionTables.QueryText);

        if (options.Tables.Contains(HourlyTables.QueryStatsHourly) || (touchesDimension && dimensionReadsQueryStats))
        {
            targets.Add(("query_stats", options.ToUtc));
        }

        if (options.Tables.Contains(HourlyTables.ProcedureStatsHourly) || options.Tables.Contains(DimensionTables.ProcedurePlan))
        {
            targets.Add(("procedure_stats", options.ToUtc));
        }

        if (options.Tables.Contains(QueryStoreTables.QueryStoreStats) || (touchesDimension && dimensionReadsQueryStore))
        {
            targets.Add((QueryStoreTables.QueryStoreStats, options.QueryStoreCollectionToUtc));
        }

        if (SystemHealthTables.All.Any(options.Tables.Contains))
        {
            targets.Add(("system_health_events", options.ToUtc));
        }

        return targets;
    }

    /// <summary>
    /// Runs the straggler guard once before any table is read. `@collection_to` is `--to`, or `--to` plus 2 hours when the
    /// tables touch Query Store, the cutoff the Query Store read trusts for a complete snapshot. A straggler is recorded and
    /// the run proceeds.
    /// </summary>
    private static async Task<StragglerGuardResult> RunStragglerGuardAsync(
        NpgsqlConnectionStringBuilder connectionStringBuilder, ExportOptions options, TextWriter output, CancellationToken ct)
    {
        var dimensionReadsQueryStore = options.DimensionOrigin is DimensionOrigins.QueryStore or DimensionOrigins.Both;
        var touchesQueryStore = options.Tables.Contains(QueryStoreTables.QueryStoreStats)
            || ((options.Tables.Contains(DimensionTables.PlanShape) || options.Tables.Contains(DimensionTables.QueryText)) && dimensionReadsQueryStore);
        // The guard asks about transactions older than this instant; never ask about the future (a lag-1 or lag-2 run
        // happens before the read's generous upper bound, and every open transaction would count).
        var collectionTo = touchesQueryStore ? DateTime.SpecifyKind(
            options.QueryStoreCollectionToUtc < DateTime.UtcNow ? options.QueryStoreCollectionToUtc : DateTime.UtcNow, DateTimeKind.Utc) : options.ToUtc;

        var testWaitMs = Environment.GetEnvironmentVariable("DARLING_EXPORT_TEST_STRAGGLER_WAIT_MS");
        Func<TimeSpan, CancellationToken, Task>? waitAsync = null;
        if (int.TryParse(testWaitMs, out var waitMs))
        {
            // Test-only shortcut (never set in production): swaps StragglerGuard's real 60s
            // retry delay for a short one, so the harness's 5-try retry loop doesn't cost
            // 5 real minutes. The retry COUNT and the manifest's recorded values are unaffected.
            waitAsync = (_, token) => Task.Delay(TimeSpan.FromMilliseconds(waitMs), token);
        }

        var result = await StragglerGuard.CheckAsync(connectionStringBuilder, collectionTo, ct, waitAsync, output).ConfigureAwait(false);

        if (result.LastCount > 0)
        {
            output.WriteLine($"Straggler guard: {result.LastCount} open writing transaction(s) started before {collectionTo:O}; waited {result.WaitSeconds}s, proceeding.");
        }

        return result;
    }
}

/// <summary>The exporter's own version string, from the assembly's informational version.</summary>
public static class ExporterVersion
{
    public static readonly string Current =
        Assembly.GetExecutingAssembly()
            .GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
        ?? "unknown";
}
