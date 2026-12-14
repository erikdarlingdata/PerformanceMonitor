using System.Collections.Concurrent;
using System.Globalization;
using System.Text.RegularExpressions;
using DuckDB.NET.Data;

namespace PerformanceMonitor.Exporter;

/// <summary>
/// Opens every DuckDB connection the exporter uses, with bounded memory and threads. The exporter runs on a monitoring
/// host beside Darling and its store. DuckDB's defaults (80% of physical memory, one thread per core) let one large
/// table push that host out of memory: the first plan_shape export on a large store grew to tens of GB of private
/// memory. With a limit, DuckDB spills to <c>&lt;database&gt;.spill</c> instead. The default is 4 GB,
/// not less, because a parquet COPY cannot live under a small limit. DuckDB pre-reserves most of memory_limit when a
/// parquet COPY starts, and makes allocations that bypass the buffer manager and never spill. Performance Monitor Lite
/// hit this in its own parquet archive (erikdarlingdata/PerformanceMonitor#933): it calls a limit below 2 GB
/// known-broken and runs its COPYs at 4 GB. At 2 GB (1.86 GiB) a scheduled export failed three times in plan_shape
/// ("1.9 GiB/1.8 GiB used"). A monitoring host usually has far more than that free.
/// </summary>
public static partial class DuckDbSession
{
    public const string DefaultMemoryLimit = "4GB";
    public const int DefaultThreads = 2;

    [GeneratedRegex(@"^\d+(\.\d+)?\s*(KB|MB|GB|KiB|MiB|GiB)$", RegexOptions.IgnoreCase)]
    private static partial Regex MemoryLimitPattern();

    /// <summary>
    /// Options for every COPY ... TO parquet. DuckDB buffers a whole row group in memory before writing it, so row
    /// groups are capped by bytes as well as rows: at 122,880 rows, a row group of ~52 KB plans would be ~6 GB.
    /// </summary>
    public const string ParquetCopyOptions =
        "FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880, ROW_GROUP_SIZE_BYTES '64MB'";

    /// <summary>The DuckDB memory_limit applied to every connection, e.g. "4GB".</summary>
    public static string MemoryLimit { get; private set; } = DefaultMemoryLimit;

    /// <summary>The DuckDB thread count applied to every connection.</summary>
    public static int Threads { get; private set; } = DefaultThreads;

    /// <summary>Sets the limits for every connection opened afterwards. Throws on a malformed value.</summary>
    public static void Configure(string memoryLimit, int threads)
    {
        if (!MemoryLimitPattern().IsMatch(memoryLimit.Trim()))
        {
            throw new ArgumentException($"--duckdb-memory-limit must look like 2GB or 512MB, got '{memoryLimit}'");
        }

        if (threads is < 1 or > 64)
        {
            throw new ArgumentException($"--duckdb-threads must be between 1 and 64, got {threads}");
        }

        MemoryLimit = memoryLimit.Trim();
        Threads = threads;
    }

    /// <summary>
    /// The run's raw window databases (query_stats, procedure_stats, Query Store), keyed by the path the window cache hands
    /// its consumers. Each is an in-memory DuckDB instance, held open by this owner connection until <see
    /// cref="DeleteTempDatabase"/>. A window used to be an on-disk temp file: the appender then compressed and wrote every
    /// row group on its own thread, and every consumer opened the file again with a cold buffer pool and read it back from
    /// a disk the store also writes to. In memory, the append is about half the work (benchmark:
    /// QueryStatsClientCostBenchmarkTests) and the consumers read the rows where they already are. The instance keeps the
    /// configured memory limit and spills to <c>&lt;path&gt;.spill</c> past it, as the file did.
    /// </summary>
    private static readonly ConcurrentDictionary<string, DuckDBConnection> WindowDatabases = new(StringComparer.Ordinal);

    /// <summary>
    /// Creates the raw window database for <paramref name="databasePath"/>: in memory (<see cref="CreateWindowDatabase(string)"/>)
    /// when <paramref name="windowSpan"/> is at most <see cref="InMemoryWindowMaxSpan"/>, otherwise the on-disk temp file at
    /// that path, as before. Consumers open either kind with <see cref="Open"/> and the same path.
    /// </summary>
    public static DuckDBConnection CreateWindowDatabase(string databasePath, TimeSpan windowSpan) =>
        windowSpan > InMemoryWindowMaxSpan ? Open(databasePath) : CreateWindowDatabase(databasePath);

    /// <summary>
    /// The longest export window whose raw window is held in memory. A longer window (a catch-up over several hours) keeps
    /// the on-disk temp file: each in-memory window grows toward its own memory limit (about 0.9 GB per million query_stats
    /// rows), so three multi-hour windows on a large store could pass the process memory alarm. The span is the export
    /// window (ToUtc - FromUtc); the Query Store window's store read reaches two hours past ToUtc for late snapshots, so a
    /// one-hour Query Store window can hold more than one hour of rows and is still held in memory.
    /// </summary>
    internal static readonly TimeSpan InMemoryWindowMaxSpan = TimeSpan.FromHours(1);

    /// <summary>
    /// Creates the in-memory window database for <paramref name="databasePath"/> (no file is written at that path) and
    /// returns a connection to it. Every later <see cref="Open"/> of the same path connects to this same database, until
    /// <see cref="DeleteTempDatabase"/> closes it.
    /// </summary>
    public static DuckDBConnection CreateWindowDatabase(string databasePath)
    {
        var owner = OpenInMemory(SpillDirectoryFor(databasePath));
        if (!WindowDatabases.TryAdd(databasePath, owner))
        {
            owner.Dispose();
            throw new InvalidOperationException($"A window database already exists for '{databasePath}'.");
        }

        try
        {
            return Connect(owner);
        }
        catch
        {
            DeleteTempDatabase(databasePath);
            throw;
        }
    }

    /// <summary>True while <paramref name="databasePath"/> names a live in-memory window database.</summary>
    internal static bool IsWindowDatabase(string databasePath) => WindowDatabases.ContainsKey(databasePath);

    /// <summary>
    /// Opens the DuckDB database at <paramref name="databasePath"/> with the configured limits. When the path names a live
    /// window database (<see cref="CreateWindowDatabase(string)"/>), this is a new connection to that in-memory database; its
    /// limits are the instance's, set when it was created. <paramref name="storageCompatibilityVersion"/> is for a file that
    /// outlives the run (the state store, #6523): DuckDB 2.0 writes a new file in a format 1.5 cannot read unless it is told which
    /// release the file must stay readable by.
    /// </summary>
    public static DuckDBConnection Open(string databasePath, string? storageCompatibilityVersion = null) =>
        WindowDatabases.TryGetValue(databasePath, out var window)
            ? Connect(window)
            : OpenWithSpillDirectory(
                storageCompatibilityVersion is null
                    ? $"Data Source={databasePath}"
                    : $"Data Source={databasePath};storage_compatibility_version={storageCompatibilityVersion}",
                SpillDirectoryFor(databasePath));

    /// <summary>A new connection to <paramref name="window"/>'s database. DuckDB.NET returns a duplicate closed; opening it attaches it to the same instance.</summary>
    private static DuckDBConnection Connect(DuckDBConnection window)
    {
        var connection = window.Duplicate();
        if (connection.State != System.Data.ConnectionState.Open)
        {
            connection.Open();
        }

        return connection;
    }

    /// <summary>Opens a new in-memory DuckDB instance with the configured limits, spilling to <paramref name="spillDirectory"/>.</summary>
    public static DuckDBConnection OpenInMemory(string spillDirectory) =>
        OpenWithSpillDirectory("Data Source=:memory:", spillDirectory);

    private static DuckDBConnection OpenWithSpillDirectory(string connectionString, string spillDirectory)
    {
        Directory.CreateDirectory(spillDirectory);

        var connection = new DuckDBConnection(connectionString);
        connection.Open();
        using var command = connection.CreateCommand();
        // Every COPY in the exporter carries its own ORDER BY, so insertion order need not be preserved, which lets
        // DuckDB stream the COPY instead of buffering it.
        command.CommandText = string.Create(CultureInfo.InvariantCulture,
            $"SET memory_limit = '{MemoryLimit}'; SET threads = {Threads}; " +
            $"SET temp_directory = '{spillDirectory.Replace("'", "''")}'; SET preserve_insertion_order = false;");
        command.ExecuteNonQuery();
        return connection;
    }

    /// <summary>
    /// Deletes the spill directory of an <see cref="OpenInMemory"/> instance, once its connection is disposed. Never throws.
    /// </summary>
    public static void DeleteSpillDirectory(string spillDirectory)
    {
        try
        {
            if (Directory.Exists(spillDirectory))
            {
                Directory.Delete(spillDirectory, recursive: true);
            }
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }
    }

    /// <summary>Deletes a temp database (closing it first when it is an in-memory window database), its WAL and its spill directory. Never throws.</summary>
    public static void DeleteTempDatabase(string databasePath)
    {
        if (WindowDatabases.TryRemove(databasePath, out var window))
        {
            window.Dispose();
        }

        TryDeleteFile(databasePath);
        TryDeleteFile(databasePath + ".wal");
        DeleteSpillDirectory(SpillDirectoryFor(databasePath));
    }

    private static string SpillDirectoryFor(string databasePath) => databasePath + ".spill";

    private static void TryDeleteFile(string path)
    {
        try
        {
            if (File.Exists(path))
            {
                File.Delete(path);
            }
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }
    }
}
