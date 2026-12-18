using System.Diagnostics;
using DuckDB.NET.Data;

/*
 * CheckpointTruncationRepro: standalone reproducer for #12041 (duckdb#29206).
 *
 * DuckDB v1.5.6 on Windows ends every CHECKPOINT with a truncate of the database file: SetFilePointer, then SetEndOfFile, on the
 * file handle the engine shares with its block reads. A block read on another thread that moves the file pointer between the two
 * calls makes the file end where that read ended, which can be far short of the last used block. The store is then unreadable.
 * Upstream sees about one cut per 1,700 checkpoints with concurrent readers. Lite ran its post-collection CHECKPOINT under the
 * store's upgradeable-read lock from #11378 (readers admitted beside it) and so carried the exposure.
 *
 * One DuckDB instance on one file, a small memory_limit so the readers really read the file, N reader threads doing random range
 * scans of a table that spans many blocks, and a writer that loops: insert a tail of rows, CHECKPOINT, delete the tail, CHECKPOINT.
 * After each CHECKPOINT the file length is compared with header + total_blocks * block_size from pragma_database_size(). A shorter
 * file is a cut. After a cut the store is damaged, so the run restarts on a fresh copy of the same base file and goes on counting.
 *
 * Modes (--mode):
 *   readers  the #11378 shape: readers hold a shared lock per scan, the CHECKPOINT holds the upgradeable-read level (readers run beside it)
 *   none     control: no readers, the CHECKPOINT runs alone
 *   locked   the fix: readers hold a shared lock per scan, the CHECKPOINT holds the write lock (no read runs beside it)
 *
 * Options: --dir <folder> (default: a temp folder)  --max-checkpoints 3000  --max-minutes 8  --readers 3  --base-rows 4000000
 *          --tail-rows 60000  --scan-rows 100000  --memory-limit 128MB  --threads 4
 * Output: one "epoch" line per restart, a "cut" line per cut, and one "RESULT" line.
 */

var options = Options.Parse(args);
var work = new Work(options);
return work.Run();

internal sealed record Options(
    string Mode, string Dir, int MaxCheckpoints, double MaxMinutes, int Readers, long BaseRows, long TailRows, long ScanRows,
    string MemoryLimit, int Threads)
{
    public static Options Parse(string[] args)
    {
        var map = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        for (var i = 0; i + 1 < args.Length; i += 2)
        {
            map[args[i].TrimStart('-')] = args[i + 1];
        }

        string Get(string key, string fallback) => map.TryGetValue(key, out var v) ? v : fallback;
        var dir = Get("dir", Path.Combine(Path.GetTempPath(), "checkpoint-truncation-repro"));
        return new Options(
            Get("mode", "readers"), dir, int.Parse(Get("max-checkpoints", "3000")), double.Parse(Get("max-minutes", "8")),
            int.Parse(Get("readers", "3")), long.Parse(Get("base-rows", "4000000")), long.Parse(Get("tail-rows", "60000")),
            long.Parse(Get("scan-rows", "100000")), Get("memory-limit", "128MB"), int.Parse(Get("threads", "4")));
    }
}

internal sealed class Work(Options o)
{
    private const long ExpectedHeaderBytes = 12288;

    private readonly string _template = Path.Combine(o.Dir, "template.duckdb");
    private readonly string _file = Path.Combine(o.Dir, "work.duckdb");
    private long _header = ExpectedHeaderBytes;
    private long _checkpoints, _cuts, _longer, _readerErrors, _readerScans, _checkpointErrors;
    private string? _firstReaderError;
    private volatile bool _stop;
    private ReaderWriterLockSlim _lock = new();

    private string ConnectionString(string memoryLimit, int threads) =>
        $"Data Source={_file};memory_limit={memoryLimit};threads={threads};checkpoint_threshold=1GB";

    public int Run()
    {
        if (o.Mode is not ("readers" or "none" or "locked"))
        {
            Console.Error.WriteLine("--mode is readers, none or locked");
            return 2;
        }

        Directory.CreateDirectory(o.Dir);
        BuildTemplate();
        var clock = Stopwatch.StartNew();
        var deadline = TimeSpan.FromMinutes(o.MaxMinutes);
        var epoch = 0;
        while (_checkpoints < o.MaxCheckpoints && clock.Elapsed < deadline)
        {
            epoch++;
            var before = _checkpoints;
            var ended = RunEpoch(epoch, deadline - clock.Elapsed);
            Console.WriteLine($"epoch {epoch}: {_checkpoints - before} checkpoints, ended by {ended}, {clock.Elapsed.TotalSeconds:0} s in");
        }

        Console.WriteLine(
            $"RESULT mode={o.Mode} readers={(o.Mode == "none" ? 0 : o.Readers)} checkpoints={_checkpoints} cuts={_cuts} longer={_longer} " +
            $"checkpoint_errors={_checkpointErrors} reader_scans={_readerScans} reader_errors={_readerErrors} seconds={clock.Elapsed.TotalSeconds:0} " +
            $"header={_header}" + (_firstReaderError is null ? "" : $" first_reader_error=\"{_firstReaderError}\""));
        return 0;
    }

    /// <summary>One base table that spans many blocks, an empty tail table, and a clean file with no WAL. Built once and copied for each epoch.</summary>
    private void BuildTemplate()
    {
        var path = _template;
        foreach (var f in new[] { path, path + ".wal" })
        {
            File.Delete(f);
        }

        using (var conn = new DuckDBConnection($"Data Source={path};memory_limit=2GB;threads={o.Threads}"))
        {
            conn.Open();
            Exec(conn, $"CREATE TABLE base AS SELECT range AS id, md5(range::VARCHAR) || md5((range * 7)::VARCHAR) AS pad FROM range({o.BaseRows})");
            Exec(conn, "CREATE TABLE tail (id BIGINT, pad VARCHAR)");
            Exec(conn, "CHECKPOINT");
        }

        /* The header size is measured on this fresh file and not trusted: file length minus total_blocks * block_size. */
        File.Copy(path, _file, overwrite: true);
        using (var conn = new DuckDBConnection(ConnectionString(o.MemoryLimit, o.Threads)))
        {
            conn.Open();
            var (blockSize, totalBlocks) = DatabaseSize(conn);
            _header = FileLength(_file) - totalBlocks * blockSize;
            Console.WriteLine($"template: {FileLength(_file) / 1048576.0:0.0} MiB, block_size {blockSize}, total_blocks {totalBlocks}, header bytes {_header}" +
                (_header == ExpectedHeaderBytes ? "" : $" (NOT the {ExpectedHeaderBytes} the issue gives)"));
        }
    }

    /// <summary>Runs until a cut, an error, the checkpoint cap or the time left. Returns why it ended.</summary>
    private string RunEpoch(int epoch, TimeSpan timeLeft)
    {
        File.Copy(_template, _file, overwrite: true);
        File.Delete(_file + ".wal");
        _stop = false;
        _lock = new ReaderWriterLockSlim();
        var epochClock = Stopwatch.StartNew();
        var readers = new List<Thread>();
        using var writer = new DuckDBConnection(ConnectionString(o.MemoryLimit, o.Threads));
        writer.Open();
        if (o.Mode != "none")
        {
            for (var r = 0; r < o.Readers; r++)
            {
                var seed = epoch * 100 + r;
                var thread = new Thread(() => ReaderLoop(seed)) { IsBackground = true, Name = "reader " + r };
                readers.Add(thread);
                thread.Start();
            }
        }

        try
        {
            for (var cycle = 0; ; cycle++)
            {
                /* The two statements of one cycle: the tail goes in at the end of the file, and its removal frees those blocks for the truncate. */
                Exec(writer, $"INSERT INTO tail SELECT range, md5(range::VARCHAR) || md5((range * {cycle + 7})::VARCHAR) FROM range({o.TailRows})");
                if (CheckpointAndVerify(writer, "after the insert") is { } why1)
                {
                    return why1;
                }

                Exec(writer, "DELETE FROM tail");
                if (CheckpointAndVerify(writer, "after the delete") is { } why2)
                {
                    return why2;
                }

                if (_checkpoints >= o.MaxCheckpoints || epochClock.Elapsed >= timeLeft)
                {
                    return "the cap";
                }
            }
        }
        finally
        {
            _stop = true;
            foreach (var thread in readers)
            {
                thread.Join();
            }
        }
    }

    /// <summary>Takes the mode's lock around the CHECKPOINT, then compares the file with what the engine says it holds. Null when it is whole.</summary>
    private string? CheckpointAndVerify(DuckDBConnection writer, string where)
    {
        try
        {
            switch (o.Mode)
            {
                case "readers":
                    _lock.EnterUpgradeableReadLock();
                    break;
                case "locked":
                    _lock.EnterWriteLock();
                    break;
            }

            try
            {
                Exec(writer, "CHECKPOINT");
            }
            finally
            {
                switch (o.Mode)
                {
                    case "readers":
                        _lock.ExitUpgradeableReadLock();
                        break;
                    case "locked":
                        _lock.ExitWriteLock();
                        break;
                }
            }

            _checkpoints++;
            var (blockSize, totalBlocks) = DatabaseSize(writer);
            var expected = _header + totalBlocks * blockSize;
            var length = FileLength(_file);
            if (length < expected)
            {
                _cuts++;
                Console.WriteLine($"cut {_cuts}: checkpoint {_checkpoints} {where}: file is {length:N0} bytes, the engine reports {totalBlocks} blocks = {expected:N0} bytes ({(expected - length) / (double)blockSize:0.#} blocks short)");
                return "a cut";
            }

            if (length > expected)
            {
                _longer++;
            }

            return null;
        }
        catch (Exception ex)
        {
            _checkpointErrors++;
            Console.WriteLine($"checkpoint error at checkpoint {_checkpoints + 1} {where}: {ex.Message.Split('\n')[0]}");
            return "a checkpoint error";
        }
    }

    private void ReaderLoop(int seed)
    {
        var random = new Random(seed);
        using var conn = new DuckDBConnection(ConnectionString(o.MemoryLimit, o.Threads));
        conn.Open();
        while (!_stop)
        {
            var low = random.NextInt64(0, Math.Max(1, o.BaseRows - o.ScanRows));
            _lock.EnterReadLock();
            try
            {
                using var cmd = conn.CreateCommand();
                cmd.CommandText = $"SELECT count(*), sum(length(pad)) FROM base WHERE id BETWEEN {low} AND {low + o.ScanRows}";
                using var reader = cmd.ExecuteReader();
                while (reader.Read())
                {
                }

                Interlocked.Increment(ref _readerScans);
            }
            catch (Exception ex)
            {
                Interlocked.Increment(ref _readerErrors);
                _firstReaderError ??= ex.Message.Split('\n')[0];
            }
            finally
            {
                _lock.ExitReadLock();
            }
        }
    }

    private static void Exec(DuckDBConnection conn, string sql)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    private static (long BlockSize, long TotalBlocks) DatabaseSize(DuckDBConnection conn)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT block_size, total_blocks FROM pragma_database_size() WHERE database_name = current_database()";
        using var reader = cmd.ExecuteReader();
        reader.Read();
        return (Convert.ToInt64(reader.GetValue(0)), Convert.ToInt64(reader.GetValue(1)));
    }

    /// <summary>
    /// The length from a handle opened with no access rights, not from the directory entry, which NTFS updates late for a file another
    /// handle is writing. A handle with a read right is refused while DuckDB has the file open, and one with none is not.
    /// </summary>
    private static long FileLength(string path)
    {
        using var handle = NativeMethods.CreateFileW(path, 0, 7, IntPtr.Zero, 3, 0, IntPtr.Zero);
        if (handle.IsInvalid)
        {
            throw new IOException($"could not open {path} for its length (Win32 error {System.Runtime.InteropServices.Marshal.GetLastWin32Error()})");
        }

        if (!NativeMethods.GetFileSizeEx(handle, out var length))
        {
            throw new IOException($"could not read the length of {path} (Win32 error {System.Runtime.InteropServices.Marshal.GetLastWin32Error()})");
        }

        return length;
    }
}

internal static class NativeMethods
{
    [System.Runtime.InteropServices.DllImport("kernel32.dll", EntryPoint = "CreateFileW", SetLastError = true, CharSet = System.Runtime.InteropServices.CharSet.Unicode)]
    public static extern Microsoft.Win32.SafeHandles.SafeFileHandle CreateFileW(
        string fileName, uint desiredAccess, uint shareMode, IntPtr securityAttributes, uint creationDisposition, uint flags, IntPtr template);

    [System.Runtime.InteropServices.DllImport("kernel32.dll", SetLastError = true)]
    [return: System.Runtime.InteropServices.MarshalAs(System.Runtime.InteropServices.UnmanagedType.Bool)]
    public static extern bool GetFileSizeEx(Microsoft.Win32.SafeHandles.SafeFileHandle handle, out long length);
}
