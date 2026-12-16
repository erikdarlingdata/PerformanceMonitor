/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// #11715: the first-call pass's seeded store, saved once and restored on a later run. The nightly jobs seeded the week from scratch (3,981 to 5,046 s at
/// scale 1.0) before timing a single read. <see cref="SeedOrRestoreAsync"/> is the one call both harnesses make: with <c>PM_FIRSTCALL_SEED_DIR</c> unset it is
/// <see cref="DarlingSpeedBudgetStore.SeedAsync"/> as before. With it set, a dump in that folder whose manifest names this run's seed key, scale and the product's
/// schema version, and whose week still ends where the pass starts, is restored (<c>PM_FIRSTCALL_SEED_RESTORE</c> runs the restore, see
/// .github/scripts/darling-firstcall-seed-io.sh) and checked, and a miss seeds as before and saves the seed. A restored store that fails its own
/// check throws: the pass never times reads against the wrong data. The manifest is written last, so a dump that died halfway is never taken for a save.
/// </summary>
internal static class DarlingSeedSnapshot
{
    internal const string DirEnv = "PM_FIRSTCALL_SEED_DIR";
    internal const string KeyEnv = "PM_FIRSTCALL_SEED_KEY";
    internal const string DumpEnv = "PM_FIRSTCALL_SEED_DUMP";
    internal const string RestoreEnv = "PM_FIRSTCALL_SEED_RESTORE";
    internal const string ManifestName = "manifest.json";

    /// <summary>
    /// How far before the pass's clock a saved week may end and still be used as it is. The seed's own week ends when seeding starts, and the pass tops the store up
    /// to now before each read (DarlingSpeedBudgetTopUp), so a store a few minutes old reads like a fresh one. A save from an earlier night ends a day or more
    /// back and its 24-hour windows would be empty: it is not used, and the seed runs in full (the slow path is never a wrong one).
    /// </summary>
    internal static readonly TimeSpan MaxStaleness = TimeSpan.FromMinutes(10);

    internal sealed record ServerEntry(int ServerId, string ServerName, DarlingSeededServerKind Kind, double Scale);

    internal sealed record Manifest(
        string Key, int SchemaVersion, double Scale, DateTime StartUtc, DateTime EndUtc, DateTime NewestCollectionUtc,
        List<ServerEntry> Servers, Dictionary<string, long>? CountsByTable);

    private static readonly JsonSerializerOptions Json = new() { WriteIndented = true };

    /// <summary>What <see cref="SeedOrRestoreAsync"/> did, for the pass's log line.</summary>
    internal sealed record Outcome(DarlingSeeded Seeded, string Action, TimeSpan Elapsed);

    internal static async Task<Outcome> SeedOrRestoreAsync(string admin, DateTime endUtc, double scale, DarlingSpeedBudgetState state, CancellationToken ct)
    {
        var watch = Stopwatch.StartNew();
        var dir = Environment.GetEnvironmentVariable(DirEnv);
        var key = Environment.GetEnvironmentVariable(KeyEnv) ?? string.Empty;
        if (string.IsNullOrWhiteSpace(dir))
        {
            return new Outcome(await DarlingSpeedBudgetStore.SeedAsync(admin, endUtc, scale, state, ct), "seeded", watch.Elapsed);
        }

        var manifestPath = Path.Combine(dir, ManifestName);
        var why = "no save in " + dir;
        if (File.Exists(manifestPath))
        {
            var manifest = JsonSerializer.Deserialize<Manifest>(await File.ReadAllTextAsync(manifestPath, ct), Json)!;
            why = UnusableReason(manifest, key, scale, endUtc, Environment.GetEnvironmentVariable(RestoreEnv));
            if (why is null)
            {
                var restored = await RestoreAsync(admin, dir, manifest, Environment.GetEnvironmentVariable(RestoreEnv)!, countRows: false, ct);
                return new Outcome(restored, "restored", watch.Elapsed);
            }
        }

        Console.WriteLine("Seed save not used: " + why + ". Seeding in full.");
        var seeded = await DarlingSpeedBudgetStore.SeedAsync(admin, endUtc, scale, state, ct);
        var seedElapsed = watch.Elapsed;
        if (!string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(DumpEnv)))
        {
            await SaveAsync(seeded, dir, key, scale, Environment.GetEnvironmentVariable(DumpEnv)!, countRows: false, ct);
        }

        return new Outcome(seeded, "seeded and saved", seedElapsed);
    }

    /// <summary>Null when the save can be restored for this run, otherwise the reason it cannot.</summary>
    internal static string? UnusableReason(Manifest manifest, string key, double scale, DateTime nowUtc, string? restoreCommand)
    {
        if (string.IsNullOrWhiteSpace(restoreCommand)) return PM("no restore command");
        if (manifest.Key != key) return $"the save is for seed key {manifest.Key}, this run's is {key}";
        if (manifest.Scale != scale) return $"the save is scale {manifest.Scale.ToString(CultureInfo.InvariantCulture)}, this run's is {scale.ToString(CultureInfo.InvariantCulture)}";
        if (nowUtc - manifest.EndUtc > MaxStaleness)
        {
            return $"the saved week ended {(nowUtc - manifest.EndUtc).TotalHours:0.0} hours before the pass, so its 24-hour windows would read empty";
        }

        return null;

        static string PM(string text) => text + " (" + RestoreEnv + " is unset)";
    }

    /// <summary>Dumps the seeded database into <paramref name="dir"/> and writes the manifest last. <paramref name="countRows"/> adds an exact count of every table (a test, not the nightly: at scale 1.0 it decompresses the week).</summary>
    internal static async Task SaveAsync(DarlingSeeded seeded, string dir, string key, double scale, string dumpCommand, bool countRows, CancellationToken ct)
    {
        Directory.CreateDirectory(dir);
        var manifestPath = Path.Combine(dir, ManifestName);
        if (File.Exists(manifestPath)) File.Delete(manifestPath);

        var watch = Stopwatch.StartNew();
        await RunAsync(dumpCommand, seeded.DatabaseName, dir, ct);
        var dumpSeconds = watch.Elapsed.TotalSeconds;

        await using var connection = new NpgsqlConnection(seeded.ConnectionString);
        await connection.OpenAsync(ct);
        var manifest = new Manifest(key, await SchemaVersionAsync(connection, ct), scale, seeded.StartUtc, seeded.EndUtc, await NewestCollectionAsync(connection, ct),
            seeded.Servers.Select(s => new ServerEntry(s.ServerId, s.ServerName, s.Kind, s.Scale)).ToList(),
            countRows ? await CountTablesAsync(connection, ct) : null);
        await File.WriteAllTextAsync(manifestPath, JsonSerializer.Serialize(manifest, Json), ct);
        Console.WriteLine(FormattableString.Invariant($"Saved the seed to {dir} in {dumpSeconds:0} s (key {key})."));
    }

    /// <summary>Makes a database on the cluster, restores the dump into it, brings it to the state the seed leaves it in and checks it.</summary>
    internal static async Task<DarlingSeeded> RestoreAsync(string admin, string dir, Manifest manifest, string restoreCommand, bool countRows, CancellationToken ct)
    {
        var databaseName = "pm_speedbudget_" + Guid.NewGuid().ToString("N")[..12];
        var adminBuilder = new NpgsqlConnectionStringBuilder(admin) { Pooling = false };
        await using (var adminConnection = new NpgsqlConnection(adminBuilder.ConnectionString))
        {
            await adminConnection.OpenAsync(ct);
            await ExecuteAsync(adminConnection, $"CREATE DATABASE \"{databaseName}\"", ct);
            await ExecuteAsync(adminConnection, $"ALTER DATABASE \"{databaseName}\" SET search_path = {PgSchemaGenerator.SearchPath}", ct);
        }

        var ownerBuilder = new NpgsqlConnectionStringBuilder(adminBuilder.ConnectionString) { Database = databaseName, Pooling = true, MaxPoolSize = 16 };
        var connectionString = DarlingStoreConnection.PinSessionTimeZoneUtc(ownerBuilder.ConnectionString);
        var seeded = new DarlingSeeded(connectionString, databaseName, manifest.StartUtc, manifest.EndUtc,
            manifest.Servers.Select(s => new DarlingSeededServer(s.ServerId, s.ServerName, s.Kind, s.Scale)).ToList(),
            manifest.CountsByTable ?? new Dictionary<string, long>(), new Dictionary<string, TimeSpan>());
        try
        {
            var watch = Stopwatch.StartNew();
            await RunAsync(restoreCommand, databaseName, dir, ct);
            var restoreSeconds = watch.Elapsed.TotalSeconds;

            await using var connection = new NpgsqlConnection(connectionString);
            await connection.OpenAsync(ct);

            /* What the seed's last steps leave and a restore does not carry: pg_restore brings no planner statistics and no visibility map (the seed ends in
               VACUUM (ANALYZE)), and each policy job's next start is the moment it was saved, so the restart in a cold step would find every job due. */
            watch.Restart();
            await using (var vacuum = new NpgsqlCommand("VACUUM (ANALYZE)", connection) { CommandTimeout = 0 }) await vacuum.ExecuteNonQueryAsync(ct);
            await DarlingSpeedBudgetState.MoveJobStartsPastThePassAsync(connection, ct);
            Console.WriteLine(FormattableString.Invariant($"Restored the seed as {databaseName} in {restoreSeconds:0} s, then VACUUM (ANALYZE) and the job starts in {watch.Elapsed.TotalSeconds:0} s."));

            await VerifyAsync(connection, manifest, countRows, ct);
            return seeded;
        }
        catch
        {
            await DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None);
            throw;
        }
    }

    /// <summary>
    /// The harness's check of a restored store. It throws, naming what differs, when the schema version is not the manifest's or the product's, the newest collection
    /// is not the saved one, the collect schema holds no planner statistics, or (with <paramref name="countRows"/>) a table's row count is not the saved one.
    /// </summary>
    internal static async Task VerifyAsync(NpgsqlConnection connection, Manifest manifest, bool countRows, CancellationToken ct)
    {
        var version = await SchemaVersionAsync(connection, ct);
        if (version != manifest.SchemaVersion) throw new InvalidOperationException($"The restored store is at schema version {version}, the save was at {manifest.SchemaVersion}: reads would time the wrong data.");
        var current = PgMigrations.Scripts[^1].Version;
        if (version != current) throw new InvalidOperationException($"The restored store is at schema version {version}, this build's is {current}: the seed key should have changed.");

        var newest = await NewestCollectionAsync(connection, ct);
        if (newest != manifest.NewestCollectionUtc) throw new InvalidOperationException($"The restored store's newest collection is {newest:o}, the save's was {manifest.NewestCollectionUtc:o}.");

        await using (var stats = new NpgsqlCommand("SELECT count(*) FROM pg_stats WHERE schemaname = 'collect'", connection))
        {
            if ((long)(await stats.ExecuteScalarAsync(ct))! == 0) throw new InvalidOperationException("The restored store has no planner statistics in the collect schema.");
        }

        if (countRows && manifest.CountsByTable is { } expected)
        {
            var actual = await CountTablesAsync(connection, ct);
            var differ = expected.Where(e => !actual.TryGetValue(e.Key, out var n) || n != e.Value).Select(e => $"{e.Key} {e.Value} saved, {(actual.TryGetValue(e.Key, out var m) ? m : -1)} restored").ToList();
            if (differ.Count > 0) throw new InvalidOperationException("The restored store's row counts differ from the save: " + string.Join("; ", differ.Take(10)));
        }
    }

    private static async Task<int> SchemaVersionAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT COALESCE(MAX(version), 0) FROM collect.darling_schema_version", connection);
        return Convert.ToInt32(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<DateTime> NewestCollectionAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT max(collection_time) FROM collect.collection_log", connection) { CommandTimeout = 0 };
        return DateTime.SpecifyKind((DateTime)(await command.ExecuteScalarAsync(ct))!, DateTimeKind.Utc);
    }

    /// <summary>An exact row count of every table of the collect schema (a hypertable's own, which counts its chunks).</summary>
    internal static async Task<Dictionary<string, long>> CountTablesAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var names = new List<string>();
        await using (var list = new NpgsqlCommand("SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'collect' AND c.relkind IN ('r', 'p') AND NOT c.relispartition ORDER BY 1", connection))
        await using (var reader = await list.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct)) names.Add(reader.GetString(0));
        }

        var counts = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var name in names)
        {
            await using var count = new NpgsqlCommand($"SELECT count(*) FROM collect.\"{name}\"", connection) { CommandTimeout = 0 };
            counts[name] = (long)(await count.ExecuteScalarAsync(ct))!;
        }

        return counts;
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 600 };
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Runs a save or restore command in <c>bash</c> (Git Bash on Windows) with the database and folder in its environment and the script's own arguments appended.</summary>
    private static async Task RunAsync(string command, string databaseName, string dir, CancellationToken ct)
    {
        var psi = new ProcessStartInfo { FileName = OperatingSystem.IsWindows() ? "bash" : "/bin/sh", RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false, CreateNoWindow = true };
        psi.ArgumentList.Add("-c");
        psi.ArgumentList.Add(command + " " + databaseName + " '" + dir.Replace('\\', '/') + "'" + (Environment.GetEnvironmentVariable("PM_FIRSTCALL_SEED_CONTAINER") is { Length: > 0 } c ? " " + c : string.Empty));
        using var process = Process.Start(psi)!;
        var output = process.StandardOutput.ReadToEndAsync(ct);
        var errors = process.StandardError.ReadToEndAsync(ct);
        await process.WaitForExitAsync(ct);
        if (process.ExitCode != 0)
        {
            var text = await output + await errors;
            throw new InvalidOperationException($"The seed save or restore command exited {process.ExitCode}: {text[Math.Max(0, text.Length - 3000)..]}");
        }
    }
}
