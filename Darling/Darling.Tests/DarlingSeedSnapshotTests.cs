/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the tests seed their own database on the DARLING_TEST_PG cluster at scale 0.01 and drop it (and the restored copy) through LiveStoreCleanup.RunOwnedAsync.
   #11715: the saved seed. They need the PostgreSQL runtime's pg_dump and pg_restore (DARLING_TEST_PGRUNTIME) and skip without it. */
public sealed class DarlingSeedSnapshotTests
{
    private const double Scale = 0.01;

    private static string? Admin => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string? RuntimeBin => Environment.GetEnvironmentVariable("DARLING_TEST_PGRUNTIME") is { Length: > 0 } root ? Path.Combine(root, "pgsql", "bin").Replace('\\', '/') : null;

    private static string Script()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            var path = Path.Combine(dir.FullName, ".github", "scripts", "darling-firstcall-seed-io.sh");
            if (File.Exists(path)) return path.Replace('\\', '/');
        }

        throw new FileNotFoundException("darling-firstcall-seed-io.sh");
    }

    private static string Command(string mode)
    {
        var admin = new NpgsqlConnectionStringBuilder(Admin!);
        return $"PM_FIRSTCALL_SEED_JOBS=1 PM_FIRSTCALL_PG_BIN='{RuntimeBin}' PM_FIRSTCALL_PG_PORT={admin.Port} PM_FIRSTCALL_PG_USER='{admin.Username}' PGPASSWORD='{admin.Password}' bash '{Script()}' {mode}";
    }

    [Fact]
    public async Task ASeededStoreRestoredFromItsDump_PassesTheHarnessCheck_AndHoldsTheSameRowsAsTheSeed()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(Admin), "Set DARLING_TEST_PG to a PostgreSQL connection string with TimescaleDB.");
        Assert.SkipWhen(RuntimeBin is null, "Set DARLING_TEST_PGRUNTIME to the pg-runtime folder (the one holding pgsql\\bin) for pg_dump and pg_restore.");
        var ct = TestContext.Current.CancellationToken;
        var dir = Path.Combine(Path.GetTempPath(), "pm-seed-snapshot-" + Guid.NewGuid().ToString("N")[..8]);
        DarlingSeeded? seeded = null;
        DarlingSeeded? restored = null;
        var ok = false;
        try
        {
            seeded = await DarlingSpeedBudgetStore.SeedAsync(Admin!, DateTime.UtcNow, Scale, phases: null, ct);
            await DarlingSeedSnapshot.SaveAsync(seeded, dir, "test-key", Scale, Command("dump"), countRows: true, ct);

            var manifest = System.Text.Json.JsonSerializer.Deserialize<DarlingSeedSnapshot.Manifest>(await File.ReadAllTextAsync(Path.Combine(dir, DarlingSeedSnapshot.ManifestName), ct))!;
            Assert.NotNull(manifest.CountsByTable);
            Assert.True(manifest.CountsByTable!.Values.Sum() > 0, "the seed wrote no rows");

            /* RestoreAsync runs the harness's own VerifyAsync with exact row counts, so a restore that loses or adds a row throws here. */
            restored = await DarlingSeedSnapshot.RestoreAsync(Admin!, dir, manifest, Command("restore"), countRows: true, ct);
            Assert.NotEqual(seeded.DatabaseName, restored.DatabaseName);
            Assert.Equal(seeded.EndUtc, restored.EndUtc);
            Assert.Equal(seeded.Servers.Count, restored.Servers.Count);

            /* The guard: the same restored store fails loudly against a manifest that names another schema version, and against one with a changed count. */
            await using var connection = new NpgsqlConnection(restored.ConnectionString);
            await connection.OpenAsync(ct);
            await Assert.ThrowsAsync<InvalidOperationException>(() => DarlingSeedSnapshot.VerifyAsync(connection, manifest with { SchemaVersion = manifest.SchemaVersion + 1 }, countRows: false, ct));
            var table = manifest.CountsByTable.Keys.First(k => manifest.CountsByTable[k] > 0);
            var changed = new Dictionary<string, long>(manifest.CountsByTable) { [table] = manifest.CountsByTable[table] + 1 };
            await Assert.ThrowsAsync<InvalidOperationException>(() => DarlingSeedSnapshot.VerifyAsync(connection, manifest with { CountsByTable = changed }, countRows: true, ct));
            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunOwnedAsync(ok, async () =>
            {
                if (restored is not null) await DarlingSpeedBudgetStore.DropAsync(restored, CancellationToken.None);
                if (seeded is not null) await DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None);
            });
            try { Directory.Delete(dir, recursive: true); }
            catch (IOException) { /* best-effort cleanup of the temp folder */ }
            catch (UnauthorizedAccessException) { /* best-effort */ }
        }
    }

    [Theory]
    [InlineData("k1", Scale, 1, "key")]
    [InlineData("k", 0.5, 1, "scale")]
    [InlineData("k", Scale, 90, "24-hour windows")]
    [InlineData("k", Scale, 1, null)]
    public void ASaveIsUsedOnlyForTheSameKeyAndScaleAndAWeekThatStillEndsAtTheClock(string key, double scale, int minutesAfterEnd, string? reason)
    {
        var end = new DateTime(2026, 12, 15, 4, 0, 0, DateTimeKind.Utc);
        var manifest = new DarlingSeedSnapshot.Manifest("k", 1, Scale, end.AddDays(-7), end, end, [], null);
        var why = DarlingSeedSnapshot.UnusableReason(manifest, key, scale, end.AddMinutes(minutesAfterEnd), "restore");
        if (reason is null) Assert.Null(why);
        else Assert.Contains(reason, why, StringComparison.Ordinal);
    }
}
