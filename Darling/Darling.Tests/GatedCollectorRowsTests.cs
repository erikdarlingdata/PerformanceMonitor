/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/* #1776 own-store: each live fact mints its own scratch database through ScratchPostgres and never touches the shared
   store's tables, so it cannot race the live collection. */

/// <summary>
/// #5249: <c>get_collection_health</c> lists the PostgreSQL collectors the server's engine does not collect, which
/// write no log row and so used to be missing from the web PG Overview. The pure helper, its wiring through the real
/// tool, the roll-up identity (the new rows feed nothing) and the page.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class GatedCollectorRowsTests
{
    private sealed class FakeCollector : ICollectorSchemaInfo
    {
        public FakeCollector(string name, CollectorTargetEngine engine = CollectorTargetEngine.PostgreSql)
        {
            Name = name;
            TargetEngine = engine;
        }

        public CollectorTargetEngine TargetEngine { get; }
        public string Name { get; }
        public string TargetTable => Name;
        public bool IncludesCollectionId => true;
        public string PrefixIdColumnName => "collection_id";
        public string PrefixTimeColumnName => "collection_time";
        public IReadOnlyList<CollectorColumn> PayloadColumns => Array.Empty<CollectorColumn>();
        public bool YieldsOnLockTimeout => false;
        public TimeSpan? PerItemWallClockBudget => null;
        public IReadOnlyList<string> StateKeys => Array.Empty<string>();
        public bool AppliesTo(CollectorTargetInfo target) => true;
    }

    private static (string Collector, string Status, string Message)[] Decode(IReadOnlyList<object> rows) =>
        rows.Select(r =>
        {
            using var doc = JsonDocument.Parse(JsonSerializer.Serialize(r));
            var e = doc.RootElement;
            Assert.Equal(new[] { "collector", "status", "message" }, e.EnumerateObject().Select(p => p.Name).ToArray());
            return (e.GetProperty("collector").GetString()!, e.GetProperty("status").GetString()!, e.GetProperty("message").GetString()!);
        }).ToArray();

    private static readonly ICollectorSchemaInfo[] Catalog =
    {
        new FakeCollector("zz_gated"),
        new FakeCollector("aa_gated"),
        new FakeCollector("mm_collected"),
        new FakeCollector("bb_logged_and_gated"),
        new FakeCollector("sql_only", CollectorTargetEngine.SqlServer),
    };

    private static string? Message(string name) => name is "zz_gated" or "aa_gated" or "bb_logged_and_gated" or "sql_only" ? "gap: " + name : null;

    [Theory]
    [InlineData("orders-sql.database.windows.net", false, "/subscriptions/x", null, null)]
    [InlineData("tcp:orders-mi.ab12cd.database.windows.net,1433", false, null, null, "Azure resource id")]
    [InlineData("sql.example.test", true, null, "projects/p/instances/i", null)]
    [InlineData("sql.example.test", true, null, null, "Google resource name")]
    [InlineData("sql.example.test", false, null, null, "Azure SQL")]
    [InlineData("orders.abc123.us-east-1.rds.amazonaws.com", false, null, null, null, true)]
    [InlineData("orders-sql.database.windows.net", false, null, null, "Azure resource id", true)]
    public void TheCloudCollectorsOfASqlServer_RunWithTheSettingOfItsCloud_AndOtherwiseNameWhatIsMissing(
        string host, bool isCloudSql, string? azureId, string? googleName, string? missing, bool isAwsRds = false)
    {
        var addresses = new CollectorAddresses(null, null, googleName, isCloudSql, azureId, host, isAwsRds);
        foreach (var name in new[] { "instance_cloud_metrics", "instance_cloud_events", "instance_cloud_state" })
        {
            Assert.Equal(missing is not null, CollectorAddresses.Missing(MonitoredEngineKind.SqlServer, addresses).Contains(name));
            var message = CollectorAddresses.MissingMessage("orders", MonitoredEngineKind.SqlServer, name, addresses);
            Assert.Equal(missing is not null, message?.Contains(missing!, StringComparison.Ordinal) == true);
            var notOnCloud = CollectorAddresses.NotOnCloudMessage("orders", MonitoredEngineKind.SqlServer, name, addresses);
            Assert.Equal(missing == "Azure SQL", notOnCloud is not null);
            Assert.All(notOnCloud is null ? [] : new[] { "Cloud SQL", "Amazon RDS", "Azure SQL" }, cloud => Assert.Contains(cloud, notOnCloud!, StringComparison.Ordinal));
        }
    }

    [Fact]
    public void AGatedCollectorAppears_ACollectedOneDoesNot_AndAGatedOneThatLoggedIsNotDuplicated()
    {
        var rows = Decode(DarlingGatedCollectorRows.Rows(
            Catalog, MonitoredEngineKind.Postgres, new HashSet<string> { "bb_logged_and_gated" }, Message));

        Assert.Equal(
            new[] { ("aa_gated", "not_collected", "gap: aa_gated"), ("zz_gated", "not_collected", "gap: zz_gated") },
            rows);
    }

    [Fact]
    public void TheRowsAreOrderedByCollectorNameOrdinal_NotByCatalogOrder()
    {
        var catalog = new ICollectorSchemaInfo[] { new FakeCollector("b_x"), new FakeCollector("B_y"), new FakeCollector("a_z"), new FakeCollector("_w") };
        var rows = Decode(DarlingGatedCollectorRows.Rows(catalog, MonitoredEngineKind.Postgres, new HashSet<string>(), n => "m " + n));

        Assert.Equal(new[] { "B_y", "_w", "a_z", "b_x" }, rows.Select(r => r.Collector).ToArray());
    }

    [Theory]
    [InlineData(MonitoredEngineKind.SqlServer)]
    [InlineData(null)]
    [InlineData("a-token-from-a-newer-build")]
    public void AServerThatIsNotKnownToBePostgreSql_GetsNoRows(string? engineKind)
    {
        Assert.Empty(DarlingGatedCollectorRows.Rows(Catalog, engineKind, new HashSet<string>(), Message));
    }

    [Fact]
    public void TheRealCatalog_ListsExactlyWhatTheCapabilityAnswerSays_OnStockAndOnAurora()
    {
        foreach (var kind in new[] { MonitoredEngineKind.Postgres, MonitoredEngineKind.AuroraPostgres })
        {
            var listed = Decode(DarlingGatedCollectorRows.Rows(
                CollectorCatalog.All, kind, new HashSet<string>(),
                n => CollectorEngineCapability.NotCollectedMessage("alpha-a", 0, kind, n, awsRdsKind: AwsRdsKind.None))).Select(r => r.Collector).ToArray();
            var expected = CollectorCatalog.All
                .Where(d => d.TargetEngine == CollectorTargetEngine.PostgreSql && !CollectorEngineCapability.IsCollectedOnEngineKind(d, kind))
                .Select(d => d.Name).OrderBy(n => n, StringComparer.Ordinal).ToArray();

            /* #12055: Aurora has no permanent gap now that pg_wait_sampling runs there, so only stock PostgreSQL must list some. */
            if (kind == MonitoredEngineKind.Postgres)
            {
                Assert.NotEmpty(expected);
            }

            Assert.Equal(expected, listed);
        }
    }

    // ───────────────────────── the page ─────────────────────────

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-gated-collectors-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page scripts cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(30000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the gated-collectors harness did not finish in 30 s");
            }

            Assert.True(proc.ExitCode == 0, "the gated-collectors harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    [Fact]
    public void ThePgOverview_PaintsANotCollectedRowNeutrally_WithItsSentence_AndAddsNoColumnWithoutOne()
    {
        var run = RunHarness();

        var with = run.GetProperty("withGated");
        var heads = with.GetProperty("heads").EnumerateArray().Select(h => h.GetString()).ToArray();
        Assert.Equal("Message", heads[^1]);
        var rows = with.GetProperty("rows").EnumerateArray().ToArray();
        Assert.Equal(2, rows.Length);

        var gated = rows[1].EnumerateArray().ToArray();
        Assert.Equal("pg_wait_stats", gated[0].GetProperty("text").GetString());
        Assert.Equal("not collected", gated[1].GetProperty("text").GetString());
        Assert.Contains("sev-Unknown", gated[1].GetProperty("cls").GetString(), StringComparison.Ordinal);
        Assert.DoesNotContain("sev-Critical", gated[1].GetProperty("cls").GetString(), StringComparison.Ordinal);
        Assert.DoesNotContain("sev-Warning", gated[1].GetProperty("cls").GetString(), StringComparison.Ordinal);
        Assert.Contains("does not run on that engine", gated[^1].GetProperty("text").GetString(), StringComparison.Ordinal);

        Assert.Equal("sev-Healthy", rows[0].EnumerateArray().ToArray()[1].GetProperty("cls").GetString());

        /* #13585: an unavailable reply that lists a collector with no run still draws it. */
        var noRun = Assert.Single(run.GetProperty("onlyNoRun").GetProperty("rows").EnumerateArray()).EnumerateArray().ToArray();
        Assert.Equal("index_object_stats", noRun[0].GetProperty("text").GetString());
        Assert.Equal("NO RECENT RUN", noRun[1].GetProperty("text").GetString());
        Assert.Contains("sev-Unknown", noRun[1].GetProperty("cls").GetString(), StringComparison.Ordinal);

        foreach (var arm in new[] { "withoutGated", "sqlServerWithout" })
        {
            var h = run.GetProperty(arm).GetProperty("heads").EnumerateArray().Select(x => x.GetString()).ToArray();
            Assert.DoesNotContain("Message", h);
        }
    }
}

/* #1776 own-store: each fact mints its own scratch database through ScratchPostgres and never touches the shared store. */

/// <summary>The same facts through the real tool against a store.</summary>
public sealed class GatedCollectorRowsLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private sealed record Rig(NpgsqlConnection Connection, NpgsqlDataSource Postgres);

    private static async Task RegisterAsync(NpgsqlConnection c, int id, string name, string? kind, int? major, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, postgres_major_version, created_date, modified_date)
            VALUES ($1, $2, $2, TRUE, $3, $4, $5, $5)
            ON CONFLICT (server_id) DO UPDATE SET engine_kind = EXCLUDED.engine_kind
            """, c);
        cmd.Parameters.AddWithValue(id);
        cmd.Parameters.AddWithValue(name);
        cmd.Parameters.AddWithValue(kind is null ? DBNull.Value : kind);
        cmd.Parameters.AddWithValue(major.HasValue ? major.Value : DBNull.Value);
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task LogAsync(NpgsqlConnection c, int id, string server, string collector, int minutesAgo, CancellationToken ct, int rows = 10)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected)
            VALUES ($1, $2, $3, $4, $5, 'SUCCESS', 100, $6)
            """, c);
        cmd.Parameters.AddWithValue(CollectionIdGenerator.Next());
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-minutesAgo), DateTimeKind.Unspecified));
        cmd.Parameters.AddWithValue(id);
        cmd.Parameters.AddWithValue(server);
        cmd.Parameters.AddWithValue(collector);
        cmd.Parameters.AddWithValue(rows);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task SetKindAsync(NpgsqlConnection c, int id, string? kind, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand("UPDATE servers SET engine_kind = $2 WHERE server_id = $1", c);
        cmd.Parameters.AddWithValue(id);
        cmd.Parameters.AddWithValue(kind is null ? DBNull.Value : kind);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<(string Json, JsonDocument Doc)> DefaultHealthAsync(NpgsqlDataSource postgres, string server, CancellationToken ct)
    {
        var json = await DarlingMcpDataTools.GetCollectionHealth(postgres, server, cancellationToken: ct);
        return (json, JsonDocument.Parse(json));
    }

    /// <summary>The row-per-collector answer: with the reply budget when <paramref name="full"/>, else uncut as the web asks for it.</summary>
    private static async Task<(string Json, JsonDocument Doc)> HealthAsync(NpgsqlDataSource postgres, string server, bool full, CancellationToken ct)
    {
        var json = await DarlingMcpDataTools.GetCollectionHealth(postgres, server, full_detail: true, logger: null, collector_name: null, hours_back: null, responseByteBudget: full ? McpResponseBudget.DefaultBytes : null, ct);
        return (json, JsonDocument.Parse(json));
    }

    private static string[] Names(JsonElement collectors) =>
        collectors.EnumerateArray().Select(r => r.GetProperty("collector").GetString()!).ToArray();

    /// <summary>The payload with <c>collectors</c> and the memo's age taken out: everything a roll-up could have read.</summary>
    private static string Rollups(JsonDocument doc)
    {
        var map = new SortedDictionary<string, string>(StringComparer.Ordinal);
        foreach (var p in doc.RootElement.EnumerateObject())
        {
            /* collectors_returned / collectors_total (#6180) count the collectors array itself, gated rows included, so they
               move with it exactly as the array does; the test below holds them to the array's own length instead. */
            if (p.Name is "collectors" or "collectors_returned" or "collectors_total" or "collection_health_age_seconds") continue;
            /* collector_detail_note names the gated rows the array carries (how many sit below as not collected), so it moves with
               the array too; the test below holds it to the array's own composition instead. */
            if (p.Name is "collector_detail_note") continue;
            map[p.Name] = p.Value.GetRawText();
        }

        return string.Join("\n", map.Select(kv => kv.Key + "=" + kv.Value));
    }

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the gated-collector health pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            await body(connection, postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    [Fact]
    public async Task AStockPostgresServer_ListsItsKindGatedCollectors_AfterTheLogRows_ByName_AndNotOnesThatLogged()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            const int id = 524_901;
            const string server = "gated-alpha-a";
            await RegisterAsync(connection, id, server, MonitoredEngineKind.Postgres, 15, ct);
            // pg_wait_stats is gated on stock PostgreSQL but DID log here. Since #6912 a collector the engine never runs reads
            // not_collected whatever it logged, so it is listed after the running rows and not counted among them.
            foreach (var name in new[] { "pg_database_stats", "pg_lock_stats", "pg_wait_stats" })
                await LogAsync(connection, id, server, name, 5, ct);

            var expectedGated = CollectorCatalog.All
                .Where(d => d.TargetEngine == CollectorTargetEngine.PostgreSql && (!CollectorEngineCapability.IsCollectedOnEngineKind(d, MonitoredEngineKind.Postgres) || CollectorEngineCapability.NeedsAwsRdsEndpoint(d, MonitoredEngineKind.Postgres) || d.Name == "pg_io_stats"))
                .Select(d => d.Name).Where(n => n != "pg_wait_stats")
                .Union(CollectorAddresses.Missing(MonitoredEngineKind.Postgres, new CollectorAddresses(null, null))).OrderBy(n => n, StringComparer.Ordinal).ToArray();
            // #12289, #12296: pg_cpu_utilization and pg_wait_insights run on plain RDS, whose kind is this same "postgres", so the kind no longer gates them.
            // This server has no run of either on record, which is what a self-hosted server looks like, so they are still listed as not collected.
            Assert.Contains("pg_cpu_utilization", expectedGated);
            Assert.Contains("pg_wait_insights", expectedGated);
            // #12027: the stored major (15) rides the per-server read too, so pg_io_stats (PostgreSQL 16 or later) is listed as the fleet form lists it.
            Assert.Contains("pg_io_stats", expectedGated);
            // #12875, #12844: this server has no Patroni and no PgBouncer address.
            Assert.Contains("pg_patroni_cluster", expectedGated);
            Assert.Contains("pg_pgbouncer_pools", expectedGated);

            foreach (var full in new[] { false, true })
            {
                var (_, doc) = await HealthAsync(postgres, server, full, ct);
                using (doc)
                {
                    var collectors = doc.RootElement.GetProperty("collectors");
                    var names = Names(collectors);
                    var logged = names.Take(2).ToArray();
                    Assert.Equal(new[] { "pg_database_stats", "pg_lock_stats" }, logged.OrderBy(n => n, StringComparer.Ordinal).ToArray());
                    Assert.Equal(expectedGated.Append("pg_wait_stats").ToArray(), names.Skip(2).ToArray());
                    Assert.Equal(1, names.Count(n => n == "pg_wait_stats"));

                    foreach (var row in collectors.EnumerateArray().Skip(2))
                    {
                        // The same three keys in the full, compact and partial shapes alike: no counts, no times.
                        Assert.Equal(new[] { "collector", "status", "message" }, row.EnumerateObject().Select(p => p.Name).ToArray());
                        Assert.Equal("not_collected", row.GetProperty("status").GetString());
                        var name = row.GetProperty("collector").GetString()!;
                        Assert.Equal(
                            CollectorEngineCapability.NotCollectedMessage(server, 0, MonitoredEngineKind.Postgres, name, awsRdsKind: AwsRdsKind.None, postgresMajorVersion: 15)
                            ?? CollectorEngineCapability.RdsEndpointGapMessage(server, MonitoredEngineKind.Postgres, name, ranRecently: false)
                            ?? CollectorAddresses.MissingMessage(server, MonitoredEngineKind.Postgres, name, new CollectorAddresses(null, null)),
                            row.GetProperty("message").GetString());
                    }
                }
            }
        });
    }

    [Fact]
    public async Task AnAuroraServer_ListsNoGatedCollector_NeitherTheSamplerNorTheAuroraOnlyReaders()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            const int id = 524_902;
            const string server = "gated-alpha-b";
            await RegisterAsync(connection, id, server, MonitoredEngineKind.AuroraPostgres, 16, ct);
            await LogAsync(connection, id, server, "pg_database_stats", 5, ct);

            var (_, doc) = await HealthAsync(postgres, server, false, ct);
            using (doc)
            {
                var names = Names(doc.RootElement.GetProperty("collectors"));
                /* #12055: the sampler arm runs on Aurora, so it is no longer a permanent gap there. */
                Assert.DoesNotContain("pg_wait_sampling", names);
                Assert.DoesNotContain("pg_wait_stats", names);
                Assert.DoesNotContain("pg_cpu_utilization", names);
            }
        });
    }

    [Fact]
    public async Task TheGatedRowsFeedNoRollup_EveryOtherKeyIsIdenticalWithAndWithoutThem_AndStoredCaveatsStayIntact()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            const int id = 524_903;
            const string server = "gated-alpha-c";
            await RegisterAsync(connection, id, server, MonitoredEngineKind.Postgres, 15, ct);
            foreach (var name in new[] { "pg_database_stats", "pg_lock_stats", "pg_session_states" })
                for (var i = 0; i < 4; i++)
                    await LogAsync(connection, id, server, name, 3 + i * 30, ct);
            await CollectionCaveatStore.ApplyPassAsync(
                postgres, id, new[] { new CollectionCaveatStore.UnreadFamily("waits", "timeout") }, DateTime.UtcNow, null, ct);

            foreach (var full in new[] { false, true })
            {
                await SetKindAsync(connection, id, MonitoredEngineKind.Postgres, ct);
                var (_, withGated) = await HealthAsync(postgres, server, full, ct);
                await SetKindAsync(connection, id, null, ct);
                var (_, without) = await HealthAsync(postgres, server, full, ct);
                using (withGated)
                using (without)
                {
                    var gatedNames = Names(withGated.RootElement.GetProperty("collectors"));
                    var plainNames = Names(without.RootElement.GetProperty("collectors"));
                    Assert.True(gatedNames.Length > plainNames.Length, "the PostgreSQL arm must have appended rows");
                    Assert.Equal(plainNames, gatedNames.Take(plainNames.Length).ToArray());

                    // Same log rows in the same order, byte for byte.
                    Assert.Equal(
                        string.Join(",", without.RootElement.GetProperty("collectors").EnumerateArray().Select(r => r.GetRawText())),
                        string.Join(",", withGated.RootElement.GetProperty("collectors").EnumerateArray().Take(plainNames.Length).Select(r => r.GetRawText())));

                    // sweep_pressure, alert_read_health, stored_caveats and every other key.
                    Assert.Equal(Rollups(without), Rollups(withGated));
                    // The counts note follows the array: with the gated rows appended it says how many sit below as not
                    // collected, so its count and collectors_total describe the same list; without them it says nothing of the kind.
                    var gatedNote = withGated.RootElement.GetProperty("collector_detail_note").GetString()!;
                    var plainNote = without.RootElement.GetProperty("collector_detail_note").GetString()!;
                    if (full)
                    {
                        Assert.Equal(plainNote, gatedNote);
                    }
                    else
                    {
                        Assert.Contains($"{CountText.Plural(gatedNames.Length - plainNames.Length, "more row")} below", gatedNote, StringComparison.Ordinal);
                        Assert.Contains("not collected on this server", gatedNote, StringComparison.Ordinal);
                        Assert.DoesNotContain("not collected on this server", plainNote, StringComparison.Ordinal);
                        Assert.StartsWith(plainNote[..plainNote.IndexOf(" Pass full_detail=true", StringComparison.Ordinal)], gatedNote, StringComparison.Ordinal);
                    }
                    foreach (var answer in new[] { withGated, without })
                    {
                        var served = answer.RootElement.GetProperty("collectors").GetArrayLength();
                        Assert.Equal(served, answer.RootElement.GetProperty("collectors_returned").GetInt32());
                        Assert.Equal(served, answer.RootElement.GetProperty("collectors_total").GetInt32());
                    }

                    Assert.Single(withGated.RootElement.GetProperty("stored_caveats").EnumerateArray());
                    Assert.Single(without.RootElement.GetProperty("stored_caveats").EnumerateArray());
                }
            }
        });
    }

    [Fact]
    public async Task ASqlServerServer_IsUnchanged_AndAPostgresServerWithNoLogRowsStillAnswersUnavailable()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            const int sqlId = 524_904;
            const string sqlServer = "gated-alpha-d";
            await RegisterAsync(connection, sqlId, sqlServer, MonitoredEngineKind.SqlServer, null, ct);
            await LogAsync(connection, sqlId, sqlServer, "wait_stats", 5, ct);

            var (_, doc) = await HealthAsync(postgres, sqlServer, false, ct);
            using (doc)
            {
                Assert.Equal(new[] { "wait_stats" }, Names(doc.RootElement.GetProperty("collectors")));
            }

            const int pgId = 524_905;
            const string pgServer = "gated-alpha-e";
            await RegisterAsync(connection, pgId, pgServer, MonitoredEngineKind.Postgres, 15, ct);
            var empty = await DarlingMcpDataTools.GetCollectionHealth(postgres, pgServer, cancellationToken: ct);
            using var emptyDoc = JsonDocument.Parse(empty);
            Assert.Equal("unavailable", emptyDoc.RootElement.GetProperty("status").GetString());
            Assert.False(emptyDoc.RootElement.TryGetProperty("collectors", out _));
        });
    }

    private static async Task PlantHadrAsync(NpgsqlConnection c, int id, string server, bool hadr, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, is_hadr_enabled)
            VALUES ($1, $2, $3, $4, $5)
            """, c);
        cmd.Parameters.AddWithValue(CollectionIdGenerator.Next());
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
        cmd.Parameters.AddWithValue(id);
        cmd.Parameters.AddWithValue(server);
        cmd.Parameters.AddWithValue(hadr);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task ASqlServerWithoutAlwaysOn_ListsTheTwoAgCollectorsAsNotApplicable_AndOneWithAlwaysOnOrNoPropertiesDoesNot()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            /* Click-through 5: the two AG collectors run and log HEALTHY with zero rows on a SQL Server that has no
               Always On. The server's latest properties row saying so turns them into not_collected rows. */
            string[] ag = { "ag_database_replica_states", "ag_replica_states" };
            async Task LogAllAsync(int id, string server)
            {
                await RegisterAsync(connection, id, server, MonitoredEngineKind.SqlServer, null, ct);
                await LogAsync(connection, id, server, "wait_stats", 5, ct);
                foreach (var name in ag) await LogAsync(connection, id, server, name, 5, ct);
            }

            async Task<JsonElement[]> RowsAsync(string server, bool full)
            {
                var (_, doc) = await HealthAsync(postgres, server, full, ct);
                using (doc)
                {
                    return doc.RootElement.GetProperty("collectors").EnumerateArray().Select(r => r.Clone()).ToArray();
                }
            }

            const int offId = 524_911;
            await LogAllAsync(offId, "alwayson-off");
            await PlantHadrAsync(connection, offId, "alwayson-off", false, ct);
            const int onId = 524_912;
            await LogAllAsync(onId, "alwayson-on");
            await PlantHadrAsync(connection, onId, "alwayson-on", true, ct);
            const int noneId = 524_913;
            await LogAllAsync(noneId, "alwayson-unknown");

            foreach (var full in new[] { false, true })
            {
                var off = await RowsAsync("alwayson-off", full);
                Assert.Equal(1, off.Count(r => r.GetProperty("collector").GetString() == "wait_stats"));
                foreach (var name in ag)
                {
                    var row = off.Single(r => r.GetProperty("collector").GetString() == name);
                    Assert.Equal("not_collected", row.GetProperty("status").GetString());
                    Assert.Equal(DarlingGatedCollectorRows.AlwaysOnOffMessage, row.GetProperty("message").GetString());
                    Assert.Equal(new[] { "collector", "status", "message" }, row.EnumerateObject().Select(p => p.Name).ToArray());
                }

                foreach (var server in new[] { "alwayson-on", "alwayson-unknown" })
                {
                    var rows = await RowsAsync(server, full);
                    Assert.Equal(3, rows.Length);
                    Assert.DoesNotContain(rows, r => r.GetProperty("status").GetString() == "not_collected");
                }
            }
        });
    }

    /// <summary>One database's row in a server's newest <c>query_store_health</c> capture: the readable-secondary bit is <c>readonly_reason</c> 8.</summary>
    private static async Task CaptureAsync(NpgsqlConnection c, int id, string server, DateTime captureTime, string database, int readonlyReason, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, desired_state, readonly_reason,
                                            current_storage_size_mb, max_storage_size_mb, size_based_cleanup_mode, stale_query_threshold_days,
                                            max_plans_per_query, interval_length_minutes, query_capture_mode, wait_stats_capture_mode)
            VALUES ($1, $2, $3, $4, $5, $6, 'READ_WRITE', $7, 100, 1000, 'AUTO', 30, 200, 60, 'AUTO', 'ON')
            """, c);
        cmd.Parameters.AddWithValue(CollectionIdGenerator.Next());
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(captureTime, DateTimeKind.Unspecified));
        cmd.Parameters.AddWithValue(id);
        cmd.Parameters.AddWithValue(server);
        cmd.Parameters.AddWithValue(database);
        cmd.Parameters.AddWithValue((readonlyReason & 8) != 0 ? "READ_ONLY" : "READ_WRITE");
        cmd.Parameters.AddWithValue(readonlyReason);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task ASqlServerThatIsAReadableSecondaryForEveryQueryStoreDatabase_ListsQueryStoreHintsAsNotCollectedWithTheReason_AndAPrimaryDoesNot()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            /* #8361: on a server whose every Query Store database is a readable secondary the scheduler does not run
               query_store_hints, so its logged row would read as a run that needs a look. The newest health capture saying so turns
               it into a not_collected row carrying the readable-secondary sentence. A primary, and a server with one database Query
               Store is still read for, keep the ordinary row. */
            var capture = DateTime.UtcNow.AddMinutes(-3);
            async Task LogAllAsync(int id, string server, params int[] readonlyReasons)
            {
                await RegisterAsync(connection, id, server, MonitoredEngineKind.SqlServer, null, ct);
                await LogAsync(connection, id, server, "wait_stats", 5, ct);
                await LogAsync(connection, id, server, "query_store_hints", 5, ct);
                for (var i = 0; i < readonlyReasons.Length; i++)
                {
                    await CaptureAsync(connection, id, server, capture, $"db{i + 1}", readonlyReasons[i], ct);
                }
            }

            async Task<JsonElement[]> RowsAsync(string server, bool full)
            {
                var (_, doc) = await HealthAsync(postgres, server, full, ct);
                using (doc)
                {
                    return doc.RootElement.GetProperty("collectors").EnumerateArray().Select(r => r.Clone()).ToArray();
                }
            }

            const int secondaryId = 524_921;
            await LogAllAsync(secondaryId, "qs-secondary", 8, 8);
            const int primaryId = 524_922;
            await LogAllAsync(primaryId, "qs-primary", 0, 0);
            const int mixedId = 524_923;
            await LogAllAsync(mixedId, "qs-mixed", 8, 0);

            /* The sentence the Query Store reads already answer with on this server; the health row carries the same one. */
            var reason = await DarlingQueryStoreReadableSecondary.MessageAsync(postgres, secondaryId, "qs-secondary", 30, ct);
            Assert.NotNull(reason);

            foreach (var full in new[] { false, true })
            {
                var rows = await RowsAsync("qs-secondary", full);
                Assert.Equal(1, rows.Count(r => r.GetProperty("collector").GetString() == "wait_stats"));
                var hints = rows.Single(r => r.GetProperty("collector").GetString() == "query_store_hints");
                Assert.Equal("not_collected", hints.GetProperty("status").GetString());
                Assert.Equal(reason, hints.GetProperty("message").GetString());
                Assert.Equal(new[] { "collector", "status", "message" }, hints.EnumerateObject().Select(p => p.Name).ToArray());

                foreach (var server in new[] { "qs-primary", "qs-mixed" })
                {
                    var other = await RowsAsync(server, full);
                    Assert.Equal(2, other.Length);
                    Assert.DoesNotContain(other, r => r.GetProperty("status").GetString() == "not_collected");
                }
            }
        });
    }

    /// <summary>The newest <c>server_properties</c> row's role, as the collector writes it (PRIMARY, SECONDARY, Standalone).</summary>
    private static async Task RoleAsync(NpgsqlConnection c, int id, string server, string role, TimeSpan age, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, ag_replica_role) VALUES ($1, $2, $3, $4, $5)", c);
        cmd.Parameters.AddWithValue(CollectionIdGenerator.Next());
        cmd.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow - age, DateTimeKind.Unspecified));
        cmd.Parameters.AddWithValue(id);
        cmd.Parameters.AddWithValue(server);
        cmd.Parameters.AddWithValue(role);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>A schedule row that disables <paramref name="collector"/> for the server, the way an operator does for a secondary's Query Store collectors.</summary>
    private static async Task DisableAsync(NpgsqlConnection c, int id, string collector, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            "INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes, retention_days, enabled) VALUES ($1, $2, 60, 30, FALSE)", c);
        cmd.Parameters.AddWithValue(id);
        cmd.Parameters.AddWithValue(collector);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task AFrozenCaptureOnAPrimary_WhoseQueryStoreHealthIsDisabled_KeepsTheOrdinaryHintsRow()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            /* The capture flags every database as a readable secondary, but query_store_health is disabled for the server, so
               nothing refreshes it, and the newest role says the server is now the primary: the gate does not hold, and the
               health row must agree with the gate. The same facts with the collector enabled keep the capture in charge. */
            var old = TimeSpan.FromDays(2);
            const int frozenId = 524_924;
            await RegisterAsync(connection, frozenId, "qs-frozen", MonitoredEngineKind.SqlServer, null, ct);
            await LogAsync(connection, frozenId, "qs-frozen", "query_store_hints", 5, ct);
            await CaptureAsync(connection, frozenId, "qs-frozen", DateTime.UtcNow - old, "db1", 8, ct);
            await CaptureAsync(connection, frozenId, "qs-frozen", DateTime.UtcNow - old, "db2", 8, ct);
            await RoleAsync(connection, frozenId, "qs-frozen", "PRIMARY", TimeSpan.FromMinutes(5), ct);
            await DisableAsync(connection, frozenId, "query_store_health", ct);

            const int liveId = 524_925;
            await RegisterAsync(connection, liveId, "qs-refreshing", MonitoredEngineKind.SqlServer, null, ct);
            await LogAsync(connection, liveId, "qs-refreshing", "query_store_hints", 5, ct);
            await CaptureAsync(connection, liveId, "qs-refreshing", DateTime.UtcNow - old, "db1", 8, ct);
            await CaptureAsync(connection, liveId, "qs-refreshing", DateTime.UtcNow - old, "db2", 8, ct);
            await RoleAsync(connection, liveId, "qs-refreshing", "PRIMARY", TimeSpan.FromMinutes(5), ct);

            var (_, frozen) = await HealthAsync(postgres, "qs-frozen", false, ct);
            using (frozen)
            {
                var row = frozen.RootElement.GetProperty("collectors").EnumerateArray().Single(r => r.GetProperty("collector").GetString() == "query_store_hints");
                Assert.NotEqual("not_collected", row.GetProperty("status").GetString());
            }

            var (_, refreshing) = await HealthAsync(postgres, "qs-refreshing", false, ct);
            using (refreshing)
            {
                var row = refreshing.RootElement.GetProperty("collectors").EnumerateArray().Single(r => r.GetProperty("collector").GetString() == "query_store_hints");
                Assert.Equal("not_collected", row.GetProperty("status").GetString());
            }
        });
    }

    [Fact]
    public async Task AFrozenCaptureOnAReadableStandby_WhoseRoleCarriesNoAvailabilityGroupAnswer_ListsTheHintsRowAsNotCollected_ForOneServerAndAcrossTheFleet()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            /* A readable standby outside any availability group: query_store_health disabled, its capture frozen weeks ago with every
               database a readable secondary, and no Availability Group role in server_properties. The capture is the only evidence,
               the Query Store reads judge it, and the gate holds the collector, so the row says so: for the server alone (which has a
               logged run in the window) and under the fleet form (where a server with no run is asked). */
            var old = TimeSpan.FromDays(19);
            const int rowId = 524_926;
            await RegisterAsync(connection, rowId, "qs-standby", MonitoredEngineKind.SqlServer, null, ct);
            await LogAsync(connection, rowId, "qs-standby", "query_store_hints", 5, ct);
            await LogAsync(connection, rowId, "qs-standby", "query_store", 2, ct, rows: 0);
            await CaptureAsync(connection, rowId, "qs-standby", DateTime.UtcNow - old, "db1", 8, ct);
            await CaptureAsync(connection, rowId, "qs-standby", DateTime.UtcNow - old, "db2", 8, ct);
            await DisableAsync(connection, rowId, "query_store_health", ct);

            const int fleetId = 524_927;
            await RegisterAsync(connection, fleetId, "qs-standby-fleet", MonitoredEngineKind.SqlServer, null, ct);
            await LogAsync(connection, fleetId, "qs-standby-fleet", "query_store", 2, ct, rows: 0);
            await CaptureAsync(connection, fleetId, "qs-standby-fleet", DateTime.UtcNow - old, "db1", 8, ct);
            await DisableAsync(connection, fleetId, "query_store_health", ct);

            var (_, single) = await HealthAsync(postgres, "qs-standby", false, ct);
            using (single)
            {
                var row = single.RootElement.GetProperty("collectors").EnumerateArray().Single(r => r.GetProperty("collector").GetString() == "query_store_hints");
                Assert.Equal("not_collected", row.GetProperty("status").GetString());
                Assert.Contains("readable secondary", row.GetProperty("message").GetString(), StringComparison.Ordinal);
            }

            var json = await DarlingMcpDataTools.GetCollectionHealth(postgres, "*", collector_name: "query_store_hints", hours_back: 24, cancellationToken: ct);
            using var doc = JsonDocument.Parse(json);
            Assert.DoesNotContain(doc.RootElement.GetProperty("servers").EnumerateArray(), s => s.GetProperty("server_name").GetString() == "qs-standby-fleet");
            var fleet = Assert.Single(doc.RootElement.GetProperty("not_applicable").EnumerateArray(), s => s.GetProperty("server_name").GetString() == "qs-standby-fleet");
            Assert.Contains("readable secondary", fleet.GetProperty("reason").GetString(), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task TheFleetForm_ListsAReadableSecondaryUnderNotApplicable_WithTheReason_AndAPrimaryWithNoRunUnderNoRun()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            /* Neither server has a query_store_hints run in the window. The secondary is skipped by the gate and carries the
               readable-secondary sentence; the primary has not run for some other reason and stays a no_run_in_window row. */
            const int secondaryId = 524_926;
            await RegisterAsync(connection, secondaryId, "qs-fleet-secondary", MonitoredEngineKind.SqlServer, null, ct);
            await CaptureAsync(connection, secondaryId, "qs-fleet-secondary", DateTime.UtcNow.AddMinutes(-3), "db1", 8, ct);
            const int primaryId = 524_927;
            await RegisterAsync(connection, primaryId, "qs-fleet-primary", MonitoredEngineKind.SqlServer, null, ct);
            await CaptureAsync(connection, primaryId, "qs-fleet-primary", DateTime.UtcNow.AddMinutes(-3), "db1", 0, ct);

            var reason = await DarlingQueryStoreReadableSecondary.MessageAsync(postgres, secondaryId, "qs-fleet-secondary", 30, ct);
            Assert.NotNull(reason);

            var json = await DarlingMcpDataTools.GetCollectionHealth(postgres, "*", collector_name: "query_store_hints", hours_back: 24, cancellationToken: ct);
            using var doc = JsonDocument.Parse(json);
            var servers = doc.RootElement.GetProperty("servers").EnumerateArray().ToArray();
            var notApplicable = doc.RootElement.GetProperty("not_applicable").EnumerateArray().ToArray();

            var primary = Assert.Single(servers, s => s.GetProperty("server_name").GetString() == "qs-fleet-primary");
            Assert.Equal("no_run_in_window", primary.GetProperty("outcome").GetString());
            Assert.DoesNotContain(servers, s => s.GetProperty("server_name").GetString() == "qs-fleet-secondary");

            var secondary = Assert.Single(notApplicable, s => s.GetProperty("server_name").GetString() == "qs-fleet-secondary");
            Assert.Equal(reason, secondary.GetProperty("reason").GetString());
            Assert.Equal(1, doc.RootElement.GetProperty("servers_not_applicable").GetInt32());
            Assert.Equal(1, doc.RootElement.GetProperty("servers_with_no_run").GetInt32());
        });
    }

    [Fact]
    public async Task TheFleetForm_AsksTheStoreAFixedNumberOfTimesForTheReadableSecondaryReasons_WhateverTheFleetSize()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            /* Six enabled servers, none with a query_store_hints run in the window: two readable secondaries (one with a frozen
               capture whose query_store_health is disabled and whose newest role reads PRIMARY, so it is not gated), a primary, a
               server with no facts at all, a PostgreSQL target the engine gap already lists, and a secondary whose capture refreshes.
               The health route answers outside admission, so the reasons must cost a fixed number of store commands: one read of
               the schedule rows and at most four set-based reads for the facts, whatever the fleet's size, and none for the engine-gated server. */
            var capture = DateTime.UtcNow.AddMinutes(-3);
            var old = DateTime.UtcNow.AddDays(-2);
            const int secondaryId = 524_931;
            await RegisterAsync(connection, secondaryId, "qs-fleet-a-secondary", MonitoredEngineKind.SqlServer, null, ct);
            await CaptureAsync(connection, secondaryId, "qs-fleet-a-secondary", capture, "db1", 8, ct);
            await CaptureAsync(connection, secondaryId, "qs-fleet-a-secondary", capture, "db2", 8, ct);
            const int frozenId = 524_932;
            await RegisterAsync(connection, frozenId, "qs-fleet-b-frozen", MonitoredEngineKind.SqlServer, null, ct);
            await CaptureAsync(connection, frozenId, "qs-fleet-b-frozen", old, "db1", 8, ct);
            await RoleAsync(connection, frozenId, "qs-fleet-b-frozen", "PRIMARY", TimeSpan.FromMinutes(5), ct);
            await DisableAsync(connection, frozenId, "query_store_health", ct);
            const int primaryId = 524_933;
            await RegisterAsync(connection, primaryId, "qs-fleet-c-primary", MonitoredEngineKind.SqlServer, null, ct);
            await CaptureAsync(connection, primaryId, "qs-fleet-c-primary", capture, "db1", 0, ct);
            const int bareId = 524_934;
            await RegisterAsync(connection, bareId, "qs-fleet-d-bare", MonitoredEngineKind.SqlServer, null, ct);
            const int postgresId = 524_935;
            await RegisterAsync(connection, postgresId, "qs-fleet-e-postgres", MonitoredEngineKind.Postgres, 17, ct);
            const int secondaryTwoId = 524_936;
            await RegisterAsync(connection, secondaryTwoId, "qs-fleet-f-secondary", MonitoredEngineKind.SqlServer, null, ct);
            await CaptureAsync(connection, secondaryTwoId, "qs-fleet-f-secondary", capture, "db1", 8, ct);

            var reasonA = await DarlingQueryStoreReadableSecondary.MessageAsync(postgres, secondaryId, "qs-fleet-a-secondary", 30, ct);
            var reasonF = await DarlingQueryStoreReadableSecondary.MessageAsync(postgres, secondaryTwoId, "qs-fleet-f-secondary", 30, ct);
            Assert.NotNull(reasonA);
            Assert.NotNull(reasonF);

            /* A data source whose commands are counted. The data source's own connection string leaves the password out, so it is
               put back from the base string the scratch database shares its login with. */
            var counting = new CommandCountingLoggerFactory();
            var counted = new NpgsqlConnectionStringBuilder(postgres.ConnectionString) { Password = new NpgsqlConnectionStringBuilder(ConnectionString!).Password };
            await using var countedPostgres = new NpgsqlDataSourceBuilder(counted.ConnectionString).UseLoggerFactory(counting).Build();
            counting.Provider.Reset();
            var json = await DarlingMcpDataTools.GetCollectionHealth(countedPostgres, "*", collector_name: "query_store_hints", hours_back: 24, cancellationToken: ct);
            using var doc = JsonDocument.Parse(json);
            Assert.True(doc.RootElement.TryGetProperty("not_applicable", out _), json);

            string[] NamesOf(string property) => doc.RootElement.GetProperty(property).EnumerateArray().Select(s => s.GetProperty("server_name").GetString()!).OrderBy(n => n, StringComparer.Ordinal).ToArray();
            Assert.Equal(new[] { "qs-fleet-a-secondary", "qs-fleet-e-postgres", "qs-fleet-f-secondary" }, NamesOf("not_applicable"));
            Assert.Equal(new[] { "qs-fleet-b-frozen", "qs-fleet-c-primary", "qs-fleet-d-bare" }, NamesOf("servers"));
            Assert.All(doc.RootElement.GetProperty("servers").EnumerateArray(), s => Assert.Equal("no_run_in_window", s.GetProperty("outcome").GetString()));
            var notApplicable = doc.RootElement.GetProperty("not_applicable").EnumerateArray().ToDictionary(s => s.GetProperty("server_name").GetString()!, s => s.GetProperty("reason").GetString());
            Assert.Equal(reasonA, notApplicable["qs-fleet-a-secondary"]);
            Assert.Equal(reasonF, notApplicable["qs-fleet-f-secondary"]);
            Assert.Equal(3, doc.RootElement.GetProperty("servers_with_no_run").GetInt32());
            Assert.Equal(3, doc.RootElement.GetProperty("servers_not_applicable").GetInt32());

            /* The schedule rows are read once for the whole fleet. The facts take two statements, each once more for all servers whose
               newest rows lie before the first look back (here the bare and the frozen server). */
            Assert.Equal(1, counting.Provider.CountContaining("config_collector_schedules"));
            Assert.Equal(4, counting.Provider.CountContaining("v_query_store_health"));
        });
    }

    [Fact]
    public async Task OnASqlServerWithoutAlwaysOn_TheNoteCountsThemAsNotCollected_UnderOneReason()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            /* #7375: the two AG collectors log HEALTHY and are then listed as not_collected, so they are not among the
               collectors the note counts. "N of M" must use M = the rows shown as collected, not every logged collector. */
            const int id = 524_914;
            const string server = "alwayson-off-note";
            await RegisterAsync(connection, id, server, MonitoredEngineKind.SqlServer, null, ct);
            string[] others = { "wait_stats", "cpu_utilization_stats", "memory_stats", "file_io_stats" };
            string[] ag = { "ag_database_replica_states", "ag_replica_states" };
            foreach (var name in others.Concat(ag)) await LogAsync(connection, id, server, name, 5, ct);
            await PlantHadrAsync(connection, id, server, false, ct);

            var (_, doc) = await DefaultHealthAsync(postgres, server, ct);
            using (doc)
            {
                var root = doc.RootElement;
                Assert.Equal(others.Order(StringComparer.Ordinal), root.GetProperty("healthy_collectors").EnumerateArray().Select(n => n.GetString()!).Order(StringComparer.Ordinal));
                var group = Assert.Single(root.GetProperty("not_collected").EnumerateArray());
                Assert.Equal(ag, group.GetProperty("collectors").EnumerateArray().Select(n => n.GetString()!));
                Assert.Equal(DarlingGatedCollectorRows.AlwaysOnOffMessage, group.GetProperty("reason").GetString());
                Assert.Equal(CollectorDetailNote.BuildDefault(4, 0, 4, 2, 0), root.GetProperty("collector_detail_note").GetString());
            }
        });
    }

    [Fact]
    public async Task TheResponseSize_OnAPostgresServerWithEveryCollectorLogged_StaysUnderTheBudgetCeiling()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            const int id = 524_906;
            const string server = "gated-alpha-f";
            await RegisterAsync(connection, id, server, MonitoredEngineKind.Postgres, 15, ct);
            var collectors = CollectorCatalog.All
                .Where(d => d.TargetEngine == CollectorTargetEngine.PostgreSql && CollectorEngineCapability.IsCollectedOnEngineKind(d, MonitoredEngineKind.Postgres))
                .Select(d => d.Name).ToArray();
            foreach (var name in collectors)
                await LogAsync(connection, id, server, name, 5, ct);

            var sizes = new List<string>();
            foreach (var full in new[] { false, true })
            {
                await SetKindAsync(connection, id, null, ct);
                var (before, b) = full ? await HealthAsync(postgres, server, true, ct) : await DefaultHealthAsync(postgres, server, ct);
                b.Dispose();
                await SetKindAsync(connection, id, MonitoredEngineKind.Postgres, ct);
                var (after, a) = full ? await HealthAsync(postgres, server, true, ct) : await DefaultHealthAsync(postgres, server, ct);
                a.Dispose();
                var beforeBytes = Encoding.UTF8.GetByteCount(before);
                var afterBytes = Encoding.UTF8.GetByteCount(after);
                sizes.Add($"full_detail={full}: {beforeBytes} -> {afterBytes} bytes (+{afterBytes - beforeBytes})");
                Console.WriteLine($"get_collection_health PG response, full_detail={full}: {beforeBytes} -> {afterBytes} bytes (+{afterBytes - beforeBytes})");
                if (!full) Assert.True(afterBytes <= McpResponseBudget.DefaultBytes * 4 / 5, $"{afterBytes} bytes is over the ceiling");
                /* #12096: full_detail serves every field of every collector, and FitPrefix cuts whole rows from the end to fit DefaultBytes, the gated rows first. With
                   one more PostgreSQL collector the full reply has less headroom than one gated row, so the engine-aware reply can be the smaller of the two (CI: 32623 ->
                   32488). The rule that holds for the full reply is the cap itself. The rows the PostgreSQL arm adds are counted on the compact reply. */
                else Assert.True(afterBytes <= McpResponseBudget.DefaultBytes, $"{afterBytes} bytes is over the cap");
            }

            Console.WriteLine("get_collection_health PG response: " + string.Join("; ", sizes));
            Assert.Matches(@"\d+ -> \d+ bytes \(\+[1-9]\d*\)", sizes[0]);
        });
    }
}
