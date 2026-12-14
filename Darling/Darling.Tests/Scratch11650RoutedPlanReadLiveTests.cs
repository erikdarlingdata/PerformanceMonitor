using System;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* SCRATCH (#11650), removed before the PR: runs the five live tests' private plan reads against a routed plan on a PostgreSQL-only store. */
public sealed class Scratch11650RoutedPlanReadLiveTests
{
    private const int ServerId = 11650;

    private static T Static<T>(Type type, string name, params object?[] args)
    {
        var method = type.GetMethod(name, BindingFlags.NonPublic | BindingFlags.Static)!;
        return (T)method.Invoke(null, args)!;
    }

    private static void SetBacking(object target, string property, object? value) =>
        target.GetType().GetField("<" + property + ">k__BackingField", BindingFlags.NonPublic | BindingFlags.Instance)!.SetValue(target, value);

    [Fact]
    public async Task TheLiveTestsPlanReads_ResolveARoutedPlan()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);

        const string xml = "<ShowPlanXML>scratch-11650</ShowPlanXML>";
        var digest = SHA256.HashData(Encoding.UTF8.GetBytes(xml));
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);

        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await Exec(connection, $@"INSERT INTO servers (server_id, server_name, display_name, is_enabled, created_date, modified_date)
                VALUES ({ServerId}, 's11650', 's11650', TRUE, timestamp '2026-03-01 00:00:00', timestamp '2026-03-01 00:00:00')", ct);

            var batch = new PayloadDimensionBatch();
            batch.Add(PayloadDimensions.QueryPlanDimTable, digest, xml);
            await using var transaction = await connection.BeginTransactionAsync(ct);
            await PayloadDimensionWriter.FlushAsync(connection, transaction, batch, now, ct, true);
            await transaction.CommitAsync(ct);
        }

        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            // The premise: routed, so no query_plan_dim row.
            Assert.Equal(0L, await Scalar(connection, "SELECT count(*) FROM collect.query_plan_dim", ct));
            Assert.Equal(1L, await Scalar(connection, "SELECT count(*) FROM collect.query_plan_dim_seen WHERE content_day IS NOT NULL", ct));
            Assert.Equal(1L, await Scalar(connection, "SELECT count(*) FROM collect.plan_content", ct));

            await using var cmd = new NpgsqlCommand(
                "INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text, query_plan_digest, delta_execution_count) " +
                "VALUES ($1, $2, $3, 's11650', 'app', 'h1', 'select /*darling_qs_e2e_marker*/ 1', $4, 1)", connection);
            cmd.Parameters.AddWithValue(CollectionIdGenerator.Next());
            cmd.Parameters.AddWithValue(now);
            cmd.Parameters.AddWithValue(ServerId);
            cmd.Parameters.AddWithValue(digest);
            await cmd.ExecuteNonQueryAsync(ct);

            await using var proc = new NpgsqlCommand(
                "INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, object_name, sql_handle, query_plan_digest) " +
                "VALUES ($1, $2, $3, 's11650', 'scratchdb', 'pm_a', '0xA', $4)", connection);
            proc.Parameters.AddWithValue(CollectionIdGenerator.Next());
            proc.Parameters.AddWithValue(now);
            proc.Parameters.AddWithValue(ServerId);
            proc.Parameters.AddWithValue(digest);
            await proc.ExecuteNonQueryAsync(ct);

            await Exec(connection, $@"INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, last_seen)
                VALUES ({ServerId}, 'app', 1, '\x{Convert.ToHexString(digest)}'::bytea, now() AT TIME ZONE 'UTC');
                INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_text)
                VALUES (1650, timestamp '{now:yyyy-MM-dd HH:mm:ss}', {ServerId}, 's11650', 'app', 1, 1, 'q')", ct);
        }

        var failures = new System.Collections.Generic.List<string>();
        var runner = typeof(DarlingCollectorRunnerTests);
        var count = await Static<Task<long>>(runner, "CountReachablePlansAsync", store, ServerId, ct);
        if (count != 1L) failures.Add("CountReachablePlansAsync=" + count);
        var marker = await Static<Task<string?>>(runner, "MarkerPlanXmlAsync", store, ServerId, ct);
        if (marker != xml) failures.Add("MarkerPlanXmlAsync=" + (marker ?? "null"));
        var viaMapCount = await Static<Task<long>>(runner, "CountPlansViaMapAsync", store, ServerId, ct);
        if (viaMapCount != 1L) failures.Add("CountPlansViaMapAsync=" + viaMapCount);
        var viaMap = await Static<Task<string?>>(runner, "FirstPlanViaMapAsync", store, ServerId, ct);
        if (viaMap != xml) failures.Add("FirstPlanViaMapAsync=" + (viaMap ?? "null"));

        var procTests = typeof(ProcedureStatsDeferredPlanFetchLiveTests);
        var rigType = procTests.GetNestedType("Rig", BindingFlags.NonPublic)!;
        var rig = RuntimeHelpers.GetUninitializedObject(rigType);
        var server = RuntimeHelpers.GetUninitializedObject(typeof(ServerRuntime));
        SetBacking(server, "ServerId", ServerId);
        SetBacking(rig, "Store", store);
        SetBacking(rig, "Server", server);
        SetBacking(rig, "Database", "scratchdb");
        var task = (Task)procTests.GetMethod("StoredAsync", BindingFlags.NonPublic | BindingFlags.Static)!.Invoke(null, new object?[] { rig, ct })!;
        await task;
        var rows = (System.Collections.IList)task.GetType().GetProperty("Result")!.GetValue(task)!;
        if (rows.Count != 1) failures.Add("StoredAsync rows=" + rows.Count);
        else
        {
            var row = rows[0]!;
            if (!(bool)row.GetType().GetProperty("HasDigest")!.GetValue(row)!) failures.Add("StoredAsync HasDigest=false");
            if (!(bool)row.GetType().GetProperty("PlanResolves")!.GetValue(row)!) failures.Add("StoredAsync PlanResolves=false");
        }

        Assert.True(failures.Count == 0, "REVERTPROOF " + string.Join("; ", failures));
    }

    private static async Task Exec(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> Scalar(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }
}
