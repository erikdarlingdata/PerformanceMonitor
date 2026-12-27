/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.DarlingWebNamedTokenTests;

namespace Darling.Tests;

/// <summary>
/// #7988: a named reader token with <c>allowedTagIds</c> sees the servers under those tags and nothing else, on every surface the
/// dashboard serves it: the fleet card list, every server read (by name, by id, by partial, by sentinel), the fleet reads, alert
/// history and details, investigations, composed panels, the sweep documents, and the read cache. The pipeline is the real one
/// (<see cref="DarlingWebNamedTokenTests.BuildServer"/>) over a scratch store seeded with one row per table family for a permitted
/// and a hidden server, so each 200 is a checked value and each refusal is tried against a row that exists.
/// </summary>
/* #1776 own-store: this class creates and drops its own scratch database. */
public sealed class ScopedWebTokenLiveTests
{
    /// <summary>The per-server reads that answer 400 to a bare <c>?server=</c> before any row is read: each refuses for the required
    /// parameter named here, so the permitted case cannot be asked for a row with the server alone. Every other per-server read answers
    /// 200 against the seeded row. A read that starts answering 400 or 404 for another reason fails the census instead of passing it.</summary>
    private static readonly IReadOnlyDictionary<string, string> AnswersWithoutARow = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
    {
        ["/api/read/get_pg_query_detail"] = "requires queryid",
        ["/api/read/get_plan_xml"] = "requires plan_handle or query_hash",
        ["/api/read/get_query_store_plan_xml"] = "requires plan_id",
        ["/api/read/get_blocking_plan_xml"] = "requires a blocked-process report id",
        ["/api/read/get_deadlock_plan_xml"] = "requires deadlock_id",
        ["/api/read/get_procedure_plan_xml"] = "requires sql_handle",
        ["/api/read/get_active_query_plan_xml"] = "requires collection_time",
        ["/api/read/get_query_repro_script"] = "requires query_hash",
        ["/api/read/get_block_chain"] = "requires event_time",
        ["/api/read/get_pg_blocking_tree"] = "requires captured_at",
        ["/api/read/get_query_store_query_history"] = "requires database_name",
        ["/api/read/get_plan_force_precheck"] = "requires database_name",
        ["/api/read/get_object_usage"] = "requires database_name",
        ["/api/read/get_server_trend"] = "requires metric",
        ["/api/read/get_perfmon_trend"] = "requires counter_name",
        ["/api/read/get_query_trend"] = "requires query_hash",
        ["/api/read/get_overview_baselines"] = "requires window_start",
        ["/api/read/get_finops"] = "requires view",
        ["/api/read/compare_pg_plans"] = "requires query_id, plan_hash_a and plan_hash_b",
    };

    [Fact]
    public async Task ScopedReaders_SeeOnlyTheirTagSubtrees()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the scoped-token test against PostgreSQL.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        var settings = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath };
        await using var postgres = NpgsqlDataSource.Create(settings.ConnectionString);
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);

        await DarlingMcpTestData.RegisterServerAsync(connection, 41, "finance-server", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 42, "operations-server", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 43, "prod-only-server", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 44, "untagged-server", ct);

        async Task<int> AddTag(string name, int? parentId, int serverId)
        {
            await using var command = connection.CreateCommand();
            command.CommandText = """
                WITH tag AS (
                    INSERT INTO server_tags (name, parent_id) VALUES ($1, $2) RETURNING id
                )
                INSERT INTO server_tag_map (server_id, tag_id)
                SELECT $3, id FROM tag
                RETURNING tag_id
                """;
            command.Parameters.AddWithValue(name);
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Integer, (object?)parentId ?? DBNull.Value);
            command.Parameters.AddWithValue(serverId);
            return (int)(await command.ExecuteScalarAsync(ct))!;
        }

        var financeRequestId = Guid.NewGuid();
        var operationsRequestId = Guid.NewGuid();
        var sampledAt = DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-2));
        foreach (var (id, name, cpu, waitType) in new[]
        {
            (41, "finance-server", 11, "FINANCE_WAIT"),
            (42, "operations-server", 92, "OPERATIONS_WAIT"),
        })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO cpu_utilization_stats
                (collection_id, collection_time, server_id, server_name, sample_time,
                 sqlserver_cpu_utilization, other_process_cpu_utilization)
                VALUES ($1, $2, $3, $4, $2, $5, 0)
                """, CollectionIdGenerator.Next(), sampledAt, id, name, cpu);
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO memory_stats
                (collection_id, collection_time, server_id, server_name,
                 total_physical_memory_mb, available_physical_memory_mb, total_server_memory_mb,
                 target_server_memory_mb, buffer_pool_mb, plan_cache_mb, system_memory_state, sql_memory_model)
                VALUES ($1, $2, $3, $4, 65536, 16384, 49152, 49152, 40000, 5000,
                        'Available physical memory is high', 'CONVENTIONAL')
                """, CollectionIdGenerator.Next(), sampledAt, id, name);
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO wait_stats
                (collection_id, collection_time, server_id, server_name, wait_type,
                 delta_wait_time_ms, delta_signal_wait_time_ms, delta_waiting_tasks)
                VALUES ($1, $2, $3, $4, $5, 1000, 100, 10)
                """, CollectionIdGenerator.Next(), sampledAt, id, name, waitType);
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO database_config
                (config_id, capture_time, server_id, server_name, database_name)
                VALUES ($1, $2, $3, $4, $5)
                """, CollectionIdGenerator.Next(), sampledAt, id, name, name + "_db");
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO memory_clerks
                (collection_id, collection_time, server_id, server_name, clerk_type, memory_mb)
                VALUES ($1, $2, $3, $4, $5, 40000)
                """, CollectionIdGenerator.Next(), sampledAt, id, name, name + "_CLERK");
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO file_io_stats
                (collection_id, collection_time, server_id, server_name, database_name,
                 file_name, file_type, physical_name, size_mb, delta_reads, delta_writes,
                 delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms)
                VALUES ($1, $2, $3, $4, $5, $6, 'ROWS', $6, 1000, 50, 20, 409600, 102400, 250, 40)
                """, CollectionIdGenerator.Next(), sampledAt, id, name, name + "_db", name + ".mdf");
            foreach (var offset in new[] { -1, 0 })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, """
                    INSERT INTO query_stats
                    (collection_id, collection_time, server_id, server_name, database_name, query_hash,
                     query_plan_hash, sql_handle, plan_handle, query_text, delta_execution_count, delta_worker_time,
                     delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads,
                     delta_rows, delta_spills, min_dop, max_dop, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time)
                    VALUES ($1, $2, $3, $4, $5, '0xABCDEF0123456789', '0xCAFEBABE00000001',
                            '0xSQLH', '0xPLANH', $6, 10, 10000, 20000, 5000, 0, 50, 1000, 0, 1, 4, 800, 1500, 1600, 3000)
                    """, CollectionIdGenerator.Next(), sampledAt.AddMinutes(offset), id, name, name + "_db",
                    "SELECT '" + name + "_QUERY'");
            }

            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO blocked_process_reports
                (blocked_report_id, collection_time, server_id, server_name, event_time, database_name,
                 blocked_spid, blocking_spid, wait_time_ms, lock_mode, blocked_sql_text, blocking_sql_text,
                 blocked_process_report_xml, contentious_object)
                VALUES ($1, $2, $3, $4, $2, $5, 55, 60, 8000, 'X', $6, $6,
                        '<blocked-process-report><blocked-process><process spid="55"/></blocked-process></blocked-process-report>', 'dbo.ScopeTest')
                """, CollectionIdGenerator.Next(), sampledAt, id, name, name + "_db", "SELECT '" + name + "'");
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO deadlocks
                (deadlock_id, collection_time, server_id, server_name, database_name, deadlock_time, victim_process_id, victim_sql_text)
                VALUES ($1, $2, $3, $4, $5, $2, 'process1', $6)
                """, CollectionIdGenerator.Next(), sampledAt, id, name, name + "_db", "SELECT '" + name + "'");
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO config_alert_log
                (alert_time, server_id, server_name, metric_name, current_value, threshold_value, dismissed)
                VALUES ($1, $2, $3, 'High CPU', $4, 10, FALSE)
                """, sampledAt.AddSeconds(id), id, name, cpu);
            for (var dismissed = 0; dismissed < (id == 41 ? 1 : 2); dismissed++)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, """
                    INSERT INTO config_alert_log
                    (alert_time, server_id, server_name, metric_name, current_value, threshold_value, dismissed)
                    VALUES ($1, $2, $3, 'High CPU', 99, 10, TRUE)
                    """, sampledAt.AddMinutes(-5).AddSeconds(dismissed), id, name);
            }

            var requestId = id == 41 ? financeRequestId : operationsRequestId;
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO config.investigation_requests
                (request_id, route_id, server_id, server_name, family, first_metric, first_alert_at, last_alert_at,
                 window_until, opened_at, expires_at, state, reported_at)
                VALUES ($1, 1, $2, $3, 'resources', 'High CPU', now(), now(),
                        now() + interval '30 minutes', now(), now() + interval '4 hours', 'reported', now())
                """, requestId, id, name);
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO config.investigation_reports
                (request_id, report_format, agent_id, claim_id, verdict, root_cause, evidence, server_id)
                VALUES ($1, 1, 'scope-test', $2, 'real', $3, '[{"name":"scope","value":"test"}]'::jsonb, $4)
                """, requestId, Guid.NewGuid(), name + " report", id);
        }

        // Collector overrides that bracket the permitted server's: a fleet catalog that folds the hidden servers' overrides in for a
        // scoped caller cannot answer 13, whichever way it folds them.
        foreach (var (id, minutes) in new[] { (41, 13), (42, 9), (43, 17) })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes, enabled)
                VALUES ($1, 'wait_stats', $2, TRUE)
                """, id, minutes);
        }
        // The fleet-wide cadence every server shares: the one override the fleet form of the catalog shows.
        await DarlingMcpTestData.ExecAsync(connection, ct, """
            INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes, enabled)
            VALUES (NULL, 'wait_stats', 11, TRUE)
            """);
        // One job run per server, and one query tag assigned to a query on each server, so the fleet reads have a hidden row to leave out.
        foreach (var (id, name) in new[] { (41, "finance-server"), (42, "operations-server") })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO job_history
                (job_history_id, collection_time, server_id, server_name, job_name, category_name, run_status, run_status_desc, run_datetime, run_duration_seconds)
                VALUES ($1, $2, $3, $4, $5, 'Uncategorized', 1, 'Succeeded', $2, 5)
                """, CollectionIdGenerator.Next(), sampledAt, id, name, name + "_JOB");
        }
        int scopeTag;
        await using (var tagCommand = connection.CreateCommand())
        {
            tagCommand.CommandText = "INSERT INTO config.query_tags (name, parent_id) VALUES ('ScopeTag', NULL) RETURNING id";
            scopeTag = (int)(await tagCommand.ExecuteScalarAsync(ct))!;
        }
        foreach (var id in new[] { 41, 42 })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, """
                INSERT INTO config.query_tag_assignments (tag_id, kind, server_id, query_hash, created_by)
                VALUES ($1, 'hash', $2, '0xABCDEF0123456789', 'scope-test')
                """, scopeTag, id);
        }

        var prod = await AddTag("PROD", null, 43);
        var finance = await AddTag("Finance", prod, 41);
        await AddTag("Operations", prod, 42);

        var admission = new ReadAdmission(TimeProvider.System, TimeSpan.Zero, null);
        using var server = await BuildServer(
            SetFor(ScopedEntry("finance", ReaderToken, finance), ScopedEntry("prod", ParentReaderToken, prod)),
            dataSource: postgres, readAdmission: admission);
        var problems = new List<string>();

        async Task AssertFleetAsync(string token, params int[] expectedIds)
        {
            var cookie = await SignIn(server, token);
            var (context, body) = await Send(server, HttpMethods.Get, "/api/fleet", cookie);
            Assert.Equal(StatusCodes.Status200OK, context.Response.StatusCode);
            using var result = JsonDocument.Parse(body);
            Assert.Equal(expectedIds.Length, result.RootElement.GetProperty("total_servers").GetInt32());
            var ids = result.RootElement.GetProperty("cards").EnumerateArray()
                .Select(card => card.GetProperty("server_id").GetInt32()).Order().ToArray();
            Assert.Equal(expectedIds, ids);
        }

        await AssertFleetAsync(SharedToken, 41, 42, 43, 44);
        await AssertFleetAsync(ReaderToken, 41);
        await AssertFleetAsync(ParentReaderToken, 41, 42, 43);

        var financeCookie = await SignIn(server, ReaderToken);
        // The partial matches both the permitted Finance server and hidden servers in the registry.
        foreach (var path in new[] { "/api/read/get_wait_stats", "/api/server-databases", "/api/server-data-start", "/api/catalog" })
        {
            var (response, body) = await Send(server, HttpMethods.Get, path + "?server=server", financeCookie);
            Assert.True(response.Response.StatusCode == StatusCodes.Status200OK,
                path + " answered " + response.Response.StatusCode + ": " + body);
            Assert.DoesNotContain("operations-server", body, StringComparison.Ordinal);
            if (path == "/api/server-databases")
            {
                Assert.Contains("finance-server_db", body, StringComparison.Ordinal);
            }
        }

        var (scopedCatalog, scopedCatalogBody) = await Send(server, HttpMethods.Get, "/api/catalog", financeCookie);
        Assert.Equal(StatusCodes.Status200OK, scopedCatalog.Response.StatusCode);
        var (sharedCatalog, sharedCatalogBody) = await Send(server, HttpMethods.Get, "/api/catalog", await SignIn(server, SharedToken));
        Assert.Equal(StatusCodes.Status200OK, sharedCatalog.Response.StatusCode);
        using (var sharedCatalogJson = JsonDocument.Parse(sharedCatalogBody))
        using (var scopedCatalogJson = JsonDocument.Parse(scopedCatalogBody))
        {
            var sharedIntervals = IntervalsOf(sharedCatalogJson.RootElement).ToList();
            Assert.Contains(11, sharedIntervals);
            var scopedIntervals = IntervalsOf(scopedCatalogJson.RootElement).ToList();
            if (!scopedIntervals.Contains(11) || scopedIntervals.Contains(9) || scopedIntervals.Contains(17))
            {
                problems.Add("/api/catalog with no server answered the scoped reader intervals other than the fleet-wide cadence and its own: " + string.Join(",", scopedIntervals.Distinct()));
            }
        }

        var (partial, partialBody) = await Send(server, HttpMethods.Get, "/api/read/get_wait_stats?server=finance", financeCookie);
        Assert.Equal(StatusCodes.Status200OK, partial.Response.StatusCode);
        Assert.Contains("FINANCE_WAIT", partialBody, StringComparison.Ordinal);
        if (partial.Request.Query["server"].ToString() != "finance-server")
        {
            problems.Add("after authorization the request still carries server=" + partial.Request.Query["server"] + " instead of the canonical finance-server");
        }

        var (unscopedRoute, _) = await Send(server, HttpMethods.Get, "/api/ag", financeCookie);
        Assert.Equal(StatusCodes.Status403Forbidden, unscopedRoute.Response.StatusCode);

        foreach (var (name, expectedStatus) in new[]
        {
            ("finance-server", StatusCodes.Status200OK),
            ("operations-server", StatusCodes.Status403Forbidden),
        })
        {
            var (catalogResponse, catalogBody) = await Send(server, HttpMethods.Get,
                "/api/catalog?server=" + name, financeCookie);
            Assert.Equal(expectedStatus, catalogResponse.Response.StatusCode);
            Assert.DoesNotContain("operations-server", catalogBody, StringComparison.Ordinal);
        }


        var sharedCookie = await SignIn(server, SharedToken);
        var prodCookie = await SignIn(server, ParentReaderToken);

        // A read that writes no field the scope strips answers the scoped reader the unscoped bytes, the data-start note included.
        // The window end is sent, so the two answers describe one window and differ only if the scope reshapes the bytes.
        var sevenDayWaits = "/api/read/get_wait_stats?server=finance-server&hours=168&as_of="
            + Uri.EscapeDataString(DateTime.SpecifyKind(sampledAt.AddMinutes(1), DateTimeKind.Utc).ToString("o"));
        var (scopedWaits, scopedWaitsBody) = await Send(server, HttpMethods.Get, sevenDayWaits, financeCookie);
        var (sharedWaits, sharedWaitsBody) = await Send(server, HttpMethods.Get, sevenDayWaits, sharedCookie);
        Assert.Equal(StatusCodes.Status200OK, scopedWaits.Response.StatusCode);
        Assert.Equal(StatusCodes.Status200OK, sharedWaits.Response.StatusCode);
        Assert.Contains("FINANCE_WAIT", sharedWaitsBody, StringComparison.Ordinal);
        if (scopedWaitsBody != sharedWaitsBody)
        {
            problems.Add("the scoped seven-day wait_stats answer differs from the unscoped one for the same permitted server:\n" + scopedWaitsBody + "\n---\n" + sharedWaitsBody);
        }
        foreach (var read in new[] { "get_cpu_utilization", "get_memory_stats", "get_wait_stats" })
        {
            var path = "/api/read/" + read;
            var (sharedResponse, sharedBody) = await Send(server, HttpMethods.Get,
                path + "?server=operations-server", sharedCookie);
            Assert.Equal(StatusCodes.Status200OK, sharedResponse.Response.StatusCode);
            Assert.Contains("operations-server", sharedBody, StringComparison.Ordinal);

            var (allowedResponse, allowedBody) = await Send(server, HttpMethods.Get,
                path + "?server=finance-server", financeCookie);
            Assert.Equal(StatusCodes.Status200OK, allowedResponse.Response.StatusCode);
            Assert.Contains("finance-server", allowedBody, StringComparison.Ordinal);
            Assert.DoesNotContain("operations-server", allowedBody, StringComparison.Ordinal);
            using var allowed = JsonDocument.Parse(allowedBody);
            if (read == "get_cpu_utilization")
            {
                Assert.Equal(11, allowed.RootElement.GetProperty("samples")[0].GetProperty("sql_server_cpu").GetInt32());
            }
            else if (read == "get_memory_stats")
            {
                Assert.Equal(65536, allowed.RootElement.GetProperty("total_physical_memory_mb").GetDecimal());
            }
            else
            {
                Assert.Contains("FINANCE_WAIT", allowedBody, StringComparison.Ordinal);
                Assert.DoesNotContain("OPERATIONS_WAIT", allowedBody, StringComparison.Ordinal);
            }

            foreach (var query in new[]
            {
                "", "?server=operations-server", "?server_name=operations-server",
                "?server_id=42", "?server=finance-server&server_id=42",
                "?server=finance-server&server_name=operations-server",
                "?server=finance-server&server=operations-server", "?server=unknown-server", "?server=operations",
            })
            {
                var (denied, deniedBody) = await Send(server, HttpMethods.Get, path + query, financeCookie);
                Assert.Equal(StatusCodes.Status403Forbidden, denied.Response.StatusCode);
                Assert.DoesNotContain("operations-server", deniedBody, StringComparison.Ordinal);
            }

            var (inherited, inheritedBody) = await Send(server, HttpMethods.Get,
                path + "?server_name=operations-server", prodCookie);
            Assert.Equal(StatusCodes.Status200OK, inherited.Response.StatusCode);
            Assert.Contains("operations-server", inheritedBody, StringComparison.Ordinal);
        }

        var detailPaths = new[]
        {
            "/api/read/get_cpu_utilization",
            "/api/read/get_memory_stats",
            "/api/read/get_wait_stats",
            "/api/read/get_server_summary",
            "/api/read/get_server_properties",
            "/api/read/get_wait_types",
            "/api/read/get_wait_trend",
            "/api/read/get_memory_clerks",
            "/api/read/get_memory_trend",
            "/api/read/get_file_io_stats",
            "/api/read/get_file_io_trend",
            "/api/read/get_tempdb_trend",
            "/api/read/get_session_stats",
            "/api/read/get_active_queries",
            "/api/read/get_waiting_tasks",
            "/api/read/get_blocking_stats",
            "/api/read/get_blocking_trend",
            "/api/read/get_deadlock_trend",
            "/api/read/get_deadlock_detail",
            "/api/read/get_blocked_process_xml",
            "/api/read/get_current_waits_trend",
            "/api/read/get_lock_wait_trend",
            "/api/read/get_collection_health",
            "/api/read/get_collection_log",
            "/api/server-databases",
            "/api/server-data-start",
        };
        foreach (var path in detailPaths)
        {
            var extra = path.EndsWith("/get_wait_trend", StringComparison.Ordinal)
                ? "&wait_type=FINANCE_WAIT"
                : "";
            var (allowed, body) = await Send(server, HttpMethods.Get,
                path + "?server=finance-server" + extra, financeCookie);
            Assert.True(allowed.Response.StatusCode == StatusCodes.Status200OK,
                path + " answered " + allowed.Response.StatusCode + ": " + body);
            Assert.DoesNotContain("operations-server", body, StringComparison.Ordinal);
            if (path.EndsWith("/get_file_io_stats", StringComparison.Ordinal))
            {
                Assert.Contains("finance-server.mdf", body, StringComparison.Ordinal);
            }
            else if (path.EndsWith("/get_memory_clerks", StringComparison.Ordinal))
            {
                Assert.Contains("finance-server_CLERK", body, StringComparison.Ordinal);
            }
            else if (path == "/api/server-databases")
            {
                Assert.Contains("finance-server_db", body, StringComparison.Ordinal);
            }

            foreach (var selector in new[] { "", "?server=operations-server", "?server_id=42",
                "?server=prod-only-server", "?server=untagged-server", "?server=*", "?server=(fleet)" })
            {
                var (denied, deniedBody) = await Send(server, HttpMethods.Get, path + selector, financeCookie);
                Assert.Equal(StatusCodes.Status403Forbidden, denied.Response.StatusCode);
                Assert.DoesNotContain("operations-server", deniedBody, StringComparison.Ordinal);
            }
        }

        var censusProblems = new List<string>();
        foreach (var path in DarlingWebEndpoints.ScopedServerReadPaths.Where(path =>
            path != "/api/read/get_alert_details" &&
            !(path.StartsWith("/api/read/", StringComparison.Ordinal) &&
              DarlingWebEndpoints.IsScopedFleetRead(path["/api/read/".Length..]))))
        {
            var extra = path.EndsWith("/get_wait_trend", StringComparison.Ordinal)
                ? "&wait_type=FINANCE_WAIT" : "";
            var (allowed, body) = await Send(server, HttpMethods.Get,
                path + "?server=finance-server" + extra, financeCookie);
            var expected = AnswersWithoutARow.TryGetValue(path, out var reason) ? StatusCodes.Status400BadRequest : StatusCodes.Status200OK;
            if (allowed.Response.StatusCode != expected)
            {
                censusProblems.Add(path + " answered " + allowed.Response.StatusCode + " (expected " + expected + (reason is null ? "" : ": " + reason) + "): " + body);
            }
            Assert.DoesNotContain("operations-server", body, StringComparison.Ordinal);
            var (denied, deniedBody) = await Send(server, HttpMethods.Get,
                path + "?server=operations-server", financeCookie);
            Assert.Equal(StatusCodes.Status403Forbidden, denied.Response.StatusCode);
            Assert.DoesNotContain("operations-server", deniedBody, StringComparison.Ordinal);
        }
        Assert.True(censusProblems.Count == 0, string.Join("\n", censusProblems));
        /* #12096: the Activity-tab WAL archiving and disk panel reads get_pg_disk_usage; a tag-scoped seat answers 200 for a permitted server and 403 for a hidden one, not 403 for both. */
        var (diskUsage, diskUsageBody) = await Send(server, HttpMethods.Get,
            "/api/read/get_pg_disk_usage?server=finance-server", financeCookie);
        Assert.True(diskUsage.Response.StatusCode == StatusCodes.Status200OK, "get_pg_disk_usage answered " + diskUsage.Response.StatusCode + ": " + diskUsageBody);
        var (diskUsageDenied, _) = await Send(server, HttpMethods.Get,
            "/api/read/get_pg_disk_usage?server=operations-server", financeCookie);
        Assert.Equal(StatusCodes.Status403Forbidden, diskUsageDenied.Response.StatusCode);
        /* #13425: the Activity tab's pg_cron Jobs panel. */
        var (cronJobs, cronJobsBody) = await Send(server, HttpMethods.Get,
            "/api/read/get_pg_cron_jobs?server=finance-server", financeCookie);
        Assert.True(cronJobs.Response.StatusCode == StatusCodes.Status200OK, "get_pg_cron_jobs answered " + cronJobs.Response.StatusCode + ": " + cronJobsBody);
        Assert.DoesNotContain("operations-server", cronJobsBody, StringComparison.Ordinal);
        var (cronJobsDenied, cronJobsDeniedBody) = await Send(server, HttpMethods.Get,
            "/api/read/get_pg_cron_jobs?server=operations-server", financeCookie);
        Assert.Equal(StatusCodes.Status403Forbidden, cronJobsDenied.Response.StatusCode);
        Assert.DoesNotContain("operations-server", cronJobsDeniedBody, StringComparison.Ordinal);
        /* #12273: the single-query read names a server and a queryid. A tag-scoped seat reads its own server's id and is refused another server's. */
        var (queryDetail, queryDetailBody) = await Send(server, HttpMethods.Get,
            "/api/read/get_pg_query_detail?server=finance-server&queryid=-4611686018427387905", financeCookie);
        Assert.True(queryDetail.Response.StatusCode == StatusCodes.Status200OK, "get_pg_query_detail answered " + queryDetail.Response.StatusCode + ": " + queryDetailBody);
        Assert.DoesNotContain("operations-server", queryDetailBody, StringComparison.Ordinal);
        var (queryDetailDenied, queryDetailDeniedBody) = await Send(server, HttpMethods.Get,
            "/api/read/get_pg_query_detail?server=operations-server&queryid=-4611686018427387905", financeCookie);
        Assert.Equal(StatusCodes.Status403Forbidden, queryDetailDenied.Response.StatusCode);
        Assert.DoesNotContain("operations-server", queryDetailDeniedBody, StringComparison.Ordinal);

        foreach (var read in new[] { "get_top_queries_by_cpu", "get_blocking", "get_deadlocks" })
        {
            var (response, body) = await Send(server, HttpMethods.Get,
                "/api/read/" + read + "?server=finance-server", financeCookie);
            Assert.Equal(StatusCodes.Status200OK, response.Response.StatusCode);
            Assert.Contains("finance-server", body, StringComparison.Ordinal);
            Assert.DoesNotContain("operations-server", body, StringComparison.Ordinal);
        }

        var (historyResponse, historyBody) = await Send(server, HttpMethods.Get,
            "/api/read/get_alert_history?limit=1", financeCookie);
        Assert.Equal(StatusCodes.Status200OK, historyResponse.Response.StatusCode);
        using (var history = JsonDocument.Parse(historyBody))
        {
            Assert.Equal(1, history.RootElement.GetProperty("alerts_returned").GetInt32());
            Assert.Equal(41, history.RootElement.GetProperty("alerts")[0].GetProperty("server_id").GetInt32());
            Assert.Equal(1, history.RootElement.GetProperty("dismissed_excluded_count").GetInt64());
            Assert.False(history.RootElement.GetProperty("truncated").GetBoolean());
        }
        Assert.DoesNotContain("operations-server", historyBody, StringComparison.Ordinal);

        /* #8551: the sidebar badge's summary reads the same grant: one actionable alert on the finance server, none for the other. */
        var (badgeResponse, badgeBody) = await Send(server, HttpMethods.Get, "/api/read/get_alert_badge_summary", financeCookie);
        Assert.Equal(StatusCodes.Status200OK, badgeResponse.Response.StatusCode);
        using (var badge = JsonDocument.Parse(badgeBody))
        {
            var entry = Assert.Single(badge.RootElement.GetProperty("servers").EnumerateArray());
            Assert.Equal(41, entry.GetProperty("server_id").GetInt32());
            Assert.Equal(1, entry.GetProperty("count").GetInt32());
        }

        var alertTime = Uri.EscapeDataString(DateTime.SpecifyKind(sampledAt.AddSeconds(41), DateTimeKind.Utc).ToString("o"));
        var alertPath = "/api/read/get_alert_details?server_id=41&metric_name=High%20CPU&alert_time=" + alertTime;
        var (ownAlert, _) = await Send(server, HttpMethods.Get, alertPath, financeCookie);
        Assert.Equal(StatusCodes.Status200OK, ownAlert.Response.StatusCode);
        var (otherAlert, _) = await Send(server, HttpMethods.Get, alertPath.Replace("server_id=41", "server_id=42", StringComparison.Ordinal), financeCookie);
        Assert.Equal(StatusCodes.Status403Forbidden, otherAlert.Response.StatusCode);

        foreach (var path in new[]
        {
            "/api/read/list_servers", "/api/read/get_fleet_overview?detail=cards",
            "/api/read/get_query_fleet_summary?query_hash=0xABCDEF0123456789",
            "/api/read/get_finops_inventory?view=server_inventory", "/api/read/list_query_tags", "/api/read/get_job_history",
            "/api/read/list_investigation_requests", "/api/read/get_investigation_reports"
        })
        {
            var (response, body) = await Send(server, HttpMethods.Get, path, financeCookie);
            Assert.True(response.Response.StatusCode == StatusCodes.Status200OK,
                path + " answered " + response.Response.StatusCode + ": " + body);
            Assert.DoesNotContain("operations-server", body, StringComparison.Ordinal);
            if (path.StartsWith("/api/read/get_job_history", StringComparison.Ordinal) && !body.Contains("finance-server_JOB", StringComparison.Ordinal))
            {
                problems.Add(path + " shows no run for the permitted server, so its hidden-row check proves nothing: " + body);
            }
            if ((path.StartsWith("/api/read/list_query_tags", StringComparison.Ordinal) || path.StartsWith("/api/read/get_query_fleet_summary", StringComparison.Ordinal))
                && !body.Contains("finance-server", StringComparison.Ordinal))
            {
                problems.Add(path + " shows nothing for the permitted server, so its hidden-row check proves nothing: " + body);
            }
            if (path == "/api/read/get_investigation_reports")
            {
                using var reports = JsonDocument.Parse(body);
                Assert.Equal(1, reports.RootElement.GetProperty("requests_returned").GetInt32());
                Assert.Equal(1, reports.RootElement.GetProperty("family_counts")[0].GetProperty("reported").GetInt32());
            }
        }

        var (outsideReport, outsideReportBody) = await Send(server, HttpMethods.Get,
            "/api/read/get_investigation_reports?request_id=" + operationsRequestId, financeCookie);
        Assert.DoesNotContain("operations-server", outsideReportBody, StringComparison.Ordinal);
        Assert.True(outsideReport.Response.StatusCode is StatusCodes.Status200OK or StatusCodes.Status404NotFound);
        Assert.Contains("not_found", outsideReportBody, StringComparison.Ordinal);

        var (ownChanges, _) = await Send(server, HttpMethods.Get,
            "/api/agent-changes?request=" + financeRequestId, financeCookie);
        Assert.Equal(StatusCodes.Status200OK, ownChanges.Response.StatusCode);
        var (otherChanges, _) = await Send(server, HttpMethods.Get,
            "/api/agent-changes?request=" + operationsRequestId, financeCookie);
        Assert.Equal(StatusCodes.Status403Forbidden, otherChanges.Response.StatusCode);

        const string panel = """{"source":"wait_stats","measure":"wait_time_ms","aggregate":"sum","timeBucket":"hour","topN":20,"groupBy":["server","wait_type"],"viz":"line","annotations":["deadlocks"]}""";
        var definition = """{"variables":[],"panels":[""" + panel + "]}";
        var viewResult = await new CustomViewStore(postgres, 30).CreateAsync(
            "Scoped dashboard", null, definition, "scope-test", cancellationToken: ct);
        var viewId = Assert.IsType<CustomViewResult.Ok>(viewResult).View!.Id;
        var (viewResponse, _) = await Send(server, HttpMethods.Get, "/api/views/" + viewId, financeCookie);
        Assert.Equal(StatusCodes.Status403Forbidden, viewResponse.Response.StatusCode);

        foreach (var restrictedPath in new[] { "/api/read/get_known_patterns?server=finance-server", "/api/read/get_alert_settings" })
        {
            var (restrictedResponse, _) = await Send(server, HttpMethods.Get, restrictedPath, financeCookie);
            Assert.Equal(StatusCodes.Status403Forbidden, restrictedResponse.Response.StatusCode);
        }

        foreach (var serverSelection in new[] { "", ""","server":["finance-server","operations-server"]""" })
        {
            var (composeResponse, composed) = await PostJson(server, "/api/compose/run",
                """{"hours":4,"panel":""" + panel + serverSelection + "}", financeCookie);
            Assert.Equal(StatusCodes.Status200OK, composeResponse.Response.StatusCode);
            Assert.Contains("FINANCE_WAIT", composed, StringComparison.Ordinal);
            Assert.DoesNotContain("OPERATIONS_WAIT", composed, StringComparison.Ordinal);
            Assert.DoesNotContain("operations-server", composed, StringComparison.Ordinal);
        }
        var (outsideCompose, outsideComposeBody) = await PostJson(server, "/api/compose/run",
            """{"hours":4,"server":"operations-server","panel":""" + panel + "}", financeCookie);
        Assert.Equal(StatusCodes.Status200OK, outsideCompose.Response.StatusCode);
        using (var empty = JsonDocument.Parse(outsideComposeBody))
        {
            Assert.Equal(0, empty.RootElement.GetProperty("rows").GetArrayLength());
        }

        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE servers SET server_name = 'finance-server' WHERE server_id = 42");
        try
        {
            var (response, body) = await PostJson(server, "/api/compose/run",
                """{"hours":4,"panel":""" + panel + "}", financeCookie);
            Assert.Equal(StatusCodes.Status200OK, response.Response.StatusCode);
            Assert.Contains("FINANCE_WAIT", body, StringComparison.Ordinal);
            Assert.DoesNotContain("OPERATIONS_WAIT", body, StringComparison.Ordinal);

            var (clash, clashBody) = await PostJson(server, "/api/compose/run",
                """{"hours":4,"server":"finance-server","panel":""" + panel + "}", financeCookie);
            if (clash.Response.StatusCode != StatusCodes.Status200OK)
            {
                problems.Add("a compose body naming the duplicated exact name answered " + clash.Response.StatusCode + " instead of 200: " + clashBody);
            }
            Assert.DoesNotContain("OPERATIONS_WAIT", clashBody, StringComparison.Ordinal);
        }
        finally
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE servers SET server_name = 'operations-server' WHERE server_id = 42");
        }

        var sweepId = CollectionIdGenerator.Next();
        var sweptAt = DateTime.UtcNow;
        await FleetSweepStore.RecordSweepAsync(postgres,
            new FleetSweepRun(sweepId, sweptAt, sweptAt.AddHours(-1), sweptAt,
                null, false, 2, 2, true, """{"notes":["operations-server private note"]}""",
                """{"fleet":{"servers_expected":2},"private":"operations-server private report","watch":{"opened":[{"server_id":42,"condition":"operations-server"}]}}"""),
            new[]
            {
                new FleetSweepServerVerdict(41, "finance-server", "Healthy", null, null, """{"has_data":true}"""),
                new FleetSweepServerVerdict(42, "operations-server", "Critical", null, "operations-server", """{"has_data":true}""")
            },
            new[] { new FleetSweepWouldHavePagedEntry(42, "resources", """{"private":"operations-server"}""") },
            Array.Empty<FleetSweepWatchItem>(), ct);

        foreach (var path in new[] { "/api/sweeps", "/api/sweeps/latest", "/api/sweeps/" + sweepId,
            "/api/sweeps/watch-items", "/api/read/get_sweep_reports" })
        {
            var (response, body) = await Send(server, HttpMethods.Get, path, financeCookie);
            Assert.Equal(StatusCodes.Status200OK, response.Response.StatusCode);
            Assert.DoesNotContain("operations-server", body, StringComparison.Ordinal);
            if (path == "/api/sweeps/latest")
            {
                using var sweep = JsonDocument.Parse(body);
                Assert.Equal(1, sweep.RootElement.GetProperty("servers_expected").GetInt32());
                Assert.Equal(1, sweep.RootElement.GetProperty("servers_reported").GetInt32());
            }
        }

        // The held view: a scoped reader's one-server get_finops view=optimization fills no cache entry, and the same read by the
        // shared seat does; the key is the handler's own, so a filled entry is what the next unscoped reader would be served.
        var heldKey = DarlingWebNamedTokenTests.HeldFinOpsKey(admission, out _);
        const string heldPath = "/api/read/get_finops?server=finance-server&view=optimization";
        var (heldScoped, heldScopedBody) = await Send(server, HttpMethods.Get, heldPath, financeCookie);
        Assert.True(heldScoped.Response.StatusCode == StatusCodes.Status200OK, heldPath + " answered " + heldScoped.Response.StatusCode + ": " + heldScopedBody);
        Assert.DoesNotContain("operations-server", heldScopedBody, StringComparison.Ordinal);
        Assert.False(admission.Cache.TryGet(heldKey, out _));
        var (heldShared, heldSharedBody) = await Send(server, HttpMethods.Get, heldPath, sharedCookie);
        Assert.True(heldShared.Response.StatusCode == StatusCodes.Status200OK, heldPath + " answered " + heldShared.Response.StatusCode + ": " + heldSharedBody);
        Assert.True(admission.Cache.TryGet(heldKey, out _));
        var (heldScopedAgain, heldScopedAgainBody) = await Send(server, HttpMethods.Get, heldPath, financeCookie);
        Assert.Equal(StatusCodes.Status200OK, heldScopedAgain.Response.StatusCode);
        Assert.DoesNotContain("operations-server", heldScopedAgainBody, StringComparison.Ordinal);

        // An incident reader must retain the authorized ID when it uses the fingerprint resolver.
        var incident = await DarlingServerResolver.ReadWebServerAsync(41,
            () => DarlingMcpBlockingTools.GetDeadlockDetail(postgres, "operations-server", cancellationToken: ct));
        Assert.Contains("Server data is unavailable to this token.", incident, StringComparison.Ordinal);
        Assert.DoesNotContain("operations-server", incident, StringComparison.Ordinal);

        // Direct store reads carry no web grant.
        var viewerFleet = await DarlingFleetReader.GetFleetOverviewAsync(postgres,
            DateTime.UtcNow.AddHours(-1), DateTime.UtcNow, cancellationToken: ct);
        Assert.Equal(4, viewerFleet.TotalServers);

        await DarlingMcpTestData.ExecAsync(connection, ct,
            "DELETE FROM server_tag_map WHERE server_id = 41 AND tag_id = $1", finance);
        var (revoked, _) = await Send(server, HttpMethods.Get,
            "/api/read/get_cpu_utilization?server=finance-server", financeCookie);
        Assert.Equal(StatusCodes.Status403Forbidden, revoked.Response.StatusCode);
        var (emptyGrant, emptyGrantBody) = await Send(server, HttpMethods.Get, "/api/read/get_fleet_overview", financeCookie);
        Assert.Equal(StatusCodes.Status200OK, emptyGrant.Response.StatusCode);
        Assert.DoesNotContain("operations-server", emptyGrantBody, StringComparison.Ordinal);
        using var emptyGrantJson = JsonDocument.Parse(emptyGrantBody);
        if (emptyGrantJson.RootElement.GetProperty("message").GetString() != "No servers are in this token's scope." || emptyGrantBody.Contains("registered", StringComparison.Ordinal))
        {
            problems.Add("an emptied grant's get_fleet_overview wording: " + emptyGrantBody);
        }

        Assert.True(problems.Count == 0, string.Join("\n", problems));
    }

    /// <summary>#7988: a registry read that fails is a fault of the store for a scoped reader, as it is for any other reader. The grant
    /// resolves (its query reads the registry table by server_id alone), the registry statement then fails, and each per-server route
    /// answers the scoped reader with the status and body it answers the unscoped reader and writes one line naming the registry to
    /// the service log. The two routes that open their run before the server is resolved (the read mirror and the catalog) record the
    /// scoped read as an error. The 403 with the fixed sentence stays the answer for a server outside the grant.</summary>
    [Fact]
    public async Task ARegistryReadFault_IsAnsweredToAScopedReaderAsTheStoreFault_NotAsAScopeRefusal()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the scoped-token test against PostgreSQL.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        var settings = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath };
        await using var postgres = NpgsqlDataSource.Create(settings.ConnectionString);
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);

        await DarlingMcpTestData.RegisterServerAsync(connection, 41, "finance-server", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 42, "operations-server", ct);
        int finance;
        await using (var tag = connection.CreateCommand())
        {
            tag.CommandText = """
                WITH tag AS (
                    INSERT INTO server_tags (name, parent_id) VALUES ('Finance', NULL) RETURNING id
                )
                INSERT INTO server_tag_map (server_id, tag_id)
                SELECT 41, id FROM tag
                RETURNING tag_id
                """;
            finance = (int)(await tag.ExecuteScalarAsync(ct))!;
        }

        var readLatency = new ReadLatencyAccumulator();
        var log = new CapturingTestLogger();
        using var server = await BuildServer(SetFor(ScopedEntry("finance", ReaderToken, finance)), log, postgres,
            new ReadAdmission(TimeProvider.System, TimeSpan.Zero, null), readLatency);
        var scopedCookie = await SignIn(server, ReaderToken);
        var sharedCookie = await SignIn(server, SharedToken);
        var paths = new[] { "/api/read/get_wait_stats", "/api/server-databases", "/api/server-data-start", "/api/catalog" };
        const string refusal = "Server data is unavailable to this token.";
        const string registrySentence = "Could not read the servers registry from the Postgres store";

        // While the registry reads: the scoped reader is answered for its own server and refused the hidden one.
        foreach (var path in paths)
        {
            var (permitted, permittedBody) = await Send(server, HttpMethods.Get, path + "?server=finance-server", scopedCookie);
            Assert.True(permitted.Response.StatusCode == StatusCodes.Status200OK, path + " answered " + permitted.Response.StatusCode + ": " + permittedBody);
            var (hidden, hiddenBody) = await Send(server, HttpMethods.Get, path + "?server=operations-server", scopedCookie);
            Assert.Equal(StatusCodes.Status403Forbidden, hidden.Response.StatusCode);
            Assert.Contains(refusal, hiddenBody, StringComparison.Ordinal);
        }

        // The registry statement now fails for every caller. The grant's own query joins the registry table on server_id, so it still answers.
        await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE collect.servers RENAME COLUMN is_enabled TO is_enabled_moved");
        Assert.Equal(new[] { 41 }, await DarlingWebEndpoints.AllowedWebServerIdsAsync(postgres, new[] { finance }, ct));

        var recordedRoutes = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["/api/read/get_wait_stats"] = "get_wait_stats",
            ["/api/catalog"] = DarlingWebEndpoints.CatalogRoute,
        };
        var problems = new List<string>();
        foreach (var path in paths)
        {
            var (shared, sharedBody) = await Send(server, HttpMethods.Get, path + "?server=finance-server", sharedCookie);
            Assert.True(shared.Response.StatusCode == StatusCodes.Status500InternalServerError, path + " answered the unscoped reader " + shared.Response.StatusCode + ": " + sharedBody);

            var linesBefore = log.Lines.Count;
            readLatency.Drain();
            var (scoped, scopedBody) = await Send(server, HttpMethods.Get, path + "?server=finance-server", scopedCookie);
            if (scoped.Response.StatusCode != shared.Response.StatusCode || scopedBody != sharedBody)
            {
                problems.Add(path + " answered the scoped reader " + scoped.Response.StatusCode + " " + scopedBody
                    + " and the unscoped reader " + shared.Response.StatusCode + " " + sharedBody);
            }

            if (scopedBody.Contains(refusal, StringComparison.Ordinal))
            {
                problems.Add(path + " told the scoped reader the server is outside its grant when the registry could not be read");
            }

            var faultLines = log.Lines.Skip(linesBefore).Count(line => line.Contains(registrySentence, StringComparison.Ordinal));
            if (faultLines != 1)
            {
                problems.Add(path + " wrote " + faultLines + " service log lines naming the registry fault for the scoped read; expected 1");
            }

            // The scoped read's own sample: an error where the route records one, and never an answered read.
            var outcomes = readLatency.Drain().GroupBy(sample => sample.Route + " " + sample.Outcome)
                .Select(group => group.Key + " x" + group.Sum(sample => sample.Count)).Order(StringComparer.Ordinal).ToArray();
            var expected = recordedRoutes.TryGetValue(path, out var route) ? new[] { route + " " + ReadOutcome.Error + " x1" } : [];
            if (!outcomes.SequenceEqual(expected))
            {
                problems.Add(path + " recorded the scoped read as " + (outcomes.Length == 0 ? "nothing" : string.Join(", ", outcomes))
                    + "; expected " + (expected.Length == 0 ? "nothing" : expected[0]));
            }
        }

        Assert.True(problems.Count == 0, string.Join("\n", problems));
    }

    /// <summary>#7988: alert history answers the caller's grant. A caller with no grant reads every server's alerts, a caller granted
    /// one server reads that server's alerts alone, and a caller whose grant holds no server reads none; the dismissed count beside
    /// a page counts the same servers. Each grant is asked three ways: the store read, the <c>get_alert_history</c> tool, and the web
    /// route under a token of that kind. The hidden server's rows are the newest and the most numerous, so a page that ignored the
    /// grant would lead with them. Every read ends its window at one fixed instant, after every seeded row.</summary>
    [Fact]
    public async Task AlertHistory_ReadsEveryServerWithNoGrant_OnlyTheGrantedServers_AndNoneForAnEmptyGrant()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the scoped-token test against PostgreSQL.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        var settings = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath };
        await using var postgres = NpgsqlDataSource.Create(settings.ConnectionString);
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);

        await DarlingMcpTestData.RegisterServerAsync(connection, 41, "finance-server", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 42, "operations-server", ct);
        int finance;
        await using (var tag = connection.CreateCommand())
        {
            tag.CommandText = """
                WITH tag AS (
                    INSERT INTO server_tags (name, parent_id) VALUES ('Finance', NULL) RETURNING id
                )
                INSERT INTO server_tag_map (server_id, tag_id)
                SELECT 41, id FROM tag
                RETURNING tag_id
                """;
            finance = (int)(await tag.ExecuteScalarAsync(ct))!;
        }

        // A tag no server carries: the token scoped to it holds a grant with no server in it.
        int vacant;
        await using (var tag = connection.CreateCommand())
        {
            tag.CommandText = "INSERT INTO server_tags (name, parent_id) VALUES ('Vacant', NULL) RETURNING id";
            vacant = (int)(await tag.ExecuteScalarAsync(ct))!;
        }

        // Two open alerts and one dismissed on the permitted server; three open and two dismissed, all newer, on the other.
        var windowEnd = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var since = windowEnd.AddHours(-1);
        var firedAt = windowEnd.AddMinutes(-10);
        foreach (var (id, name, open, dismissed) in new[] { (41, "finance-server", 2, 1), (42, "operations-server", 3, 2) })
        {
            for (var row = 0; row < open + dismissed; row++)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, """
                    INSERT INTO config_alert_log
                    (alert_time, server_id, server_name, metric_name, current_value, threshold_value, dismissed)
                    VALUES ($1, $2, $3, 'High CPU', 95, 10, $4)
                    """, firedAt.AddSeconds(((id - 41) * 60) + row), id, name, row >= open);
            }
        }

        using var server = await BuildServer(
            SetFor(ScopedEntry("finance", ReaderToken, finance), ScopedEntry("vacant", ParentReaderToken, vacant)),
            dataSource: postgres, readAdmission: new ReadAdmission(TimeProvider.System, TimeSpan.Zero, null));
        var asOf = windowEnd.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
        var problems = new List<string>();

        void Check(string what, IEnumerable<int> serverIds, int[] expected, string answer)
        {
            var actual = serverIds.Order().ToArray();
            if (!actual.SequenceEqual(expected))
            {
                problems.Add(what + " returned alerts of servers [" + string.Join(", ", actual) + "], expected [" + string.Join(", ", expected) + "]: " + answer);
            }
        }

        // The alert rows of a tool or route answer; the empty answer carries a status and no rows.
        static int[] ServerIdsOf(string json)
        {
            using var document = JsonDocument.Parse(json);
            return document.RootElement.TryGetProperty("alerts", out var alerts)
                ? alerts.EnumerateArray().Select(alert => alert.GetProperty("server_id").GetInt32()).ToArray()
                : Array.Empty<int>();
        }

        static long? DismissedExcludedOf(string json)
        {
            using var document = JsonDocument.Parse(json);
            return document.RootElement.TryGetProperty("dismissed_excluded_count", out var count) ? count.GetInt64() : null;
        }

        var cases = new (string Label, string Token, int[]? Grant, int Tag, int[] Open, int[] All, long Hidden, int[] OpenOnHidden)[]
        {
            ("no grant", SharedToken, null, 0, [41, 41, 42, 42, 42], [41, 41, 41, 42, 42, 42, 42, 42], 3, [42, 42, 42]),
            ("a grant of one server", ReaderToken, [41], finance, [41, 41], [41, 41, 41], 1, []),
            ("a grant of no server", ParentReaderToken, [], vacant, [], [], 0, []),
        };

        foreach (var (label, token, grant, tag, open, all, hidden, openOnHidden) in cases)
        {
            // The store read: the fleet-wide page and its dismissed count, then the one-server page of the hidden server.
            var filter = new DarlingAlertReader.AlertHistoryFilter(null, null) { AllowedServerIds = grant };
            var openRows = await DarlingAlertReader.GetAlertHistoryPageAsync(postgres, since, windowEnd, null, 50, includeDismissed: false, filter, ct);
            Check("the store read under " + label, openRows.Select(row => row.ServerId), open, "(rows)");
            var allRows = await DarlingAlertReader.GetAlertHistoryPageAsync(postgres, since, windowEnd, null, 50, includeDismissed: true, filter, ct);
            Check("the store read with dismissed rows under " + label, allRows.Select(row => row.ServerId), all, "(rows)");
            var hiddenCount = await DarlingAlertReader.CountDismissedAlertsAsync(postgres, since, windowEnd, null, filter, ct);
            if (hiddenCount != hidden)
            {
                problems.Add("the store's dismissed count under " + label + " is " + hiddenCount + ", expected " + hidden);
            }
            var hiddenServerRows = await DarlingAlertReader.GetAlertHistoryPageAsync(postgres, since, windowEnd, 42, 50, includeDismissed: false, filter, ct);
            Check("the store's one-server read of the other server under " + label, hiddenServerRows.Select(row => row.ServerId), openOnHidden, "(rows)");

            // The tool, called as the web route calls it for this grant and as an MCP caller (no grant) calls it.
            Task<string> Tool(bool includeDismissed) =>
                DarlingMcpAlertTools.GetAlertHistory(postgres, null, 1, 50, as_of: asOf, include_dismissed: includeDismissed, cancellationToken: ct);
            var toolOpen = grant is null ? await Tool(false) : await DarlingServerResolver.ReadWebScopeAsync(grant, new[] { tag }, () => Tool(false));
            Check("the tool under " + label, ServerIdsOf(toolOpen), open, toolOpen);
            var toolAll = grant is null ? await Tool(true) : await DarlingServerResolver.ReadWebScopeAsync(grant, new[] { tag }, () => Tool(true));
            Check("the tool with dismissed rows under " + label, ServerIdsOf(toolAll), all, toolAll);

            // The web route, signed in with a token that holds this grant.
            var cookie = await SignIn(server, token);
            var path = "/api/read/get_alert_history?hours_back=1&limit=50&as_of=" + Uri.EscapeDataString(asOf);
            var (webOpen, webOpenBody) = await Send(server, HttpMethods.Get, path, cookie);
            Assert.True(webOpen.Response.StatusCode == StatusCodes.Status200OK, "the route under " + label + " answered " + webOpen.Response.StatusCode + ": " + webOpenBody);
            Check("the route under " + label, ServerIdsOf(webOpenBody), open, webOpenBody);
            if (open.Length > 0 && DismissedExcludedOf(webOpenBody) != hidden)
            {
                problems.Add("the route under " + label + " counts " + DismissedExcludedOf(webOpenBody) + " dismissed rows, expected " + hidden + ": " + webOpenBody);
            }
            var (webAll, webAllBody) = await Send(server, HttpMethods.Get, path + "&include_dismissed=true", cookie);
            Assert.True(webAll.Response.StatusCode == StatusCodes.Status200OK, "the route with dismissed rows under " + label + " answered " + webAll.Response.StatusCode + ": " + webAllBody);
            Check("the route with dismissed rows under " + label, ServerIdsOf(webAllBody), all, webAllBody);
            if (!open.Contains(42) && (webOpenBody + webAllBody + toolOpen + toolAll).Contains("operations-server", StringComparison.Ordinal))
            {
                problems.Add("an answer under " + label + " names the server outside the grant");
            }
        }

        Assert.True(problems.Count == 0, string.Join("\n", problems));
    }

    /// <summary>Every <c>collector_interval_minutes</c> value in a catalog answer, wherever the read's parameter nodes sit.</summary>
    private static IEnumerable<int> IntervalsOf(JsonElement element)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.Object:
                foreach (var property in element.EnumerateObject())
                {
                    if (property.Name == "collector_interval_minutes" && property.Value.ValueKind == JsonValueKind.Number)
                    {
                        yield return property.Value.GetInt32();
                    }

                    foreach (var inner in IntervalsOf(property.Value)) yield return inner;
                }
                break;
            case JsonValueKind.Array:
                foreach (var item in element.EnumerateArray())
                {
                    foreach (var inner in IntervalsOf(item)) yield return inner;
                }
                break;
        }
    }
}
