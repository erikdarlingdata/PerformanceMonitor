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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12137 on a live PostgreSQL: what the collector's own query finds in a seeded schema, and what the read answers from stored rows with the usage scan counts joined in.</summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class PgIndexGapsLiveTests
{
    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the index gaps live tests.");
        return connectionString!;
    }

    private static async Task<List<PgIndexGapsCollector.Row>> CollectAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(PgIndexGapsCollector.BuildQueryText(connection.PostgreSqlVersion.Major), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgIndexGapsCollector.Instance.ReadAsync(reader, null!, ct);
    }

    [Fact]
    public async Task TheCollectorQuery_FindsDuplicatesOverlapsAndUnindexedForeignKeys_AndNeverCallsAConstraintsIndexDroppable()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE TABLE public.dup_t (a int, b int, c int);
CREATE INDEX ix_dup_a1 ON public.dup_t (a);
CREATE INDEX ix_dup_a2 ON public.dup_t (a);
CREATE INDEX ix_dup_a_desc ON public.dup_t (a DESC);
CREATE INDEX ix_dup_ab ON public.dup_t (a, b);
CREATE TABLE public.uq_t (id int PRIMARY KEY, code text, CONSTRAINT uq_t_code_key UNIQUE (code));
CREATE INDEX ix_uq_code ON public.uq_t (code);
CREATE TABLE public.both_t (id int, x int, CONSTRAINT both_u1 UNIQUE (x));
ALTER TABLE public.both_t ADD CONSTRAINT both_u2 UNIQUE (x);
CREATE TABLE public.uprefix_t (a int, b int);
CREATE UNIQUE INDEX ux_uprefix_a ON public.uprefix_t (a);
CREATE INDEX ix_uprefix_ab ON public.uprefix_t (a, b);
CREATE TABLE public.parent (id int PRIMARY KEY, id2 int, UNIQUE (id, id2));
CREATE TABLE public.child_indexed (pid int REFERENCES public.parent (id));
CREATE INDEX ix_child_indexed ON public.child_indexed (pid);
CREATE TABLE public.child_bare (pid int REFERENCES public.parent (id));
CREATE TABLE public.child_swapped (a int, b int, FOREIGN KEY (a, b) REFERENCES public.parent (id, id2));
CREATE INDEX ix_child_swapped ON public.child_swapped (b, a);
CREATE TABLE public.child_half (a int, b int, FOREIGN KEY (a, b) REFERENCES public.parent (id, id2));
CREATE INDEX ix_child_half ON public.child_half (a);
CREATE TABLE public.child_partial (pid int REFERENCES public.parent (id));
CREATE INDEX ix_child_partial ON public.child_partial (pid) WHERE pid > 0;
CREATE TABLE public.child_wider (pid int, extra int, FOREIGN KEY (pid) REFERENCES public.parent (id));
CREATE INDEX ix_child_wider ON public.child_wider (pid, extra);");

        var rows = await CollectAsync(connection, ct);

        /* Two equal indexes: the later name is reported against the earlier, and the descending twin is not among them. */
        var dup = Assert.Single(rows, r => r.Kind == PgIndexGapsCollector.KindDuplicate && r.TableName == "dup_t");
        Assert.Equal(("ix_dup_a2", "ix_dup_a1", "a", true), (dup.IndexName, dup.CoveringIndexName, dup.IndexColumns, dup.Droppable));

        /* The two ascending single-column indexes lead the wider one. The descending one has another sort order and does not. */
        var overlapRows = rows.Where(r => r.Kind == PgIndexGapsCollector.KindOverlapping && r.TableName == "dup_t").ToList();
        Assert.Equal(new[] { "ix_dup_a1", "ix_dup_a2" }, overlapRows.Select(r => r.IndexName).OrderBy(n => n, StringComparer.Ordinal).ToArray());
        Assert.All(overlapRows, r => Assert.Equal("ix_dup_ab", r.CoveringIndexName));

        /* The constraint's index is the keeper and the plain one is the drop. */
        var unique = Assert.Single(rows, r => r.TableName == "uq_t");
        Assert.Equal((PgIndexGapsCollector.KindDuplicate, "ix_uq_code", "uq_t_code_key", true, false), (unique.Kind, unique.IndexName, unique.CoveringIndexName, unique.Droppable, unique.IndexBacksConstraint));

        /* Two constraints on one column: reported, and neither is called droppable. */
        var both = Assert.Single(rows, r => r.TableName == "both_t");
        Assert.Equal((PgIndexGapsCollector.KindDuplicate, false, true), (both.Kind, both.Droppable, both.IndexBacksConstraint));

        /* A unique index is not redundant to a wider one: it enforces what the wider one does not. */
        Assert.DoesNotContain(rows, r => r.TableName == "uprefix_t");

        /* An FK with an index, with the index in the other column order, or with a wider index that leads with it is covered. A missing, partial or half-covering one is not. */
        var foreignKeys = rows.Where(r => r.Kind == PgIndexGapsCollector.KindForeignKey).Select(r => r.TableName).OrderBy(n => n, StringComparer.Ordinal).ToArray();
        Assert.Equal(new[] { "child_bare", "child_half", "child_partial" }, foreignKeys);
        var bare = rows.Single(r => r.Kind == PgIndexGapsCollector.KindForeignKey && r.TableName == "child_bare");
        Assert.Equal(("pid", "parent", "public"), (bare.IndexColumns, bare.ReferencedTable, bare.ReferencedSchema));
        Assert.Equal("a, b", rows.Single(r => r.Kind == PgIndexGapsCollector.KindForeignKey && r.TableName == "child_half").IndexColumns);
    }

    /// <summary>#13287: the same shape twice, and one of the two tables belongs to an extension.</summary>
    [Fact]
    public async Task ATableThatAnExtensionOwns_HasNoRow_AndTheSameShapeOutsideHasBoth()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE TABLE public.parent (id int PRIMARY KEY);
CREATE TABLE public.own_t (a int, pid int REFERENCES public.parent (id));
CREATE INDEX ix_own_1 ON public.own_t (a);
CREATE INDEX ix_own_2 ON public.own_t (a);
CREATE TABLE public.ext_t (a int, pid int REFERENCES public.parent (id));
CREATE INDEX ix_ext_1 ON public.ext_t (a);
CREATE INDEX ix_ext_2 ON public.ext_t (a);
ALTER EXTENSION plpgsql ADD TABLE public.ext_t;");

        var rows = await CollectAsync(connection, ct);

        Assert.DoesNotContain(rows, r => r.TableName == "ext_t");
        Assert.Equal(new[] { PgIndexGapsCollector.KindDuplicate, PgIndexGapsCollector.KindForeignKey },
            rows.Where(r => r.TableName == "own_t").Select(r => r.Kind).OrderBy(k => k, StringComparer.Ordinal).ToArray());
    }

    [Fact]
    public async Task ThePartitionedParentsForeignKey_IsReportedOnce_NotOncePerPartition()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        Assert.SkipWhen(connection.PostgreSqlVersion.Major < 12, "A foreign key from a partitioned table needs PostgreSQL 12.");

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE TABLE public.pk_t (id int PRIMARY KEY);
CREATE TABLE public.part_t (id int, pid int REFERENCES public.pk_t (id), d date) PARTITION BY RANGE (d);
CREATE TABLE public.part_t_1 PARTITION OF public.part_t FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
CREATE TABLE public.part_t_2 PARTITION OF public.part_t FOR VALUES FROM ('2026-02-01') TO ('2026-03-01');");

        var rows = await CollectAsync(connection, ct);
        var gap = Assert.Single(rows, r => r.Kind == PgIndexGapsCollector.KindForeignKey);
        Assert.Equal("part_t", gap.TableName);
    }

    /// <summary>
    /// #12137 review: two identical indexes on a partitioned parent are reported once, for the parent. Each partition's own copy is owned by the parent's index, so a DROP INDEX on it fails.
    /// PostgreSQL refuses CONCURRENTLY on a partitioned index and on a partitioned table, so neither printed fix carries it.
    /// </summary>
    [Fact]
    public async Task APartitionedParentsTwinIndexes_AreReportedOnceForTheParent_AndNeitherPrintedFixIsConcurrent()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        Assert.SkipWhen(connection.PostgreSqlVersion.Major < 12, "A foreign key from a partitioned table needs PostgreSQL 12.");

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE TABLE public.pk_t (id int PRIMARY KEY);
CREATE TABLE public.part_t (id int, pid int REFERENCES public.pk_t (id), d date) PARTITION BY RANGE (d);
CREATE TABLE public.part_t_1 PARTITION OF public.part_t FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
CREATE TABLE public.part_t_2 PARTITION OF public.part_t FOR VALUES FROM ('2026-02-01') TO ('2026-03-01');
CREATE INDEX ix_part_d1 ON public.part_t (d);
CREATE INDEX ix_part_d2 ON public.part_t (d);");

        var rows = await CollectAsync(connection, ct);

        var dup = Assert.Single(rows, r => r.Kind == PgIndexGapsCollector.KindDuplicate);
        Assert.Equal(("part_t", "ix_part_d2", "ix_part_d1", true), (dup.TableName, dup.IndexName, dup.CoveringIndexName, dup.IsPartitioned));
        Assert.DoesNotContain(rows, r => r.TableName is "part_t_1" or "part_t_2");
        var fk = Assert.Single(rows, r => r.Kind == PgIndexGapsCollector.KindForeignKey);
        Assert.Equal(("part_t", true), (fk.TableName, fk.IsPartitioned));

        DarlingPgIndexGapsReader.PgIndexGapRow Stored(PgIndexGapsCollector.Row r) => new(
            r.DatabaseName, r.SchemaName, r.TableName, r.Kind, r.IndexName, r.CoveringIndexName, r.IndexColumns, r.CoveringColumns, r.ConstraintName, r.ReferencedSchema, r.ReferencedTable,
            r.IndexBytes, r.CoveringBytes, r.TableBytes, r.IndexIsUnique, r.IndexBacksConstraint, r.Droppable, DateTime.UtcNow, null, null, null, null, null, r.IsPartitioned);
        Assert.Equal("DROP INDEX public.ix_part_d2;", DarlingPgIndexGapsReader.FixStatement(Stored(dup)));
        Assert.Equal("CREATE INDEX ON public.part_t (pid);", DarlingPgIndexGapsReader.FixStatement(Stored(fk)));
    }

    [Fact]
    public async Task TheRead_ListsTheNewestCapture_WithTheUsageScansOfBothIndexes_AndAnEmptyStoreWithNoRunAnswersUnavailable()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912137, "idxgap-srv", ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        using (var none = JsonDocument.Parse(await DarlingMcpPgIndexGapsTools.GetPgIndexGaps(dataSource, "idxgap-srv", cancellationToken: ct)))
            Assert.Equal("unavailable", none.RootElement.GetProperty("status").GetString());

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        async Task GapAsync(DateTime at, string kind, string? index, string? covering, string? constraint, bool? droppable, long? indexBytes, long tableBytes) =>
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_index_gaps
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, kind, index_name, covering_index_name, index_columns,
     covering_columns, constraint_name, referenced_schema, referenced_table, index_bytes, covering_bytes, table_bytes, index_is_unique, index_backs_constraint, droppable)
VALUES ($1, $2, 912137, 'idxgap-srv', 'appdb', 'public', 'orders', $3, $4, $5, 'customer_id', 'customer_id', $6, 'public', 'customers', $7, $7, $8, false, false, $9)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), kind, index, covering, constraint, indexBytes, tableBytes, droppable);
        async Task UsageAsync(DateTime at, string index, long scans) =>
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_index_usage_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, index_name, index_scans,
     tuples_read, tuples_fetched, blocks_read, blocks_hit, index_bytes, table_bytes, is_unique, is_primary_key, is_valid, is_ready,
     is_replica_identity, is_partial, is_expression, supports_constraint, index_method, column_count, index_definition, stats_reset)
VALUES ($1, $2, 912137, 'idxgap-srv', 'appdb', 'public', 'orders', $3, $4, 0, 0, 0, 0, 1000000, 20000000, false, false, true, true,
        false, false, false, false, 'btree', 1, 'CREATE INDEX x ON public.orders USING btree (customer_id)', NULL)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), index, scans);

        /* An older capture still lists a finding that has since been fixed: only the newest capture counts. */
        await GapAsync(now.AddHours(-30), PgIndexGapsCollector.KindDuplicate, "ix_gone", "ix_orders_cust", null, true, 8_000_000, 20_000_000);
        await GapAsync(now.AddHours(-6), PgIndexGapsCollector.KindDuplicate, "ix_orders_cust_2", "ix_orders_cust", null, true, 8_000_000, 20_000_000);
        await GapAsync(now.AddHours(-6), PgIndexGapsCollector.KindDuplicate, "orders_pkey_twin", "orders_pkey", null, false, 4_000_000, 20_000_000);
        await GapAsync(now.AddHours(-6), PgIndexGapsCollector.KindForeignKey, null, null, "orders_customer_fk", null, null, 20_000_000);
        await UsageAsync(now.AddHours(-5), "ix_orders_cust_2", 0);
        await UsageAsync(now.AddHours(-5), "ix_orders_cust", 4_321);
        /* An older usage row of the same index must lose to the newer one. */
        await UsageAsync(now.AddHours(-40), "ix_orders_cust_2", 99);

        using var doc = JsonDocument.Parse(await DarlingMcpPgIndexGapsTools.GetPgIndexGaps(dataSource, "idxgap-srv", hours_back: 48, cancellationToken: ct));
        var root = doc.RootElement;
        var summary = root.GetProperty("summary");
        Assert.Equal(2, summary.GetProperty("duplicate_indexes").GetInt32());
        Assert.Equal(1, summary.GetProperty("foreign_keys_without_index").GetInt32());
        Assert.Equal(1, summary.GetProperty("droppable_indexes").GetInt32());
        Assert.Equal(8_000_000L, summary.GetProperty("reclaimable_bytes").GetInt64());

        var findings = root.GetProperty("findings").EnumerateArray().ToList();
        Assert.Equal(3, findings.Count);
        Assert.DoesNotContain(findings, f => f.TryGetProperty("index", out var i) && i.GetString() == "ix_gone");

        /* A droppable duplicate ranks before the pair that cannot be dropped, and a constraint's index never carries a drop suggestion. */
        var first = findings[0];
        Assert.Equal("ix_orders_cust_2", first.GetProperty("index").GetString());
        Assert.Equal(0L, first.GetProperty("scans").GetInt64());
        Assert.Equal(4_321L, first.GetProperty("covering_scans").GetInt64());
        Assert.Equal("DROP INDEX CONCURRENTLY public.ix_orders_cust_2;", first.GetProperty("fix").GetString());
        Assert.Equal("orders_pkey_twin", findings[1].GetProperty("index").GetString());
        Assert.Equal(JsonValueKind.Null, findings[1].GetProperty("fix").ValueKind);
        Assert.Equal(JsonValueKind.Null, findings[1].GetProperty("scans").ValueKind);

        var fk = findings[2];
        Assert.Equal("CREATE INDEX CONCURRENTLY ON public.orders (customer_id);", fk.GetProperty("fix").GetString());
        Assert.Equal("public.customers", fk.GetProperty("references").GetString());

        using var onlyFk = JsonDocument.Parse(await DarlingMcpPgIndexGapsTools.GetPgIndexGaps(dataSource, "idxgap-srv", kind: PgIndexGapsCollector.KindForeignKey, cancellationToken: ct));
        Assert.Equal(1, onlyFk.RootElement.GetProperty("findings").GetArrayLength());
    }

    /// <summary>#12137: a run that finds nothing stores no row, so only the collection log tells "looked and found nothing" from "has not looked yet".</summary>
    [Fact]
    public async Task TheRead_AnswersEmptyOnlyWhenACleanRunIsLoggedInTheWindow_AndUnavailableOtherwise()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912138, "idxgap-run", ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        async Task<string> StatusAsync(string? database = null)
        {
            using var doc = JsonDocument.Parse(await DarlingMcpPgIndexGapsTools.GetPgIndexGaps(dataSource, "idxgap-run", hours_back: 48, database_name: database, cancellationToken: ct));
            return doc.RootElement.GetProperty("status").GetString()!;
        }
        async Task RunAsync(DateTime at, string status, string? note, string collector = "pg_index_gaps") =>
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
                  VALUES ($1, 912138, 'idxgap-run', $2, $3, 12, $4, $5, 0)",
                CollectionIdGenerator.Next(), collector, DarlingMcpTestData.Naive(at), status, note);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

        /* A new server: no capture and no run. */
        Assert.Equal("unavailable", await StatusAsync());

        /* A run of another collector, a failed run, a run with a note and a clean run older than the window prove nothing about this one. */
        await RunAsync(now.AddHours(-2), "SUCCESS", null, collector: "pg_sequence_capacity");
        await RunAsync(now.AddHours(-3), "FAILED", "canceling statement due to statement timeout");
        await RunAsync(now.AddHours(-4), "SUCCESS", "no databases were accessible");
        await RunAsync(now.AddHours(-60), "SUCCESS", null);
        Assert.Equal("unavailable", await StatusAsync());

        /* A clean run in the window with no finding stored: the collector looked and found nothing. It is the server's newest collection, so the server is not offline. */
        await RunAsync(now.AddMinutes(-1), "SUCCESS", null);
        Assert.Equal("empty", await StatusAsync());

        /* #13451: the clean run did not look at an excluded database or at one the server does not have. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host, excluded_databases) VALUES ($1, $2, 'h1', ARRAY['left_out', 'scratch_*'])", 912138, "idxgap-run");
        foreach (var database in new[] { "collected", "left_out", "scratch_1" })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback, blks_read, blks_hit) VALUES ($1, $2, $3, $4, $5, 0, 0, 0, 0)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddMinutes(-1)), 912138, "idxgap-run", database);
        }

        await RunAsync(now.AddMinutes(-1), "SUCCESS", null, collector: "pg_function_stats");
        async Task<string> FunctionStatusAsync(string database)
        {
            using var doc = JsonDocument.Parse(await DarlingMcpPgFunctionTools.GetPgTopFunctions(dataSource, "idxgap-run", database_name: database, cancellationToken: ct));
            return doc.RootElement.GetProperty("status").GetString()!;
        }

        Assert.Equal("empty", await StatusAsync("collected"));
        Assert.Equal("empty", await FunctionStatusAsync("collected"));
        foreach (var database in new[] { "left_out", "scratch_1", "no_such_database" })
        {
            Assert.Equal("not_collected", await StatusAsync(database));
            Assert.Equal("not_collected", await FunctionStatusAsync(database));
        }
    }

    /// <summary>#13617: a past window is not judged by today's Excluded Databases list or by today's database list.</summary>
    [Fact]
    public async Task APastWindow_IsNotJudgedByTodaysExcludedOrDatabaseList()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 913617, "idxgap-past", ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host, excluded_databases) VALUES ($1, $2, 'h1', ARRAY['left_out', 'scratch_*'])", 913617, "idxgap-past");
        foreach (var (at, databases) in new[]
        {
            /* A daily collector needs an earlier run before its range counts as watched. */
            (now.AddMinutes(-185).AddDays(-3), Array.Empty<string>()),
            (now.AddMinutes(-185).AddDays(-2), Array.Empty<string>()),
            (now.AddMinutes(-185).AddDays(-1), Array.Empty<string>()),
            (now.AddMinutes(-185), new[] { "collected", "left_out", "scratch_1", "dropped_since" }),
            (now.AddMinutes(-1), new[] { "collected", "left_out", "scratch_1", "created_since" }),
        })
        {
            foreach (var collector in new[] { "pg_index_gaps", "pg_function_stats" })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                      VALUES ($1, 913617, 'idxgap-past', $2, $3, 12, 'SUCCESS', 0)",
                    CollectionIdGenerator.Next(), collector, DarlingMcpTestData.Naive(at));
            }

            foreach (var database in databases)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback, blks_read, blks_hit) VALUES ($1, $2, $3, $4, $5, 0, 0, 0, 0)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), 913617, "idxgap-past", database);
            }
        }

        var past = now.AddHours(-3).ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture);
        var recent = now.AddMinutes(-30).ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture);
        var wrong = new List<string>();
        foreach (var (database, asOf, expected) in new (string, string?, string)[]
        {
            ("collected", past, "empty"),
            ("left_out", past, "unavailable"),
            ("scratch_1", past, "unavailable"),
            ("dropped_since", past, "empty"),
            ("created_since", past, "not_collected"),
            ("left_out", recent, "not_collected"),
            ("left_out", null, "not_collected"),
            ("created_since", null, "empty"),
        })
        {
            foreach (var (tool, answer) in new[]
            {
                ("gaps", await DarlingMcpPgIndexGapsTools.GetPgIndexGaps(dataSource, "idxgap-past", hours_back: 48, as_of: asOf, database_name: database, cancellationToken: ct)),
                ("functions", await DarlingMcpPgFunctionTools.GetPgTopFunctions(dataSource, "idxgap-past", hours_back: 48, as_of: asOf, database_name: database, cancellationToken: ct)),
            })
            {
                using var doc = JsonDocument.Parse(answer);
                var status = doc.RootElement.GetProperty("status").GetString();
                if (status != expected)
                {
                    wrong.Add($"{tool} {database} as of {asOf ?? "now"}: {status}, expected {expected}: {doc.RootElement.GetProperty("message").GetString()}");
                }
            }
        }

        Assert.True(wrong.Count == 0, string.Join(Environment.NewLine, wrong));
    }

    /// <summary>
    /// #13617: a database that was excluded during the asked window and is back on the list now was not read there. The daily extension runs
    /// show it: they hold rows for every database they read.
    /// </summary>
    [Fact]
    public async Task ADatabaseExcludedDuringTheWindow_IsUnavailable_AndOneThatWasReadOrCreatedInItIsNot()
    {
        const int server = 913618;
        const string name = "idxgap-then";
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, server, name, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        async Task RunAsync(DateTime at, params string[] collectors)
        {
            foreach (var collector in collectors)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                      VALUES ($1, $2, $3, $4, $5, 12, 'SUCCESS', 0)",
                    CollectionIdGenerator.Next(), server, name, collector, DarlingMcpTestData.Naive(at));
            }
        }
        async Task ListAsync(DateTime at, params string[] databases)
        {
            foreach (var database in databases)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback, blks_read, blks_hit) VALUES ($1, $2, $3, $4, $5, 0, 0, 0, 0)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), server, name, database);
            }
        }
        async Task ExtensionsAsync(DateTime at, params string[] databases)
        {
            foreach (var database in databases)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_extension_availability (collection_id, collection_time, server_id, server_name, database_name, extension_name, state, is_monitoring_relevant) VALUES ($1, $2, $3, $4, $5, 'plpgsql', 'installed', false)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), server, name, database);
            }
        }

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var daily = now.AddMinutes(-185);
        for (var day = 3; day >= 0; day--)
        {
            await RunAsync(daily.AddDays(-day), "pg_index_gaps", "pg_predicate_stats", "pg_function_stats");
            await ListAsync(daily.AddDays(-day), "collected", "excluded_then");
        }

        await ListAsync(now.AddMinutes(-182), "collected", "excluded_then", "created_then");
        await RunAsync(now.AddMinutes(-90), "pg_function_stats");
        await RunAsync(now.AddMinutes(-62), "pg_function_stats");

        async Task ExpectAsync(string step, params (string Database, string Expected)[] cases)
        {
            var wrong = new List<string>();
            foreach (var (database, expected) in cases)
            {
                var past = Stamp(now.AddHours(-3));
                foreach (var (tool, answer) in new[]
                {
                    ("gaps", await DarlingMcpPgIndexGapsTools.GetPgIndexGaps(dataSource, name, hours_back: 48, as_of: past, database_name: database, cancellationToken: ct)),
                    ("functions", await DarlingMcpPgFunctionTools.GetPgTopFunctions(dataSource, name, hours_back: 48, as_of: past, database_name: database, cancellationToken: ct)),
                    ("candidates", await DarlingMcpPgIndexCandidateTools.GetPgIndexCandidates(dataSource, name, hours_back: 48, as_of: past, database_name: database, cancellationToken: ct)),
                    /* No extension run falls in this hour, so the day's run before it decides. */
                    ("functions, one hour", await DarlingMcpPgFunctionTools.GetPgTopFunctions(dataSource, name, hours_back: 1, as_of: Stamp(now.AddHours(-1)), database_name: database, cancellationToken: ct)),
                })
                {
                    using var doc = JsonDocument.Parse(answer);
                    var status = doc.RootElement.GetProperty("status").GetString();
                    if (status != expected)
                    {
                        wrong.Add($"{step}: {tool} {database}: {status}, expected {expected}: {answer}");
                    }
                }
            }

            Assert.True(wrong.Count == 0, string.Join(Environment.NewLine, wrong));
        }

        /* No extension row at all: nothing shows that the database was left out. */
        await ExpectAsync("no extension rows", ("collected", "empty"), ("excluded_then", "empty"), ("created_then", "empty"));

        /* The runs before and after the window read it, the runs inside did not. */
        await ExtensionsAsync(daily.AddDays(-3), "collected", "excluded_then");
        await ExtensionsAsync(daily.AddDays(-2), "collected");
        await ExtensionsAsync(daily.AddDays(-1), "collected");
        await ExtensionsAsync(daily, "collected");
        await ExtensionsAsync(now.AddMinutes(-1), "collected", "excluded_then", "created_then");
        await ExpectAsync("extension rows", ("collected", "empty"), ("excluded_then", "unavailable"), ("created_then", "empty"));

        /* A schedule that limits the extension collector to one database makes its missing rows prove nothing. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_collector_schedules (server_id, collector_name, databases) VALUES ($1, 'pg_extension_availability', ARRAY['collected'])", server);
        await ExpectAsync("limited extension collector", ("excluded_then", "empty"));

        /* The server's own list wins over the fleet's, an empty list included. Without one the fleet's list counts. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_collector_schedules (server_id, collector_name, databases) VALUES (NULL, 'pg_extension_availability', ARRAY['collected'])");
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE config.config_collector_schedules SET databases = NULL WHERE server_id = $1", server);
        await ExpectAsync("fleet limits the extension collector", ("excluded_then", "empty"));
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE config.config_collector_schedules SET databases = ARRAY[]::text[] WHERE server_id = $1", server);
        await ExpectAsync("server lifts the fleet's limit", ("excluded_then", "unavailable"));

        /* The extension collector reads every database here, and the collectors behind the tools read only one. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_collector_schedules (server_id, collector_name, databases) SELECT $1, c, ARRAY['collected'] FROM unnest(ARRAY['pg_index_gaps', 'pg_predicate_stats', 'pg_function_stats']) AS c", server);
        await ExpectAsync("limited tool collectors", ("collected", "empty"), ("created_then", "unavailable"));
        using (var current = JsonDocument.Parse(await DarlingMcpPgFunctionTools.GetPgTopFunctions(dataSource, name, hours_back: 48, database_name: "created_then", cancellationToken: ct)))
        {
            Assert.Equal("not_collected", current.RootElement.GetProperty("status").GetString());
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config.config_collector_schedules WHERE collector_name <> 'pg_extension_availability'");

        /* A stored finding of one kind proves that the database was read, so another kind is a clean answer. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO pg_index_gaps (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, kind, index_name, covering_index_name, index_columns, covering_columns, index_bytes, covering_bytes, table_bytes, index_is_unique, index_backs_constraint, droppable)
              VALUES ($1, $2, $3, $4, 'excluded_then', 'public', 'orders', $5, 'ix_a', 'ix_b', 'customer_id', 'customer_id', 8000000, 8000000, 20000000, false, false, true)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(daily), server, name, PgIndexGapsCollector.KindDuplicate);
        using var otherKind = JsonDocument.Parse(await DarlingMcpPgIndexGapsTools.GetPgIndexGaps(
            dataSource, name, hours_back: 48, as_of: Stamp(now.AddHours(-3)), database_name: "excluded_then", kind: PgIndexGapsCollector.KindForeignKey, cancellationToken: ct));
        Assert.Equal("empty", otherKind.RootElement.GetProperty("status").GetString());

        static string Stamp(DateTime at) => at.ToString("yyyy-MM-ddTHH:mm:ssZ", System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// #12137 review: a finding fixed since the last run that stored one stays on the read for the rest of the window unless the newer clean run, which stores no row, counts as the newest
    /// capture. The read, the tool and the facts read (a 48 hour window of the same reader) must stop listing it, and a run that stores rows keeps its own.
    /// </summary>
    [Fact]
    public async Task ACleanRunNewerThanEveryStoredFinding_ClearsThemFromTheRead_AndARunThatStoresRowsKeepsItsOwn()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912139, "idxgap-fixed", ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        async Task GapAsync(DateTime at, string kind, string? index, string? covering, string? constraint) =>
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_index_gaps
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, kind, index_name, covering_index_name, index_columns,
     covering_columns, constraint_name, referenced_schema, referenced_table, index_bytes, covering_bytes, table_bytes, index_is_unique, index_backs_constraint, droppable)
VALUES ($1, $2, 912139, 'idxgap-fixed', 'appdb', 'public', 'orders', $3, $4, $5, 'customer_id', 'customer_id', $6, 'public', 'customers', 8000000, 8000000, 20000000, false, false, $7)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), kind, index, covering, constraint, index is null ? null : true);
        async Task RunAsync(DateTime at, long durationMs, string? note, string collector = "pg_index_gaps") =>
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
                  VALUES ($1, 912139, 'idxgap-fixed', $5, $2, $3, 'SUCCESS', $4, 0)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), durationMs, note, collector);
        async Task<List<DarlingPgIndexGapsReader.PgIndexGapRow>> ReadAsync() =>
            await DarlingPgIndexGapsReader.ReadAsync(dataSource, 912139, now.AddHours(-PgIndexGapsFinding.WindowHours), now, null, null, ct);
        async Task<JsonDocument> ToolAsync() =>
            JsonDocument.Parse(await DarlingMcpPgIndexGapsTools.GetPgIndexGaps(dataSource, "idxgap-fixed", hours_back: 48, cancellationToken: ct));

        /* Day 1 stored two findings. The DBA fixed both, and day 2's run (6 hours ago) logged a clean SUCCESS and stored nothing. */
        await GapAsync(now.AddHours(-30), PgIndexGapsCollector.KindDuplicate, "ix_a", "ix_orders_cust", null);
        await GapAsync(now.AddHours(-30), PgIndexGapsCollector.KindForeignKey, null, null, "orders_customer_fk");
        using (var before = await ToolAsync())
        {
            Assert.Equal(2, before.RootElement.GetProperty("findings").GetArrayLength());
            Assert.Equal(JsonValueKind.Null, before.RootElement.GetProperty("replica_note").ValueKind);
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET is_in_recovery = true WHERE server_id = 912139");
        using (var onReplica = await ToolAsync())
            Assert.Equal(DarlingPgIndexGapsReader.ReplicaNote, onReplica.RootElement.GetProperty("replica_note").GetString());
        await RunAsync(now.AddHours(-6), 12, null);
        /* The server is still collecting (another collector ran a minute ago), so the empty answer is not read as an offline one. */
        await RunAsync(now.AddMinutes(-1), 12, null, "pg_database_stats");

        Assert.Empty(await ReadAsync());
        using (var cleared = await ToolAsync())
            Assert.Equal("empty", cleared.RootElement.GetProperty("status").GetString());

        /* Day 3's run stored one finding. Its rows are stamped when it starts (3.5 seconds before its log row, which carries a 3 second duration) and its log row when it ends. */
        await GapAsync(now.AddHours(-1).AddMilliseconds(-3500), PgIndexGapsCollector.KindDuplicate, "ix_b", "ix_orders_cust", null);
        await RunAsync(now.AddHours(-1), 3000, null);
        Assert.Equal("ix_b", Assert.Single(await ReadAsync()).IndexName);
        using (var kept = await ToolAsync())
            Assert.Equal("ix_b", Assert.Single(kept.RootElement.GetProperty("findings").EnumerateArray().ToList()).GetProperty("index").GetString());

        /* A newer run that was not clean (a note: it looked at no database) proves nothing was fixed, so it does not clear the finding the clean run before it stored. */
        await RunAsync(now.AddMinutes(-10), 12, "no databases were accessible");
        Assert.Equal("ix_b", Assert.Single(await ReadAsync()).IndexName);
    }

    /// <summary>
    /// #12137 review: a partitioned table and a partitioned index have no storage of their own, so pg_relation_size of the parent is 0 and an unindexed foreign key on a large partitioned
    /// table scored the floor. The collector sums the leaves instead.
    /// </summary>
    [Fact]
    public async Task APartitionedParentIsSizedAsTheSumOfItsLeaves_NotAsZero()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        Assert.SkipWhen(connection.PostgreSqlVersion.Major < 12, "A foreign key from a partitioned table needs PostgreSQL 12.");

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE TABLE public.pk_t (id int PRIMARY KEY);
INSERT INTO public.pk_t SELECT g FROM generate_series(1, 100) AS g;
CREATE TABLE public.part_t (id int, pid int REFERENCES public.pk_t (id), d date) PARTITION BY RANGE (d);
CREATE TABLE public.part_t_1 PARTITION OF public.part_t FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');
CREATE TABLE public.part_t_2 PARTITION OF public.part_t FOR VALUES FROM ('2026-02-01') TO ('2026-03-01');
INSERT INTO public.part_t SELECT g, 1 + g % 100, DATE '2026-01-10' FROM generate_series(1, 20000) AS g;
INSERT INTO public.part_t SELECT g, 1 + g % 100, DATE '2026-02-10' FROM generate_series(1, 30000) AS g;
CREATE INDEX ix_part_d1 ON public.part_t (d);
CREATE INDEX ix_part_d2 ON public.part_t (d);");

        async Task<long> ScalarAsync(string sql)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            return Convert.ToInt64(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
        }

        /* The expectation comes from the partitions' own sizes, not from pg_partition_tree. */
        var tableLeaves = await ScalarAsync("SELECT pg_relation_size('public.part_t_1') + pg_relation_size('public.part_t_2')");
        var indexLeaves = await ScalarAsync(@"SELECT coalesce(sum(pg_relation_size(inhrelid)), 0) FROM pg_inherits WHERE inhparent = 'public.ix_part_d2'::regclass");
        var coveringLeaves = await ScalarAsync(@"SELECT coalesce(sum(pg_relation_size(inhrelid)), 0) FROM pg_inherits WHERE inhparent = 'public.ix_part_d1'::regclass");
        Assert.True(tableLeaves > 0 && indexLeaves > 0 && coveringLeaves > 0);
        Assert.Equal(0L, await ScalarAsync("SELECT pg_relation_size('public.part_t')"));

        var rows = await CollectAsync(connection, ct);

        var dup = Assert.Single(rows, r => r.Kind == PgIndexGapsCollector.KindDuplicate);
        Assert.Equal((indexLeaves, coveringLeaves, tableLeaves), (dup.IndexBytes, dup.CoveringBytes, dup.TableBytes));
        var fk = Assert.Single(rows, r => r.Kind == PgIndexGapsCollector.KindForeignKey);
        Assert.Equal(tableLeaves, fk.TableBytes);
    }
}
