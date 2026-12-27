/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: a scratch database made through ScratchPostgres. */

/// <summary>
/// #13475: the commands in the PostgreSQL advice run as printed. Each name is a real table, its rows go through the collector, and every
/// command of the composed advice is run against the server under a culture with a decimal comma.
/// </summary>
public sealed class PgAdviceCommandLiveTests
{
    private const string Schema = "Sales.eu";
    private const string ServerName = "pg-advice-commands";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private static string Quoted(string name) => "\"" + name.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";

    [Theory]
    [InlineData("Orders", "on")]
    [InlineData("or.ders", "on")]
    [InlineData("or ders", "on")]
    [InlineData("or\"ders", "on")]
    [InlineData("order's", "on")]
    [InlineData("order\\'s", "on")]
    [InlineData("order\\'s", "off")]
    public async Task EveryPrintedCommand_RunsAgainstTheTableItIsAbout(string table, string conformingStrings)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the printed commands.");
        var ct = TestContext.Current.CancellationToken;
        var culture = CultureInfo.CurrentCulture;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("de-DE");
        try
        {
            var (off, parent, index, spare) = (table + " off", table + " parent", table + " ix", table + " spare");
            await ExecAsync(connection, $"CREATE SCHEMA {Quoted(Schema)}", ct);
            foreach (var name in new[] { table, off, parent })
                await ExecAsync(connection, $"CREATE TABLE {Quoted(Schema)}.{Quoted(name)} (\"Id\" int, \"order\" int)", ct);
            foreach (var name in new[] { index, spare })
                await ExecAsync(connection, $"CREATE INDEX {Quoted(name)} ON {Quoted(Schema)}.{Quoted(table)} (\"Id\")", ct);

            var facts = await CollectAsync(connection, postgres, table, off, parent, ct);
            var now = new DateTime(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);
            facts.Add(PgTargetInvalidIndexFinding.ToFact([new("app", Schema, table, index, true, 1_000_000, now, now.AddDays(-1))], ServerId)!);
            facts.Add(PgIndexGapsFinding.DuplicateFact(
                [new("app", Schema, table, PgIndexGapsCollector.KindDuplicate, spare, index, "\"Id\"", "\"Id\"", null, null, null, 1, 1, 1, false, false, true, now, 0, null, 1, null, null)],
                new Dictionary<(string, string, string), PgIndexGapsFinding.TableRate>(), now, ServerId)!);
            facts.Add(PgIndexGapsFinding.ForeignKeyFact(
                [new("app", Schema, table, PgIndexGapsCollector.KindForeignKey, null, null, "\"Id\", \"order\"", null, "fk", "public", "p", null, null, 1, null, null, null, now, null, null, null, null, null)],
                new Dictionary<(string, string, string), PgIndexGapsFinding.TableRate>(), new Dictionary<(string, string), PgIndexGapsFinding.LockWait>(), ServerId)!);

            await ExecAsync(connection, $"SET standard_conforming_strings = {conformingStrings}", ct);
            var failed = new List<string>();
            foreach (var (key, atLeast) in new[]
            {
                (PgTargetFactKeys.AutovacuumBacklog, 2), (PgTargetFactKeys.ConfigAutovacuumDisabled, 4), (PgTargetFactKeys.StaleStatistics, 2),
                (PgTargetFactKeys.StalePartitionedStatistics, 2), (PgTargetFactKeys.AutovacuumLongRun, 2), (PgTargetFactKeys.InvalidIndex, 1),
                (PgTargetFactKeys.DuplicateIndex, 1), (PgTargetFactKeys.FkWithoutIndex, 1),
            })
            {
                var fact = Assert.Single(facts, f => f.Key == key);
                var advice = PgTargetAdvice.Compose(key, new Dictionary<string, Fact>(StringComparer.Ordinal) { [key] = fact })!;
                var commands = Commands(advice);
                if (commands.Count < atLeast)
                    failed.Add($"{key}: {commands.Count} commands in: {advice.Remediation}");
                foreach (var command in commands)
                {
                    try
                    {
                        await ExecAsync(connection, command, ct);
                    }
                    catch (PostgresException ex)
                    {
                        failed.Add($"{key}: {command} -> {ex.SqlState} {ex.MessageText}");
                    }
                }
            }

            Assert.True(failed.Count == 0, string.Join(Environment.NewLine, failed));
            await using var options = new NpgsqlCommand(
                "SELECT array_to_string(c.reloptions, ',') FROM pg_class AS c JOIN pg_namespace AS n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2", connection);
            options.Parameters.AddWithValue(Schema);
            options.Parameters.AddWithValue(table);
            var set = (string)(await options.ExecuteScalarAsync(ct))!;
            Assert.Contains("autovacuum_vacuum_scale_factor=0.05", set, StringComparison.Ordinal);
            Assert.Contains("autovacuum_analyze_scale_factor=0.05", set, StringComparison.Ordinal);
        }
        finally
        {
            CultureInfo.CurrentCulture = culture;
        }
    }

    /// <summary>
    /// A long run on a TOAST table gives the command of the table that owns it, or the query that finds that table, and the table's owner can run both.
    /// One on a BRIN index gives none.
    /// </summary>
    [Fact]
    public async Task ALongRunOnAToastTableOrABrinIndex_PrintsOnlyWhatTheServerAccepts()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the printed commands.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ExecAsync(connection, "CREATE SCHEMA \"Sales.eu\"", ct);
        foreach (var name in new[] { "Known", "Unknown" })
            await ExecAsync(connection, $"CREATE TABLE \"Sales.eu\".\"{name}\" (\"Id\" int, body text)", ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 17, ct);
        var end = MinuteEnd();
        await InsertDelayAsync(connection, end, ct);

        var role = "advice_owner_" + Guid.NewGuid().ToString("N");
        await ExecAsync(connection, $"CREATE ROLE {role}; GRANT USAGE ON SCHEMA \"Sales.eu\" TO {role}; ALTER TABLE \"Sales.eu\".\"Known\" OWNER TO {role}; ALTER TABLE \"Sales.eu\".\"Unknown\" OWNER TO {role}", ct);
        try
        {
            await ToastCommandsRunAsTheOwnerAsync(connection, postgres, role, end, ct);
        }
        finally
        {
            await ExecAsync(connection, $"RESET ROLE; DROP OWNED BY {role}; DROP ROLE {role}", CancellationToken.None);
        }

        var brin = await LongRunAdviceAsync(connection, postgres, "public.orders_ts_brin", "summarizing BRIN ranges", end, ct);
        Assert.Null(brin.RemediationTsql);
        Assert.DoesNotContain("ALTER ", brin.Remediation, StringComparison.Ordinal);
        Assert.Contains("BRIN index public.orders_ts_brin", brin.Headline, StringComparison.Ordinal);
    }

    private static async Task ToastCommandsRunAsTheOwnerAsync(NpgsqlConnection connection, NpgsqlDataSource postgres, string role, DateTime end, CancellationToken ct)
    {
        foreach (var name in new[] { "Known", "Unknown" })
        {
            var toast = await TextAsync(connection, $"SELECT 'pg_toast.' || t.relname FROM pg_class AS c JOIN pg_class AS t ON t.oid = c.reltoastrelid WHERE c.relname = '{name}'", ct);
            if (name == "Known")
            {
                await ExecAsync(connection, @"
INSERT INTO pg_wraparound_tables (collection_id, collection_time, server_id, server_name, database_name, schema_name, relation_name, relkind, owner_schema, owner_table, is_temp)
VALUES ($1, $2, $3, $4, 'app', 'pg_toast', $5, 't', 'Sales.eu', 'Known', false)", ct,
                    CollectionIdGenerator.Next(), end.AddMinutes(-30), ServerId, ServerName, toast["pg_toast.".Length..]);
            }

            var advice = await LongRunAdviceAsync(connection, postgres, toast, "scanning heap", end, ct);
            var command = Assert.Single(Regex.Matches(advice.Remediation, @"ALTER TABLE .+? SET \([^)]*\);")).Value;
            if (name == "Known")
            {
                Assert.Equal(command, advice.RemediationTsql);
            }
            else
            {
                Assert.Null(advice.RemediationTsql);
                var query = Regex.Match(advice.Remediation, "SELECT c\\.oid.+?;").Value.Replace("::regclass FROM", "::regclass::text FROM", StringComparison.Ordinal);
                await ExecAsync(connection, "SET ROLE pg_monitor", ct);
                var owner = await TextAsync(connection, query, ct);
                await ExecAsync(connection, $"SET ROLE {role}", ct);
                Assert.Equal(owner, await TextAsync(connection, query, ct));
                command = command.Replace("<schema>.<table>", owner, StringComparison.Ordinal);
            }

            await ExecAsync(connection, $"SET ROLE {role}", ct);
            await ExecAsync(connection, command, ct);
            await ExecAsync(connection, "RESET ROLE", ct);
            Assert.Equal("autovacuum_vacuum_cost_delay=0", await TextAsync(connection, $"SELECT array_to_string(reloptions, ',') FROM pg_class WHERE oid = '{toast}'::regclass", ct));
        }
    }

    /// <summary>PostgreSQL refuses ALTER TABLE on a system catalog and through the owner of its TOAST table, so the advice prints none.</summary>
    [Theory]
    [InlineData("pg_catalog.pg_largeobject")]
    [InlineData("pg_toast.pg_toast_2619")]
    public async Task ALongRunOnASystemCatalog_PrintsNoTableCommand(string catalog)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to read the long run.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 17, ct);
        var end = MinuteEnd();
        await InsertDelayAsync(connection, end, ct);

        var advice = await LongRunAdviceAsync(connection, postgres, catalog, "scanning heap", end, ct);
        Assert.Null(advice.RemediationTsql);
        Assert.DoesNotContain("ALTER TABLE", advice.Remediation, StringComparison.Ordinal);
        Assert.Contains("server-wide", advice.Remediation, StringComparison.Ordinal);
    }

    /// <summary>A failed name lookup costs the command its name and keeps the facts that were already read.</summary>
    [Fact]
    public async Task AFailedNameLookup_KeepsTheLongRun_AndLeavesTheNameOut()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the name lookup.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 17, ct);
        var end = MinuteEnd();
        await InsertDelayAsync(connection, end, ct);
        await ExecAsync(connection, "ALTER TABLE pg_autovacuum_stats RENAME COLUMN table_name TO table_name_gone", ct);

        var advice = await LongRunAdviceAsync(connection, postgres, "Sales.eu.Orders", "scanning heap", end, ct);
        Assert.Contains("Sales.eu.Orders", advice.Headline, StringComparison.Ordinal);
        Assert.Contains("ALTER TABLE <schema>.<table> SET", advice.Remediation, StringComparison.Ordinal);
        Assert.Null(advice.RemediationTsql);
    }

    /// <summary>The advice for one worker that has run three hours on <paramref name="relation"/> and is alone in the newest sample.</summary>
    private static async Task<AdviceBlock> LongRunAdviceAsync(NpgsqlConnection connection, NpgsqlDataSource postgres, string relation, string phase, DateTime end, CancellationToken ct)
    {
        await ExecAsync(connection, "DELETE FROM pg_autovacuum_workers", ct);
        await InsertWorkerAsync(connection, relation, phase, end, ct);
        var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(
            new AnalysisContext { ServerId = ServerId, ServerName = ServerName, TimeRangeStart = end.AddHours(-4), TimeRangeEnd = end, ServerUtcOffset = TimeSpan.Zero });
        var fact = Assert.Single(facts, f => f.Key == PgTargetFactKeys.AutovacuumLongRun);
        return PgTargetAdvice.Compose(fact.Key, new Dictionary<string, Fact>(StringComparer.Ordinal) { [fact.Key] = fact })!;
    }

    private static DateTime MinuteEnd() =>
        DateTime.SpecifyKind(new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);

    private static async Task<string> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    private static Task InsertWorkerAsync(NpgsqlConnection connection, string relation, string phase, DateTime end, CancellationToken ct) =>
        ExecAsync(connection, @"
INSERT INTO pg_autovacuum_workers (collection_id, collection_time, server_id, server_name, pid, datname, relid, relation, is_analyze, phase,
    heap_blks_total, heap_blks_scanned, heap_blks_vacuumed, index_vacuum_count, to_prevent_wraparound, backend_start, xact_start, workers_running, max_workers, autovacuum_on, readable)
VALUES ($1, $2, $3, $4, 7, 'app', 16007, $5, false, $7, 1000, 100, 0, 0, false, $6, $6, 1, 3, true, true)", ct,
            CollectionIdGenerator.Next(), end, ServerId, ServerName, relation, end.AddHours(-3), phase);

    private static Task InsertDelayAsync(NpgsqlConnection connection, DateTime end, CancellationToken ct) =>
        ExecAsync(connection, @"
INSERT INTO pg_server_config
    (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype, source, boot_val, reset_val, pending_restart)
VALUES ($1, $2, $3, $4, 'autovacuum_vacuum_cost_delay', '2', 'ms', 'Autovacuum', 'sighup', 'real', 'configuration file', '2', '2', false)", ct,
            CollectionIdGenerator.Next(), end.AddMinutes(-20), ServerId, ServerName);

    /// <summary>A keyword <c>quote_ident</c> quotes is quoted in the advice too, on the server the test runs against.</summary>
    [Fact]
    public async Task EveryWordTheServerQuotes_IsQuoted_AndAPlainNameIsNot()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to read the keywords.");
        var ct = TestContext.Current.CancellationToken;
        await using var postgres = NpgsqlDataSource.Create(cs!);
        await using var command = postgres.CreateCommand("SELECT word, quote_ident(word) FROM pg_get_keywords() WHERE quote_ident(word) <> word");
        await using var reader = await command.ExecuteReaderAsync(ct);
        var missed = new List<string>();
        var words = 0;
        while (await reader.ReadAsync(ct))
        {
            words++;
            if (DarlingPgIndexGapsReader.QuoteIdentifier(reader.GetString(0)) != reader.GetString(1))
                missed.Add(reader.GetString(0));
        }

        Assert.True(words > 50);
        Assert.Empty(missed);
        Assert.Equal("order_lines_2", DarlingPgIndexGapsReader.QuoteIdentifier("order_lines_2"));
    }

    private static List<string> Commands(AdviceBlock advice)
    {
        var text = advice.Remediation;
        var found = Regex.Matches(text, @"ALTER TABLE .+? SET \([^)]*\)").Select(m => m.Value).ToList();
        found.AddRange(Regex.Matches(text, @"(?:Run: |yourself: |In app: )(.+?);(?: |$)").Select(m => m.Groups[1].Value));
        if (Regex.Match(text, @"SELECT cron\.schedule\((.+)\); runs") is { Success: true } cron)
        {
            /* The arguments as the server reads them, and the statement pg_cron would run. */
            found.Add($"DO $do$ DECLARE a text[] := ARRAY[{cron.Groups[1].Value}]; BEGIN EXECUTE a[3]; END $do$");
        }

        if (advice.RemediationTsql is { } line)
            found.Add(line);
        return found;
    }

    private static async Task<List<Fact>> CollectAsync(NpgsqlConnection connection, NpgsqlDataSource postgres, string table, string off, string parent, CancellationToken ct)
    {
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 17, ct);
        var end = MinuteEnd();
        var start = end.AddHours(-4);
        foreach (var (name, isParent) in new[] { (table, false), (parent, true) })
            await InsertSamplesAsync(connection, start, name, false, isParent, ct);

        await InsertWorkerAsync(connection, Schema + "." + table, "scanning heap", end, ct);
        await InsertDelayAsync(connection, end, ct);

        var context = new AnalysisContext { ServerId = ServerId, ServerName = ServerName, TimeRangeStart = start, TimeRangeEnd = end, ServerUtcOffset = TimeSpan.Zero };
        List<Fact> facts = [.. await new PgTargetFactCollector(postgres).CollectFactsAsync(context)];

        /* The backlog names a switched off table before any other, so that table arrives after the first collection. */
        await InsertSamplesAsync(connection, start, off, true, false, ct);
        var second = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);
        facts.Add(Assert.Single(second, f => f.Key == PgTargetFactKeys.ConfigAutovacuumDisabled));
        return facts;
    }

    private static async Task InsertSamplesAsync(NpgsqlConnection connection, DateTime start, string name, bool disabled, bool isParent, CancellationToken ct)
    {
        for (var h = 0; h < 5; h++)
        {
            await ExecAsync(connection, @"
INSERT INTO pg_autovacuum_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name,
     live_tuples, dead_tuples, mods_since_analyze, inserts_since_vacuum, vacuum_threshold, insert_vacuum_threshold,
     analyze_threshold, autovacuum_disabled, total_bytes, last_analyze, vacuum_count, autovacuum_count, analyze_count, autoanalyze_count,
     is_partitioned_parent, parent_reltuples, partition_live_tuples)
VALUES ($1, $2, $3, $4, 'app', $5, $6, 10000, $7, $7, 0, 1050, -1, 1050, $8, 1073741824, $9, 0, $10, 0, 0, $11, $12, $13)", ct,
                CollectionIdGenerator.Next(), start.AddHours(h), ServerId, ServerName, Schema, name, 5_000L + 100 * h, disabled, start.AddDays(-2), (long)h, isParent,
                1_000L, 10_000L);
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var value in parameters)
            command.Parameters.AddWithValue(value);
        await command.ExecuteNonQueryAsync(ct);
    }
}
