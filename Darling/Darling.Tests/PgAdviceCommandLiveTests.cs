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
    [InlineData("Orders")]
    [InlineData("or.ders")]
    [InlineData("or ders")]
    [InlineData("or\"ders")]
    [InlineData("order's")]
    public async Task EveryPrintedCommand_RunsAgainstTheTableItIsAbout(string table)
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
        var end = DateTime.SpecifyKind(new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);
        var start = end.AddHours(-4);
        foreach (var (name, isParent) in new[] { (table, false), (parent, true) })
            await InsertSamplesAsync(connection, start, name, false, isParent, ct);

        await ExecAsync(connection, @"
INSERT INTO pg_autovacuum_workers (collection_id, collection_time, server_id, server_name, pid, datname, relid, relation, is_analyze, phase,
    heap_blks_total, heap_blks_scanned, heap_blks_vacuumed, index_vacuum_count, to_prevent_wraparound, backend_start, xact_start, workers_running, max_workers, autovacuum_on, readable)
VALUES ($1, $2, $3, $4, 7, 'app', 16007, $5, false, 'scanning heap', 1000, 100, 0, 0, false, $6, $6, 1, 3, true, true)", ct,
            CollectionIdGenerator.Next(), end, ServerId, ServerName, Schema + "." + table, end.AddHours(-3));
        await ExecAsync(connection, @"
INSERT INTO pg_server_config
    (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype, source, boot_val, reset_val, pending_restart)
VALUES ($1, $2, $3, $4, 'autovacuum_vacuum_cost_delay', '2', 'ms', 'Autovacuum', 'sighup', 'real', 'configuration file', '2', '2', false)", ct,
            CollectionIdGenerator.Next(), end.AddMinutes(-20), ServerId, ServerName);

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
