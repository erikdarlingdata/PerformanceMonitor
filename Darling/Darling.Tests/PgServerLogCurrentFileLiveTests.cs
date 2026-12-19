/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

// #1776 own-store: this class never touches the shared store. It reads a separate TARGET server
// (started with logging_collector = on) and runs the shared stderr tail's file pick against it.
using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12102: the shared tail names the file the server says it is writing (<c>pg_current_logfile</c>) before it falls back to the newest
/// modification time. The listing is swapped for the real one plus a decoy that sorts last by name and carries the newest mtime, which is
/// what a file name pattern that does not sort by time, or an older file written to after the current one, looks like. The tail must still
/// read the current file. Set <c>DARLING_TEST_PG_LOGROTATE</c> to a target started with <c>logging_collector = on</c> and
/// <c>log_destination = 'stderr'</c>, connecting as a superuser or a role holding pg_monitor plus EXECUTE on pg_read_file.
/// </summary>
[Collection("pg-log-rotation")]
public sealed class PgServerLogCurrentFileLiveTests
{
    private static string? Target => Environment.GetEnvironmentVariable("DARLING_TEST_PG_LOGROTATE");

    private const string SkipReason = "Set DARLING_TEST_PG_LOGROTATE to a target started with logging_collector = on and log_destination = 'stderr' to run the current-file live test.";

    private const string Decoy = "zzz-not-current.log";

    private const string ListingCall = "pg_catalog.pg_ls_logdir()";

    private const string CurrentCall = "pg_catalog.pg_current_logfile('stderr')";

    private static async Task<string?> TailFileAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql + "\nSELECT name FROM tail WHERE part = 2", connection);
        command.Parameters.Add(new NpgsqlParameter("log_resume_file", NpgsqlDbType.Text) { Value = DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter("log_resume_offset", NpgsqlDbType.Bigint) { Value = DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter("log_read_shift", NpgsqlDbType.Bigint) { Value = 0L });
        return (string?)await command.ExecuteScalarAsync(ct);
    }

    private static async Task<string?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (string?)await command.ExecuteScalarAsync(ct);
    }

    [Fact]
    public async Task ANewerLaterSortingFile_IsNotPicked_WhenTheServerNamesTheCurrentOne()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Target), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var connection = new NpgsqlConnection(Target);
        await connection.OpenAsync(ct);

        var current = await ScalarAsync(connection, "SELECT regexp_replace(pg_current_logfile('stderr'), '^.*/', '')", ct);
        Assert.False(string.IsNullOrEmpty(current), "The target must be writing a stderr log file.");

        var sql = PgServerLogTail.TailCteSql.Replace(ListingCall,
            "(SELECT name, size, modification FROM pg_catalog.pg_ls_logdir() UNION ALL SELECT '" + Decoy
            + "', 1024::bigint, pg_catalog.now() + interval '1 hour') AS ld", StringComparison.Ordinal);

        Assert.Equal(current, await TailFileAsync(connection, sql, ct));
    }

    [Fact]
    public async Task WhenTheNamedFileIsNotInTheListing_TheNewestModificationStillDecides()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Target), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var connection = new NpgsqlConnection(Target);
        await connection.OpenAsync(ct);

        var newest = await ScalarAsync(connection,
            "SELECT name FROM pg_ls_logdir() WHERE name !~* '\\.(csv|json)$' ORDER BY modification DESC, name DESC LIMIT 1", ct);
        var sql = PgServerLogTail.TailCteSql.Replace(CurrentCall, "'log/not-in-the-listing.log'::text", StringComparison.Ordinal);

        Assert.Equal(newest, await TailFileAsync(connection, sql, ct));
    }

    [Fact]
    public async Task ALoginWithoutExecuteOnPgCurrentLogfile_StillReadsTheTail_WithoutA42501()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Target), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var connection = new NpgsqlConnection(Target);
        await connection.OpenAsync(ct);

        const string role = "plc_no_current_logfile_12102";
        var bodySucceeded = false;
        try
        {
            foreach (var statement in new[]
            {
                $"DROP ROLE IF EXISTS {role}",
                $"CREATE ROLE {role} NOLOGIN",
                $"GRANT pg_read_all_settings TO {role}",
                $"GRANT EXECUTE ON FUNCTION pg_catalog.pg_ls_logdir() TO {role}",
                $"GRANT EXECUTE ON FUNCTION pg_catalog.pg_read_file(text, bigint, bigint) TO {role}",
                $"SET ROLE {role}",
            })
            {
                await using var setup = new NpgsqlCommand(statement, connection);
                await setup.ExecuteNonQueryAsync(ct);
            }

            Assert.False(await ScalarBoolAsync(connection, "SELECT has_function_privilege('pg_catalog.pg_current_logfile(text)', 'EXECUTE')", ct),
                "The role must lack EXECUTE on pg_current_logfile for this test to mean anything.");

            Assert.False(string.IsNullOrEmpty(await TailFileAsync(connection, PgServerLogTail.TailCteSql, ct)));
            bodySucceeded = true;
        }
        finally
        {
            foreach (var statement in new[] { "RESET ROLE", $"DROP OWNED BY {role}", $"DROP ROLE IF EXISTS {role}" })
            {
                try
                {
                    await using var cleanup = new NpgsqlCommand(statement, connection);
                    await cleanup.ExecuteNonQueryAsync(CancellationToken.None);
                }
                catch (PostgresException) when (!bodySucceeded)
                {
                    /* The body's own failure is the one to report. */
                }
            }
        }
    }

    private static async Task<bool> ScalarBoolAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (bool)(await command.ExecuteScalarAsync(ct))!;
    }
}
