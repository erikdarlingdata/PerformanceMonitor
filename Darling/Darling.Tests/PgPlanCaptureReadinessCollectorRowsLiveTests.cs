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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using Xunit;
using static Darling.Tests.PgCollectorRows;

namespace Darling.Tests;

/// <summary>
/// The rows the plan-capture readiness collector returns (#14673). A current_setting() in a schema ahead of pg_catalog gives the statement the
/// server settings a test names, and every other setting is the server's own.
/// </summary>
/* #1776 own-store: every test makes its own database through ScratchPostgres and drops it. */
[Collection("live-postgres")]
public sealed class PgPlanCaptureReadinessCollectorRowsLiveTests
{
    private const string SettingsSql = """
        CREATE SCHEMA ahead;
        CREATE TABLE ahead.settings (name text PRIMARY KEY, value text);
        CREATE FUNCTION ahead.current_setting(text, boolean) RETURNS text LANGUAGE sql AS $$
            SELECT CASE WHEN EXISTS (SELECT 1 FROM ahead.settings AS s WHERE s.name = $1)
                        THEN (SELECT s.value FROM ahead.settings AS s WHERE s.name = $1)
                        ELSE pg_catalog.current_setting($1, $2) END $$;
        SET search_path = ahead, pg_catalog
        """;

    private const string Threshold = "auto_explain.log_min_duration";

    [Theory]
    [InlineData("pg_stat_statements, auto_explain", "", true)]
    [InlineData("auto_explain,pg_stat_statements", "", true)]
    [InlineData("my_auto_explain_shim,auto_explain_extra", "", false)]
    [InlineData("", "$libdir/auto_explain", true)]
    [InlineData("", "my_auto_explain_shim,auto_explain_extra", false)]
    public async Task TheLibraryIsLoaded_OnlyWhenTheListNamesExactlyIt(string shared, string session, bool loaded)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecuteAsync(connection, SettingsSql, ct);

        var rows = await ReadinessAsync(connection, new() { ["shared_preload_libraries"] = shared, ["session_preload_libraries"] = session, [Threshold] = "250ms" }, ct);

        Assert.Equal(loaded, rows["library_loaded"].IsSatisfied);
        Assert.Equal(loaded, rows["capture_threshold"].IsSatisfied);
    }

    /// <summary>The value of the loaded library comes from the server itself, which writes it with a unit.</summary>
    [Fact]
    public async Task TheThresholdIsStoredAsTheServerWritesIt_AndMinusOneIsNotAnAbsentSetting()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecuteAsync(connection, SettingsSql, ct);
        var loaded = new Dictionary<string, string?> { ["shared_preload_libraries"] = "auto_explain" };

        var absent = (await ReadinessAsync(connection, new(loaded) { [Threshold] = null }, ct))["capture_threshold"];
        await ExecuteAsync(connection, "LOAD 'auto_explain'; SET auto_explain.log_min_duration = 250", ct);
        var on = (await ReadinessAsync(connection, loaded, ct))["capture_threshold"];
        await ExecuteAsync(connection, "SET auto_explain.log_min_duration = -1", ct);
        var off = (await ReadinessAsync(connection, loaded, ct))["capture_threshold"];

        Assert.Equal((true, "250ms"), (on.IsSatisfied, on.Observed));
        Assert.Equal((false, "-1"), (off.IsSatisfied, off.Observed));
        Assert.Equal((false, "(setting absent - library not loaded)"), (absent.IsSatisfied, absent.Observed));
        Assert.NotEqual(off.Detail, absent.Detail);
        Assert.NotEqual(on.Detail, absent.Detail);
    }

    /// <summary>A table with the catalog view's name in a schema ahead of pg_catalog does not decide whether auto_explain is available.</summary>
    [Fact]
    public async Task AUsersTableNamedLikeTheCatalogView_IsNotRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecuteAsync(connection, SettingsSql, ct);
        await ExecuteAsync(connection, """
            CREATE TABLE ahead.pg_available_extensions (name name, default_version text);
            INSERT INTO ahead.pg_available_extensions VALUES ('auto_explain', '99.9')
            """, ct);

        var rows = await ReadinessAsync(connection, new() { ["shared_preload_libraries"] = "", ["session_preload_libraries"] = "" }, ct);

        Assert.False(rows["extension_available"].IsSatisfied);
        Assert.DoesNotContain("99.9", rows["extension_available"].Observed);
    }

    /// <summary>The columns have the names the store's table gives them, in its order.</summary>
    [Fact]
    public async Task TheColumnsHaveTheStoresNames()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-store-as-target",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = connection.PostgreSqlVersion.Major },
        };

        await using var command = new NpgsqlCommand(PgPlanCaptureReadinessCollector.Instance.BuildQuery(context).Text, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);

        Assert.Equal(
            PgPlanCaptureReadinessCollector.Instance.PayloadColumns.Select(c => c.Name),
            Enumerable.Range(0, reader.FieldCount).Select(reader.GetName));
    }

    private static Task<ScratchPostgres> CreateAsync(CancellationToken ct) => ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);

    private static async Task<Dictionary<string, PgPlanCaptureReadinessCollector.Row>> ReadinessAsync(
        NpgsqlConnection connection, Dictionary<string, string?> settings, CancellationToken ct)
    {
        await ExecuteAsync(connection, "TRUNCATE ahead.settings", ct);
        foreach (var (name, value) in settings)
        {
            await using var insert = new NpgsqlCommand("INSERT INTO ahead.settings VALUES ($1, $2)", connection);
            insert.Parameters.AddWithValue(name);
            insert.Parameters.AddWithValue((object?)value ?? DBNull.Value);
            await insert.ExecuteNonQueryAsync(ct);
        }

        var rows = await CollectAsync(PgPlanCaptureReadinessCollector.Instance, connection, connection.PostgreSqlVersion.Major, ct);
        return rows.ToDictionary(r => r.Facet);
    }
}
