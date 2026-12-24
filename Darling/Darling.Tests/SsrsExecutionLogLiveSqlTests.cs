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
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #1119: the ssrs_execution_log collector's real statements against a live SQL Server. No report server runs in a Linux container, so the
/// test builds a catalog look-alike: a database named like a named instance's catalog with a <c>dbo.ExecutionLog3</c> view of the
/// documented columns over a table it fills, a session database beside it, and a database the default list does not take. Runs only with
/// DARLING_TEST_SQL set; DARLING_TEST_SQL_READONLY=1 skips it because it creates databases. The databases are made with the admin pair
/// (DARLING_TEST_SQL_ADMIN_USER and DARLING_TEST_SQL_ADMIN_PASSWORD) when it is set, and the collector reads run as DARLING_TEST_SQL_USER,
/// which is given the grant docs/permissions.md describes when it is not a sysadmin.
/// </summary>
[Trait("LiveSql", "leg")]
public sealed class SsrsExecutionLogLiveSqlTests
{
    private const string SkipMessage =
        "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the live report server execution log test; DARLING_TEST_SQL_READONLY=1 skips it.";

    /* The view's columns and types are the ones ExecutionLog3 documents; Parameters is ntext there, AdditionalInfo xml. */
    private const string CatalogSetup = """
CREATE TABLE dbo.ExecutionLogRows
(
    InstanceName nvarchar(38) NOT NULL,
    ItemPath nvarchar(425) NULL,
    UserName nvarchar(260) NULL,
    ExecutionId nvarchar(64) NULL,
    RequestType nvarchar(30) NOT NULL,
    Format nvarchar(26) NULL,
    Parameters ntext NULL,
    ItemAction nvarchar(30) NOT NULL,
    TimeStart datetime NOT NULL,
    TimeEnd datetime NOT NULL,
    TimeDataRetrieval int NOT NULL,
    TimeProcessing int NOT NULL,
    TimeRendering int NOT NULL,
    Source nvarchar(30) NOT NULL,
    Status nvarchar(40) NOT NULL,
    ByteCount bigint NOT NULL,
    [RowCount] bigint NOT NULL,
    AdditionalInfo xml NULL
);
""";

    private const string ViewSetup = """
CREATE VIEW dbo.ExecutionLog3
AS
SELECT InstanceName, ItemPath, UserName, ExecutionId, RequestType, Format, Parameters, ItemAction, TimeStart, TimeEnd,
       TimeDataRetrieval, TimeProcessing, TimeRendering, Source, Status, ByteCount, [RowCount], AdditionalInfo
FROM dbo.ExecutionLogRows;
""";

    private static bool AdminPairIsSet() => !string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_USER"));

    private static string? ConnectionString(string database, bool admin = false)
    {
        var host = Environment.GetEnvironmentVariable("DARLING_TEST_SQL");
        if (string.IsNullOrEmpty(host) || Environment.GetEnvironmentVariable("DARLING_TEST_SQL_READONLY") == "1")
        {
            return null;
        }

        var user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_USER");
        var password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_PASSWORD");
        if (admin && AdminPairIsSet())
        {
            user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_USER");
            password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_PASSWORD");
        }

        var builder = new SqlConnectionStringBuilder
        {
            DataSource = host,
            InitialCatalog = database,
            TrustServerCertificate = true,
            Encrypt = SqlConnectionEncryptOption.Optional,
            ApplicationName = "pm-1119-ssrs-live-test",
            Pooling = false,
            IntegratedSecurity = string.IsNullOrEmpty(user),
        };

        if (!string.IsNullOrEmpty(user))
        {
            builder.UserID = user;
            builder.Password = password ?? string.Empty;
        }

        return builder.ConnectionString;
    }

    private static async Task ExecuteAsync(string connectionString, string sql, CancellationToken ct)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Makes a database with the look-alike table, and the view unless <paramref name="withView"/> is false.</summary>
    private static async Task CreateCatalogAsync(string database, bool withView, CancellationToken ct)
    {
        await ExecuteAsync(ConnectionString("master", admin: true)!, $"CREATE DATABASE [{database}];", ct);
        var cs = ConnectionString(database, admin: true)!;
        await ExecuteAsync(cs, CatalogSetup, ct);
        if (withView)
        {
            await ExecuteAsync(cs, ViewSetup, ct);
        }

        await GrantAsync(database, withView, ct);
    }

    /// <summary>
    /// The grant the permissions page gives the monitoring login, when that login is not a sysadmin (a sysadmin reads everything). A database
    /// without the view gets the user only, so the login can enter it and find no view.
    /// </summary>
    private static async Task GrantAsync(string database, bool withView, CancellationToken ct)
    {
        var login = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_USER");
        if (string.IsNullOrEmpty(login) || !AdminPairIsSet())
        {
            return;
        }

        var quoted = login.Replace("]", "]]", StringComparison.Ordinal);
        var literal = login.Replace("'", "''", StringComparison.Ordinal);
        await ExecuteAsync(ConnectionString(database, admin: true)!, $"""
IF IS_SRVROLEMEMBER(N'sysadmin', N'{literal}') = 0
BEGIN
    IF DATABASE_PRINCIPAL_ID(N'{literal}') IS NULL
        CREATE USER [{quoted}] FOR LOGIN [{quoted}];
    {(withView ? $"GRANT SELECT ON dbo.ExecutionLog3 TO [{quoted}];" : string.Empty)}
END;
""", ct);
    }

    /// <summary>One execution, its times relative to the server's own clock.</summary>
    private static string Insert(string path, string status, int endedSecondsAgo, string? parameters = null, string? additionalInfo = null) => $"""
INSERT dbo.ExecutionLogRows
    (InstanceName, ItemPath, UserName, ExecutionId, RequestType, Format, Parameters, ItemAction, TimeStart, TimeEnd,
     TimeDataRetrieval, TimeProcessing, TimeRendering, Source, Status, ByteCount, [RowCount], AdditionalInfo)
VALUES
    (N'RS-NODE-1', N'{path}', N'EXAMPLE\svc-reports', N'{Guid.NewGuid():N}', N'Interactive', N'RPL',
     {(parameters is null ? "NULL" : "N'" + parameters + "'")}, N'Render',
     DATEADD(SECOND, -{endedSecondsAgo + 4}, GETDATE()), DATEADD(SECOND, -{endedSecondsAgo}, GETDATE()),
     3000, 800, 200, N'Live', N'{status}', 2048, 17, {(additionalInfo is null ? "NULL" : "N'" + additionalInfo + "'")});
""";

    private static CollectorContext Context(DateTime? watermark = null, IReadOnlyList<string>? scope = null) => new()
    {
        ServerId = 1,
        ServerName = "live-sql",
        CollectionTime = DateTime.UtcNow,
        Deltas = null!,
        Target = new CollectorTargetInfo(),
        Watermark = watermark,
        DatabaseScope = scope ?? Array.Empty<string>(),
    };

    private static async Task<EnumerationOutcome> EnumerateAsync(CollectorContext context, CancellationToken ct)
    {
        await using var connection = new SqlConnection(ConnectionString("master")!);
        await connection.OpenAsync(ct);
        await using var command = SqlServerTargetProvider.Instance.CreateCommand(SsrsExecutionLogCollector.Instance.BuildEnumerationQuery(context)!, connection, 60);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await EnumeratedCollectorDriver.ReadEnumerationAsync(reader, ct);
    }

    private static async Task<List<SsrsExecutionLogCollector.Row>> ReadCatalogAsync(string database, CollectorContext context, CancellationToken ct)
    {
        var definition = SsrsExecutionLogCollector.Instance;
        await using var connection = new SqlConnection(ConnectionString("master")!);
        await connection.OpenAsync(ct);
        await using var command = SqlServerTargetProvider.Instance.CreateCommand(definition.BuildPerItemQuery(database, context), connection, 60);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<SsrsExecutionLogCollector.Row>();
        await definition.ReadItemAsync(database, reader, rows, context, ct);
        return rows;
    }

    [Fact]
    public async Task TheDefaultListTakesTheCatalogsOnly_AndTheReadTakesWhatEndedSinceTheWatermark_WithFailureDetailOnly()
    {
        Assert.SkipWhen(ConnectionString("master") is null, SkipMessage);
        var ct = TestContext.Current.CancellationToken;

        var suffix = Guid.NewGuid().ToString("N")[..10];
        var catalog = $"ReportServer$pm1119_{suffix}";
        var session = catalog + "TempDB";
        var plain = $"pm1119_{suffix}_reports";
        var lookalike = $"ReportServer_pm1119_{suffix}_noview";
        var created = new List<string>();
        try
        {
            foreach (var (database, withView) in new[] { (catalog, true), (session, true), (plain, true), (lookalike, false) })
            {
                await CreateCatalogAsync(database, withView, ct);
                created.Add(database);
            }

            const string Info = "<AdditionalInfo><DataSets><DataSet><Name>Orders</Name><RowsRead>17</RowsRead></DataSet></DataSets></AdditionalInfo>";
            await ExecuteAsync(ConnectionString(catalog, admin: true)!,
                Insert("/Sales/Daily", "rsSuccess", 600, parameters: "Region=North")
                + Insert("/Sales/Daily", "rsProcessingAborted", 300, parameters: "Region=North&Password=hunter2", additionalInfo: Info)
                /* still inside the commit lag: the next pass reads it */
                + Insert("/Sales/Daily", "rsProcessingAborted", 5)
                /* older than the first pass reads */
                + Insert("/HR/Headcount", "rsProcessingAborted", 30 * 3600),
                ct);
            await ExecuteAsync(ConnectionString(session, admin: true)!, Insert("/Sales/Daily", "rsProcessingAborted", 300), ct);

            /* With no list: the catalog and the database without the view (it costs one lookup and gives nothing), never the session database
               or a name without the prefix. */
            var listed = await EnumerateAsync(Context(), ct);
            Assert.Contains(catalog, listed.Items);
            Assert.Contains(lookalike, listed.Items);
            Assert.DoesNotContain(session, listed.Items);
            Assert.DoesNotContain(plain, listed.Items);
            Assert.Empty(await ReadCatalogAsync(lookalike, Context(), ct));

            /* A list replaces the prefix: only what it names. */
            var scoped = await EnumerateAsync(Context(scope: new[] { plain }), ct);
            Assert.Equal(new[] { plain }, scoped.Items.Where(i => i.Contains("pm1119_" + suffix, StringComparison.Ordinal)).ToArray());

            /* The first pass: the last day up to the commit lag, oldest end first; the parameters and the detail only for the failure, its
               credential withheld. */
            var first = await ReadCatalogAsync(catalog, Context(), ct);
            Assert.Equal(new[] { "rsSuccess", "rsProcessingAborted" }, first.Select(r => r.Status).ToArray());
            Assert.All(first, r => Assert.Equal(catalog, r.DatabaseName));
            Assert.Null(first[0].Parameters);
            Assert.Null(first[0].AdditionalInfo);
            Assert.Equal("Region=North&Password=%28withheld%29", first[1].Parameters);
            Assert.Contains("<Name>Orders</Name>", first[1].AdditionalInfo, StringComparison.Ordinal);
            Assert.Equal(17L, first[1].RowCount);
            Assert.Equal(3000, first[1].TimeDataRetrievalMs);
            Assert.NotNull(first[1].UtcOffsetMinutes);

            /* From the watermark (the newest end stored) only what ended after it: nothing yet, then a new failure. */
            var watermark = first.Max(r => r.TimeEnd);
            Assert.Empty(await ReadCatalogAsync(catalog, Context(watermark), ct));
            await ExecuteAsync(ConnectionString(catalog, admin: true)!, Insert("/Sales/Weekly", "rrRenderingError", 120), ct);
            var next = Assert.Single(await ReadCatalogAsync(catalog, Context(watermark), ct));
            Assert.Equal("/Sales/Weekly", next.ItemPath);
            Assert.Equal("rrRenderingError", next.Status);
        }
        finally
        {
            foreach (var database in created)
            {
                await ExecuteAsync(ConnectionString("master", admin: true)!,
                    $"ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{database}];", CancellationToken.None);
            }
        }
    }

    [Fact]
    public async Task EachCatalogIsReadFromItsOwnWatermark_SoARowOlderThanAnotherCatalogsNewestIsNotLost_AndTheOffsetIsTheServers()
    {
        Assert.SkipWhen(ConnectionString("master") is null, SkipMessage);
        var ct = TestContext.Current.CancellationToken;

        var suffix = Guid.NewGuid().ToString("N")[..10];
        var quiet = $"ReportServer$pm1119_{suffix}_quiet";
        var busy = $"ReportServer$pm1119_{suffix}_busy";
        var created = new List<string>();
        try
        {
            foreach (var database in new[] { quiet, busy })
            {
                await CreateCatalogAsync(database, withView: true, ct);
                created.Add(database);
            }

            /* The quiet catalog's newest end is an hour old; the busy one's a minute. */
            await ExecuteAsync(ConnectionString(quiet, admin: true)!, Insert("/Finance/Close", "rsProcessingAborted", 3600), ct);
            await ExecuteAsync(ConnectionString(busy, admin: true)!, Insert("/Ops/Shifts", "rsProcessingAborted", 60), ct);
            var quietWatermark = Assert.Single(await ReadCatalogAsync(quiet, Context(), ct)).TimeEnd;
            var busyFirst = Assert.Single(await ReadCatalogAsync(busy, Context(), ct));
            Assert.True(busyFirst.TimeEnd > quietWatermark);

            /* The quiet catalog logs an execution that ended between its own watermark and the busy catalog's newest end. Its own
               watermark reads it; the busy catalog's would skip it for good. */
            await ExecuteAsync(ConnectionString(quiet, admin: true)!, Insert("/Finance/Close", "rrRenderingError", 1800), ct);
            var late = Assert.Single(await ReadCatalogAsync(quiet, Context(quietWatermark), ct));
            Assert.Equal("rrRenderingError", late.Status);
            Assert.Equal(quiet, late.DatabaseName);
            Assert.Empty(await ReadCatalogAsync(quiet, Context(busyFirst.TimeEnd), ct));

            /* The offset the rows carry is the server's own local-minus-UTC in whole minutes. */
            await using var connection = new SqlConnection(ConnectionString("master")!);
            await connection.OpenAsync(ct);
            await using var command = new SqlCommand("SELECT DATEDIFF(MINUTE, GETUTCDATE(), GETDATE());", connection);
            var serverOffset = Convert.ToInt32(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
            Assert.Equal(serverOffset, late.UtcOffsetMinutes);
            Assert.Equal(serverOffset, busyFirst.UtcOffsetMinutes);
        }
        finally
        {
            foreach (var database in created)
            {
                await ExecuteAsync(ConnectionString("master", admin: true)!,
                    $"ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{database}];", CancellationToken.None);
            }
        }
    }
}
