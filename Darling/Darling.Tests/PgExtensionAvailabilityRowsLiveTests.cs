/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using Xunit;
using static Darling.Tests.PgCollectorRows;

namespace Darling.Tests;

/// <summary>The rows the extension collector returns (#14673), from a throwaway database.</summary>
[Collection("live-postgres")]
public sealed class PgExtensionAvailabilityRowsLiveTests
{
    /// <summary>plpgsql is installed in every database. 0.1 sorts before every default version of it and 99.0 after.</summary>
    [Fact]
    public async Task AnInstalledVersion_IsOutdated_WhenItDiffersFromTheDefault_InEitherDirection()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        Assert.Equal("installed", await PlpgsqlStateAsync(connection, ct));

        foreach (var version in new[] { "0.1", "99.0" })
        {
            await ExecuteAsync(connection, $"UPDATE pg_extension SET extversion = '{version}' WHERE extname = 'plpgsql'", ct);
            Assert.Equal("outdated", await PlpgsqlStateAsync(connection, ct));
        }
    }

    private static async Task<string> PlpgsqlStateAsync(NpgsqlConnection connection, CancellationToken ct)
        => (await CollectAsync(PgExtensionAvailabilityCollector.Instance, connection, connection.PostgreSqlVersion.Major, ct)).Single(r => r.ExtensionName == "plpgsql").State;
}
