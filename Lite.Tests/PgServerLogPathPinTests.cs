/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using Darling.Tests;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// The collectors that read the server log take the log DIRECTORY from the server rather than assuming it.
///
/// <para><c>pg_ls_logdir()</c> returns bare file names relative to <c>log_directory</c>, so a literal
/// <c>'log/'</c> prefix is right exactly where that setting holds its default. Point it at an absolute path
/// — a separate volume for logs is an ordinary thing for an installer to want — and the read fails
/// <c>58P01</c> on the file the same statement just listed, reported as a failed collector next to the
/// <c>42501</c> that means the unrelated thing (#3410).</para>
///
/// <para><c>pg_catalog.current_setting('log_directory')</c> covers both regimes with no branch, which is why
/// no site joins <c>data_directory</c> onto a relative setting: <c>pg_read_file</c> resolves a relative path
/// against the data directory itself, so a default setting concatenates to the path the literal produced,
/// and an absolute setting resolves as itself — readable without a wider grant, because an absolute path
/// under <c>log_directory</c> is admitted even when <c>log_directory</c> sits outside the data directory.
/// <c>StoreLogSweep.ReadFileSql</c> builds the store's own log path the same way, so one idiom serves every
/// site.</para>
///
/// <para>Asserted PER SITE and never as a total, because reverting one of two identical lines satisfies any
/// count that averages them.</para>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class PgServerLogPathPinTests
{
    private static readonly RecordingCollectorDeltaCalculator s_deltas = new();

    private static CollectorContext MakeContext()
        => new()
        {
            ServerId = 42,
            ServerName = "test-server",
            CollectionTime = new DateTime(2026, 9, 14, 12, 0, 0, DateTimeKind.Utc),
            Deltas = s_deltas,
            /* #4004: pg_log_events refuses to build its query without the store's log-hash key; any key does here. */
            LogHashKey = new PgLogHashKey(new byte[PgLogHashKey.KeyLength]),
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql,
                PostgresMajorVersion = 17,
                PostgresVersionNum = 170007,
            },
            ExcludedDatabases = Array.Empty<string>(),
        };

    /// <summary>The call that asks the server, schema-qualified: a monitoring login's <c>search_path</c> is
    /// not a collector's to assume.</summary>
    private const string AsksTheServer = "pg_catalog.current_setting('log_directory')";

    /// <summary>The prefix that assumes the answer.</summary>
    private const string AssumesTheDefault = "'log/'";

    /// <summary>The marker that makes a SQL literal one of the ones this pin is about.</summary>
    private const string ListsTheLogDirectory = "pg_ls_logdir()";

    /// <summary>
    /// What the pin requires of one piece of SQL that lists the log directory, returned as the reasons it
    /// fell short so a failure names the site rather than a count.
    /// </summary>
    private static IReadOnlyList<string> DirectoryFaults(string sql)
    {
        var faults = new List<string>();

        if (!sql.Contains(AsksTheServer, StringComparison.Ordinal))
        {
            faults.Add($"does not read {AsksTheServer}");
        }

        if (sql.Contains(AssumesTheDefault, StringComparison.Ordinal))
        {
            faults.Add($"still prefixes the assumed {AssumesTheDefault}");
        }

        return faults;
    }

    /// <summary>
    /// The check the two facts below run, exercised in BOTH directions on strings this class owns. A matcher
    /// that accepted everything would pass them while proving nothing, so the exact shape #3410 reported is
    /// written out here and required to fail — and to fail on both counts, since that line neither asks for
    /// the directory nor omits the assumption.
    /// </summary>
    [Fact]
    public void TheDirectoryCheckDiscriminates()
    {
        const string asks =
            "SELECT pg_catalog.pg_read_file(pg_catalog.current_setting('log_directory') || '/' || n.name, 0, 1)";
        const string assumes =
            "SELECT pg_catalog.pg_read_file('log/' || n.name, 0, 1)";
        const string neither =
            "SELECT pg_catalog.pg_read_file(n.name, 0, 1)";

        Assert.Empty(DirectoryFaults(asks));
        Assert.Equal(2, DirectoryFaults(assumes).Count);
        Assert.Single(DirectoryFaults(neither));
    }

    /// <summary>
    /// The three collectors' SHIPPED SQL — what <c>BuildQuery</c> hands the driver, not what the file says
    /// about itself. Three since #3601: the log-event pipeline opens with the same tailer.
    /// </summary>
    [Fact]
    public void BothServerLogCollectorsAskWhereTheLogDirectoryIs()
    {
        var sites = new[]
        {
            (Collector: PgDeadlocksCollector.Instance.Name,
             Sql: PgDeadlocksCollector.Instance.BuildQuery(MakeContext()).Text),
            (Collector: PgPlanCaptureCollector.Instance.Name,
             Sql: PgPlanCaptureCollector.Instance.BuildQuery(MakeContext()).Text),
            (Collector: PgLogEventsCollector.Instance.Name,
             Sql: PgLogEventsCollector.Instance.BuildQuery(MakeContext()).Text),
        };

        var offenders = new List<string>();

        foreach (var site in sites)
        {
            /* The marker, asserted per site: SQL that stopped listing the directory is not a site this pin
               can speak for, and treating it as clean would be the quiet pass. */
            Assert.Contains(ListsTheLogDirectory, site.Sql, StringComparison.Ordinal);

            offenders.AddRange(
                DirectoryFaults(site.Sql).Select(fault => $"{site.Collector} {fault}"));
        }

        Assert.True(
            offenders.Count == 0,
            "The log directory is assumed rather than asked for: " + string.Join("; ", offenders));
    }
}
