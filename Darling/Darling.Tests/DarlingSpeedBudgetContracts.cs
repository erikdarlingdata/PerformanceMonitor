/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace Darling.Tests;

/* #11715 phase 2: the shapes the Darling speed-budget seed (DarlingSpeedBudgetStore), its service-state steps (DarlingSpeedBudgetState)
   and the first-call pass (DarlingFirstCallBudgetHarness) share, so the three can be built side by side. */

/// <summary>The role a seeded server plays in the first-call pass (#11715).</summary>
internal enum DarlingSeededServerKind
{
    /// <summary>The busy SQL Server, at scale 1.0: the default server_name for most tools.</summary>
    Busy,

    /// <summary>A SQL Server with about 100 blocked process reports and deadlocks a day: the server_name for blocking and deadlock reads.</summary>
    Blocking,

    /// <summary>A quiet SQL Server, so the fleet reads have a fleet.</summary>
    Quiet,

    /// <summary>A PostgreSQL target: the server_name for the get_pg_* reads.</summary>
    PostgreSql,
}

/// <summary>One server the seed registered and wrote rows for (#11715).</summary>
internal sealed record DarlingSeededServer(int ServerId, string ServerName, DarlingSeededServerKind Kind, double Scale);

/// <summary>A seeded store, ready for the first-call pass (#11715).</summary>
/// <param name="ConnectionString">The owner's connection string to the seeded database.</param>
/// <param name="DatabaseName">The seeded database, dropped by <c>DarlingSpeedBudgetStore.DropAsync</c>.</param>
/// <param name="StartUtc">The start of the seeded week.</param>
/// <param name="EndUtc">The end of the seeded week: the clock every service-state step was run at.</param>
/// <param name="Servers">The seeded servers.</param>
/// <param name="RowsByTable">Rows written per table, all servers together.</param>
/// <param name="Timings">How long each phase took: "inserts", and each <see cref="IDarlingSeedPhases"/> step by its method name.</param>
internal sealed record DarlingSeeded(
    string ConnectionString,
    string DatabaseName,
    DateTime StartUtc,
    DateTime EndUtc,
    IReadOnlyList<DarlingSeededServer> Servers,
    IReadOnlyDictionary<string, long> RowsByTable,
    IReadOnlyDictionary<string, TimeSpan> Timings);

/// <summary>The part of the seed a test reads (#13088). The first-call pass passes none and gets the whole seed.</summary>
internal sealed record DarlingSeedSubset
{
    /// <summary>The newest days of the week that the day statements write. Below the whole week they skip the Query Store days before it too. The other families cover the week.</summary>
    public int Days { get; init; } = DarlingSpeedBudgetStore.Days;

    /// <summary>The only collect tables the day statements write. With a list, only the dimensions are written beside them. Null writes everything.</summary>
    public IReadOnlyList<string>? Tables { get; init; }

    /// <summary>The servers the day statements write rows for. Null is every server; all five are registered either way.</summary>
    public IReadOnlyList<string>? ServerNames { get; init; }

    /// <summary>Whether the query tags, the findings and the later schema versions are written.</summary>
    public bool TagsAndSchemaVersions { get; init; } = true;
}

/// <summary>
/// The service-state steps the seeder runs around its day slices (#11715), so the store is in the state the service leaves it: partitions made
/// ahead, rollups refreshed and chunks compressed by policy as each day closes, then the builders, the baselines and VACUUM ANALYZE at the end.
/// The seeder calls <see cref="BeforeInsertsAsync"/> once, <see cref="AfterDayAsync"/> after each day it writes, oldest first, and
/// <see cref="FinishAsync"/> once. <c>DarlingSpeedBudgetState</c> implements it.
/// </summary>
internal interface IDarlingSeedPhases
{
    Task BeforeInsertsAsync(string connectionString, DateTime startUtc, DateTime endUtc, CancellationToken ct);

    Task AfterDayAsync(string connectionString, DateTime dayStartUtc, DateTime dayEndUtc, CancellationToken ct);

    Task FinishAsync(string connectionString, DateTime endUtc, CancellationToken ct);
}
