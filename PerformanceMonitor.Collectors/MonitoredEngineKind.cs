/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The engine kind in <c>collect.servers.engine_kind</c>, the one vocabulary every reader decodes through (#2530).
/// <para>Edition cannot separate engines: <c>SERVERPROPERTY('EngineEdition')</c> is <c>0</c> for PostgreSQL and for a SQL Server
/// that never connected. A nullable token, not a boolean, since Aurora is already gated
/// (<see cref="CollectorTargetInfo.IsAurora"/>). Use <see cref="IsPostgres"/> or <see cref="IsSqlServer"/>. Absence is unknown.</para>
/// <para><c>config.config_monitored_servers.engine</c> (V70) is desired config, not this observed value. Aurora is probed from
/// <c>aurora_version</c> in <c>pg_proc</c>, and a deleted server keeps its observed row, anchoring history (#2030).</para>
/// </summary>
public static class MonitoredEngineKind
{
    /// <summary>Microsoft SQL Server in any hosted shape — box, Azure SQL DB, Managed Instance, RDS. The
    /// hosting differences are carried by <c>sql_engine_edition</c>, not here; this axis is the DIALECT.</summary>
    public const string SqlServer = "sqlserver";

    /// <summary>PostgreSQL that is not Aurora — self-hosted, or RDS for PostgreSQL.</summary>
    public const string Postgres = "postgres";

    /// <summary>Amazon Aurora PostgreSQL. A separate token rather than a flag beside
    /// <see cref="Postgres"/> because the collectors already gate on it, and because a UI that greys the
    /// Aurora-only panels needs to know it from the fleet payload without a second round-trip.</summary>
    public const string AuroraPostgres = "aurora-postgres";

    /// <summary>Azure Database for PostgreSQL (flexible server), probed at connect from the <c>azure.extensions</c> setting (#12297). A separate
    /// token for the reason <see cref="AuroraPostgres"/> is one: the collectors gate on it (the server log is not readable through SQL there), and
    /// the read surfaces know it from the registry without a second round-trip. It rides the existing text column, so it needs no store rung.</summary>
    public const string AzurePostgres = "azure-postgres";

    /// <summary>Google Cloud SQL for PostgreSQL, probed at connect from the <c>cloudsql.supported_extensions</c> setting (#13195).</summary>
    public const string CloudSqlPostgres = "cloudsql-postgres";

    /// <summary>Google AlloyDB for PostgreSQL, probed at connect from the <c>alloydb.supported_extensions</c> setting (#13195).</summary>
    public const string AlloyDbPostgres = "alloydb-postgres";

    /// <summary>Every token the store may hold, for the tests that hold the vocabulary to the writers and
    /// for anything that wants to enumerate rather than switch. NULL — "not known" — is deliberately absent:
    /// it is the absence of a token, not one of them.</summary>
    public static readonly IReadOnlyList<string> All = new[] { SqlServer, Postgres, AuroraPostgres, AzurePostgres, CloudSqlPostgres, AlloyDbPostgres };

    /// <summary>
    /// The token for a live target, from the facts the connector probed. Total: every <see cref="CollectorTargetInfo"/> has a
    /// kind, so the upsert never writes NULL, and a NULL in the column means no connect has completed.
    /// </summary>
    public static string For(CollectorTargetInfo target)
    {
        ArgumentNullException.ThrowIfNull(target);

        return For(target.Engine, target.IsAurora, target.IsAzurePostgres, target.IsCloudSqlPostgres, target.IsAlloyDb);
    }

    /// <summary>
    /// The token for the probed facts that decide it, for a caller without a whole <see cref="CollectorTargetInfo"/>: a
    /// <c>test_connect</c> result carries <c>engine</c> and <c>isAurora</c> as JSON. <see cref="For(CollectorTargetInfo)"/>
    /// delegates here so the Aurora-versus-stock decision is made in one place.
    /// </summary>
    public static string For(
        CollectorTargetEngine engine, bool isAurora, bool isAzurePostgres = false, bool isCloudSqlPostgres = false, bool isAlloyDb = false) => engine switch
    {
        /* Aurora-ness is a PostgreSQL fact only; the SQL Server side has no such flavour split (RDS for
           SQL Server runs the same T-SQL against the same DMVs, which is why it rides on
           CollectorTargetInfo.IsAwsRds and not on this axis). */
        CollectorTargetEngine.PostgreSql => isAurora ? AuroraPostgres
            : isAzurePostgres ? AzurePostgres
            : isAlloyDb ? AlloyDbPostgres
            : isCloudSqlPostgres ? CloudSqlPostgres
            : Postgres,
        _ => SqlServer,
    };

    /// <summary>
    /// The dialect a token implies, or <c>null</c> when the token is absent or unrecognised. <c>null</c> makes no claim, and
    /// callers treat it that way: an unknown token is a store written by a NEWER build.
    /// </summary>
    public static CollectorTargetEngine? EngineOf(string? engineKind) => Normalize(engineKind) switch
    {
        SqlServer => CollectorTargetEngine.SqlServer,
        Postgres or AuroraPostgres or AzurePostgres or CloudSqlPostgres or AlloyDbPostgres => CollectorTargetEngine.PostgreSql,
        _ => null,
    };

    /// <summary>
    /// The engine a darling.json / registry <c>engine</c> string names, under every accepted spelling (postgres, postgresql, pg,
    /// aurora-postgresql, aurora, case-insensitive). The registry stores the raw spelling, so a reader asks this rather than
    /// matching a substring. Anything unrecognized reads as SQL Server. <c>MonitoredServer.TargetEngine</c> calls it too (#6269).
    /// </summary>
    public static CollectorTargetEngine ParseConfiguredEngine(string? engine) => engine?.Trim().ToLowerInvariant() switch
    {
        "postgres" or "postgresql" or "pg" or "aurora-postgresql" or "aurora" => CollectorTargetEngine.PostgreSql,
        _ => CollectorTargetEngine.SqlServer,
    };

    /// <summary>True only when the store says this target IS PostgreSQL. An absent or unrecognised token is
    /// false — "not known to be PostgreSQL", which is not the same claim as "known to be SQL Server".</summary>
    public static bool IsPostgres(string? engineKind) => EngineOf(engineKind) == CollectorTargetEngine.PostgreSql;

    /// <summary>True only when the store says this target IS SQL Server. Same asymmetry as
    /// <see cref="IsPostgres"/>: absence is not evidence for the other side.</summary>
    public static bool IsSqlServer(string? engineKind) => EngineOf(engineKind) == CollectorTargetEngine.SqlServer;

    /// <summary>True when the store carries a token this build recognises — i.e. some claim can be made.</summary>
    public static bool IsKnown(string? engineKind) => EngineOf(engineKind) is not null;

    /// <summary>True when the store says this target is Amazon Aurora PostgreSQL specifically.</summary>
    public static bool IsAurora(string? engineKind) =>
        string.Equals(Normalize(engineKind), AuroraPostgres, StringComparison.Ordinal);

    /// <summary>True when the store says this target is Azure Database for PostgreSQL specifically (#12297).</summary>
    public static bool IsAzurePostgres(string? engineKind) =>
        string.Equals(Normalize(engineKind), AzurePostgres, StringComparison.Ordinal);

    /// <summary>True when the store says this target is Google Cloud SQL for PostgreSQL specifically (#13195).</summary>
    public static bool IsCloudSqlPostgres(string? engineKind) =>
        string.Equals(Normalize(engineKind), CloudSqlPostgres, StringComparison.Ordinal);

    /// <summary>True when the store says this target is Google AlloyDB for PostgreSQL specifically (#13195).</summary>
    public static bool IsAlloyDb(string? engineKind) =>
        string.Equals(Normalize(engineKind), AlloyDbPostgres, StringComparison.Ordinal);

    /// <summary>True when the store says this target is one of Google's two managed PostgreSQL services (#13195).</summary>
    public static bool IsGooglePostgres(string? engineKind) => IsCloudSqlPostgres(engineKind) || IsAlloyDb(engineKind);

    /// <summary>The database flag that loads an extension on a Google PostgreSQL server, where <c>shared_preload_libraries</c> cannot be set.</summary>
    public static string GoogleExtensionFlag(string? engineKind, string extension) =>
        $"{(IsAlloyDb(engineKind) ? "alloydb" : "cloudsql")}.enable_{extension}";

    /// <summary>The stored token of a server already known to be PostgreSQL. An absent or unrecognised token reads as <see cref="Postgres"/>.</summary>
    public static string PostgresKindOf(string? engineKind) => IsPostgres(engineKind) ? Normalize(engineKind)! : Postgres;

    /// <summary>
    /// How the token reads in a sentence an operator sees. One copy, like
    /// <see cref="CollectorEngineCapability.DescribeEngineEdition"/>, so two description tables cannot drift.
    /// </summary>
    /// <param name="engineKind">The raw engine kind token, or null.</param>
    /// <param name="isHorizonDb">True when the host is an Azure HorizonDB cluster, which has the same token as a flexible server.</param>
    public static string DescribeEngineKind(string? engineKind, bool isHorizonDb = false) => Normalize(engineKind) switch
    {
        SqlServer => "SQL Server",
        Postgres => "PostgreSQL",
        AuroraPostgres => "Aurora PostgreSQL",
        AzurePostgres when isHorizonDb => "Azure HorizonDB",
        AzurePostgres => "Azure Database for PostgreSQL",
        CloudSqlPostgres => "Google Cloud SQL for PostgreSQL",
        AlloyDbPostgres => "Google AlloyDB for PostgreSQL",
        _ => "an unrecognised engine",
    };

    /// <summary>
    /// Trim and lowercase, so a hand-edited row or a differently-cased writer still decodes. It does not map unknown text onto
    /// a default: an unknown token makes no claim, so a newer store is not described wrongly by an older reader.
    /// </summary>
    private static string? Normalize(string? engineKind) =>
        string.IsNullOrWhiteSpace(engineKind) ? null : engineKind.Trim().ToLowerInvariant();
}
