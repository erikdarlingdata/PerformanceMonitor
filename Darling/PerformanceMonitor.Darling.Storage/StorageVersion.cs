/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The highest rung id this build knows — always the highest version in
/// <see cref="PgMigrations.Scripts"/> (pinned by test). From V376 on a rung id is a unique id and rungs land in any order, so "a store at this id" no longer
/// says every rung ran: the checks compare the SET of applied ids with the ladder (#12180). The service applies pending versioned
/// SQL migrations on startup (headless plan: "plain versioned SQL scripts the service applies
/// on startup"); a store at this version is fully migrated.
/// </summary>
public static class StorageVersion
{
    public const int SchemaVersion = QueryStoreTextStore.FirstCompiledVersion;
}
