/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Runtime.CompilerServices;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// Pins every live test's store session to UTC, the way the product pins its own store connections
/// (<see cref="DarlingStoreConnection.PinStoreSession"/>), without that helper's search path. The store's timestamp columns hold naive UTC, and
/// many reads compare them with the session's clock, so a test store whose server runs in another time zone failed
/// tests that plant rows relative to UTC now, with no product bug behind them. More than four hundred classes read
/// DARLING_TEST_PG directly, so the variable is pinned once, when this assembly loads, before any of them reads it.
/// </summary>
/* #1776 own-store: this class never connects to any store, shared or its own. It rewrites the variable's text once,
   when the assembly loads and before any live class reads it, so it cannot race the shared store. */
internal static class LiveStoreSessionTimeZone
{
    [ModuleInitializer]
    internal static void PinTestStoreToUtc()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        if (string.IsNullOrEmpty(connectionString))
        {
            return;
        }

        try
        {
            _ = new NpgsqlConnectionStringBuilder(connectionString);
            Environment.SetEnvironmentVariable("DARLING_TEST_PG", connectionString + ";Timezone=UTC");
        }
        catch (ArgumentException)
        {
            /* A malformed string stays as it was, so each live test reports it the way it always has, rather than
               this initializer failing every test in the assembly at load. */
        }
    }
}
