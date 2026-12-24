/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The contract behind <see cref="ICollectorSchemaInfo.RequiredPgExtensions"/> (#3187): every declaration is well formed
/// and made only by PostgreSQL collectors, and the verification setup loads and creates each declared extension.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class PgExtensionDependencyContractTests
{
    [Fact]
    public void EveryDeclaration_IsWellFormedAndDeclaredOnlyByPostgresCollectors()
    {
        var declaring = CollectorCatalog.All.Where(c => c.RequiredPgExtensions.Count > 0).ToList();

        /* Non-vacuity first. Every assertion below is over `declaring`, so an empty list would pass all of
           them while proving that the declaration surface exists and nothing uses it. */
        Assert.NotEmpty(declaring);

        foreach (var definition in declaring)
        {
            Assert.True(definition.TargetEngine == CollectorTargetEngine.PostgreSql,
                $"{definition.Name} declares a PostgreSQL extension dependency but its TargetEngine is "
                + $"{definition.TargetEngine}. RequiredPgExtensions lives on the engine-neutral schema "
                + "surface so the catalog can enumerate it without the row type, which means nothing in the "
                + "type system stops a T-SQL definition from filling it in.");

            var names = definition.RequiredPgExtensions.Select(e => e.ExtensionName).ToList();

            Assert.Equal(names.Count, names.Distinct(StringComparer.Ordinal).Count());

            foreach (var extension in definition.RequiredPgExtensions)
            {
                Assert.False(string.IsNullOrWhiteSpace(extension.ExtensionName));

                /* Spelled exactly as CREATE EXTENSION and shared_preload_libraries spell it: both are
                   case-sensitive in the places this name gets compared, and the README pin matches it as a
                   literal. */
                Assert.Equal(
                    extension.ExtensionName,
                    extension.ExtensionName.ToLowerInvariant(),
                    StringComparer.Ordinal);

                Assert.True(
                    extension.InstallKind is PgExtensionInstallKind.CreateExtension
                        or PgExtensionInstallKind.SharedPreloadLibraries,
                    $"{definition.Name} declares {extension.ExtensionName} with an install kind this "
                    + "contract does not know how to describe to an operator.");
            }
        }
    }

    /// <summary>
    /// The verification rig has to be able to exercise every declared dependency, or the collector that
    /// needs it can only be tested against a server where it fails.
    ///
    /// <para><c>shared_preload_libraries</c> is the half that cannot be fixed after the fact: it is set on
    /// the container command line because it is list-valued and <c>ALTER SYSTEM</c> stops the server from
    /// starting, so a module missing from that line is a module no run of the rig can load.</para>
    /// </summary>
    [Fact]
    public void TheVerificationRig_LoadsAndCreatesEveryDeclaredDependency()
    {
        var root = FindRepoRoot();
        Assert.True(root is not null,
            "repo root not found -- this pin reads the verification rig and cannot run without it");

        var rig = Path.Combine(root!, "tools", "pg-verification-rig");
        var compose = File.ReadAllText(Path.Combine(rig, "docker-compose.yml"));
        var seed = File.ReadAllText(Path.Combine(rig, "seed.sql"));

        var preloadLine = compose.Split('\n')
            .Select(l => l.Trim())
            .SingleOrDefault(l => l.StartsWith("- shared_preload_libraries=", StringComparison.Ordinal));

        Assert.True(preloadLine is not null,
            "the rig's docker-compose.yml no longer carries a single '- shared_preload_libraries=' "
            + "command argument. It has to be a command-line argument rather than ALTER SYSTEM, so find "
            + "where it moved rather than deleting this pin.");

        var declarations = CollectorCatalog.All.SelectMany(c => c.RequiredPgExtensions).ToList();
        Assert.NotEmpty(declarations);

        foreach (var extension in declarations
            .Where(e => e.InstallKind == PgExtensionInstallKind.SharedPreloadLibraries))
        {
            Assert.Contains(extension.ExtensionName, preloadLine!, StringComparison.Ordinal);
        }

        foreach (var extension in declarations.Select(e => e.ExtensionName).Distinct(StringComparer.Ordinal))
        {
            Assert.Contains(
                $"CREATE EXTENSION IF NOT EXISTS {extension};", seed, StringComparison.Ordinal);
        }
    }

    private static string? FindRepoRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        for (var i = 0; i < 10 && directory is not null; i++)
        {
            if (File.Exists(Path.Combine(directory.FullName, "PerformanceMonitor.sln")))
            {
                return directory.FullName;
            }

            directory = directory.Parent;
        }

        return null;
    }
}
