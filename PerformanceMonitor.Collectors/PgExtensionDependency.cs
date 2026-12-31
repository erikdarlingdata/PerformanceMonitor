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
/// How an extension a collector depends on gets onto a monitored server. The distinction is the one an
/// operator has to plan around: one of these is a statement, the other is an outage.
/// </summary>
public enum PgExtensionInstallKind
{
    /// <summary>
    /// A <c>CREATE EXTENSION</c> in the database, and nothing else. No restart, no parameter group, no
    /// downtime — the collector starts working on its next cycle.
    /// </summary>
    CreateExtension,

    /// <summary>
    /// The module has to be listed in <c>shared_preload_libraries</c>, which takes a server restart. This says the restart is REQUIRED and nothing about
    /// <c>CREATE EXTENSION</c>, which most preloaded modules also need.
    /// </summary>
    SharedPreloadLibraries,
}

/// <summary>
/// A PostgreSQL extension whose OBJECTS a collector's query reads (<see cref="ICollectorSchemaInfo.RequiredPgExtensions"/>).
/// An extension that only underpins a declared one is not listed. Per-database need follows <c>RunsPerDatabase</c>.
/// </summary>
/// <param name="ExtensionName">Lowercase, as in <c>CREATE EXTENSION</c> or <c>shared_preload_libraries</c>.</param>
/// <param name="InstallKind">What installing it costs.</param>
public readonly record struct PgExtensionDependency(
    string ExtensionName,
    PgExtensionInstallKind InstallKind)
{
    /// <summary>
    /// Objects read BESIDE the base object that only a later extension version creates (#3818), so their absence is not
    /// reported as <c>CREATE EXTENSION</c> (#3240).
    /// <para>Read the companion where PostgreSQL resolves it AFTER the base object: it reports the first unresolved name.
    /// Declare bare object names, since the mapping compares the last segment.</para>
    /// </summary>
    public IReadOnlyList<PgExtensionCompanionObject> Companions { get; init; } = Array.Empty<PgExtensionCompanionObject>();

    /// <summary>
    /// The Aurora-native source read INSTEAD of the base object on Aurora (<c>aurora_stat_statements()</c>), else null
    /// (#3830). With no <c>pg_extension</c> row there, the remedy calls the create OPTIONAL, so leave null if it is needed.
    /// </summary>
    public string? AuroraNativeAlternative { get; init; }

    /// <summary>
    /// A setting the library defines when it is loaded at server start, else null (#13230). Declare it when the base object
    /// answers no rows instead of an error without the library: a missing setting then stops the read.
    /// </summary>
    public string? LoadedSetting { get; init; }
}

/// <summary>
/// One object an extension gains at a catalog version. Absent while the base object resolves means an older extension:
/// the remedy is <c>ALTER EXTENSION ... UPDATE</c>, never <c>CREATE EXTENSION</c> (#3818).
/// </summary>
/// <param name="ObjectName">The bare relation or function name, lowercase, no schema.</param>
/// <param name="SinceExtensionVersion">The <c>pg_extension.extversion</c> whose update script creates it.</param>
public readonly record struct PgExtensionCompanionObject(
    string ObjectName,
    string SinceExtensionVersion)
{
    /// <summary>
    /// What a <see cref="PgExtensionRowObservation"/> says about this companion's availability (#3830). Four states, one per remedy plus "no answer".
    /// </summary>
    /// <param name="observation">The pg_extension row as one read observed it.</param>
    public PgExtensionCompanionVerdict VerdictFrom(PgExtensionRowObservation observation)
    {
        if (!observation.Observed)
        {
            return PgExtensionCompanionVerdict.Undetermined;
        }

        if (observation.ExtensionVersion is null)
        {
            return PgExtensionCompanionVerdict.NoRow;
        }

        if (!TryCompareVersions(observation.ExtensionVersion, SinceExtensionVersion, out var comparison))
        {
            return PgExtensionCompanionVerdict.Undetermined;
        }

        return comparison < 0
            ? PgExtensionCompanionVerdict.BelowCompanionVersion
            : PgExtensionCompanionVerdict.AtOrAboveCompanionVersion;
    }

    /// <summary>
    /// Compares two <c>extversion</c> strings segment by segment as numbers, since 1.10 is above 1.9.
    /// <para>False, never a guess, when either is not dot-separated non-negative integers.</para>
    /// </summary>
    public static bool TryCompareVersions(string? left, string? right, out int comparison)
    {
        comparison = 0;

        if (!TryParseVersion(left, out var leftParts) || !TryParseVersion(right, out var rightParts))
        {
            return false;
        }

        var segments = Math.Max(leftParts.Length, rightParts.Length);
        for (var i = 0; i < segments; i++)
        {
            /* A missing trailing segment is zero: 1.9 and 1.9.0 are the same version. */
            var leftPart = i < leftParts.Length ? leftParts[i] : 0;
            var rightPart = i < rightParts.Length ? rightParts[i] : 0;

            if (leftPart != rightPart)
            {
                comparison = leftPart < rightPart ? -1 : 1;
                return true;
            }
        }

        return true;
    }

    private static bool TryParseVersion(string? version, out int[] parts)
    {
        parts = Array.Empty<int>();

        if (string.IsNullOrWhiteSpace(version))
        {
            return false;
        }

        var segments = version.Split('.');
        var parsed = new int[segments.Length];

        for (var i = 0; i < segments.Length; i++)
        {
            if (!int.TryParse(
                    segments[i],
                    System.Globalization.NumberStyles.None,
                    System.Globalization.CultureInfo.InvariantCulture,
                    out parsed[i]))
            {
                return false;
            }
        }

        parts = parsed;
        return true;
    }
}

/// <summary>
/// What one read of <c>pg_extension</c> saw (#3830): the ROW, never a conclusion, which would go stale.
/// <para>The default is NOT OBSERVED, meaning "no answer", not "no row". The catalog is per database, so compare
/// <see cref="Database"/> first.</para>
/// </summary>
/// <param name="Observed">True when the read ran and answered.</param>
/// <param name="ExtensionVersion">The <c>extversion</c>, or null when there was NO row.</param>
/// <param name="Database">The database the read ran in, or null when the host did not record it.</param>
public readonly record struct PgExtensionRowObservation(
    bool Observed,
    string? ExtensionVersion,
    string? Database)
{
    /// <summary>Nothing was read: the default, and the state every consumer must treat as "no answer".</summary>
    public static PgExtensionRowObservation NotObserved => default;

    /// <summary>
    /// The result of a read that RAN: <paramref name="extensionVersion"/> null means <c>pg_extension</c> had no row for the extension.
    /// A blank string is folded to null.
    /// </summary>
    public static PgExtensionRowObservation From(string? extensionVersion, string? database) =>
        new(true, string.IsNullOrWhiteSpace(extensionVersion) ? null : extensionVersion, database);

    /// <summary>
    /// This observation if it was read in <paramref name="database"/>, otherwise <see cref="NotObserved"/>. An unknown database on either side is not a match,
    /// because <c>pg_extension</c> is per database.
    /// </summary>
    public PgExtensionRowObservation InDatabase(string? database) =>
        Observed
        && !string.IsNullOrWhiteSpace(Database)
        && string.Equals(Database, database, StringComparison.Ordinal)
            ? this
            : NotObserved;
}

/// <summary>
/// Whether a declared companion object (<see cref="PgExtensionDependency.Companions"/>) can exist on the server the fault came from, as
/// <see cref="PgExtensionCompanionObject.VerdictFrom"/> reads the <c>pg_extension</c> row (#3830). Each state carries a different remedy.
/// <see cref="NoRow"/> must not be told to run <c>ALTER EXTENSION ... UPDATE</c> on an extension that was never created.
/// </summary>
public enum PgExtensionCompanionVerdict
{
    /// <summary>
    /// No read has answered, or it answered a version nothing can rank. The default, so a consumer that is
    /// handed nothing says what it can prove from the fault alone and claims no catalog state.
    /// </summary>
    Undetermined,

    /// <summary>
    /// <c>pg_extension</c> has NO row for the extension in that database, so there is nothing to update and <c>ALTER EXTENSION</c> would raise.
    /// A collector can still be productive here (Aurora's <c>aurora_stat_statements()</c> needs no extension).
    /// </summary>
    NoRow,

    /// <summary>
    /// The extension IS created, at a catalog version below the one whose update script creates the
    /// companion. This is the case <c>ALTER EXTENSION ... UPDATE</c> is the remedy for.
    /// </summary>
    BelowCompanionVersion,

    /// <summary>
    /// The extension is created at or above the companion's version, so the companion should exist and its
    /// absence is not a version problem - the schema it was created in, or something the error text names.
    /// </summary>
    AtOrAboveCompanionVersion,
}
