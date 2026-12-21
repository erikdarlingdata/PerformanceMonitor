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
/// One PostgreSQL extension a collector cannot function without, declared by the collector that needs it
/// (<see cref="ICollectorSchemaInfo.RequiredPgExtensions"/>).
///
/// <para>This is not <c>PgExtensionAvailabilityCollector</c>'s roster. That roster exists so ABSENCE is reportable (it carries <c>hypopg</c>, <c>pg_trgm</c>,
/// <c>pg_cron</c> and omits <c>pg_wait_sampling</c>). The two sets overlap without being the same.</para>
///
/// <para>Whether the extension must exist in EVERY database is derivable from <see cref="ICollectorDefinition{TRow}.RunsPerDatabase"/>, so it is not declared again.</para>
///
/// <para>One entry per extension whose OBJECTS the collector's query reads. An extension that underpins a declared one (<c>pg_stat_kcache</c> on
/// <c>pg_stat_statements</c>) is not declared.</para>
/// </summary>
/// <param name="ExtensionName">The extension's name as PostgreSQL knows it, lowercase, as in <c>CREATE EXTENSION</c> or <c>shared_preload_libraries</c>.</param>
/// <param name="InstallKind">What installing it costs.</param>
public readonly record struct PgExtensionDependency(
    string ExtensionName,
    PgExtensionInstallKind InstallKind)
{
    /// <summary>
    /// Objects of this extension the collector's query reads BESIDE its base object, each created only by a later extension version (#3818).
    /// Empty for most declarations.
    ///
    /// <para>A declared extension's missing-object fault (42P01 / 42883) is recorded as <c>EXTENSION_MISSING</c> with "CREATE EXTENSION" as the remedy (#3240).
    /// That is false when the missing object is a companion added by a later version, such as <c>pg_stat_statements_info</c> (1.9 update script). Naming
    /// companions lets the mapping tell them from a base object.</para>
    ///
    /// <para>Which state a server is in is a separate question (#3830): the remedy comes from <see cref="PgExtensionRowObservation"/>, not from inferring
    /// "present below 1.9" because the base object resolved. An Aurora target can run productively through <c>aurora_stat_statements()</c> with no extension created.</para>
    ///
    /// <para>A declarer must read the companion in a position PostgreSQL resolves AFTER the base object (the base in <c>FROM</c>, the companion in a scalar
    /// subquery in the select list, as <c>pg_statement_stats</c> does). PostgreSQL reports the first name it cannot resolve, so an error naming the companion
    /// then means the base resolved.</para>
    ///
    /// <para>Declared by bare object name: the server's message qualifies it as the query did, and the mapping compares the last segment.</para>
    /// </summary>
    public IReadOnlyList<PgExtensionCompanionObject> Companions { get; init; } = Array.Empty<PgExtensionCompanionObject>();

    /// <summary>
    /// The Aurora-native source the collector reads INSTEAD of this extension's base object on an Aurora target, as called
    /// (<c>aurora_stat_statements()</c>), or null where the collector reads the extension on every flavor (#3830).
    ///
    /// <para>It changes only the remedy when <c>pg_extension</c> has NO row on an Aurora target: the sentence says the create is OPTIONAL and names what it buys
    /// (the companions), instead of "create the extension" for a collector that already works.</para>
    ///
    /// <para>A collector that reads the extension on Aurora too must leave this null, or the sentence calls a required install optional.</para>
    /// </summary>
    public string? AuroraNativeAlternative { get; init; }
}

/// <summary>
/// One object an extension gains at a particular catalog version, which a collector reads beside the base object
/// (<see cref="PgExtensionDependency.Companions"/>, #3818). Its absence where the base object resolved means the extension is PRESENT below
/// <paramref name="SinceExtensionVersion"/>, and the remedy is <c>ALTER EXTENSION ... UPDATE</c> (no restart), never <c>CREATE EXTENSION</c>.
/// </summary>
/// <param name="ObjectName">The bare relation or function name, lowercase, no schema.</param>
/// <param name="SinceExtensionVersion">The extension catalog version whose update script creates it, as
/// <c>pg_extension.extversion</c> spells it (<c>1.9</c>).</param>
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
    /// Compares two <c>pg_extension.extversion</c> strings segment by segment as numbers, because <c>pg_stat_statements</c> shipped 1.9 then 1.10 and an
    /// ordinal comparison puts 1.10 below 1.9.
    ///
    /// <para>False, never a guess, when either side is not a dot-separated run of non-negative integers (<c>extversion</c> is free text).
    /// A caller that gets false keeps the answer it would have had without the observation.</para>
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
/// What one read of <c>pg_extension</c> saw for an extension, in the database it ran in (#3830): the ROW, never a conclusion.
/// <see cref="PgExtensionCompanionObject.VerdictFrom"/> draws the conclusion fresh, since a stored verdict goes stale when an operator acts and an observation does not.
///
/// <para>The default is NOT OBSERVED, and every consumer must treat it as "no answer", not "no row". The two are opposite remedies.</para>
///
/// <para><see cref="Database"/> is carried because <c>pg_extension</c> is per database. A fault raised in a different database says nothing about this
/// catalog, so a consumer compares the names first (see the mapping in <c>DarlingWorker</c>).</para>
/// </summary>
/// <param name="Observed">True when the read ran and returned an answer. False means nothing is known, not that the extension is absent.</param>
/// <param name="ExtensionVersion">The <c>extversion</c> the row carried, or null when <c>pg_extension</c> had NO row for the extension.</param>
/// <param name="Database">The database the read ran in (<c>current_database()</c>), or null when the host did not record it.</param>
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
