/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The one server-scope predicate the composer's fact reads and the hourly-edges count guard share (#5525), so the guard proves the
/// rollup over exactly the rows the read takes. See the compiler's <c>ComposeCompiler.ServerScope</c> for the full semantics; this is
/// its text, in three spellings of the same scope: <see cref="ResolvedPredicate"/>, which the product reads with (the read resolves
/// the names to ids first, #10279), <see cref="ResolvedInitPlanPredicate"/>, the same ids read through an InitPlan where a bound array
/// would send the planner to a worse plan, and <see cref="Predicate"/>, which resolves the names inside the statement.
/// </summary>
public static class ServerScopeSql
{
    /// <summary>
    /// <c>&lt;prefix&gt;server_id = ANY(ARRAY(SELECT reg.server_id FROM collect.servers AS reg WHERE reg.server_name = ANY(names)))</c>,
    /// or, when <paramref name="unregisteredParam"/> is given, that predicate in parentheses OR'd with
    /// <c>&lt;prefix&gt;server_name = ANY(unregistered)</c> (the names the registry does not hold, matched on the row's stored name).
    /// Only parameter names reach the text; no value does. The ids come from an InitPlan, so the planner plans the fact scan without
    /// them: this is the spelling of a run that has not resolved its names, and the reference the resolved spelling is tested against.
    /// </summary>
    public static string Predicate(string prefix, string namesParam, string? unregisteredParam)
    {
        var byId = $"{prefix}server_id = ANY(ARRAY(SELECT reg.server_id FROM {PgSchemaGenerator.CollectSchema}.servers AS reg WHERE reg.server_name = ANY({namesParam})))";
        return unregisteredParam is null ? byId : $"({byId} OR {prefix}server_name = ANY({unregisteredParam}))";
    }

    /// <summary>
    /// <c>&lt;prefix&gt;server_id = ANY(ids)</c>, or, when <paramref name="unregisteredParam"/> is given, that predicate in parentheses
    /// OR'd with <c>&lt;prefix&gt;server_name = ANY(unregistered)</c>. <paramref name="idsParam"/> is an <c>int[]</c> parameter the run
    /// binds with the <c>server_id</c> of every registry row that carries one of the scoped names (<see cref="ResolveIdsSql"/>), read
    /// in the same transaction as the statement, so the planner knows the ids when it plans the fact scan. An empty array matches no
    /// registered row (it never reads as the whole fleet); the unregistered arm is the same as in <see cref="Predicate"/>. Only
    /// parameter names reach the text; no value does.
    /// </summary>
    public static string ResolvedPredicate(string prefix, string idsParam, string? unregisteredParam)
    {
        var byId = $"{prefix}server_id = ANY({idsParam})";
        return unregisteredParam is null ? byId : $"({byId} OR {prefix}server_name = ANY({unregisteredParam}))";
    }

    /// <summary>
    /// <c>&lt;prefix&gt;server_id = ANY(ARRAY(SELECT unnest(ids)))</c>, or, when <paramref name="unregisteredParam"/> is given, that
    /// predicate in parentheses OR'd with <c>&lt;prefix&gt;server_name = ANY(unregistered)</c>: the rows <see cref="ResolvedPredicate"/>
    /// takes, with the bound ids read through an InitPlan. The planner takes the length of an array it cannot see as unknown, the way it
    /// does for the registry sub-select of <see cref="Predicate"/>, where it takes a bound array as long as it is; a join or probe that
    /// is scoped by this spelling is therefore not planned as a loop over the one id the array holds. Only parameter names reach the text.
    /// </summary>
    public static string ResolvedInitPlanPredicate(string prefix, string idsParam, string? unregisteredParam)
    {
        var byId = $"{prefix}server_id = ANY(ARRAY(SELECT unnest({idsParam})))";
        return unregisteredParam is null ? byId : $"({byId} OR {prefix}server_name = ANY({unregisteredParam}))";
    }

    /// <summary>
    /// The names-to-ids lookup the resolved spelling needs: <c>$1</c> is a <c>text[]</c> of the scoped names, the result one row per
    /// registry row that carries one of them (exact, case-sensitive, as <see cref="Predicate"/>'s sub-select matches). A name two
    /// registry rows share resolves to both ids, and a name no row carries resolves to none.
    /// </summary>
    public static readonly string ResolveIdsSql =
        $"SELECT reg.server_id FROM {PgSchemaGenerator.CollectSchema}.servers AS reg WHERE reg.server_name = ANY($1) ORDER BY reg.server_id";
}
