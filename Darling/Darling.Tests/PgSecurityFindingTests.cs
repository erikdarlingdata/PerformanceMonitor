/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12816: the security check facts.</summary>
public sealed class PgSecurityFindingTests
{
    private static readonly DateTime s_end = new(2026, 6, 2, 12, 0, 0, DateTimeKind.Utc);

    private static DarlingPgSecurityChecksReader.PgSecurityCheckRow Row(
        string check, string state, string? database = null, TimeSpan? age = null, string? items = "[]") =>
        new(check, database is null ? "server" : "database", database, state, 2, items, null, s_end - (age ?? TimeSpan.FromHours(1)));

    private static List<Fact> Facts(params DarlingPgSecurityChecksReader.PgSecurityCheckRow[] rows)
    {
        var facts = PgSecurityCheckFinding.ToFacts(rows, 1, s_end).ToList();
        facts.ForEach(f => f.BaseSeverity = PgTargetScorer.ScoreBase(f));
        return facts;
    }

    [Theory]
    [InlineData("hba_no_password", PgTargetFactKeys.SecurityHbaNoPassword, 0.6)]
    [InlineData("hba_clear_password", PgTargetFactKeys.SecurityHbaClearPassword, 0.6)]
    [InlineData("password_encryption", PgTargetFactKeys.SecurityPasswordEncryption, 0.4)]
    [InlineData("unencrypted_sessions", PgTargetFactKeys.SecurityUnencryptedSessions, 0.4)]
    [InlineData("public_schema_create", PgTargetFactKeys.SecurityPublicSchemaCreate, 0.4)]
    public void OnlyAWarningCheck_GivesAFact_AtItsSeverity(string check, string key, double severity)
    {
        var fact = Assert.Single(Facts(Row(check, "warning")));
        Assert.Equal(key, fact.Key);
        Assert.Equal(severity, fact.BaseSeverity);
        Assert.True(PgTargetFactKeys.IsConfigAdvisoryRoot(fact.Key));

        Assert.Empty(Facts(Row(check, "review"), Row(check, "not_visible"), Row(check, "not_applicable"), Row(check, "ok")));
    }

    [Fact]
    public void APerDatabaseCheck_IsOneFact_ThatNamesFiveDatabasesAndCountsTheRest()
    {
        var fact = Assert.Single(Facts(Enumerable.Range(1, 7).Select(i => Row("public_schema_create", "warning", "db" + i)).ToArray()));
        Assert.Equal("db1, db2, db3, db4, db5 and 2 more", fact.ObjectName);
        Assert.Equal(7, fact.Value);
    }

    [Fact]
    public void ACheckStoredMoreThanADayBeforeTheWindowEnd_GivesNoFact()
    {
        Assert.Single(Facts(Row("password_encryption", "warning", age: TimeSpan.FromHours(23))));
        Assert.Empty(Facts(Row("password_encryption", "warning", age: TimeSpan.FromHours(25))));
    }

    [Fact]
    public void ADatabaseTheNewestRunDidNotRead_IsNotNamed()
    {
        var fact = Assert.Single(Facts(
            Row("public_schema_create", "warning", "kept"),
            Row("public_schema_create", "warning", "dropped") with { IsOld = true }));
        Assert.Equal("kept", fact.ObjectName);
    }
}
