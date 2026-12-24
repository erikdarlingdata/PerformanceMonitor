/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Common.QueryTags;
using Xunit;

namespace Darling.Tests;

/// <summary>How the query tag rules read a PostgreSQL session (#12363): the field mapping and the fields that do not apply.</summary>
public sealed class PgQueryTagRulesTests
{
    private static readonly PgSessionIdentity Session = new("billing-api", "svc_billing", "10.1.2.3", "sales");

    private static QueryTagRule Rule(long id, QueryTagRuleField field, string pattern, long tag, int priority = 100, int? serverId = null) =>
        new(id, field, pattern, priority, true, tag, serverId);

    [Theory]
    [InlineData(QueryTagRuleField.Application, "billing-*", "application_name")]
    [InlineData(QueryTagRuleField.Login, "svc_billing", "username")]
    [InlineData(QueryTagRuleField.Host, "10.1.*", "client_addr")]
    [InlineData(QueryTagRuleField.Database, "sales", "database_name")]
    public void AFieldWithAPostgresMeaning_MapsToItsSessionColumn_AndMatches(QueryTagRuleField field, string pattern, string column)
    {
        Assert.Equal(column, PgQueryTagRules.SessionColumn(field));
        Assert.True(PgQueryTagRules.AppliesToPostgres(field));
        Assert.Equal(7L, PgQueryTagRules.Resolve(1, Session, [Rule(1, field, pattern, 7)]));
    }

    [Theory]
    [InlineData(QueryTagRuleField.Object)]
    [InlineData(QueryTagRuleField.Text)]
    [InlineData(QueryTagRuleField.TextTag)]
    public void AFieldWithNoPostgresMeaning_DoesNotApply_AndSaysWhy(QueryTagRuleField field)
    {
        Assert.False(PgQueryTagRules.AppliesToPostgres(field));
        Assert.Null(PgQueryTagRules.SessionColumn(field));
        Assert.Contains("does not apply to PostgreSQL targets", PgQueryTagRules.NotApplicableReason(field));
        Assert.Null(PgQueryTagRules.Resolve(1, Session, [Rule(1, field, "*", 7)]));
    }

    [Fact]
    public void TheFirstRuleByPriorityThenId_Wins_AndAServerScopedRuleAppliesOnlyToItsServer()
    {
        var rules = new[]
        {
            Rule(1, QueryTagRuleField.Application, "billing-*", 10, priority: 200),
            Rule(2, QueryTagRuleField.Login, "svc_*", 20, priority: 100),
            Rule(3, QueryTagRuleField.Database, "sales", 30, priority: 50, serverId: 9),
        };

        Assert.Equal(20L, PgQueryTagRules.Resolve(1, Session, rules));
        Assert.Equal(30L, PgQueryTagRules.Resolve(9, Session, rules));
        Assert.Null(PgQueryTagRules.Resolve(1, new PgSessionIdentity("other", null, null, null), rules));
    }
}
