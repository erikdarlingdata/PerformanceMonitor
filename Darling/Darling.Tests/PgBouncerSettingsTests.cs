/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>The rules of a server entry's PgBouncer settings (#12844) and its password.</summary>
public sealed class PgBouncerSettingsTests
{
    private const string Reference = "env:DARLING_TEST_PGBOUNCER_12844";

    private static MonitoredServer Entry(string name = "alpha-pg-01", string? addresses = "pgb-1.example.test") => new()
    {
        Name = name,
        Host = name + ".example.test",
        Engine = "postgresql",
        PgBouncer = addresses,
        PgBouncerUsername = "stats",
        PgBouncerEncryptedPassword = Reference,
    };

    [Theory]
    [InlineData("pgb-1.example.test", "pgb-1.example.test:6432")]
    [InlineData(" pgb-1.example.test:6000 , pgb-2.example.test ", "pgb-1.example.test:6000 pgb-2.example.test:6432")]
    [InlineData("[fd00::1]:6000,[fd00::2]", "fd00::1:6000 fd00::2:6432")]
    [InlineData("a,b,c,d,e", "a:6432 b:6432 c:6432 d:6432 e:6432")]
    public void GoodAddresses_AreReadWithTheDefaultPort(string text, string expected)
    {
        Assert.Equal(expected, string.Join(' ', PgBouncerSettings.Parse(text)!.Select(a => a.Host + ":" + a.Port)));
        Assert.Null(PgBouncerSettings.Validate(Entry(addresses: text), []));
    }

    [Theory]
    [InlineData("no addresses", "together")]
    [InlineData("no user", "together")]
    [InlineData("no password", "together")]
    [InlineData("mode only", "together")]
    [InlineData("sql server", "PostgreSQL targets only")]
    [InlineData("six", "at most 5")]
    [InlineData("bad port", "port from 1")]
    [InlineData("empty host", "port from 1")]
    [InlineData("bare ipv6", "port from 1")]
    [InlineData("twice", "same address twice")]
    [InlineData("taken", "'bravo-pg-01'")]
    [InlineData("rds proxy", "RDS Proxy")]
    [InlineData("literal password", "reference only")]
    [InlineData("bad mode", "Optional, Mandatory or Strict")]
    public void EachRefusal_SaysWhatIsWrong(string what, string expected)
    {
        var entry = Entry();
        switch (what)
        {
            case "no addresses": entry.PgBouncer = null; break;
            case "no user": entry.PgBouncerUsername = " "; break;
            case "no password": entry.PgBouncerEncryptedPassword = null; break;
            case "mode only":
                entry.PgBouncer = entry.PgBouncerUsername = entry.PgBouncerEncryptedPassword = null;
                entry.PgBouncerEncryptMode = "Optional";
                break;
            case "sql server": entry.Engine = "sqlserver"; break;
            case "six": entry.PgBouncer = "a,b,c,d,e,f"; break;
            case "bad port": entry.PgBouncer = "pgb-1.example.test:70000"; break;
            case "empty host": entry.PgBouncer = "pgb-1.example.test,"; break;
            case "bare ipv6": entry.PgBouncer = "fd00::1"; break;
            case "twice": entry.PgBouncer = "PGB-1.example.test,pgb-1.example.test:6432"; break;
            case "taken": break;
            case "rds proxy": entry.PgBouncer = "name.proxy-abc123.us-east-1.rds.amazonaws.com"; break;
            case "literal password": entry.PgBouncerEncryptedPassword = "literal"; break;
            case "bad mode": entry.PgBouncerEncryptMode = "Disable"; break;
            default: throw new ArgumentException(what);
        }

        MonitoredServer[] earlier = what == "taken" ? [Entry("bravo-pg-01", "other.example.test,pgb-1.example.test:6432")] : [];

        Assert.Contains(expected, PgBouncerSettings.Validate(entry, earlier), StringComparison.Ordinal);
    }

    [Fact]
    public void ThePassword_ResolvesOnlyWhenTheFileDeclaresIt_AndItsErrorNamesNoVariable()
    {
        var variable = "DARLING_TEST_PGBOUNCER_" + Guid.NewGuid().ToString("N");
        var entry = Entry();
        entry.PgBouncerEncryptedPassword = "env:" + variable;

        var undeclared = Assert.Throws<InvalidOperationException>(() => DarlingSecrets.ResolvePgBouncerPassword(entry));
        entry.PgBouncerEncryptedPasswordDeclaredByFile = true;
        var unset = Assert.Throws<InvalidOperationException>(() => DarlingSecrets.ResolvePgBouncerPassword(entry));

        Assert.Contains("does not declare", undeclared.Message, StringComparison.Ordinal);
        Assert.Contains("pgBouncerEncryptedPassword", unset.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(variable, unset.Message, StringComparison.Ordinal);

        Environment.SetEnvironmentVariable(variable, "secret-12844");
        try
        {
            Assert.Equal("secret-12844", DarlingSecrets.ResolvePgBouncerPassword(entry));
        }
        finally
        {
            Environment.SetEnvironmentVariable(variable, null);
        }
    }
}
