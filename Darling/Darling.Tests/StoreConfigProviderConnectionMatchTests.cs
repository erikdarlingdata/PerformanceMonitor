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
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// A darling.json entry and a store row are the same connection only when they agree on all ten connection settings plus
/// engine (<c>ConnectionSettingsDiffer</c>, authentication compared ignoring case). The file entry's secret is copied into a
/// row that has none, and a reference the file declares is marked on a row, only for such a row.
/// </summary>
public sealed class StoreConfigProviderConnectionMatchTests
{
    private const string FileSecret = "file-secret-value-Q7";
    private const string DeclaredReference = "env:DARLING_TEST_DECLARED_REFERENCE_5374";

    private static MonitoredServer Entry() => new()
    {
        Name = "alpha",
        Host = "alpha.example.test",
        Port = 1433,
        Database = "master",
        Auth = "sql",
        Username = "monitor",
        EncryptMode = "Mandatory",
        TrustServerCertificate = false,
        MultiSubnetFailover = false,
        ReadOnlyIntent = false,
        Engine = "sqlserver",
        EncryptedPassword = FileSecret,
        EncryptedPasswordDeclaredByFile = true,
    };

    private static MonitoredServer RowLike(MonitoredServer entry, string? secret) => new()
    {
        Name = entry.Name,
        StoredServerId = entry.ServerId,
        Host = entry.Host,
        Port = entry.Port,
        Database = entry.Database,
        Auth = entry.Auth,
        Username = entry.Username,
        EncryptMode = entry.EncryptMode,
        TrustServerCertificate = entry.TrustServerCertificate,
        MultiSubnetFailover = entry.MultiSubnetFailover,
        ReadOnlyIntent = entry.ReadOnlyIntent,
        Engine = entry.Engine,
        EncryptedPassword = secret,
    };

    public static IEnumerable<object[]> OneFieldDiffers() =>
        new[] { "encrypt mode", "trust certificate", "multi-subnet", "auth kind", "username", "database", "read-only", "engine", "port", "host" }
            .Select(f => new object[] { f });

    private static void Change(string field, MonitoredServer r)
    {
        switch (field)
        {
            case "encrypt mode": r.EncryptMode = "Optional"; break;
            case "trust certificate": r.TrustServerCertificate = true; break;
            case "multi-subnet": r.MultiSubnetFailover = true; break;
            case "auth kind": r.Auth = "serviceprincipal"; break;
            case "username": r.Username = "other"; break;
            case "database": r.Database = "tempdb"; break;
            case "read-only": r.ReadOnlyIntent = true; break;
            case "engine": r.Engine = "postgresql"; break;
            case "port": r.Port = 1434; break;
            case "host": r.Host = "beta.example.test"; break;
            default: throw new ArgumentException(field);
        }
    }

    [Fact]
    public void TheEqualRow_GetsTheFileSecret()
    {
        var entry = Entry();
        var row = RowLike(entry, null);

        StoreConfigProvider.BackfillSecretFromFile(row, new DarlingConfig { Servers = [entry] });

        Assert.Equal(FileSecret, row.EncryptedPassword);
    }

    [Theory]
    [MemberData(nameof(OneFieldDiffers))]
    public void ARowThatDiffersInOneField_GetsNoFileSecret(string field)
    {
        var entry = Entry();
        var row = RowLike(entry, null);
        Change(field, row);

        StoreConfigProvider.BackfillSecretFromFile(row, new DarlingConfig { Servers = [entry] });

        Assert.True(string.IsNullOrEmpty(row.EncryptedPassword), field);
        Assert.Null(row.Password);
    }

    [Fact]
    public void TheEqualRow_GetsTheDeclaredMark()
    {
        var entry = Entry();
        entry.EncryptedPassword = DeclaredReference;
        var row = RowLike(entry, DeclaredReference);

        StoreConfigProvider.MarkSlotsTheFileDeclares(row, new DarlingConfig { Servers = [entry] });

        Assert.True(row.EncryptedPasswordDeclaredByFile);
    }

    [Theory]
    [MemberData(nameof(OneFieldDiffers))]
    public void ARowThatDiffersInOneField_GetsNoDeclaredMark(string field)
    {
        var entry = Entry();
        entry.EncryptedPassword = DeclaredReference;
        var row = RowLike(entry, DeclaredReference);
        Change(field, row);

        StoreConfigProvider.MarkSlotsTheFileDeclares(row, new DarlingConfig { Servers = [entry] });

        Assert.False(row.EncryptedPasswordDeclaredByFile, field);
    }

    [Fact]
    public void TheEqualRow_GetsTheRemediationDeclaredMark()
    {
        var entry = Entry();
        entry.RemediationUsername = "fixer";
        entry.RemediationEncryptedPassword = DeclaredReference;
        entry.RemediationEncryptedPasswordDeclaredByFile = true;
        var row = RowLike(entry, null);
        row.RemediationUsername = "fixer";
        row.RemediationEncryptedPassword = DeclaredReference;

        StoreConfigProvider.MarkSlotsTheFileDeclares(row, new DarlingConfig { Servers = [entry] });

        Assert.True(row.RemediationEncryptedPasswordDeclaredByFile);
    }

    [Fact]
    public void TheEqualRow_GetsTheHypotheticalIndexDeclaredMark()
    {
        var entry = Entry();
        entry.HypotheticalIndexUsername = "checker";
        entry.HypotheticalIndexEncryptedPassword = DeclaredReference;
        entry.HypotheticalIndexEncryptedPasswordDeclaredByFile = true;
        var row = RowLike(entry, null);
        row.HypotheticalIndexUsername = "checker";
        row.HypotheticalIndexEncryptedPassword = DeclaredReference;

        StoreConfigProvider.MarkSlotsTheFileDeclares(row, new DarlingConfig { Servers = [entry] });

        Assert.True(row.HypotheticalIndexEncryptedPasswordDeclaredByFile);
    }

    [Theory]
    [InlineData("other-checker")]
    [InlineData("")]
    [InlineData(null)]
    public void ARowWithAnotherHypotheticalIndexUsername_GetsNoDeclaredMark(string? rowUsername)
    {
        /* #6170: the reference is declared for one login; a row that names another (or none) is not it. */
        var entry = Entry();
        entry.HypotheticalIndexUsername = "checker";
        entry.HypotheticalIndexEncryptedPassword = DeclaredReference;
        entry.HypotheticalIndexEncryptedPasswordDeclaredByFile = true;
        var row = RowLike(entry, null);
        row.HypotheticalIndexUsername = rowUsername;
        row.HypotheticalIndexEncryptedPassword = DeclaredReference;

        StoreConfigProvider.MarkSlotsTheFileDeclares(row, new DarlingConfig { Servers = [entry] });

        Assert.False(row.HypotheticalIndexEncryptedPasswordDeclaredByFile);
    }

    [Theory]
    [InlineData("other-fixer")]
    [InlineData("")]
    [InlineData(null)]
    public void ARowWithAnotherRemediationUsername_GetsNoRemediationDeclaredMark(string? rowUsername)
    {
        /* #5366: the remediation reference is declared for one remediation login; a row that names another (or none) is not it. */
        var entry = Entry();
        entry.RemediationUsername = "fixer";
        entry.RemediationEncryptedPassword = DeclaredReference;
        entry.RemediationEncryptedPasswordDeclaredByFile = true;
        var row = RowLike(entry, null);
        row.RemediationUsername = rowUsername;
        row.RemediationEncryptedPassword = DeclaredReference;

        StoreConfigProvider.MarkSlotsTheFileDeclares(row, new DarlingConfig { Servers = [entry] });

        Assert.False(row.RemediationEncryptedPasswordDeclaredByFile);
    }

    [Theory]
    [InlineData("nothing", true)]
    [InlineData("address", false)]
    [InlineData("user", false)]
    [InlineData("pgbouncer mode", false)]
    [InlineData("encrypt mode", false)]
    [InlineData("trust certificate", false)]
    [InlineData("reference", false)]
    [InlineData("server", false)]
    [InlineData("host", true)]
    [InlineData("port", true)]
    [InlineData("database", true)]
    [InlineData("username", true)]
    [InlineData("host and id", true)]
    public void ThePgBouncerDeclaredMark_NeedsTheRowToNameTheSameSettings(string differs, bool marked)
    {
        var entry = Entry();
        entry.PgBouncer = "pgb-1.example.test";
        entry.PgBouncerUsername = "stats";
        entry.PgBouncerEncryptedPassword = DeclaredReference;
        entry.PgBouncerEncryptedPasswordDeclaredByFile = true;
        var row = RowLike(entry, DeclaredReference);
        entry.EncryptedPassword = DeclaredReference;
        row.PgBouncer = differs == "address" ? "pgb-2.example.test" : entry.PgBouncer;
        row.PgBouncerUsername = differs == "user" ? "other" : entry.PgBouncerUsername;
        row.PgBouncerEncryptedPassword = differs == "reference" ? "env:DARLING_TEST_OTHER_REFERENCE_12844" : DeclaredReference;
        row.PgBouncerEncryptMode = differs == "pgbouncer mode" ? "Optional" : null;
        if (differs is "encrypt mode" or "trust certificate" or "host" or "port" or "database" or "username")
        {
            Change(differs, row);
        }

        if (differs is "server" or "host and id")
        {
            row.StoredServerId = entry.ServerId + 1;
            Change("host", row);
            row.Name = differs == "server" ? "beta" : entry.Name;
        }

        StoreConfigProvider.MarkSlotsTheFileDeclares(row, new DarlingConfig { Servers = [entry] });

        Assert.Equal(marked, row.PgBouncerEncryptedPasswordDeclaredByFile);
        Assert.Equal(differs is "nothing" or "address" or "user" or "pgbouncer mode" or "reference", row.EncryptedPasswordDeclaredByFile);
    }
}
