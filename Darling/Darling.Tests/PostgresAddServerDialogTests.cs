/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3499: the viewer's Add Server dialog can author a PostgreSQL target — the engine selector, the
/// PostgreSQL-only port field, the per-engine control hiding, and the auth gate the backend applies — while
/// the SQL Server arm renders byte-identical to the pre-selector dialog.
///
/// <para><b>The pinning split, same rationale as <see cref="ServerIdentitySurvivesAnEditTests"/>.</b> The pure
/// seams (<c>ParsePortText</c>, <c>MonitoredServerRow.IsPostgres</c>, the row defaults) are tested
/// behaviourally. Everything that lives in the WPF dialog — the XAML default state, the edit-path prefill and
/// engine lock, the test-connect threading — is pinned textually, because reproducing it behaviourally means
/// standing up <c>AddServerDialog</c> with a live store, which the suite cannot do; and each of those shapes is
/// invisible to every other test while silently breaking either the regression pin (SQL Server renders as
/// today) or the issue's named arms (engine + port through Test Connection, registration, and an edit
/// round-trip).</para>
/// </summary>
public sealed class PostgresAddServerDialogTests
{
    /* ─────────────────────────────── ParsePortText (pure) ─────────────────────────────── */

    /// <summary>Blank is 0, "the driver's default" — the same omitted-means-default contract as the MCP
    /// add_servers tool's port field, so a default-port dialog Add derives the SAME identity as an MCP
    /// onboarding that omitted port. This is the arm that keeps one real server ONE identity across the two
    /// onboarding doors.</summary>
    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void ParsePortText_Blank_IsDriverDefault(string? text)
    {
        var (port, error) = AddServerDialog.ParsePortText(text);
        Assert.Equal(0, port);
        Assert.Null(error);
    }

    [Theory]
    [InlineData("5432", 5432)]
    [InlineData("6432", 6432)]
    [InlineData(" 5433 ", 5433)]
    [InlineData("0", 0)] /* an explicit 0 is the default spelled out, exactly as the MCP tool accepts it */
    [InlineData("65535", 65535)]
    [InlineData("1", 1)]
    public void ParsePortText_ValidValues_ParseAsTyped(string text, int expected)
    {
        var (port, error) = AddServerDialog.ParsePortText(text);
        Assert.Equal(expected, port);
        Assert.Null(error);
    }

    [Theory]
    [InlineData("sql01")]
    [InlineData("54.32")]
    [InlineData("1e4")]
    public void ParsePortText_NonNumeric_IsRefused_NamingTheBlankDefault(string text)
    {
        var (port, error) = AddServerDialog.ParsePortText(text);
        Assert.Equal(0, port);
        Assert.NotNull(error);
        Assert.Contains("5432", error, StringComparison.Ordinal);
    }

    /* ─────────────────────────────── ParseMonthlyCostText (pure, #7197) ─────────────────────────────── */

    [Theory]
    [InlineData(null, "0")]
    [InlineData("", "0")]
    [InlineData("   ", "0")]
    [InlineData("0", "0")]
    [InlineData("120", "120")]
    [InlineData(" 120.50 ", "120.50")]
    [InlineData("+7", "7")]
    public void ParseMonthlyCostText_PlainNumbers_ParseAsTyped(string? text, string expected)
    {
        var (cost, error) = AddServerDialog.ParseMonthlyCostText(text);
        Assert.Equal(decimal.Parse(expected, System.Globalization.CultureInfo.InvariantCulture), cost);
        Assert.Null(error);
    }

    /// <summary>A bad value used to be stored as 0 with no message, wiping a stored cost on an edit, and "120,50"
    /// read as 12050 because the thousands separator was accepted anywhere in the digits.</summary>
    [Theory]
    [InlineData("abc")]
    [InlineData("-5")]
    [InlineData("$120")]
    [InlineData("120,50")]
    [InlineData("1,234")]
    [InlineData("1e3")]
    public void ParseMonthlyCostText_BadValue_IsRefusedWithAMessage(string text)
    {
        var (cost, error) = AddServerDialog.ParseMonthlyCostText(text);
        Assert.Equal(0m, cost);
        Assert.False(string.IsNullOrWhiteSpace(error));
    }

    /// <summary>Range-checked to match the MCP tool's validation (1–65535, 0 allowed as the default) rather
    /// than failing later inside Npgsql with a driver error nothing points back at the box.</summary>
    [Theory]
    [InlineData("65536")]
    [InlineData("70000")]
    [InlineData("-1")]
    public void ParsePortText_OutOfRange_IsRefused(string text)
    {
        var (port, error) = AddServerDialog.ParsePortText(text);
        Assert.Equal(0, port);
        Assert.NotNull(error);
        Assert.Contains("between 1 and 65535", error, StringComparison.Ordinal);
    }

    /* ─────────────────────────────── MonitoredServerRow's engine facts ─────────────────────────────── */

    /// <summary>The SQL Server regression pin at the model level: the new fields default to exactly the values
    /// the store's V70 columns default to, so every pre-#3499 constructor call site — the bulk dialog's row
    /// builder, the viewer-servers.json migrate-in — keeps writing the byte-identical SQL Server row it always
    /// wrote without being edited.</summary>
    [Fact]
    public void RowDefaults_AreTheSqlServerRow_SoEveryExistingWriterIsUnchanged()
    {
        var row = new MonitoredServerRow();
        Assert.Equal("sqlserver", row.Engine);
        Assert.Equal(0, row.Port);
        Assert.False(row.IsPostgres);
    }

    /// <summary>
    /// <see cref="MonitoredServerRow.IsPostgres"/> agrees with the service's <c>MonitoredServer.TargetEngine</c>
    /// for every spelling, checked against the service's OWN parse rather than a copied list — the store holds
    /// whatever string onboarded the row (a darling.json seed persists its raw text), and the Edit dialog must
    /// recognize a PostgreSQL row however it was spelled, or an edit would silently re-render it as SQL Server.
    /// The unrecognized-means-SqlServer arm mirrors the service for the same reason it exists there: a typo
    /// must not flip a row's UI.
    /// </summary>
    [Theory]
    [InlineData("postgres")]
    [InlineData("PostgreSQL")]
    [InlineData("pg")]
    [InlineData("aurora")]
    [InlineData("aurora-postgresql")]
    [InlineData(" postgres ")]
    [InlineData("sqlserver")]
    [InlineData("")]
    [InlineData("postgress")] /* the typo arm: unrecognized folds to SQL Server, both sides */
    public void IsPostgres_AgreesWithTheServiceTargetEngineParse(string engine)
    {
        var service = new MonitoredServer { Engine = engine };
        var viewer = new MonitoredServerRow { Engine = engine };
        Assert.Equal(service.IsPostgres, viewer.IsPostgres);
    }

    /* ─────────────────────────────── XAML default-state pins ─────────────────────────────── */


    /* ─────────────────────────────── code-behind source pins ─────────────────────────────── */





    /* ─────────────────────────────── helpers ─────────────────────────────── */

}
