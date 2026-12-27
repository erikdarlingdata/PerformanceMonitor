/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>#12844: from a server entry's PgBouncer settings to the console sign-in, and the <c>--test-connection</c> lines.</summary>
public sealed class PgBouncerSignInTests
{
    private const string Password = "s3cret-Pa55";

    private static MonitoredServer Entry() => new()
    {
        Name = "pg1",
        Host = "127.0.0.1",
        Engine = "postgres",
        Auth = "sql",
        Username = "monitor",
        PgBouncer = "pgb-1:6000, pgb-2",
        PgBouncerUsername = "stats",
        PgBouncerEncryptedPassword = "env:DARLING_TEST_PGB_UNSET",
    };

    [Theory]
    [InlineData(null, null, false, (int)PgBouncerTlsMode.VerifyFull, SslMode.VerifyFull)]
    [InlineData(null, "Optional", false, (int)PgBouncerTlsMode.Optional, SslMode.Prefer)]
    [InlineData("  ", "Optional", true, (int)PgBouncerTlsMode.Optional, SslMode.Prefer)]
    [InlineData(null, "Mandatory", true, (int)PgBouncerTlsMode.Require, SslMode.Require)]
    [InlineData("Strict", "Optional", false, (int)PgBouncerTlsMode.VerifyFull, SslMode.VerifyFull)]
    [InlineData("Optional", "Mandatory", false, (int)PgBouncerTlsMode.Optional, SslMode.Prefer)]
    public void TheTlsMode_IsThePostgresTargetsRule(string? bouncerMode, string? entryMode, bool trust, int expected, SslMode target)
    {
        var entry = Entry();
        entry.PgBouncerEncryptMode = bouncerMode;
        entry.EncryptMode = entryMode!;
        entry.TrustServerCertificate = trust;

        var options = PgBouncerSignIn.ConsoleOptions(entry, _ => Password);

        Assert.All(options, o => Assert.Equal((PgBouncerTlsMode)expected, o.TlsMode));

        /* The same mode on the PostgreSQL target itself. */
        entry.EncryptMode = (string.IsNullOrWhiteSpace(bouncerMode) ? entryMode : bouncerMode)!;
        var connection = new NpgsqlConnectionStringBuilder(MonitoredServerConnection.BuildConnectionString(entry, Password));
        Assert.Equal(target, connection.SslMode);
    }

    [Theory]
    [InlineData("Strict", "Mandatory", (int)PgBouncerTlsMode.VerifyFull)]
    [InlineData(" strict ", "Optional", (int)PgBouncerTlsMode.VerifyFull)]
    [InlineData(null, "Strict", (int)PgBouncerTlsMode.Require)]
    public void AnExplicitStrict_ChecksTheCertificateOnATrustingEntry(string? bouncerMode, string entryMode, int expected)
    {
        var entry = Entry();
        entry.PgBouncerEncryptMode = bouncerMode;
        entry.EncryptMode = entryMode;
        entry.TrustServerCertificate = true;

        Assert.All(PgBouncerSignIn.ConsoleOptions(entry, _ => Password), o => Assert.Equal((PgBouncerTlsMode)expected, o.TlsMode));
    }

    [Fact]
    public void EachAddressGetsItsOptions_AndThePasswordIsReadOnce()
    {
        var reads = 0;

        var options = PgBouncerSignIn.ConsoleOptions(Entry(), _ =>
        {
            reads++;
            return Password;
        });

        Assert.Equal(new[] { "pgb-1:6000", "pgb-2:6432" }, options.Select(o => $"{o.Host}:{o.Port}"));
        Assert.All(options, o => Assert.Equal(("stats", Password, (string?)null), (o.Username, o.Password, o.RootCertificate)));
        Assert.Equal(1, reads);
    }

    [Fact]
    public void AnEntryWithoutPgBouncer_ReadsNoPassword()
    {
        var entry = Entry();
        entry.PgBouncer = " ";

        Assert.Empty(PgBouncerSignIn.ConsoleOptions(entry, _ => throw new InvalidOperationException("read")));
    }

    [Fact]
    public async Task AnUndeclaredReference_IsNotResolved_AndNoTextHoldsTheValue()
    {
        var variable = "DARLING_TEST_PGBOUNCER_" + Guid.NewGuid().ToString("N");
        Environment.SetEnvironmentVariable(variable, Password);
        try
        {
            var entry = Entry();
            entry.PgBouncerEncryptedPassword = "env:" + variable;

            var thrown = Assert.Throws<InvalidOperationException>(() => PgBouncerSignIn.ConsoleOptions(entry));
            var line = Assert.Single(await DarlingCliCommands.CheckPgBouncerAsync(entry, TestContext.Current.CancellationToken));

            Assert.Equal("  [WARN] pg1: PgBouncer is not checked: " + thrown.Message, line);
            Assert.DoesNotContain(Password, line, StringComparison.Ordinal);
        }
        finally
        {
            Environment.SetEnvironmentVariable(variable, null);
        }
    }

    [Theory]
    [InlineData((int)PgBouncerStatus.Ok, "1.26.2")]
    [InlineData((int)PgBouncerStatus.RefusedLogin, "No route.")]
    [InlineData((int)PgBouncerStatus.NoConsole, "No route.")]
    [InlineData((int)PgBouncerStatus.Unreachable, "No route.")]
    public void EachOutcome_NamesTheAddressAndTheReason(int status, string fact)
    {
        var options = new PgBouncerConsoleOptions("pgb", 6432, "stats", Password, PgBouncerTlsMode.Optional);

        var line = DarlingCliCommands.FormatPgBouncerLine("pg1", options, (PgBouncerStatus)status, "PgBouncer 1.26.2", "No route.");

        Assert.Contains("pgb:6432", line, StringComparison.Ordinal);
        Assert.Contains(fact, line, StringComparison.Ordinal);
        Assert.Equal((PgBouncerStatus)status != PgBouncerStatus.Ok, line.Contains("[WARN]", StringComparison.Ordinal));
        Assert.DoesNotContain(Password, line, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(true, 0)]
    [InlineData(false, 1)]
    public async Task TestConnection_PrintsALinePerAddress_AndAWarningLeavesTheExitCode(bool serverAnswers, int expectedExit)
    {
        using var accepts = new FakePgBouncer().Start();
        using var refuses = new FakePgBouncer { StartupError = ("28P01", "password authentication failed") }.Start();
        var variable = "DARLING_TEST_PGBOUNCER_" + Guid.NewGuid().ToString("N");
        var dir = Directory.CreateTempSubdirectory("pgbouncer-test-connection-").FullName;
        Environment.SetEnvironmentVariable(variable, Password);
        try
        {
            /* A closed local port: the registry read fails at once and the verb falls back to the file's server list. */
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var closed = ((IPEndPoint)listener.LocalEndpoint).Port;
            listener.Stop();

            var configPath = Path.Combine(dir, "darling.json");
            File.WriteAllText(configPath, JsonSerializer.Serialize(new
            {
                postgres = new { connectionString = $"Host=127.0.0.1;Port={closed};Username=u;Password=p;Database=d;Timeout=2" },
                servers = new[]
                {
                    new
                    {
                        name = "pg1", engine = "postgres", host = "127.0.0.1", auth = "sql", username = "monitor", password = "p",
                        pgBouncer = $"127.0.0.1:{accepts.Port}, 127.0.0.1:{refuses.Port}", pgBouncerUsername = "stats",
                        pgBouncerEncryptedPassword = "env:" + variable, pgBouncerEncryptMode = "Optional",
                    },
                },
            }));
            using var output = new StringWriter();
            using var error = new StringWriter();

            var exit = await DarlingCliCommands.ValidateConfigAsync(
                configPath, output, error, _ => null, TestContext.Current.CancellationToken,
                (_, _, _) => Task.FromResult(new ConnectionProbeResult(serverAnswers, 0, 0, null, false, false, false, false, serverAnswers ? null : "down")));

            var lines = output.ToString().Split('\n', StringSplitOptions.TrimEntries);
            var accepted = Array.IndexOf(lines, $"pg1: PgBouncer 127.0.0.1:{accepts.Port} connected, version 1.26.1.");
            Assert.True(accepted >= 0, output.ToString());
            Assert.StartsWith($"[WARN] pg1: PgBouncer 127.0.0.1:{refuses.Port} refused the login.", lines[accepted + 1], StringComparison.Ordinal);
            Assert.DoesNotContain(Password, output.ToString() + error, StringComparison.Ordinal);
            Assert.Equal(expectedExit, exit);
        }
        finally
        {
            Environment.SetEnvironmentVariable(variable, null);
            Directory.Delete(dir, recursive: true);
        }
    }
}
