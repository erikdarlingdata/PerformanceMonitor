/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12008: a command line verb that connects to a monitored server opens the server's saved password with the key it reads from the key
/// file itself, because nothing sets <see cref="DarlingPasswordKey.Current"/> in that process. Each test names a server whose password is
/// sealed to a test key kept in a temporary folder, and a key the verb can or cannot read.
/// </summary>
public sealed class CliSavedPasswordKeyTests
{
    private const string Secret = "p@ss-not-real";

    private static ConnectionProbeResult Good() => new(true, 15, 3, "SQL Server 2019", false, false, false, true, null);

    private static ConnectionProbeResult Bad(string error) => new(false, 0, 0, null, false, false, false, false, error);

    /// <summary>A configuration file whose one SQL login server holds <see cref="Secret"/> sealed to a fresh key. The key is written
    /// to the file <c>passwordKey</c> names, or not written at all when <paramref name="writeKey"/> is false.</summary>
    private static string WriteConfig(string dir, bool writeKey)
    {
        /* A closed local port: the registry read fails at once and the verb falls back to the file's server list. */
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        var postgres = "\"postgres\":{\"connectionString\":"
            + JsonSerializer.Serialize($"Host=127.0.0.1;Port={port};Username=u;Password=p;Database=d;Timeout=2") + "}";
        const string server = "\"name\":\"SQL2022\",\"host\":\"SQL2022\",\"auth\":\"sql\",\"username\":\"monitor\"";

        using var key = PasswordPrivateKey.Generate();
        var identity = DarlingConfig.Parse("{" + postgres + ",\"servers\":[{" + server + "}]}").Servers[0];
        var sealedPassword = PasswordSeal.Seal(Secret, key.PublicKey, identity.SecretBinding);

        var keyPath = Path.Combine(dir, "password-key");
        if (writeKey)
        {
            var pkcs8 = key.ExportPkcs8();
            File.WriteAllText(keyPath, Convert.ToBase64String(pkcs8));
            CryptographicOperations.ZeroMemory(pkcs8);
        }

        var configPath = Path.Combine(dir, "darling.json");
        File.WriteAllText(
            configPath,
            "{" + postgres + ",\"passwordKey\":" + JsonSerializer.Serialize("file:" + keyPath)
            + ",\"servers\":[{" + server + ",\"encryptedPassword\":" + JsonSerializer.Serialize(sealedPassword) + "}]}");
        return configPath;
    }

    /// <summary>What the real probe does with the password before it opens a connection: build the connection string from the ring it was
    /// given. The password in the string is the proof it was opened.</summary>
    private static Task<ConnectionProbeResult> ProbeThatNeedsThePassword(MonitoredServer server, IPasswordKeyRing? ring, CancellationToken token)
    {
        try
        {
            var connectionString = DarlingServerConnector.ResolveConnectionString(server, null, ring);
            return Task.FromResult(connectionString.Contains(Secret, StringComparison.Ordinal) ? Good() : Bad("the password did not reach the probe"));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return Task.FromResult(Bad(ex.Message));
        }
    }

    [Fact]
    public async Task ValidateConfig_OpensASealedPasswordWithTheKeyItReadsFromTheKeyFile()
    {
        var dir = Directory.CreateTempSubdirectory("cli-saved-password-key-").FullName;
        try
        {
            var configPath = WriteConfig(dir, writeKey: true);
            using var output = new StringWriter();
            using var error = new StringWriter();

            var exit = await DarlingCliCommands.ValidateConfigAsync(
                configPath, output, error, _ => null, TestContext.Current.CancellationToken, ProbeThatNeedsThePassword);

            Assert.DoesNotContain("[FAIL]", output.ToString(), StringComparison.Ordinal);
            Assert.DoesNotContain(Secret, output.ToString() + error.ToString(), StringComparison.Ordinal);
            Assert.Equal(0, exit);
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public async Task ValidateConfig_WhenTheKeyCannotBeRead_SaysSoAndNotThatTheServiceIsLoading()
    {
        var dir = Directory.CreateTempSubdirectory("cli-saved-password-key-").FullName;
        try
        {
            var configPath = WriteConfig(dir, writeKey: false);
            using var output = new StringWriter();
            using var error = new StringWriter();

            /* The real probe: it refuses the password before it opens a connection, so no server is needed. */
            var exit = await DarlingCliCommands.ValidateConfigAsync(
                configPath, output, error, _ => null, TestContext.Current.CancellationToken);

            var text = output.ToString();
            Assert.Contains("[FAIL]", text, StringComparison.Ordinal);
            Assert.Contains("could not read the password key", text, StringComparison.Ordinal);
            Assert.Contains("elevated prompt", text, StringComparison.Ordinal);
            Assert.DoesNotContain("still loading", text, StringComparison.Ordinal);
            Assert.Equal(1, exit);
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public async Task DropXeSessions_ConnectsWithTheRingItReadFromTheKeyFile_ToOpenTheSavedPassword()
    {
        var dir = Directory.CreateTempSubdirectory("cli-saved-password-key-").FullName;
        try
        {
            var configPath = WriteConfig(dir, writeKey: true);
            MonitoredServer? connectedTo = null;
            IPasswordKeyRing? given = null;

            await DarlingCliCommands.DropXeSessionsCoreAsync(
                ["SQL2022", "--dry-run", "--config", configPath],
                (server, _, _, ring, _) =>
                {
                    connectedTo = server;
                    given = ring;
                    throw new InvalidOperationException("stop after the connect step is reached");
                },
                new StringWriter(),
                new StringWriter(),
                TestContext.Current.CancellationToken,
                (_, _) => Task.FromResult(new XeCleanupStoreFacts(null, Note: "no store in this test")));

            Assert.NotNull(connectedTo);
            Assert.NotNull(given);
            Assert.Equal(Secret, DarlingSecrets.ResolvePassword(connectedTo, out _, given));
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public async Task DropXeSessions_WhenTheKeyCannotBeRead_SaysSoAndNotThatTheServiceIsLoading()
    {
        var dir = Directory.CreateTempSubdirectory("cli-saved-password-key-").FullName;
        try
        {
            var configPath = WriteConfig(dir, writeKey: false);
            using var output = new StringWriter();
            using var error = new StringWriter();

            /* The public verb with its own connector: the password is refused before a connection is opened. */
            var exit = await DarlingCliCommands.DropXeSessionsAsync(
                ["SQL2022", "--dry-run", "--config", configPath], output, error, TestContext.Current.CancellationToken);

            Assert.Contains(DarlingCliSealKey.CommandLineKeyUnreadableReason, error.ToString(), StringComparison.Ordinal);
            Assert.Equal(DarlingCliCommands.DropXeSessionsExitCode.TargetUnavailable, exit);
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public async Task ProbeAsync_OpensTheSavedPasswordWithTheRingItIsGiven_AndReportsWhyWhenTheRingRefuses()
    {
        var server = new MonitoredServer { Name = "SQL2022", Host = "SQL2022", Auth = "sql", Username = "monitor" };
        using var key = PasswordPrivateKey.Generate();
        server.EncryptedPassword = PasswordSeal.Seal(Secret, key.PublicKey, server.SecretBinding);

        var refused = await DarlingServerConnector.ProbeAsync(
            server, null, TestContext.Current.CancellationToken, runsAsConsoleUser: true,
            ring: DarlingPasswordKey.Refusing(DarlingCliSealKey.CommandLineKeyUnreadableReason));

        Assert.False(refused.Success);
        Assert.Equal(DarlingCliSealKey.CommandLineKeyUnreadableReason, refused.Error);
    }
}
