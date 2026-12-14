/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The monitored server for this class: a cluster initialised with SCRAM-SHA-256 for every sign-in, TLS on with a certificate made for the run,
/// and pg_hba lines for 127.0.0.1 only. A role whose name starts <c>pmk_md5_</c> signs in with MD5 instead, for the refusal test. Stopped and
/// deleted when the class ends. Its superuser connection pins search_path, so a test's own reads never run a planted operator.
/// </summary>
/* #1776 own-store: this fixture boots its own cluster on its own port and never writes to the shared DARLING_TEST_PG store. */
public sealed class ScramTlsCluster : IAsyncLifetime
{
    public const string Superuser = "darling";

    private string? _root;
    private string? _bin;

    public string? SkipReason { get; private set; }

    public int Port { get; private set; }

    public string SuperuserPassword { get; } = "Aa1" + Guid.NewGuid().ToString("N");

    private string Data => Path.Combine(_root!, "data");

    public string ConnectionString(string user, string password, bool pinSearchPath = false)
    {
        var builder = new NpgsqlConnectionStringBuilder
        {
            Host = "127.0.0.1", Port = Port, Username = user, Password = password, Database = "postgres", Pooling = false, SslMode = SslMode.Require,
        };
        if (pinSearchPath)
            builder.Options = "-c search_path=pg_catalog";
        return builder.ConnectionString;
    }

    public string SuperuserConnectionString => ConnectionString(Superuser, SuperuserPassword, pinSearchPath: true);

    public async ValueTask InitializeAsync()
    {
        var runtime = Environment.GetEnvironmentVariable("DARLING_TEST_PGRUNTIME");
        if (string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")) || string.IsNullOrWhiteSpace(runtime) || !File.Exists(Path.Combine(runtime, "pgsql", "bin", "initdb.exe")))
        {
            SkipReason = "Set DARLING_TEST_PG and DARLING_TEST_PGRUNTIME (a runtime folder holding pgsql\\bin\\initdb.exe) to run the PostgreSQL kill live tests.";
            return;
        }

        _bin = Path.Combine(runtime, "pgsql", "bin");
        _root = Path.Combine(Path.GetTempPath(), "pmk-" + Guid.NewGuid().ToString("N")[..12]);
        Directory.CreateDirectory(_root);
        var passwordFile = Path.Combine(_root, "pw.txt");
        await File.WriteAllTextAsync(passwordFile, SuperuserPassword);
        await RunAsync("initdb.exe", $"-D \"{Data}\" -U {Superuser} -A scram-sha-256 --pwfile=\"{passwordFile}\" --encoding=UTF8 --no-instructions");
        File.Delete(passwordFile);

        using (var key = RSA.Create(2048))
        {
            var request = new CertificateRequest("CN=127.0.0.1", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
            using var certificate = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(2));
            await File.WriteAllTextAsync(Path.Combine(Data, "server.crt"), certificate.ExportCertificatePem());
            await File.WriteAllTextAsync(Path.Combine(Data, "server.key"), key.ExportPkcs8PrivateKeyPem());
        }

        using (var listener = new TcpListener(IPAddress.Loopback, 0))
        {
            listener.Start();
            Port = ((IPEndPoint)listener.LocalEndpoint).Port;
        }

        await File.AppendAllTextAsync(Path.Combine(Data, "postgresql.conf"),
            $"\nport = {Port}\nlisten_addresses = '127.0.0.1'\nssl = on\nmax_connections = 40\nfsync = off\nfull_page_writes = off\ntimezone = 'UTC'\nlog_timezone = 'UTC'\n");
        await File.WriteAllTextAsync(Path.Combine(Data, "pg_hba.conf"),
            "hostssl all /^pmk_md5_ 127.0.0.1/32 md5\nhost all all 127.0.0.1/32 scram-sha-256\n");
        /* Not through RunToolAsync: the server inherits a redirected output pipe, which then never closes. Its output goes to the log. */
        using var start = Process.Start(new ProcessStartInfo(Path.Combine(_bin, "pg_ctl.exe"), $"start -D \"{Data}\" -l \"{Path.Combine(_root, "server.log")}\" -w -t 60")
        {
            UseShellExecute = false,
            CreateNoWindow = true,
        })!;
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        await start.WaitForExitAsync(timeout.Token);
        if (start.ExitCode != 0)
            throw new InvalidOperationException($"pg_ctl start exited {start.ExitCode}: {await File.ReadAllTextAsync(Path.Combine(_root, "server.log"))}");
    }

    public async ValueTask DisposeAsync()
    {
        if (_root is null)
            return;
        if (File.Exists(Path.Combine(Data, "postmaster.pid")))
            await RunAsync("pg_ctl.exe", $"stop -D \"{Data}\" -m immediate -w -t 60", throwOnError: false);
        DarlingManagedPostgresTests.TryDeleteRecursive(_root);
    }

    /// <summary>Turns TLS off or on at the server and waits until a new connection sees it.</summary>
    public async Task SetSslAsync(bool on, CancellationToken ct)
    {
        var prefer = new NpgsqlConnectionStringBuilder(SuperuserConnectionString) { SslMode = SslMode.Prefer }.ConnectionString;
        await using (var admin = PostgresTlsChainPolicy.CreateConnection(prefer))
        {
            await admin.OpenAsync(ct);
            await ExecAsync(admin, on ? "ALTER SYSTEM RESET ssl" : "ALTER SYSTEM SET ssl = off", ct);
            await ExecAsync(admin, "SELECT pg_reload_conf()", ct);
        }

        for (var i = 0; i < 100; i++)
        {
            await using var connection = PostgresTlsChainPolicy.CreateConnection(prefer);
            await connection.OpenAsync(ct);
            await using var command = new NpgsqlCommand("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()", connection);
            if ((bool)(await command.ExecuteScalarAsync(ct))! == on)
                return;
            await Task.Delay(100, ct);
        }

        throw new InvalidOperationException($"The test cluster did not turn TLS {(on ? "on" : "off")} after a reload.");
    }

    private async Task RunAsync(string tool, string arguments, bool throwOnError = true)
    {
        var (exitCode, output) = await DarlingManagedPostgres.RunToolAsync(Path.Combine(_bin!, tool), arguments, TimeSpan.FromSeconds(90), CancellationToken.None);
        if (exitCode != 0 && throwOnError)
            throw new InvalidOperationException($"{tool} {arguments} exited {exitCode}: {output}");
    }

    /// <summary>The collector's own expression for <c>backend_id</c> (PgBlockingCollector, PgSessionStatesCollector), run on the server for one pid.</summary>
    internal const string CollectorBackendIdSql =
        "SELECT (extract(epoch FROM coalesce(a.backend_start, pg_postmaster_start_time()))::bigint::text || to_char(a.pid, 'FM0000000'))::bigint::text FROM pg_stat_activity AS a WHERE a.pid = $1";

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
