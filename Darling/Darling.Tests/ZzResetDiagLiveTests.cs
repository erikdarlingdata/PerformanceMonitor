using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* Temporary diagnostic for #10736 (wrong password lost to a reset). Not for merge. */
public sealed class ZzResetDiagLiveTests(PostgresKillLiveTests.ScramTlsCluster cluster) : IClassFixture<PostgresKillLiveTests.ScramTlsCluster>
{
    private static readonly string Out = Path.Combine(Path.GetTempPath(), "reset-diag.txt");

    private static void Say(string line) => File.AppendAllText(Out, line + "\n");

    private sealed class Relay : IDisposable
    {
        private readonly TcpListener _l = new(IPAddress.Loopback, 0);
        private readonly int _target;
        private readonly Stopwatch _sw = Stopwatch.StartNew();
        private int _n;
        public ConcurrentQueue<(int Conn, long Us, string What)> Events { get; } = new();
        public int Port => ((IPEndPoint)_l.LocalEndpoint).Port;
        public int Connections => Volatile.Read(ref _n);

        public Relay(int target)
        {
            _target = target;
            _l.Start();
            _ = Task.Run(Accept);
        }

        private void Log(int c, string w) => Events.Enqueue((c, _sw.ElapsedTicks * 1_000_000 / Stopwatch.Frequency, w));

        private async Task Accept()
        {
            try
            {
                while (true)
                {
                    var c = await _l.AcceptTcpClientAsync();
                    var id = Interlocked.Increment(ref _n);
                    _ = Task.Run(() => Serve(c, id));
                }
            }
            catch (Exception)
            {
            }
        }

        private async Task Serve(TcpClient c, int id)
        {
            using var s = new TcpClient();
            try
            {
                await s.ConnectAsync(IPAddress.Loopback, _target);
            }
            catch (Exception)
            {
                c.Dispose();
                return;
            }

            Log(id, "open");
            await Task.WhenAll(Pump(id, "c>s", c, s), Pump(id, "s>c", s, c));
            c.Dispose();
        }

        private async Task Pump(int id, string dir, TcpClient from, TcpClient to)
        {
            var buf = new byte[16384];
            var fs = from.GetStream();
            var ts = to.GetStream();
            while (true)
            {
                int n;
                try
                {
                    n = await fs.ReadAsync(buf);
                }
                catch (Exception ex)
                {
                    Log(id, dir + " RST:" + ((ex.InnerException as SocketException)?.SocketErrorCode.ToString() ?? ex.GetType().Name));
                    try
                    {
                        to.Client.LingerState = new LingerOption(true, 0);
                        to.Close();
                    }
                    catch (Exception)
                    {
                    }

                    return;
                }

                if (n == 0)
                {
                    Log(id, dir + " FIN");
                    try
                    {
                        to.Client.Shutdown(SocketShutdown.Send);
                    }
                    catch (Exception)
                    {
                    }

                    return;
                }

                Log(id, $"{dir} {n}B t{buf[0]:x2}");
                try
                {
                    await ts.WriteAsync(buf.AsMemory(0, n));
                }
                catch (Exception ex)
                {
                    Log(id, dir + " WRITEERR:" + ((ex.InnerException as SocketException)?.SocketErrorCode.ToString() ?? ex.GetType().Name));
                    return;
                }
            }
        }

        public void Dispose() => _l.Stop();
    }

    private static string Chain(Exception e)
    {
        var parts = new List<string>();
        for (var c = (Exception?)e; c is not null; c = c.InnerException)
            parts.Add(c is SocketException se ? "Sock:" + se.SocketErrorCode : c.GetType().Name);
        return string.Join(">", parts);
    }

    private static async Task<string> OnceAsync(string cs, bool product, CancellationToken ct)
    {
        try
        {
            await using var connection = PostgresTargetProvider.CreatePinnedConnection(cs);
            if (product)
                await PostgresConnectionOpen.OpenAsync(connection, ct);
            else
                await connection.OpenAsync(ct);
            return "OPENED";
        }
        catch (PostgresException pe)
        {
            return "PG:" + pe.SqlState;
        }
        catch (Exception e)
        {
            return "ERR:" + Chain(e);
        }
    }

    private static async Task ExecAsync(string cs, string sql, CancellationToken ct)
    {
        await using var connection = PostgresTlsChainPolicy.CreateConnection(cs);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task Diag()
    {
        Assert.SkipWhen(cluster.SkipReason is not null, cluster.SkipReason ?? string.Empty);
        var ct = TestContext.Current.CancellationToken;
        File.Delete(Out);
        var login = "zzdiag_" + Guid.NewGuid().ToString("N")[..8];
        await ExecAsync(cluster.SuperuserConnectionString, $"CREATE ROLE \"{login}\" LOGIN PASSWORD 'rightrightright1A'", ct);
        Say($"env {Environment.OSVersion} cores {Environment.ProcessorCount} npgsql {typeof(NpgsqlConnection).Assembly.GetName().Version}");

        string Check(int port, string flavour)
        {
            var b = new NpgsqlConnectionStringBuilder
            {
                Host = "127.0.0.1", Port = port, Database = "postgres", Username = login, Password = "wrongwrongwrong1A", Pooling = false,
                Options = MonitoredServerConnection.PinnedSearchPathOption, Timeout = 15, CommandTimeout = 30,
                ApplicationName = HypotheticalIndexLogin.ApplicationName,
            };
            switch (flavour)
            {
                case "check": // what HypotheticalIndexLogin.Resolve builds
                    b.SslMode = SslMode.Require; b.RequireAuth = "ScramSHA256"; b.ChannelBinding = ChannelBinding.Require; break;
                case "tls": // TLS, SCRAM without channel binding
                    b.SslMode = SslMode.Require; break;
                case "plain": // no TLS at all
                    b.SslMode = SslMode.Disable; b.ChannelBinding = ChannelBinding.Disable; break;
                case "checknogss":
                    b.SslMode = SslMode.Require; b.RequireAuth = "ScramSHA256"; b.ChannelBinding = ChannelBinding.Require; b.GssEncryptionMode = GssEncryptionMode.Disable; break;
            }

            return b.ConnectionString;
        }

        /* A loaded machine: more busy threads than cores, so the client's continuations wait to run. */
        var stopLoad = false;
        var spinners = Enumerable.Range(0, Environment.ProcessorCount * 3).Select(_ => new Thread(() =>
        {
            while (!Volatile.Read(ref stopLoad))
                Thread.SpinWait(1000);
        }) { IsBackground = true }).ToArray();
        foreach (var t in spinners)
            t.Start();

        try
        {
            const int N = 60;
            foreach (var (flavour, product) in new[] { ("check", false), ("check", true), ("checknogss", false), ("plain", false), ("tls", false) })
            {
                var tally = new SortedDictionary<string, int>();
                var sw = Stopwatch.StartNew();
                for (var i = 0; i < N; i++)
                {
                    var r = await OnceAsync(Check(cluster.Port, flavour), product, ct);
                    tally[r] = tally.GetValueOrDefault(r) + 1;
                }

                Say($"LOADED {flavour} product={product} N={N} {sw.ElapsedMilliseconds / N}ms/open :: " + string.Join(" | ", tally.Select(kv => $"{kv.Value}x {kv.Key}")));
            }

            using var relay = new Relay(cluster.Port);
            foreach (var flavour in new[] { "check", "plain" })
            {
                var tally = new SortedDictionary<string, int>();
                var shownBad = false;
                var conns = new SortedDictionary<int, int>();
                for (var i = 0; i < 30; i++)
                {
                    while (relay.Events.TryDequeue(out _))
                    {
                    }

                    var before = relay.Connections;
                    var r = await OnceAsync(Check(relay.Port, flavour), false, ct);
                    await Task.Delay(300, ct);
                    tally[r] = tally.GetValueOrDefault(r) + 1;
                    var n = relay.Connections - before;
                    conns[n] = conns.GetValueOrDefault(n) + 1;
                    if (!shownBad && !r.StartsWith("PG", StringComparison.Ordinal))
                    {
                        shownBad = true;
                        var ev = relay.Events.ToArray().OrderBy(e => e.Us).ToArray();
                        var t0 = ev.Length > 0 ? ev[0].Us : 0;
                        var line = $"RELAYBAD {flavour} -> {r} conns={n} :: " + string.Join("; ", ev.Select(e => $"c{e.Conn - before} +{e.Us - t0}us {e.What}"));
                        for (var o = 0; o < line.Length; o += 200)
                            Say("  " + line.Substring(o, Math.Min(200, line.Length - o)));
                    }
                }

                Say($"RELAYLOADED {flavour} N=30 conns/open {string.Join(",", conns.Select(kv => $"{kv.Value}x{kv.Key}"))} :: " + string.Join(" | ", tally.Select(kv => $"{kv.Value}x {kv.Key}")));
            }
        }
        finally
        {
            Volatile.Write(ref stopLoad, true);
        }

        await ExecAsync(cluster.SuperuserConnectionString, $"DROP ROLE IF EXISTS \"{login}\"", ct);
    }
}
