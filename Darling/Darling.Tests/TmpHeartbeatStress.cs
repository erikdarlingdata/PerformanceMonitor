using System;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

public sealed class TmpHeartbeatStress
{
    private static async Task<string> OneAsync(int readBytes, int closeMode)
    {
        var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        var port = ((IPEndPoint)l.LocalEndpoint).Port;
        var srv = Task.Run(async () =>
        {
            using var c = await l.AcceptTcpClientAsync();
            var s = c.GetStream();
            var buf = new byte[4096];
            if (readBytes == 4096) { await s.ReadAtLeastAsync(buf.AsMemory(0, readBytes), 1, false); } else { await s.ReadExactlyAsync(buf.AsMemory(0, readBytes)); }
            await s.WriteAsync(Encoding.ASCII.GetBytes("HTTP/1.1 204 X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"));
            if (closeMode == 1) { c.Client.Shutdown(SocketShutdown.Send); }
        });
        var (ok, reason) = await DarlingHeartbeat.PingAsync(DarlingHeartbeat.SharedClient, new Uri("http://127.0.0.1:" + port + "/x"), TimeSpan.FromSeconds(5), CancellationToken.None);
        try { await srv; } catch (Exception) { }
        l.Stop();
        return ok ? "ok" : reason!;
    }

    private static async Task<string> RunAsync(int readBytes, int closeMode, int n, int par)
    {
        var tally = new ConcurrentDictionary<string, int>();
        await Parallel.ForEachAsync(System.Linq.Enumerable.Range(0, n), new ParallelOptions { MaxDegreeOfParallelism = par }, async (_, _) =>
        {
            var r = await OneAsync(readBytes, closeMode);
            tally.AddOrUpdate(r, 1, (_, v) => v + 1);
        });
        return string.Join(", ", tally);
    }

    [Fact]
    public async Task Stress_OldStubShape() => Assert.Fail("RESULT old " + await RunAsync(4096, 0, 4000, 32));

    [Fact]
    public async Task Stress_ReadOneByte() => Assert.Fail("RESULT read1 " + await RunAsync(1, 0, 1000, 8));

    [Fact]
    public async Task Stress_ReadOneByte_Shutdown() => Assert.Fail("RESULT read1shut " + await RunAsync(1, 1, 1000, 8));

    [Fact]
    public async Task Stress_StarvedPool_OldStub()
    {
        ThreadPool.SetMinThreads(2, 2);
        for (var i = 0; i < 400; i++) { _ = Task.Run(() => new ManualResetEventSlim().Wait(9000)); }
        var sw = System.Diagnostics.Stopwatch.StartNew();
        var r = await OneAsync(4096, 0);
        Assert.Fail("RESULT starved " + r + " after " + sw.ElapsedMilliseconds + " ms");
    }
}
