/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.ComponentModel;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// One Node process for the whole test run that answers one scenario at a time to each caller (#13088). Every scenario gets its own
/// worker thread, and it can carry its own stdin text. For a class that knows its scenarios up front, see <see cref="NodeScenarios"/>.
/// </summary>
internal sealed class NodeRunner
{
    private static readonly Lazy<NodeRunner?> Shared = new(Start);

    private readonly Process _process;
    private readonly StringBuilder _errors = new();
    private readonly ConcurrentDictionary<int, TaskCompletionSource<Reply>> _waiting = new();
    private int _lastId;
    private bool _ended;

    private NodeRunner(Process process) => _process = process;

    private sealed record Reply(int Id, int Code, string Stdout, string Stderr, bool TimedOut);

    /// <summary>What <paramref name="harness"/> printed for the scenario, trimmed. Skips the test when Node is not installed.</summary>
    public static string Run(string harness, string scenario, string? stdin = null)
    {
        var runner = Shared.Value;
        Assert.SkipWhen(runner is null, "Node is not installed, so the shipped page script cannot be run.");
        var reply = runner!.Ask(harness, scenario, stdin);
        Assert.False(reply.TimedOut, harness + " did not finish in 60 s for scenario " + scenario);
        Assert.True(reply.Code == 0, harness + " failed for scenario " + scenario + ": " + reply.Stderr);
        return reply.Stdout.Trim();
    }

    private Reply Ask(string harness, string scenario, string? stdin)
    {
        var id = Interlocked.Increment(ref _lastId);
        var answer = new TaskCompletionSource<Reply>(TaskCreationOptions.RunContinuationsAsynchronously);
        var line = JsonSerializer.Serialize(new
        {
            id, scenario, stdin,
            harness = PathTo("Darling", "Darling.Tests", harness),
            jsDir = PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"),
        });
        lock (_waiting)
        {
            Assert.False(_ended, "run-scenarios.mjs ended before " + harness + " scenario " + scenario + ": " + Errors());
            _waiting[id] = answer;
            _process.StandardInput.WriteLine(line);
        }

        /* The runner ends a scenario at its own limit, so this one is only for a runner that hangs. */
        Assert.True(answer.Task.Wait(120000), "run-scenarios.mjs gave no answer in 120 s for " + harness + " scenario " + scenario);
        return answer.Task.Result;
    }

    private static NodeRunner? Start()
    {
        var psi = new ProcessStartInfo("node")
        {
            RedirectStandardInput = true, RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false,
            StandardInputEncoding = new UTF8Encoding(false), StandardOutputEncoding = Encoding.UTF8, StandardErrorEncoding = Encoding.UTF8,
        };

        // A worker cannot set the time zone of its process, so a harness that pins UTC gets it from here.
        psi.Environment["TZ"] = "UTC";
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "run-scenarios.mjs"));
        psi.ArgumentList.Add("--serve");

        Process process;
        try
        {
            process = Process.Start(psi)!;
        }
        catch (Win32Exception ex) when (ex.NativeErrorCode == 2) // no such file: any other start failure must fail the class
        {
            return null;
        }

        // The process ends when its stdin closes, which happens at the latest when this test process ends.
        var runner = new NodeRunner(process);
        process.StandardInput.AutoFlush = true;
        process.ErrorDataReceived += (_, e) => runner.AddError(e.Data);
        process.BeginErrorReadLine();
        new Thread(runner.ReadAnswers) { IsBackground = true, Name = "node runner answers" }.Start();
        return runner;
    }

    private void ReadAnswers()
    {
        try
        {
            while (_process.StandardOutput.ReadLine() is { } line)
            {
                var reply = JsonSerializer.Deserialize<Reply>(line, JsonSerializerOptions.Web)!;
                if (_waiting.TryRemove(reply.Id, out var answer))
                {
                    answer.SetResult(reply);
                }
            }
        }
        catch (Exception ex) when (ex is JsonException or System.IO.IOException)
        {
            AddError(ex.Message);
        }

        lock (_waiting)
        {
            _ended = true;
            foreach (var (id, answer) in _waiting)
            {
                answer.TrySetResult(new Reply(id, -1, "", "run-scenarios.mjs ended: " + Errors(), false));
            }
        }
    }

    private void AddError(string? line)
    {
        lock (_errors)
        {
            _errors.AppendLine(line);
        }
    }

    private string Errors()
    {
        lock (_errors)
        {
            return _errors.ToString();
        }
    }
}
