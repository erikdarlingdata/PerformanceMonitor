/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Lite's side of the client-timeout capture (#5640). The session is built by the shared builder, so Lite holds no copy of its
/// statement; Lite ensures it before the read, gated on the attention collector's schedule, and raises
/// <c>XeSessionEnsureException</c> on a refusal like the deadlock ensure. The statement text is pinned in the Darling twin
/// (<c>AttentionXeSessionTests</c>) because both products read the same builder; these tests pin Lite's use of it.
/// </summary>
public sealed class AttentionXeSessionLiteTests
{
    [Fact]
    public void TheBuilderMakesTheSameStatementBothProductsSend()
    {
        var sql = AlwaysOnXeSessions.BuildAttentionServerCreateSql("PerformanceMonitor_Lite_0a1b2c3d_Attention");

        Assert.Contains("ON SERVER", sql, StringComparison.Ordinal);
        Assert.Contains("ADD EVENT sqlserver.attention", sql, StringComparison.Ordinal);
        Assert.Contains("ADD TARGET package0.event_counter", sql, StringComparison.Ordinal);
        Assert.Contains("MEMORY_PARTITION_MODE = NONE", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("query_hash", sql, StringComparison.Ordinal);

        var lite = AlwaysOnXeSessions.OwnNameFor(LongQueryCompletionsCollector.LiteProduct, "0a1b2c3d", AlwaysOnXeSessionKind.Attention);
        Assert.Equal("PerformanceMonitor_Lite_0a1b2c3d_Attention", lite);
        Assert.True(AlwaysOnXeSessions.IsOwnName(lite, AlwaysOnXeSessionKind.Attention));
        Assert.False(AlwaysOnXeSessions.IsOwnName(lite, AlwaysOnXeSessionKind.Deadlock));
    }

}
