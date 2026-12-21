/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Data;
using System.Data.Common;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Reads the one value a live plan fetch returns (#9195): the first column of the first row, as
/// <c>ExecuteScalarAsync</c> gives it, without that call's cost on a large plan.
///
/// <para>Microsoft.Data.SqlClient's asynchronous reads of one large value (<c>ExecuteScalarAsync</c>,
/// <c>ReadAsync</c>, and <c>GetFieldValueAsync</c> even under <see cref="CommandBehavior.SequentialAccess"/>) re-parse
/// everything buffered each time a packet arrives, so CPU grows faster than the value. A <c>sys.dm_exec_query_plan</c>
/// plan can reach ten megabytes. The row is read here with <see cref="CommandBehavior.SequentialAccess"/> and the
/// synchronous <see cref="DbDataReader.GetChars"/>, <see cref="ChunkChars"/> characters a call, which reads each
/// packet once.</para>
///
/// <para>Chunks also keep the command timeout meaningful: it is the cumulative network read time of one call, so one
/// call for the whole value failed with Execution Timeout Expired on a ten megabyte plan. Per chunk, it bounds a server
/// that stops answering and not the length of the transfer.</para>
///
/// <para>The chunk reads block their thread, so the awaits before them leave the caller's context. A read that fails
/// under a cancelled token is reported as the cancellation (#2443), never as a failed fetch.</para>
/// </summary>
public static class LivePlanXmlRead
{
    /// <summary>
    /// Characters asked of the provider in one call: under the large object heap's threshold, and the size at which the
    /// chunked read costs the CPU of one read of the whole value (a million characters a call costs twice that).
    /// </summary>
    public const int ChunkChars = 32 * 1024;

    /// <summary>The largest length the text is sized for before the value is read.</summary>
    private const int MaxPresizeChars = 64 * 1024 * 1024;

    /// <summary>The plan text, or null when the command returns no row or a NULL value.</summary>
    public static async Task<string?> FirstValueAsync(DbCommand command, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(command);

        try
        {
            var reader = await command.ExecuteReaderAsync(CommandBehavior.SequentialAccess, cancellationToken).ConfigureAwait(false);
            await using (reader.ConfigureAwait(false))
            {
                if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    return null;

                using var abandon = cancellationToken.Register(static state => ((DbCommand)state!).Cancel(), command);
                if (reader.IsDBNull(0))
                    return null;

                // A provider that knows the value's length says so here. SqlClient does not know an xml value's
                // length before it has read it, and answers -1.
                var length = reader.GetChars(0, 0, null, 0, 0);
                var text = length is > 0 and <= MaxPresizeChars ? new StringBuilder((int)length) : new StringBuilder();
                var chunk = new char[ChunkChars];
                long read;
                while ((read = reader.GetChars(0, text.Length, chunk, 0, chunk.Length)) > 0)
                {
                    text.Append(chunk, 0, (int)read);
                    cancellationToken.ThrowIfCancellationRequested();
                }

                return text.ToString();
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException && cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException("The plan read was cancelled.", ex, cancellationToken);
        }
    }
}
