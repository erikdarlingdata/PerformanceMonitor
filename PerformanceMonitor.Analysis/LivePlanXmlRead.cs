/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Reads the plan text a live plan fetch returns (#9195): one value, or one per row (#12908). SqlClient's asynchronous reads of one
/// large value (even under <see cref="CommandBehavior.SequentialAccess"/>) re-parse the buffer at each packet, so CPU grows faster
/// than the value. This reads it with synchronous <see cref="DbDataReader.GetChars"/>, <see cref="ChunkChars"/> a call.
/// <para>The command timeout is cumulative network read time per call, so chunks make it bound a stalled server, not the transfer.</para>
/// <para>The chunk reads block their thread, so the awaits before them leave the caller's context. A read that fails under a
/// cancelled token is reported as the cancellation (#2443), never as a failed fetch.</para>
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

                return ReadText(reader, 0, new char[ChunkChars], cancellationToken);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException && cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException("The plan read was cancelled.", ex, cancellationToken);
        }
    }

    /// <summary>
    /// #12908: reads rows of (bigint id, text) into <paramref name="rows"/>. A row is added when its text is whole, so a cut read
    /// leaves every finished row there and no partial one. A NULL text adds nothing. The caller's deadline ends the read through the
    /// token, which cancels the command, since the command timeout does not bound the whole transfer.
    /// </summary>
    public static async Task ReadRowsAsync(DbCommand command, IDictionary<long, string> rows, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(command);
        ArgumentNullException.ThrowIfNull(rows);

        try
        {
            var reader = await command.ExecuteReaderAsync(CommandBehavior.SequentialAccess, cancellationToken).ConfigureAwait(false);
            await using (reader.ConfigureAwait(false))
            {
                using var abandon = cancellationToken.Register(static state => ((DbCommand)state!).Cancel(), command);
                var chunk = new char[ChunkChars];
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    var id = reader.GetInt64(0);
                    if (!reader.IsDBNull(1))
                        rows[id] = ReadText(reader, 1, chunk, cancellationToken);
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException && cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException("The plan read was cancelled.", ex, cancellationToken);
        }
    }

    private static string ReadText(DbDataReader reader, int ordinal, char[] chunk, CancellationToken cancellationToken)
    {
        // A provider that knows the value's length says so here. SqlClient does not know an xml value's
        // length before it has read it, and answers -1.
        var length = reader.GetChars(ordinal, 0, null, 0, 0);
        var text = length is > 0 and <= MaxPresizeChars ? new StringBuilder((int)length) : new StringBuilder();
        long read;
        while ((read = reader.GetChars(ordinal, text.Length, chunk, 0, chunk.Length)) > 0)
        {
            text.Append(chunk, 0, (int)read);
            cancellationToken.ThrowIfCancellationRequested();
        }

        return text.ToString();
    }
}
