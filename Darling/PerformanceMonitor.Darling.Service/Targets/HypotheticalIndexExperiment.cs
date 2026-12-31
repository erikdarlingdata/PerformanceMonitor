/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Data.Common;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// Plans one statement with and without a hypothetical index and reports whether the planner would switch (#2612).
/// <para>The one place the product acts on a monitored PostgreSQL server. <c>EXPLAIN</c> without <c>ANALYZE</c> does
/// not run the statement, but planning can evaluate an IMMUTABLE or STABLE function (#6170). So it connects as
/// <see cref="HypotheticalIndexLogin"/>, never the monitoring login, accepts only SELECT, and rolls back.</para>
/// <para>Needs <c>EXPLAIN (GENERIC_PLAN)</c> (PostgreSQL 16) because <c>pg_stat_statements</c> text is normalized. Older
/// versions refuse rather than invent parameters. A "no" is a result, not a failure.</para>
/// </summary>
public static class HypotheticalIndexExperiment
{
    /// <summary>
    /// The minimum PostgreSQL major for <c>EXPLAIN (GENERIC_PLAN)</c>. Below it the experiment refuses.
    /// </summary>
    public const int MinimumPostgresMajorForGenericPlan = 16;

    /// <summary>How long either EXPLAIN may take. Planning is cheap; a planner that is not is a finding of
    /// its own, and one this call must not sit inside on a server somebody else is using.</summary>
    public const int StatementTimeoutSeconds = 15;

    /// <summary>
    /// Client deadline on the experiment's forward path (#2874), strictly above <see cref="StatementTimeoutSeconds"/> so an
    /// overrun arrives as <c>57014</c>, not as a stream read error (#2826).
    /// <para>Bounded above by the command plane's claim lease (<c>DarlingCommandExecutor.StaleCommandTimeout</c>), which
    /// the worst case including <see cref="ResetCommandTimeoutSeconds"/> must fit.</para>
    /// </summary>
    public const int ForwardCommandTimeoutSeconds = StatementTimeoutSeconds + 5;

    /// <summary>
    /// Client deadline on <c>hypopg_reset()</c> alone (#2874). <c>SET LOCAL</c> died with the rolled-back transaction and
    /// the call passes <c>CancellationToken.None</c>, so this is the only bound.
    /// <para>Large on purpose: the rollback cannot remove a hypothetical index from session memory, and a timeout on a
    /// responsive backend returns that session, phantom index and all, to the pool. Finite, not 0, so a hung backend
    /// breaks the connection rather than pinning a worker.</para>
    /// <para>Narrows the leak without closing it: another reset failure still returns the session (#2888, #2901, #2928).</para>
    /// </summary>
    public const int ResetCommandTimeoutSeconds = ForwardCommandTimeoutSeconds * 6;

    /// <param name="PlannerWouldUseIt">The decisive answer. False is a real result.</param>
    /// <param name="CostBefore">Total estimated cost of the plan the server would use today.</param>
    /// <param name="CostAfter">Total estimated cost with the candidate visible. Equal to
    /// <paramref name="CostBefore"/> when the planner declined it.</param>
    /// <param name="HypotheticalIndexName">What hypopg called the candidate, so the name in the plan can be
    /// matched to it. Null when creation itself failed.</param>
    public readonly record struct Result(
        bool PlannerWouldUseIt,
        double CostBefore,
        double CostAfter,
        string? HypotheticalIndexName,
        string? PlanBeforeJson,
        string? PlanAfterJson,
        string Explanation);

    /// <summary>
    /// Runs the experiment on an open connection to the monitored server. The caller owns the connection because it owns the choice of server.
    /// <paramref name="serverSearchPath"/> reads the server's own search_path when no role or database setting names one.
    /// </summary>
    public static async Task<Result> RunAsync(
        NpgsqlConnection connection,
        string normalizedStatementText,
        string createIndexStatement,
        int postgresMajorVersion,
        HypotheticalIndexServerSearchPath? serverSearchPath = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentException.ThrowIfNullOrWhiteSpace(normalizedStatementText);
        ArgumentException.ThrowIfNullOrWhiteSpace(createIndexStatement);

        if (postgresMajorVersion < MinimumPostgresMajorForGenericPlan)
        {
            return new Result(
                false, 0, 0, null, null, null,
                $"This server is PostgreSQL {postgresMajorVersion}, and EXPLAIN (GENERIC_PLAN) arrived in "
                + $"{MinimumPostgresMajorForGenericPlan}. Stored statement text is normalized: literals "
                + "are $1, $2, so without GENERIC_PLAN there is no way to plan it that does not involve "
                + "inventing parameter values, which would produce a plan for a query nobody ran. Refused "
                + "rather than guessed.");
        }

        if (!IsSingleStatement(normalizedStatementText))
        {
            return new Result(
                false, 0, 0, null, null, null,
                "The stored text for this statement is not exactly one PostgreSQL statement, and the "
                + "EXPLAIN concatenates it into a server-side EXECUTE. Refused rather than repaired: "
                + "nothing was stripped, escaped or truncated, and no command reached the monitored "
                + "server. A normalized pg_stat_statements entry is one statement and carries no "
                + "terminator, so this is text that did not come from one.");
        }

        if (!IsSelectStatement(normalizedStatementText))
        {
            return new Result(
                false, 0, 0, null, null, null,
                "Only SELECT statements are tested. Planning an INSERT, UPDATE or DELETE needs write grants on its table, and the "
                + "hypothetical-index login holds none, so this statement is not planned. No command reached the monitored server.");
        }

        /* ROLLED BACK unconditionally: the hypothetical index is session-local, but the session is pooled
           and would carry it into the next caller's work. */
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        /* pg_catalog until the read below names the extension's schema: a reset there fails like a missing hypopg. */
        var hypopgSchema = "pg_catalog";

        try
        {
            /* #6170: nothing in the experiment writes. A function that planning evaluates (an IMMUTABLE one, and a STABLE one when
               selectivity is estimated, each with constant arguments) runs under this read-only transaction, so it cannot write.
               hypopg keeps its indexes in the backend's memory, not in a catalog, and works under it. First in the transaction,
               before any other statement. */
            await ExecuteAsync(connection, transaction, "SET TRANSACTION READ ONLY", cancellationToken);

            await ExecuteAsync(connection, transaction,
                $"SET LOCAL statement_timeout = '{StatementTimeoutSeconds}s'", cancellationToken);

            /* #6143: the connection's search_path is pinned to pg_catalog like every monitoring connection, so hypopg is
               named by the schema it was created in, and the application statement is planned under the search_path
               the database itself gives this login (set inside the DO block, around the EXPLAIN only). */
            (hypopgSchema, var applicationSearchPath) = await ReadExperimentNamesAsync(connection, transaction, serverSearchPath, cancellationToken);
            await ScalarTextAsync(connection, transaction,
                "SELECT pg_catalog.set_config('pm.search_path', $1, true)", applicationSearchPath, cancellationToken);

            var before = await ExplainAsync(connection, transaction, normalizedStatementText, cancellationToken);

            /* The CREATE INDEX names its table by schema (HypotheticalIndexRequest), so it runs under the pin. */
            var indexName = await ScalarTextAsync(connection, transaction,
                $"SELECT indexname FROM {hypopgSchema}.hypopg_create_index($1)", createIndexStatement, cancellationToken);

            var after = await ExplainAsync(connection, transaction, normalizedStatementText, cancellationToken);

            var costBefore = TotalCost(before);
            var costAfter = TotalCost(after);

            /* The index NAME appearing anywhere in the second plan is the decisive test, not the cost
               falling. Cost can move for reasons that have nothing to do with the candidate, and a cheaper
               plan that does not reference it is not evidence for building it. */
            var used = indexName is not null && after is not null
                && after.Contains(indexName, StringComparison.Ordinal);

            var saved = costBefore > 0 ? (costBefore - costAfter) / costBefore * 100 : 0;

            /* Formatted once, invariantly, then concatenated. An interpolated-string handler cannot span
               a concatenation, and a message this long has to wrap. */
            var beforeText = costBefore.ToString("N2", CultureInfo.InvariantCulture);
            var afterText = costAfter.ToString("N2", CultureInfo.InvariantCulture);
            var savedText = saved.ToString("N1", CultureInfo.InvariantCulture);

            return new Result(
                used, costBefore, costAfter, indexName, before, after,
                used
                    ? $"The planner WOULD use this index: estimated cost falls from {beforeText} to "
                      + $"{afterText}, a {savedText}% reduction. That is an ESTIMATE from the planner's own "
                      + "cost model on this server's current statistics, not a measured runtime. No "
                      + "statement was run and no index was built."
                    : $"The planner would NOT use this index. The plan is unchanged at an estimated cost of "
                      + $"{beforeText}. This is a real answer rather than an inconclusive run: on this "
                      + "server's current statistics, building it would cost write throughput and disk and "
                      + "change nothing about this statement.");
        }
        finally
        {
            /* Explicit, and not left to disposal: a rollback that is skipped leaves the candidate visible
               to whoever gets this pooled session next, and every plan they read after that is wrong in a
               way nothing would report.

               Guarded, because a failed EXPLAIN can leave the transaction already aborted and disposed —
               and a finally that throws REPLACES the original exception with a meaningless one about
               transaction state. Measured: the first run against a real target hid an 08P01 behind an
               ObjectDisposedException from this very line. */
            try
            {
                await transaction.RollbackAsync(CancellationToken.None);
            }
            catch (Exception)
            {
                /* Nothing to add and nothing to save: the transaction is already gone, which is the
                   outcome this block wanted. Swallowed so the real failure reaches the caller. */
            }

            /* AND hypopg_reset(), because the rollback is NOT enough — the assumption that it was is the
               one this code originally shipped with, and the verification run disproved it: after two
               experiments and two rollbacks, hypopg_list_indexes still returned 2.

               Hypothetical indexes are SESSION-local, not transaction-local. They are held in the
               extension's own memory rather than in the catalog, so a transaction never owned them and
               rolling one back was never going to remove them. On a pooled connection that means every
               plan the next caller reads is planned against phantom indexes — wrong in a way nothing
               anywhere would report, which is the worst shape a defect can have in a monitoring tool.

               Its own try: reset failing must not replace a real failure either, and a connection too
               broken to run it is a connection the pool will discard. */
            try
            {
                await using var reset = new NpgsqlCommand(PgOwnStatement.Mark($"SELECT {hypopgSchema}.hypopg_reset()"), connection)
                {
                    CommandTimeout = ResetCommandTimeoutSeconds,
                };
                await reset.ExecuteNonQueryAsync(CancellationToken.None);
            }
            catch (Exception)
            {
                /* Same reasoning as above. */
            }
        }
    }

    /* #7567: every statement this experiment sends to the monitored server is marked (PgOwnStatement), so the hypothetical-index
       login's entries in pg_stat_statements are told apart from the application's. The marker trails: a DO block and a SET carry it
       before their semicolon the same as a SELECT, and the statement text the experiment binds into a GUC is untouched. */
    internal static async Task ExecuteAsync(
        NpgsqlConnection connection, DbTransaction transaction, string sql, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(PgOwnStatement.Mark(sql), connection, (NpgsqlTransaction)transaction)
        {
            CommandTimeout = ForwardCommandTimeoutSeconds,
        };

        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>The search_path PostgreSQL gives a session that sets none, when no database or role setting names one.</summary>
    internal const string DefaultSearchPath = "\"$user\", public";

    /// <summary>
    /// #6143: the schema hypopg was created in (NULL when absent) and the search_path the database gives this login at sign-in: the
    /// <c>pg_db_role_setting</c> row for this role in this database, then this role, then this database, then every role
    /// (<c>ALTER ROLE ALL</c>), the order PostgreSQL applies them in. NULL when none names one:
    /// <see cref="ReadExperimentNamesAsync"/> then takes the server's own value, or <see cref="DefaultSearchPath"/>. Every name in it is qualified under the pinned search_path anyway.
    /// </summary>
    internal const string ExperimentNamesSql = """
        SELECT
            (SELECT n.nspname::text
             FROM pg_catalog.pg_extension AS e
             JOIN pg_catalog.pg_namespace AS n ON n.oid OPERATOR(pg_catalog.=) e.extnamespace
             WHERE e.extname OPERATOR(pg_catalog.=) 'hypopg') AS hypopg_schema,
            (SELECT pg_catalog.substr(c.setting, 13)
             FROM pg_catalog.pg_db_role_setting AS s
             CROSS JOIN LATERAL pg_catalog.unnest(s.setconfig) AS c(setting)
             WHERE pg_catalog.starts_with(c.setting, 'search_path=')
             AND s.setdatabase OPERATOR(pg_catalog.=) ANY (ARRAY[0::pg_catalog.oid,
                 (SELECT d.oid FROM pg_catalog.pg_database AS d
                  WHERE d.datname OPERATOR(pg_catalog.=) pg_catalog.current_database())])
             AND s.setrole OPERATOR(pg_catalog.=) ANY (ARRAY[0::pg_catalog.oid,
                 (SELECT r.oid FROM pg_catalog.pg_roles AS r WHERE r.rolname OPERATOR(pg_catalog.=) SESSION_USER)])
             ORDER BY CASE
                 WHEN s.setrole OPERATOR(pg_catalog.<>) 0::pg_catalog.oid
                      AND s.setdatabase OPERATOR(pg_catalog.<>) 0::pg_catalog.oid THEN 1
                 WHEN s.setrole OPERATOR(pg_catalog.<>) 0::pg_catalog.oid THEN 2
                 WHEN s.setdatabase OPERATOR(pg_catalog.<>) 0::pg_catalog.oid THEN 3
                 ELSE 4 END
             LIMIT 1) AS database_search_path
        """;

    internal static async Task<(string HypopgSchema, string ApplicationSearchPath)> ReadExperimentNamesAsync(
        NpgsqlConnection connection, DbTransaction transaction, HypotheticalIndexServerSearchPath? serverSearchPath, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(PgOwnStatement.Mark(ExperimentNamesSql), connection, (NpgsqlTransaction)transaction)
        {
            CommandTimeout = ForwardCommandTimeoutSeconds,
        };

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);

        /* hypopg not created here: pg_catalog, where only a superuser can create a function, and the call fails with
           the "does not exist" error it always did. */
        var schema = reader.IsDBNull(0) ? "pg_catalog" : PgIdentifier.Quote(reader.GetString(0));
        if (!reader.IsDBNull(1))
        {
            return (schema, reader.GetString(1));
        }

        var serverPath = serverSearchPath is null ? null : await serverSearchPath.ReadAsync(cancellationToken);
        return (schema, serverPath ?? DefaultSearchPath);
    }

    internal static async Task<string?> ScalarTextAsync(
        NpgsqlConnection connection, DbTransaction transaction, string sql, string argument, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(PgOwnStatement.Mark(sql), connection, (NpgsqlTransaction)transaction)
        {
            CommandTimeout = ForwardCommandTimeoutSeconds,
        };

        command.Parameters.AddWithValue(argument);

        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value as string;
    }

    /// <summary>
    /// Whether <paramref name="statementText"/> starts with <c>SELECT</c> or <c>WITH</c>, after white space and comments (#6170). A courtesy that
    /// gives a plain refusal for INSERT, UPDATE or DELETE, not the barrier: a <c>WITH</c> that writes in a CTE is stopped by the login's missing grants.
    /// </summary>
    public static bool IsSelectStatement(string? statementText)
    {
        if (string.IsNullOrWhiteSpace(statementText))
        {
            return false;
        }

        var text = statementText;
        var index = 0;
        while (index < text.Length)
        {
            if (char.IsWhiteSpace(text[index]))
            {
                index++;
            }
            else if (text[index] == '-' && index + 1 < text.Length && text[index + 1] == '-')
            {
                var next = EndOfLineComment(text, index);
                if (next < 0)
                {
                    return false;
                }

                index = next;
            }
            else if (text[index] == '/' && index + 1 < text.Length && text[index + 1] == '*')
            {
                var next = EndOfBlockComment(text, index);
                if (next < 0)
                {
                    return false;
                }

                index = next;
            }
            else
            {
                break;
            }
        }

        var rest = text.AsSpan(index);
        if (rest.Length > 0 && rest[0] == '(')
        {
            /* A parenthesised SELECT. A write cannot start with a parenthesis, and the login stops anything else. */
            return true;
        }

        var end = 0;
        while (end < rest.Length && char.IsLetter(rest[end]))
        {
            end++;
        }

        var word = rest[..end];
        return word.Equals("select", StringComparison.OrdinalIgnoreCase)
               || word.Equals("with", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Whether <paramref name="statementText"/> is exactly one PostgreSQL statement, the barrier under the concatenation
    /// at <see cref="ExplainThroughGucSql"/> (#3385). Refuses and never repairs, keeping <c>$1</c> placeholders intact.
    /// <para>Not a <c>;</c> scan, since comments often hold one: it skips <c>--</c>, nested <c>/* */</c>, <c>'…'</c>,
    /// <c>E'…'</c>, <c>$tag$…$tag$</c> and <c>"…"</c>, then looks for <c>;</c>.</para>
    /// <para>Uncertainty refuses (unterminated bodies, no statement). A doubtful <c>E</c> is read as a plain quote:
    /// reading a plain string as an escape string can hide a <c>;</c>.</para>
    /// </summary>
    public static bool IsSingleStatement(string? statementText)
    {
        if (string.IsNullOrWhiteSpace(statementText))
        {
            return false;
        }

        var text = statementText;
        var index = 0;
        var sawStatement = false;

        while (index < text.Length)
        {
            var character = text[index];
            int next;

            if (character == '-' && index + 1 < text.Length && text[index + 1] == '-')
            {
                next = EndOfLineComment(text, index);
            }
            else if (character == '/' && index + 1 < text.Length && text[index + 1] == '*')
            {
                next = EndOfBlockComment(text, index);
            }
            else if (character == ';')
            {
                /* Top level, because every construct that could be holding one has been consumed above. */
                return false;
            }
            else if (character is '\'' or '"')
            {
                sawStatement = true;
                next = EndOfQuoted(text, index, character, backslashEscapes: false);
            }
            else if ((character is 'e' or 'E')
                     && index + 1 < text.Length
                     && text[index + 1] == '\''
                     && (index == 0 || !IsIdentifierCharacter(text[index - 1])))
            {
                sawStatement = true;
                next = EndOfQuoted(text, index + 1, '\'', backslashEscapes: true);
            }
            else if (character == '$')
            {
                sawStatement = true;
                next = EndOfDollarQuoted(text, index);
            }
            else
            {
                sawStatement |= !char.IsWhiteSpace(character);
                next = index + 1;
            }

            if (next < 0)
            {
                /* Unterminated. The tail of a construct nobody can close is not something to scan past. */
                return false;
            }

            index = next;
        }

        /* Comments and whitespace alone are zero statements, not one. */
        return sawStatement;
    }

    /// <summary>
    /// Past a <c>--</c> comment. One that reaches the end of the text is COMPLETE rather than
    /// unterminated, so this never returns a refusal.
    /// </summary>
    private static int EndOfLineComment(string text, int start)
    {
        for (var index = start + 2; index < text.Length; index++)
        {
            if (text[index] is '\n' or '\r')
            {
                return index;
            }
        }

        return text.Length;
    }

    /// <summary>
    /// Past a <c>/* … */</c> comment, or -1 when it never closes. PostgreSQL block comments nest, so this counts depth: matching the first
    /// <c>*/</c> would read the tail of a nested comment as code, where a <c>;</c> can hide.
    /// </summary>
    private static int EndOfBlockComment(string text, int start)
    {
        var depth = 0;
        var index = start;

        while (index + 1 < text.Length)
        {
            if (text[index] == '/' && text[index + 1] == '*')
            {
                depth++;
                index += 2;
                continue;
            }

            if (text[index] == '*' && text[index + 1] == '/')
            {
                depth--;
                index += 2;

                if (depth == 0)
                {
                    return index;
                }

                continue;
            }

            index++;
        }

        return -1;
    }

    /// <summary>
    /// Past a <c>'…'</c> string or a <c>"…"</c> quoted identifier, or -1 when it never closes. A doubled delimiter is an embedded one.
    /// <para><paramref name="backslashEscapes"/> is true only for <c>E'…'</c>. A plain string honours no backslash
    /// (<c>standard_conforming_strings</c>, the default since PostgreSQL 9.1). With it off this reading refuses more, not less.</para>
    /// </summary>
    private static int EndOfQuoted(string text, int start, char quote, bool backslashEscapes)
    {
        for (var index = start + 1; index < text.Length; index++)
        {
            if (backslashEscapes && text[index] == '\\')
            {
                index++;
                continue;
            }

            if (text[index] != quote)
            {
                continue;
            }

            if (index + 1 < text.Length && text[index + 1] == quote)
            {
                index++;
                continue;
            }

            return index + 1;
        }

        return -1;
    }

    /// <summary>
    /// Past a <c>$tag$…$tag$</c> or <c>$$…$$</c> body, -1 when unclosed, or the next character when this <c>$</c> opens
    /// nothing. <c>$1</c>, a trailing <c>$</c> or <c>$abc</c> read as a delimiter would swallow every later <c>;</c>.
    /// </summary>
    private static int EndOfDollarQuoted(string text, int start)
    {
        var tagEnd = start + 1;

        if (tagEnd < text.Length && IsDollarTagStart(text[tagEnd]))
        {
            do
            {
                tagEnd++;
            }
            while (tagEnd < text.Length && IsDollarTagCharacter(text[tagEnd]));
        }

        if (tagEnd >= text.Length || text[tagEnd] != '$')
        {
            return start + 1;
        }

        var delimiter = text[start..(tagEnd + 1)];
        var close = text.IndexOf(delimiter, tagEnd + 1, StringComparison.Ordinal);

        return close < 0 ? -1 : close + delimiter.Length;
    }

    /// <summary>
    /// Identifier characters as PostgreSQL's lexer reads them: ASCII letters and digits, <c>_</c>,
    /// <c>$</c> (legal anywhere but the first character), and everything above ASCII.
    /// </summary>
    private static bool IsIdentifierCharacter(char character)
        => char.IsAsciiLetterOrDigit(character) || character is '_' or '$' || character > '\u007f';

    /// <summary>A dollar-quote tag's first character. A digit here makes it a placeholder instead.</summary>
    private static bool IsDollarTagStart(char character)
        => char.IsAsciiLetter(character) || character == '_' || character > '\u007f';

    private static bool IsDollarTagCharacter(char character)
        => IsDollarTagStart(character) || char.IsAsciiDigit(character);

    /// <summary>
    /// Runs the EXPLAIN through a <c>DO</c> block with the text bound into a transaction-local GUC: a plain
    /// <c>EXPLAIN (GENERIC_PLAN)</c> command reads <c>$1</c> as a required parameter (08P01).
    /// <para>The binding is NOT the safety (#3385): the text is untrusted (<c>pg_stat_statements</c>) and concatenated into
    /// <c>EXECUTE</c>. Barriers: (1) no <c>ANALYZE</c>, and the planner's function calls run as the low-privilege
    /// hypothetical-index login (#6170), the strong one, (2) one normalized entry, (3) <c>FOR IN EXECUTE</c> rejects
    /// multiple statements, (4) rolled back. <see cref="IsSingleStatement"/> is defence in depth. Do not simplify this to
    /// <c>EXECUTE</c> of a bound value or drop the <c>GENERIC_PLAN</c>/no-<c>ANALYZE</c> shape.</para>
    /// <para>#6143: search_path is pinned to pg_catalog, so the block sets the database's own just before
    /// <c>EXECUTE</c> and restores it. Every function and operator it calls is schema-qualified.</para>
    /// </summary>
    private const string ExplainThroughGucSql = """
        DO $pm$
        DECLARE line text; acc text := ''; pinned text := pg_catalog.current_setting('search_path');
        BEGIN
          PERFORM pg_catalog.set_config('search_path', pg_catalog.current_setting('pm.search_path'), true);
          FOR line IN EXECUTE 'EXPLAIN (GENERIC_PLAN, FORMAT JSON) ' OPERATOR(pg_catalog.||) pg_catalog.current_setting('pm.stmt') LOOP
            acc := acc OPERATOR(pg_catalog.||) line;
          END LOOP;
          PERFORM pg_catalog.set_config('search_path', pinned, true);
          PERFORM pg_catalog.set_config('pm.plan', acc, true);
        END
        $pm$;
        """;

    internal static async Task<string?> ExplainAsync(
        NpgsqlConnection connection, DbTransaction transaction, string statementText, CancellationToken cancellationToken)
    {
        /* The guard sits AT the sink as well as at the entry point, so a second caller of this method
           cannot reach the concatenation without it. RunAsync checks first and returns a Result carrying
           the refusal, so the only caller today never reaches this throw. */
        if (!IsSingleStatement(statementText))
        {
            throw new InvalidOperationException(
                "Refused: the statement text is not exactly one PostgreSQL statement, and it is "
                + "concatenated into a server-side EXECUTE.");
        }

        /* is_local = true on both: the settings die with the transaction that is rolled back below, so
           nothing survives into the next caller of this pooled session. */
        await using (var stage = new NpgsqlCommand(PgOwnStatement.Mark("SELECT pg_catalog.set_config('pm.stmt', $1, true)"), connection, (NpgsqlTransaction)transaction)
               { CommandTimeout = ForwardCommandTimeoutSeconds })
        {
            stage.Parameters.AddWithValue(statementText);
            await stage.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var explain = new NpgsqlCommand(PgOwnStatement.Mark(ExplainThroughGucSql), connection, (NpgsqlTransaction)transaction)
               { CommandTimeout = ForwardCommandTimeoutSeconds })
        {
            await explain.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var read = new NpgsqlCommand(PgOwnStatement.Mark("SELECT pg_catalog.current_setting('pm.plan', true)"), connection, (NpgsqlTransaction)transaction)
        {
            CommandTimeout = ForwardCommandTimeoutSeconds,
        };

        return (await read.ExecuteScalarAsync(cancellationToken))?.ToString();
    }

    /// <summary>
    /// The root node's <c>Total Cost</c>. Zero when the plan cannot be parsed. A zero cost with a false <c>PlannerWouldUseIt</c> is the shape of
    /// an unreadable plan, so neither number is quoted on its own.
    /// </summary>
    public static double TotalCost(string? planJson)
    {
        if (string.IsNullOrWhiteSpace(planJson))
        {
            return 0;
        }

        try
        {
            return JsonNode.Parse(planJson) is JsonArray { Count: > 0 } array
                   && array[0] is JsonObject root
                   && root["Plan"] is JsonObject plan
                   && plan["Total Cost"] is JsonValue cost
                ? cost.GetValue<double>()
                : 0;
        }
        catch (JsonException)
        {
            return 0;
        }
    }
}
