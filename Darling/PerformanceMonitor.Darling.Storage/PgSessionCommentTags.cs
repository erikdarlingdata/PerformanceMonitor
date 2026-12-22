/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V394 (#12363, rung name pg-session-comment-tags): the tags a PostgreSQL application writes into a statement comment (sqlcommenter or marginalia), parsed
/// from the session's statement text by the collector and stored on <c>collect.pg_session_states</c> as <c>comment_tags</c> jsonb (<c>{"key":"value",...}</c>).
/// NULL means no tags were parsed. The statement text itself is never stored: V86 keeps it out of this table by design, and only the parsed pairs reach the row.
/// <c>comment_maybe_cut</c> is true when the statement text reached <c>track_activity_query_size</c>, the point where PostgreSQL cuts what <c>pg_stat_activity.query</c>
/// holds, so a trailing comment may be lost and the rollup counts the row instead of guessing. Both columns are nullable with no default and no backfill, a
/// catalog-only change, so nothing is rewritten. An older build never names them, so a rollback reads nothing differently.
///
/// <para>The rung also widens <c>ck_query_tag_rules_field</c> to accept the field <c>comment</c> (a rule on a parsed comment tag, <c>key=value</c> or <c>key</c> alone).
/// An older build never writes the word, and one that reads such a rule skips it as a field it does not know, so a rollback needs nothing but the delete in the admin note.</para>
/// </summary>
public static class PgSessionCommentTags
{
    /// <summary>The store schema version that has the columns.</summary>
    public const int Version = 394;

    /// <summary>
    /// The rung's script. The columns use ADD COLUMN IF NOT EXISTS, and the CHECK is replaced in place under its own name only when the stored definition does not
    /// yet name the field (V393's guard shape), so a second run replaces nothing.
    /// </summary>
    public const string MigrationSql = """
/* V394 (#12363): the parsed statement-comment tags of a session sample, and whether the statement text reached the server's cut. */
ALTER TABLE collect.pg_session_states
    ADD COLUMN IF NOT EXISTS comment_tags jsonb NULL,
    ADD COLUMN IF NOT EXISTS comment_maybe_cut boolean NULL;
/* The rule field comment: the CHECK is replaced under its own name only when the stored definition does not yet name it. */
DO $do$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_constraint
               WHERE conname = 'ck_query_tag_rules_field'
                 AND conrelid = 'config.query_tag_rules'::regclass
                 AND pg_get_constraintdef(oid) !~ 'comment') THEN
        ALTER TABLE config.query_tag_rules DROP CONSTRAINT ck_query_tag_rules_field;
        ALTER TABLE config.query_tag_rules
            ADD CONSTRAINT ck_query_tag_rules_field CHECK (match_field IN ('application', 'login', 'host', 'database', 'object', 'text', 'text_tag', 'comment'));
    END IF;
END $do$;
""";
}
