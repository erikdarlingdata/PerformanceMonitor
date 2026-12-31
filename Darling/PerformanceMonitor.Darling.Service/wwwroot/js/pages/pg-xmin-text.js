/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

import { answerFirst, claimBlockedBy, claimLine, localTime, windowNoteText } from "../util.js";
import { rangeCut } from "../plain-text.js";

/** One source that held the horizon and let go. The peak is the source's own, so it names its holder when that is not the last one. */
function clearedHolderText(h) {
  const facts = [];
  if (h.last_holder) facts.push("last holder " + h.last_holder);
  if (h.peak_xmin_age != null) facts.push("peak xmin age " + Number(h.peak_xmin_age).toLocaleString() +
    (h.peak_holder && h.peak_holder !== h.last_holder ? " by holder " + h.peak_holder : ""));
  if (h.last_measured_at) facts.push("last seen " + localTime(h.last_measured_at));
  if (h.cleared_at) facts.push("cleared by " + localTime(h.cleared_at));
  return String(h.source).replace(/_/g, " ") + (facts.length ? " (" + facts.join(", ") + ")" : "");
}

/**
 * #13180: what every get_pg_xmin_horizon panel says when no source holds the horizon now but `cleared_holders` names one that did, or null
 * when none did. A range that was not watched to its end keeps the server's note after it.
 */
export function pgXminClearedText(data) {
  const cleared = data && Array.isArray(data.cleared_holders) ? data.cleared_holders : [];
  if (!cleared.length || (Array.isArray(data.holders) && data.holders.length)) return null;
  const note = rangeCut(data.hints) ? windowNoteText(data.hints) : null;
  return "The newest capture in this window found nothing holding the xmin horizon back. It was held earlier in this window: " +
    cleared.map(clearedHolderText).join("; ") + "." + (note ? " " + note : "");
}

/** #13180: the note above the current holders that names the sources that held the horizon earlier and let go, or null when there is none. */
export function pgXminLetGoNote(data) {
  const cleared = data && Array.isArray(data.cleared_holders) ? data.cleared_holders : [];
  if (!cleared.length || !Array.isArray(data.holders) || !data.holders.length) return null;
  return "Held earlier in this window and let go: " + cleared.map(clearedHolderText).join("; ") + ".";
}

/** pgXminClearedText() for a table, which does not check on its own that the range was watched: a cut range shows the server's sentence. */
export function pgXminNoRowsText(data) {
  const cleared = pgXminClearedText(data);
  if (cleared) return cleared;
  const claim = claimBlockedBy({ kind: "data", data });
  return claim ? claimLine(answerFirst(claim)).short : null;
}
