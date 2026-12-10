/**
 * The short form of a search result preview.
 *
 * A preview can run to 1,200 characters. The result list shows a window of it instead, and the window always
 * holds the first highlighted match: it starts at the top of the passage when the match is near the top, and
 * otherwise at the sentence the match is in.
 */
export type PreviewExcerpt = {
  text: string;
  /** False when the whole preview is shown, so there is nothing more to expand. */
  shortened: boolean;
};

/** About three lines of the result list on a wide screen, six on a phone. */
export const PREVIEW_EXCERPT_LENGTH = 270;
/** A preview only slightly over the limit is shown whole rather than cut a few words short. */
const WHOLE_PREVIEW_SLACK = 60;
const SENTENCE_LOOKBACK = 180;
const WORD_LEAD_IN = 90;

/** A period after one of these does not end a sentence ("No. T031070", "Sec. 37.2", "J. Smith", "4. Mold"). */
const NOT_A_SENTENCE_END =
  /(?:^|[\s(\[“"'])(?:[A-Za-z]|\d{1,3}|Nos?|Secs?|Ord|Regs?|Art|Exh?|Mrs?|Ms|Dr|Jr|Sr|St|Inc|Co|Corp|Ltd|vs|cf|etc|Cal|App|Supp|Civ|Dept|Apt|Ave|Blvd|a\.m|p\.m|e\.g|i\.e|U\.S)$/i;

function sentenceStartAtOrBefore(text: string, index: number) {
  let start = -1;
  for (const boundary of text.slice(0, index).matchAll(/[.!?]["”’')\]]*\s+(?=["“‘'(\[]*[A-Z0-9$])/g)) {
    const at = boundary.index ?? 0;
    if (boundary[0].startsWith(".") && NOT_A_SENTENCE_END.test(text.slice(0, at))) continue;
    start = at + boundary[0].length;
  }
  return start;
}

function wordStartAtOrAfter(text: string, index: number) {
  if (index <= 0) return 0;
  const space = text.slice(index).search(/\s/);
  return space < 0 ? index : index + space + 1;
}

function wordEndAtOrBefore(text: string, index: number, floor: number) {
  if (index >= text.length) return text.length;
  if (/\s/.test(text[index] ?? "")) return index;
  const lastSpace = text.slice(floor, index).search(/\s\S*$/);
  return lastSpace < 0 ? index : floor + lastSpace;
}

export function buildPreviewExcerpt(
  preview: string,
  firstMatch: { start: number; end: number } | null,
  limit = PREVIEW_EXCERPT_LENGTH
): PreviewExcerpt {
  // Offsets in `firstMatch` count from the start of `preview`, so only the end is trimmed.
  const text = String(preview || "").trimEnd();
  if (text.length <= limit + WHOLE_PREVIEW_SLACK) return { text: text.trim(), shortened: false };

  let start = 0;
  if (firstMatch && firstMatch.end > limit) {
    const sentence = sentenceStartAtOrBefore(text, firstMatch.start);
    start =
      sentence >= 0 && firstMatch.start - sentence <= SENTENCE_LOOKBACK
        ? sentence
        : Math.min(firstMatch.start, wordStartAtOrAfter(text, firstMatch.start - WORD_LEAD_IN));
  }

  let end = wordEndAtOrBefore(text, Math.min(text.length, start + limit), start);
  // The match itself is never cut, however long the phrase.
  if (firstMatch && end < firstMatch.end) end = Math.min(text.length, firstMatch.end);
  if (text.length - end <= WHOLE_PREVIEW_SLACK / 2) end = text.length;
  if (start === 0 && end === text.length) return { text: text.trim(), shortened: false };

  return {
    text: `${start > 0 ? "… " : ""}${text.slice(start, end).trim()}${end < text.length ? " …" : ""}`,
    shortened: true
  };
}
