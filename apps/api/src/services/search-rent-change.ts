// Preserve the direction of the change. Two unrelated dollar figures in a
// paragraph are not evidence of a rent change.
const change = /\bfrom \$?([1-9]\d{0,2}(?:,\d{3}){1,2}|[1-9]\d{1,6})(?:\.00)? to \$?([1-9]\d{0,2}(?:,\d{3}){1,2}|[1-9]\d{1,6})(?:\.00)?\b(?![.,]\d|%)/g;

function amounts(text: string) {
  const matches = Array.from(text.matchAll(change));
  if (matches.length !== 1) return;
  const [, from, to] = matches[0]!;
  const values = [from!.replace(/,/g, ""), to!.replace(/,/g, "")];
  return { raw: matches[0]![0], values, key: values.join(" to ") };
}

export function rentChange(text: string) {
  if (/\brent\b/.test(text) && /\bincreas(?:e|ed)\b/.test(text)) return amounts(text);
}

// A conclusion can abbreviate the subject to "the 3% increase". Keep
// the ordered amounts mandatory and exclude explicitly different charges.
export function matchesRentChange(text: string, key: string) {
  if (/\b(?:fee|surcharge|charge|deposit) increase\b/.test(text)) return false;
  if (!/\brent\b/.test(text) && !/\bthe \d+(?:\.\d+)?% increase from\b/.test(text)) return false;
  return /\bincreas(?:e|ed)\b/.test(text) && amounts(text)?.key === key;
}
