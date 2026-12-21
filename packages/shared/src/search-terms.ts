// Exact quotes keep every word. Ordinary search and highlighting use this same list.
export const SEARCH_STOPWORDS: readonly string[] = [
  "a", "about", "also", "am", "an", "and", "are", "as", "at", "be",
  "been", "being", "but", "by", "can", "could", "did", "do", "does", "done",
  "during", "for", "from", "had", "has", "have", "having", "her", "him", "his",
  "how", "if", "in", "into", "is", "it", "its", "may", "might", "must",
  "my", "no", "not", "of", "on", "or", "our", "out", "shall", "she",
  "should", "some", "such", "than", "that", "the", "their", "then", "there", "these",
  "they", "this", "to", "was", "were", "what", "when", "where", "which", "who",
  "whom", "whose", "why", "will", "with", "without", "would", "your"
];

const irregularPlurals: Record<string, string> = {
  mouse: "mice", mice: "mouse", child: "children", children: "child", person: "people", people: "person"
};

// Generate bounded candidates. The API checks them against the existing vocabulary.
// Only expand verb endings from a verb-like query. In particular, a search for the
// noun "mold" must not give a trim or molding reference full credit.
export function regularSearchForms(word: string): string[] {
  if (!/^[a-z]{3,64}$/.test(word)) return [word];
  if (Object.hasOwn(irregularPlurals, word)) return [word, irregularPlurals[word]!];
  if (/^(?:come|comes|came|coming)$/.test(word)) return [...new Set([word, "come", "comes", "came", "coming"])];
  const forms = new Set([word]);
  const roots = new Set<string>();
  if (/[^aeiou]i(?:ed|es)$/.test(word)) {
    roots.add(word.slice(0, -3) + "y");
  } else if (/(?:ed|ing)$/.test(word) && word.length >= 5) {
    const stem = word.replace(/(?:ed|ing)$/, "");
    if (/^[^aeiou]*[aeiou][^aeiouwxy]$/.test(stem) || /(?:us|is|at|iz|iv|ov)$/.test(stem)) roots.add(stem + "e");
    else if (/([^aeiouwxy])\1$/.test(stem) && !/(ss|ll|zz)$/.test(stem)) roots.add(stem.slice(0, -1));
    else {
      roots.add(stem);
      if (/[^aeiou]$/.test(stem)) roots.add(stem + "e");
    }
  } else if (/(?:ss|sh|ch|x|z)es$/.test(word)) roots.add(word.slice(0, -2));
  else if (/s$/.test(word) && !/(ss|us|is|ous)$/.test(word)) roots.add(word.slice(0, -1));
  else roots.add(word);

  for (const root of roots) {
    if (root.length < 3) continue;
    forms.add(root);
    const endsY = /[^aeiou]y$/.test(root);
    if (!/(?:ed|ing|ly|ous|ful|less|oken|moldy)$/.test(root)) {
      forms.add(endsY ? root.slice(0, -1) + "ies" : root + (/(s|x|z|ch|sh)$/.test(root) ? "es" : "s"));
    }
    if (!/(?:ed|ing|ies)$/.test(word) && !/e$/.test(root) &&
        !/^(?:complain|enter|fail|fix|leak|lock|move|pick|repair|report|return|stop|work)$/.test(root)) continue;
    const double = /^[^aeiou]*[aeiou][^aeiouwxy]$/.test(root);
    const stem = double ? root + root.slice(-1) : root;
    forms.add(endsY ? root.slice(0, -1) + "ied" : /e$/.test(root) ? root + "d" : stem + "ed");
    forms.add(stem.replace(/([^e])e$/, "$1") + "ing");
  }
  return [...forms];
}
