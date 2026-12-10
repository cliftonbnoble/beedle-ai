import assert from 'node:assert/strict';
import test from 'node:test';
import { memoryD1 } from './helpers/d1-memory.mjs';
import { loadTs } from './helpers/load-ts.mjs';

const { runAssistantChat, shownAssistantPassages } = loadTs('src/services/assistant-chat.ts');
const { buildDocumentTextArtifactStatements } = loadTs('src/services/ingest.ts');

const paragraph = (anchor, order, text) => ({ anchor, order, text });
async function addDecision(DB, id, citation, sections) {
  await DB.prepare(`INSERT INTO documents(id,file_type,jurisdiction,title,citation,source_r2_key,source_link,
      created_at,updated_at,ingestion_state,expected_chunk_count)
    VALUES(?,'decision_docx','Test',?,?,'source','https://example.invalid','now','now','preparing',1)`)
    .bind(id, `Decision ${citation}`, citation).run();
  await DB.batch(buildDocumentTextArtifactStatements({ DB }, { documentId: id, citation, sections }).statements);
  await DB.prepare(`UPDATE documents SET ingestion_state='ready',ingestion_completed_at='now',
      searchable_at='now',published_revision=document_revision WHERE id=?`).bind(id).run();
}
const excerpt = passage => passage.snippet.replace(/\s+/g, ' ').trim();
const shown = source => [source.primaryAuthorityPassage, source.supportingFactPassage, ...source.additionalPassages].filter(Boolean);

test('a cited decision lists each excerpt once when one passage fills two roles', async t => {
  const { DB, sqlite } = memoryD1();
  t.after(() => sqlite.close());
  // The order outranks the lead passage for a question about what was awarded, and is also the best further match.
  await addDecision(DB, 'order-promoted', 'T-101', [
    { canonicalKey: 'findings_of_fact', heading: 'Findings of Fact', order: 0, paragraphs: [
      paragraph('p1', 0, 'The tenant testified that mold grew on the bedroom wall and around the window frame after each rain. The landlord was notified of the mold in writing in March and did not repair the leak until August.'),
      paragraph('p2', 1, 'The mold condition was a substantial decrease in housing services. The tenant is granted a rent reduction of $150.00 per month for the mold from March through August.')] },
    { canonicalKey: 'conclusions_of_law', heading: 'Conclusions of Law', order: 1, paragraphs: [
      paragraph('p3', 0, 'A landlord who fails to repair a condition after notice has decreased housing services under the Ordinance. The mold in the bedroom was such a condition.')] },
    { canonicalKey: 'order', heading: 'Order', order: 2, paragraphs: [
      paragraph('p4', 0, 'The petition is granted. The landlord shall refund $900.00 to the tenant for the mold rent reduction within thirty days.')] }
  ]);
  // The finding that states the award is both the supporting passage and the one promoted to lead.
  await addDecision(DB, 'finding-promoted', 'T-103', [
    { canonicalKey: 'findings_of_fact', heading: 'Findings of Fact', order: 0, paragraphs: [
      paragraph('p1', 0, 'The tenant proved that mold covered the kitchen ceiling for six months. The tenant is granted a rent reduction of $200.00 per month for the mold.')] },
    { canonicalKey: 'conclusions_of_law', heading: 'Conclusions of Law', order: 1, paragraphs: [
      paragraph('p2', 0, 'Mold that a landlord leaves in place after notice is a substantial decrease in housing services under the Ordinance, and a rent reduction for mold is measured by the loss of use.')] }
  ]);

  const result = await runAssistantChat({ DB, APP_ENV: 'local' },
    { messages: [{ role: 'user', content: 'What rent reductions were awarded for mold?' }], limit: 6 }, { corpusMode: 'trusted_plus_provisional' });

  assert.equal(result.citations.length, 2);
  for (const source of [...result.citations, ...result.retrievedSources]) {
    const excerpts = shown(source).map(excerpt);
    assert.equal(new Set(excerpts).size, excerpts.length, `${source.citation} repeats an excerpt`);
  }
  const byCitation = Object.fromEntries(result.citations.map(source => [source.citation, source]));
  // The order leads once; the separate finding is still shown.
  assert.equal(byCitation['T-101'].primaryAuthorityPassage.sectionLabel, 'Order');
  assert.match(byCitation['T-101'].supportingFactPassage.snippet, /granted a rent reduction of \$150\.00/);
  assert.deepEqual(byCitation['T-101'].additionalPassages, []);
  assert.match(byCitation['T-103'].primaryAuthorityPassage.snippet, /granted a rent reduction of \$200\.00/);
  assert.equal(byCitation['T-103'].supportingFactPassage, undefined);
  // Every claim still points at a passage of a listed decision.
  assert.ok(result.claims.length >= 2);
  for (const claim of result.claims) for (const span of claim.evidence) assert.ok(byCitation[result.citations.find(source => source.documentId === span.documentId)?.citation]);
});

test('shown passages keep distinct excerpts, and drop an excerpt that an earlier one already contains', () => {
  const passage = (chunkId, snippet) => ({ chunkId, snippet, sectionLabel: 'Findings of Fact', paragraphAnchor: 'p1', citationAnchor: 'p1', sectionHeading: 'Findings of Fact', chunkType: 'findings', score: 1 });
  const award = passage('c1', 'The tenant is granted a rent reduction of $150.00 per month. The reduction runs from March through August.');
  const notice = passage('c2', 'The landlord was notified in writing in March.');
  const repair = passage('c3', 'The leak was repaired in August.');

  assert.deepEqual(shownAssistantPassages({ primaryAuthorityPassage: award, supportingFactPassage: notice, additionalPassages: [repair] }),
    { primaryAuthorityPassage: award, supportingFactPassage: notice, additionalPassages: [repair] });
  // The same passage in every slot, spacing aside, is shown once.
  assert.deepEqual(shownAssistantPassages({ primaryAuthorityPassage: award, supportingFactPassage: { ...award, snippet: award.snippet.replace(/ /g, '  ') }, additionalPassages: [award, notice, notice] }),
    { primaryAuthorityPassage: award, supportingFactPassage: undefined, additionalPassages: [notice] });
  // A sentence taken from a passage already shown adds nothing.
  assert.deepEqual(shownAssistantPassages({ primaryAuthorityPassage: award, additionalPassages: [passage('c1', 'The reduction runs from March through August.'), repair] }).additionalPassages, [repair]);
  // Without a lead passage the retrieved match leads, as before.
  assert.deepEqual(shownAssistantPassages({ matchedPassage: notice, additionalPassages: [notice, repair] }),
    { primaryAuthorityPassage: notice, supportingFactPassage: undefined, additionalPassages: [repair] });
  assert.deepEqual(shownAssistantPassages({}), { primaryAuthorityPassage: undefined, supportingFactPassage: undefined, additionalPassages: [] });
});
