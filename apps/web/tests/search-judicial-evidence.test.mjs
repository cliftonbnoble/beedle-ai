import test from "node:test";
import assert from "node:assert/strict";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { loadTs } from "./support/load-ts.mjs";

const { JudicialEvidence } = loadTs("src/app/search/judicial-evidence.tsx");
const render = kind => renderToStaticMarkup(createElement(JudicialEvidence, { kind }));

test("the result card explains uncertain evidence in text and stays silent on ordinary matches", () => {
  assert.equal(render(), "");
  assert.match(render("direction"), /who acted/);
  assert.match(render("proof"), /claim or defense/);
  assert.match(render("mixed"), /grants some claims and denies others/);
  assert.match(render("contrary"), /different result/);
  assert.match(render("party"), /different party/);
  assert.match(render("request"), /request/);
  assert.match(render("reported"), /account/);
  assert.match(render("unconfirmed"), /unclear/);
});
