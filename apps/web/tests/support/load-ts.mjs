// Loads a TypeScript module of the web app for a behaviour test, together with what it imports.
// Relative imports, "@/..." and "@beedle/shared" are transpiled the same way; packages come from node_modules.
import fs from "node:fs";
import path from "node:path";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import ts from "typescript";

const webRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const sharedEntry = path.resolve(webRoot, "../../packages/shared/src/index.ts");
const loaded = new Map();

function resolveSource(base) {
  for (const candidate of [base, `${base}.ts`, `${base}.tsx`, path.join(base, "index.ts")]) {
    if (fs.existsSync(candidate) && fs.statSync(candidate).isFile()) return candidate;
  }
  throw new Error(`Cannot resolve ${base}`);
}

function loadFile(file) {
  const existing = loaded.get(file);
  if (existing) return existing.exports;
  if (file.endsWith(".json")) return JSON.parse(fs.readFileSync(file, "utf8"));
  const module = { exports: {} };
  loaded.set(file, module);
  const { outputText } = ts.transpileModule(fs.readFileSync(file, "utf8"), {
    compilerOptions: {
      module: ts.ModuleKind.CommonJS,
      target: ts.ScriptTarget.ES2022,
      jsx: ts.JsxEmit.ReactJSX,
      esModuleInterop: true
    }
  });
  const packageRequire = createRequire(file);
  const localRequire = (specifier) => {
    if (specifier === "@beedle/shared") return loadFile(sharedEntry);
    if (specifier.startsWith("@/")) return loadFile(resolveSource(path.resolve(webRoot, "src", specifier.slice(2))));
    if (specifier.startsWith(".")) return loadFile(resolveSource(path.resolve(path.dirname(file), specifier)));
    return packageRequire(specifier);
  };
  new Function("require", "module", "exports", outputText)(localRequire, module, module.exports);
  return module.exports;
}

export function loadTs(relativePath) {
  return loadFile(resolveSource(path.resolve(webRoot, relativePath)));
}
