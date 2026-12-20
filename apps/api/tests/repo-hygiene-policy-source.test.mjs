import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs/promises";
import path from "node:path";
import os from "node:os";
import { execFileSync } from "node:child_process";

const repoRoot = path.resolve(process.cwd(), "../..");

// Never put file names, document contents or any local Git credentials in test output.
const privateRoots = ["Found Documents", "import-batches", "recovery-bundles"];
function git(cwd, ...args) {
  return execFileSync("git", args, {
    cwd, stdio: ["ignore", "pipe", "ignore"],
    env: { PATH: process.env.PATH, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: os.devNull }
  });
}

function hasPrivateInputs(root) {
  return git(root, "ls-files", "--cached", "-z", "--",
    ...privateRoots.map(name => ":(top,icase,literal)" + name)).length > 0;
}

test("local corpus and recovery inputs stay out of the release tree", async () => {
  assert.equal(git(repoRoot, "rev-parse", "--show-prefix").toString().trim(), "");
  assert.equal(hasPrivateInputs(repoRoot), false, "Private local inputs reached the Git index");
});

test("Git excludes local inputs and the release check catches forced additions", async t => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "beedle-hygiene-"));
  t.after(() => fs.rm(dir, { recursive: true, force: true }));
  git(dir, "init", "--quiet");
  await fs.copyFile(path.join(repoRoot, ".gitignore"), path.join(dir, ".gitignore"));
  const files = privateRoots.map(name => name + "/batch/example.pdf");
  for (const name of [...files, "docs/example.pdf"]) {
    const target = path.join(dir, name);
    await fs.mkdir(path.dirname(target), {recursive:true});
    await fs.writeFile(target, "synthetic");
  }
  git(dir, "add", ".");
  assert.deepEqual(git(dir, "ls-files", "-z").toString().split("\0").filter(Boolean),
    [".gitignore", "docs/example.pdf"]);
  assert.equal(hasPrivateInputs(dir), false);
  for (const file of files) {
    git(dir, "add", "--force", "--", file);
    assert.equal(hasPrivateInputs(dir), true);
    git(dir, "rm", "--quiet", "--cached", "--", file);
  }
});

test("repo hygiene policy documents report and script cleanup expectations", async () => {
  const policy = await fs.readFile(path.resolve(repoRoot, "docs/repo-hygiene.md"), "utf8");
  const scriptsReadme = await fs.readFile(path.resolve(process.cwd(), "scripts/README.md"), "utf8");
  const gitignore = await fs.readFile(path.resolve(repoRoot, ".gitignore"), "utf8");

  assert.match(gitignore, /apps\/api\/reports\//);
  assert.match(policy, /apps\/api\/reports\/` is generated output/);
  assert.match(policy, /report:repo-cleanup-plan/);
  assert.match(policy, /write:repo-report-cleanup/);
  assert.match(policy, /REPO_REPORT_CLEANUP_MAX_APPLY/);
  assert.match(policy, /Keep package scripts for durable commands/);
  assert.match(policy, /expected support\/config files/);
  assert.match(policy, /apps\/api\/scripts\/archive\//);
  assert.match(policy, /review `apps\/api\/package\.json` for stale aliases/);
  assert.match(policy, /report:repo-scripts/);
  assert.match(policy, /actionable unaliased scripts/);
  assert.match(scriptsReadme, /Generated output belongs in `apps\/api\/reports\/`/);
  assert.match(scriptsReadme, /support\/config files/);
  assert.match(scriptsReadme, /apps\/api\/scripts\/archive\//);
  assert.match(scriptsReadme, /Mutating scripts should be easy to identify/);
  assert.match(scriptsReadme, /report:repo-cleanup-plan/);
  assert.match(scriptsReadme, /deletes nothing unless `REPO_REPORT_CLEANUP_APPLY=1`/);
  assert.match(scriptsReadme, /write:repo-report-cleanup/);
  assert.match(scriptsReadme, /REPO_REPORT_CLEANUP_MAX_APPLY/);
});
