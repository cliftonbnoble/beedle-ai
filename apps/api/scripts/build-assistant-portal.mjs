import { createRequire } from 'node:module';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { resolve, join } from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';

const root=fileURLToPath(new URL('../',import.meta.url));
const require=createRequire(import.meta.url);
const {build}=createRequire(require.resolve('wrangler/package.json'))('esbuild');
const destination=process.argv[2];
if(!destination) throw new Error('Supply a bundle output path');
const privatePreview=process.argv[3]==='--private-preview';
if(process.argv.length!==(privatePreview?4:3))throw Error('Unexpected build option');
const scratch=mkdtempSync(join(tmpdir(),'beedle-assistant-assets-'));
execFileSync('python3',[join(root,'scripts/package-assistant-assets.py'),scratch,...(privatePreview?['--private-preview']:[])],{stdio:'inherit'});
const entry=join(scratch,'portal.ts');
writeFileSync(entry,'import {assets} from "./assets";\nimport {createAssistantOperator} from '+
  JSON.stringify(join(root,'src/assistant-operator-worker.ts'))+';\nexport default createAssistantOperator(assets'+(privatePreview?',true':'')+');\n');
await build({entryPoints:[entry],bundle:true,format:'esm',platform:'browser',target:'es2022',
  conditions:['workerd','worker','browser'],external:['cloudflare:workers','node:*'],outfile:resolve(destination),minify:true});
