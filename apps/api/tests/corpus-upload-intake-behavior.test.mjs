import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { strToU8, zipSync } from 'fflate';
import { loadTs } from './helpers/load-ts.mjs';
import { memoryD1 } from './helpers/d1-memory.mjs';
import { buildCorpusUploadDeployment, inspectCorpusUploadClaims } from '../scripts/lib/corpus-upload-deployment.mjs';
import { corpusUploadBinding } from '../scripts/lib/corpus-upload-targets.mjs';
import { reviewedDraftProofQuery } from '../scripts/lib/corpus-partition-contract.mjs';

const { handleCorpusUploadIntake, routeCorpusUpload } = loadTs('src/corpus-upload-intake.ts');
const { ingestionRequestId } = loadTs('src/services/ingestion-requests.ts');
const { indexedLexicalSearch } = loadTs('src/services/search-indexed-lexical.ts');
const { trustedDocumentSql } = loadTs('src/services/publication-policy.ts');
const id = n => `10000000-0000-4000-8000-${n.toString(16).padStart(12,'0')}`;
const manifest = (offset=0) => JSON.stringify({version:2, partitionCount:32, readOnly:true,
    sourceManifestSha256:'a'.repeat(64),catalogVersion:'testing',catalogSha256:'b'.repeat(64),restoreOwnerId:id(900),
    restorePlanSha256:'c'.repeat(64),documents:32,publishedDocuments:32,inheritedSeals:[],
    partitions:Array.from({length:32},(_,i)=>[1,1,1,id(i+offset),null])});
const sql = readFileSync(new URL('../release/corpus-upload-target.sql',import.meta.url),'utf8');
const approvalsSql = readFileSync(new URL('../release/corpus-draft-approval.sql',import.meta.url),'utf8');
const candidateSql = readFileSync(new URL('../release/corpus-publication-candidate.sql',import.meta.url),'utf8');
const origin='https://intake.example.test';
const body=new TextEncoder().encode('# Findings of Fact\n\nThe tenant presented a written notice about necessary repairs. The record describes the facts and explains the court’s reasoning on the requested relief.\n\n# Conclusions of Law\n\nThe issue is resolved on the written record.');

async function keyFor(shard, skip = '') {
    for (let i=1;i<=1024;i++) {
        const key=id(i);
        if (key===skip) continue;
        const route=await routeCorpusUpload(await ingestionRequestId('decision_docx',key,'corpus-intake'));
        if (route.partitionIndex===shard) return {key,...route};
    }
    throw new Error('Fixture key unavailable');
}
function upload(key, options={}) {
    const form=new FormData();
    form.set('title',options.title??'Intake fixture');
    form.set('jurisdiction','Fixture');
    form.set('citation',options.citation??'INTAKE-1');
    form.set('file',new File([options.bytes??body],options.filename??'fixture.md',{type:'text/markdown'}));
    if(options.revisionOf)form.set('revisionOf',JSON.stringify(options.revisionOf));
    return new Request(origin+'/ingest/decision-upload',{method:'POST',headers:{'Idempotency-Key':key},body:form});
}
function database(shard, resourceId, capacity=1_000_000, claimedCapacity=capacity) {
    const {sqlite,DB} = memoryD1();
    sqlite.exec(sql);
    sqlite.prepare('INSERT INTO corpus_upload_target VALUES(1,?,?)').run(shard,resourceId);
    const prepare=DB.prepare.bind(DB);
    DB.prepare=(query)=>{
        const stmt=prepare(query);
        const sampled = query.includes('FROM corpus_upload_target') ? capacity :
            query.includes("SET owner_token=?,lease_expires_at=?,state='processing'") ? claimedCapacity : undefined;
        if(sampled===undefined)return stmt;
        return { ...stmt, bind(...values) { return withSize(stmt.bind(...values)); },
            async all() { return withSize(stmt).all(); } };
        function withSize(bound) {
            return { ...bound, async all() { const result=await bound.all();return {...result,meta:{...result.meta,size_after:sampled}}; } };
        }
    };
    return {sqlite,DB};
}
function bucket() {
    const objects=new Map();
    let stored=0;
    return {objects,get writes(){return stored;},binding:{
        async put(key,bytes,options) {
            assert.deepEqual(options.onlyIf,{etagDoesNotMatch:'*'});
            if(objects.has(key)) return null;
            objects.set(key,new Uint8Array(bytes));
            stored++;
            return {size:bytes.byteLength,version:'fixture'};
        },
        async get(key) {
            const value=objects.get(key);
            return value?{version:'fixture-'+createHash('sha256').update(value).digest('hex'),size:value.length,arrayBuffer:async()=>value.slice().buffer,body:new Blob([value]).stream()}:null;
        },
        async delete(){assert.fail('Intake source objects must be retained');},
    }};
}
function count(sqlite, table) {
    return sqlite.prepare(`SELECT COUNT(*) AS n FROM ${table}`).get().n;
}
function staged(targets, sources) {
    const env={APP_ENV:'preview',SOURCE_PROXY_BASE_URL:origin,CORPUS_PARTITIONS_JSON:manifest(),SOURCE_BUCKET:{},
        CORPUS_UPLOAD_TARGETS_JSON:JSON.stringify(targets.map(x=>[x.shard,x.resource])),
        CORPUS_UPLOAD_SOURCE_BUCKET:sources.binding};
    for(const target of targets)env[corpusUploadBinding(target.shard)]=target.DB;
    return env;
}
function wordDocument(paragraphs){
    const word='http://schemas.openxmlformats.org/wordprocessingml/2006/main';
    const xml=paragraphs.map(text=>'<w:p><w:r><w:t>'+text+'</w:t></w:r></w:p>').join('');
    return zipSync({
        '[Content_Types].xml':strToU8('<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/></Types>'),
        '_rels/.rels':strToU8('<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/></Relationships>'),
        'word/document.xml':strToU8(`<w:document xmlns:w="${word}"><w:body>${xml}</w:body></w:document>`),
    });
}
function publicationCandidate(){
    const candidate=database(5,id(611));
    const resourceId=id(700);
    candidate.sqlite.exec(candidateSql);
    candidate.sqlite.prepare('INSERT INTO corpus_publication_candidate VALUES(1,?)').run(resourceId);
    const prepare=candidate.DB.prepare.bind(candidate.DB);
    candidate.DB.prepare=sql=>{
        const statement=prepare(sql);
        if (!sql.includes('FROM corpus_publication_candidate')) return statement;
        return {...statement,async all(){const result=await statement.all();return {...result,meta:{size_after:1_000_000}};}};
    };
    return {...candidate,resourceId};
}

test('routes new multipart uploads and resumes by either receipt key without indexing the public corpus',async()=>{
    const zero={shard:0,resource:id(400),...database(0,id(400))};
    const other={shard:17,resource:id(417),...database(17,id(417))};
    const published=memoryD1();
    const sources=bucket();
    const env={...staged([zero,other],sources),DB:published.DB,SOURCE_BUCKET:{
        put:async()=>assert.fail('Published source bucket must remain untouched'),
    }};
    try{
        for(const target of [zero,other]){
            const fixture=await keyFor(target.shard);
            const result=await handleCorpusUploadIntake(upload(fixture.key),env);
            assert.equal(result.status,201);
            const receipt=await result.json();
            assert.equal(receipt.documentId,fixture.documentId);
            assert.equal(receipt.ingestionRequestId,fixture.requestId);
            assert.equal(receipt.searchable,false);
            assert.equal(receipt.vectorJobStatus,'not_requested');
            assert.equal(target.sqlite.prepare('SELECT searchable_at FROM documents WHERE id=?').get(receipt.documentId).searchable_at,null);
            for (const statusKey of [fixture.key,fixture.requestId]) {
                const status=await handleCorpusUploadIntake(new Request(origin+'/ingest/requests/'+statusKey),env);
                assert.equal(status.status,200);
                assert.deepEqual((await status.json()).result,receipt);
            }
            const replay=await handleCorpusUploadIntake(upload(fixture.key),env);
            assert.deepEqual(await replay.json(),receipt);
            assert.equal((await handleCorpusUploadIntake(upload(fixture.key,{title:'Different payload'}),env)).status,409);
            const file=await handleCorpusUploadIntake(new Request(origin+receipt.sourceLink),env);
            assert.equal(file.status,200);
            assert.match(file.headers.get('content-disposition'), /filename="fixture\.md"/);
            assert.deepEqual(new Uint8Array(await file.arrayBuffer()),body);
            const draft=await handleCorpusUploadIntake(new Request(origin+'/ingest/requests/'+fixture.requestId+'/draft'),env);
            assert.equal(draft.status,200);
            const comparison=await draft.json();
            assert.equal(comparison.publication,'private_draft');
            assert.equal(comparison.original.text,new TextDecoder().decode(body));
            assert.ok(comparison.sections.some(section=>section.text.includes('tenant presented a written notice')));
        }
        assert.equal(count(zero.sqlite,'documents'),1);
        assert.equal(count(other.sqlite,'documents'),1);
        assert.equal(sources.writes,2);
        assert.equal(count(published.sqlite,'documents'),0);
        const unmapped=await keyFor(9);
        assert.equal((await handleCorpusUploadIntake(upload(unmapped.key),env)).status,503);
        const revision=await keyFor(0);
        assert.equal((await handleCorpusUploadIntake(upload(revision.key,
            {revisionOf:{documentId:revision.documentId,expectedRevision:1}}),env)).status,400);
    } finally {zero.sqlite.close();other.sqlite.close();published.sqlite.close();}
});

test('issues staging keys only for bound shards and compares a DOCX with its saved extraction',async()=>{
    const target={shard:17,resource:id(417),...database(17,id(417))};
    const sources=bucket();
    const env=staged([target],sources);
    try {
        const allocation=await handleCorpusUploadIntake(new Request(origin+'/ingest/upload-key'),env);
        assert.equal(allocation.status,200);
        const {key,requestId}=await allocation.json();
        assert.equal((await routeCorpusUpload(requestId)).partitionIndex,17);
        assert.equal(await ingestionRequestId('decision_docx',key,'corpus-intake'),requestId);
        assert.equal(count(target.sqlite,'ingestion_requests'),0);
        const comparison=new Request(origin+'/ingest/requests/'+requestId+'/draft');
        assert.equal((await handleCorpusUploadIntake(comparison,env)).status,404);
        const bodyText='In this fictional review, the original paragraph is retained with its evidence and amended wording.';
        const bytes=wordDocument(['Findings of Fact',bodyText]);
        const response=await handleCorpusUploadIntake(upload(key,{bytes,filename:'comparison.docx'}),env);
        assert.equal(response.status,201);
        const draft=await handleCorpusUploadIntake(comparison,env);
        assert.equal(draft.status,200);
        const output=await draft.json();
        assert.equal(output.original.format,'docx');
        assert.equal(output.original.text,'Findings of Fact\n\n'+bodyText);
        assert.ok(output.sections.some(section=>section.text.includes(bodyText)));
        const sourceKey=`ingestion/${requestId}/source`;
        const original=sources.objects.get(sourceKey);
        sources.objects.set(sourceKey,Uint8Array.from(original,byte=>byte^1));
        assert.equal((await handleCorpusUploadIntake(comparison,env)).status,503);
        sources.objects.set(sourceKey,original);
        target.sqlite.prepare('UPDATE documents SET searchable_at=?').run(new Date().toISOString());
        assert.equal((await handleCorpusUploadIntake(comparison,env)).status,503);
        assert.equal(sources.writes,1);
    } finally {target.sqlite.close();}
});

test('binds owner approval to exact evidence and publishes only to an isolated staging candidate', async () => {
    const target={shard:17,resource:id(417),...database(17,id(417))};
    const scratch=publicationCandidate();
    target.sqlite.exec(approvalsSql);
    const sources=bucket();
    const env={...staged([target],sources),CORPUS_DRAFT_APPROVALS:'true',CORPUS_PUBLICATION_CANDIDATE_DB:scratch.DB,CORPUS_PUBLICATION_CANDIDATE_ID:scratch.resourceId};
    const fixture=await keyFor(17);
    const root=origin+'/ingest/requests/'+fixture.requestId;
    const rich=new TextEncoder().encode('# Index Codes\n\n100\n\n# Rules\n\nRule 1.2\n\n# Ordinance\n\nOrdinance 37.8\n\n# Findings of Fact\n\nThe fictional tenant showed a written notice of a necessary repair. The record clearly explains the evidence and the relevant case history.\n\n# Conclusions of Law\n\nThe decision addresses the record and the governing provisions in Rule 1.2 and Ordinance 37.8.');
    const submit=(path, reviewSha256, reviewer='owner@example.test')=>new Request(root+path,{
        method:'POST',headers:{'Content-Type':'application/json',...(reviewer?{'X-Beedle-Reviewer':reviewer}:{})},
        body:JSON.stringify({confirm:true,reviewSha256}),
    });
    try {
        assert.equal((await handleCorpusUploadIntake(upload(fixture.key,{bytes:rich,title:'Candidate rehearsal fixture'}),env)).status,201);
        const review=await (await handleCorpusUploadIntake(new Request(root+'/draft'),env)).json();
        assert.equal(review.eligibleForApproval,true);
        assert.equal(review.approval,null);
        assert.equal((await handleCorpusUploadIntake(submit('/publication-preview',review.reviewSha256),env)).status,409);
        assert.equal(count(scratch.sqlite,'documents'),0);
        assert.equal((await handleCorpusUploadIntake(submit('/approval','0'.repeat(64)),env)).status,409);
        assert.equal((await handleCorpusUploadIntake(submit('/approval',review.reviewSha256,null),env)).status,403);
        const approve=await handleCorpusUploadIntake(submit('/approval',review.reviewSha256),env);
        assert.equal(approve.status,200);
        const approval=await approve.json();
        const replay=await handleCorpusUploadIntake(submit('/approval',review.reviewSha256),env);
        assert.deepEqual(await replay.json(),approval);
        assert.equal(count(target.sqlite,'corpus_draft_approvals'),1);
        assert.throws(()=>target.sqlite.exec("UPDATE corpus_draft_approvals SET reviewer='other'"),/immutable/);
        const evidence=await (await handleCorpusUploadIntake(new Request(root+'/publication-packet'),env)).json();
        assert.equal(evidence.publicReleaseRequired,true);
        assert.equal(evidence.reviewSha256,review.reviewSha256);
        assert.equal(evidence.source.sha256,createHash('sha256').update(rich).digest('hex'));
        assert.equal((await handleCorpusUploadIntake(submit('/publication-preview',review.reviewSha256),{...env,APP_ENV:'production'})).status,404);
        assert.equal((await handleCorpusUploadIntake(submit('/publication-preview',review.reviewSha256),{...env,CORPUS_PUBLICATION_CANDIDATE_ID:id(417)})).status,503);
        const publish=await handleCorpusUploadIntake(submit('/publication-preview',review.reviewSha256),env);
        const published=await publish.json();
        assert.equal(publish.status,200,JSON.stringify(published));
        assert.equal(published.state,'private_candidate_verified');
        const candidate=scratch.sqlite.prepare('SELECT document_revision AS revision,source_r2_key AS sourceKey FROM documents WHERE id=?').get(fixture.documentId);
        const storedOriginal=await sources.binding.get(candidate.sourceKey);
        assert.deepEqual(published.copyEvidence,{
            resourceId:scratch.resourceId,documentId:fixture.documentId,documentRevision:candidate.revision,
            reviewSha256:review.reviewSha256,contentSha256:review.contentSha256,
            sourceSha256:evidence.source.sha256,sourceVersion:storedOriginal.version,
        });
        assert.equal(scratch.sqlite.prepare('SELECT COUNT(*) n FROM documents WHERE searchable_at IS NOT NULL').get().n,1);
        assert.equal(target.sqlite.prepare('SELECT COUNT(*) n FROM documents WHERE searchable_at IS NOT NULL').get().n,0);
        const repeated=await handleCorpusUploadIntake(submit('/publication-preview',review.reviewSha256),env);
        assert.equal(repeated.status,200);
        assert.deepEqual((await repeated.json()).copyEvidence,published.copyEvidence);
        assert.equal(count(scratch.sqlite,'corpus_publication_rehearsals'),1);
        assert.equal(sources.writes,2);
        const copyKey=scratch.sqlite.prepare('SELECT source_r2_key AS key FROM documents').get().key;
        const copied=sources.objects.get(copyKey);
        sources.objects.set(copyKey,Uint8Array.from(copied,byte=>byte^1));
        assert.equal((await handleCorpusUploadIntake(submit('/publication-preview',review.reviewSha256),env)).status,503);
        sources.objects.set(copyKey,copied);
        assert.equal((await handleCorpusUploadIntake(submit('/publication-preview',review.reviewSha256),env)).status,200);
        assert.equal(sources.writes,2);
        assert.deepEqual(scratch.sqlite.prepare('PRAGMA foreign_key_check').all(),[]);
        const {document_revision:revision}=scratch.sqlite.prepare('SELECT document_revision FROM documents WHERE id=?').get(fixture.documentId);
        scratch.sqlite.exec(readFileSync(new URL('../release/reviewed-release-draft.sql',import.meta.url),'utf8'));
        scratch.sqlite.prepare('INSERT INTO beedle_reviewed_release_draft VALUES(1,?,?,?,?,?,?)').run(fixture.documentId,revision,
            review.reviewSha256,evidence.source.sha256,id(71),'c'.repeat(64));
        const proof=scratch.sqlite.prepare(reviewedDraftProofQuery).get();
        assert.deepEqual({...proof},{documentId:fixture.documentId,reviewSha256:review.reviewSha256,sourceSha256:evidence.source.sha256,
            documentRevision:revision,ownerId:id(71),planSha256:'c'.repeat(64)});
        assert.throws(()=>scratch.sqlite.exec('UPDATE beedle_reviewed_release_draft SET document_revision=500'),/immutable/);
    } finally {target.sqlite.close();scratch.sqlite.close();}
});

test('five then ten mixed-format uploads preserve earlier approved drafts and every searchable original in a private candidate',async()=>{
    const target={shard:17,resource:id(417),...database(17,id(417))};
    const scratch=publicationCandidate();
    const live=memoryD1();
    const sources=bucket();
    target.sqlite.exec(approvalsSql);
    const env={...staged([target],sources),DB:live.DB,CORPUS_DRAFT_APPROVALS:'true',
        CORPUS_PUBLICATION_CANDIDATE_DB:scratch.DB,CORPUS_PUBLICATION_CANDIDATE_ID:scratch.resourceId};
    const candidate={...env,DB:scratch.DB,SOURCE_BUCKET:sources.binding,CORPUS_PARTITIONS_JSON:undefined};
    const seen=[];
    try{
        for(const size of [5,10]){
            const queue=[];
            for(let index=0;index<size;index++){
                const sequence=seen.length+queue.length+1;
                const citation='BATCH-REHEARSAL-'+String(sequence).padStart(2,'0');
                const title='Fictional housing decision '+citation;
                const sections=[
                    ['Index Codes','100'],['Rules','Rule 1.2'],['Ordinance','Ordinance 37.8'],
                    ['Findings of Fact','The fictional tenant documented the condition of the dwelling in the written record. '+citation],
                    ['Conclusions of Law','The decision explains the evidence and applies the stated legal provisions.']
                ];
                const word=sequence%2===0;
                const bytes=word?wordDocument(sections.flat()):strToU8(sections.map(([heading,content])=>'# '+heading+'\n\n'+content).join('\n\n'));
                const {key,requestId}=await (await handleCorpusUploadIntake(new Request(origin+'/ingest/upload-key'),env)).json();
                const response=await handleCorpusUploadIntake(upload(key,{bytes,title,citation,filename:citation+(word?'.docx':'.md')}),env);
                const receipt=await response.json();
                assert.equal(response.status,201,JSON.stringify(receipt));
                assert.equal(receipt.searchable,false);
                assert.equal(receipt.ingestionRequestId,requestId);
                assert.equal(receipt.sourceIdentity.sha256,createHash('sha256').update(bytes).digest('hex'));
                queue.push({requestId,documentId:receipt.documentId,bytes,citation});
            }
            for(const row of queue){
                const route=origin+'/ingest/requests/'+row.requestId;
                const draft=await (await handleCorpusUploadIntake(new Request(route+'/draft'),env)).json();
                assert.equal(draft.eligibleForApproval,true,JSON.stringify(draft.references));
                assert.equal(draft.citation,row.citation);
                assert.equal(draft.approval,null);
                const submit=path=>handleCorpusUploadIntake(new Request(route+path,{method:'POST',
                    headers:{'Content-Type':'application/json','X-Beedle-Reviewer':'owner@example.test'},
                    body:JSON.stringify({confirm:true,reviewSha256:draft.reviewSha256})}),env);
                assert.equal((await submit('/approval')).status,200);
                const prepared=await submit('/publication-preview');
                const result=await prepared.json();
                assert.equal(prepared.status,200,JSON.stringify(result));
                assert.equal(result.state,'private_candidate_verified');
                assert.equal(result.publicReleaseRequired,true);
                seen.push({...row,copy:result.copyEvidence});
            }
            assert.equal(count(scratch.sqlite,'corpus_publication_rehearsals'),seen.length);
            assert.equal(count(target.sqlite,'corpus_draft_approvals'),seen.length);
            assert.equal(count(live.sqlite,'documents'),0);
            for(const row of seen){
                const match=await indexedLexicalSearch(candidate,`WHERE ${trustedDocumentSql()}`,[],[row.citation],5,[row.documentId]);
                assert.ok(match.some(item=>item.documentId===row.documentId&&item.isTrustedTier===1));
                const original=scratch.sqlite.prepare('SELECT source_r2_key AS key,document_revision AS revision FROM documents WHERE id=?').get(row.documentId);
                assert.deepEqual(sources.objects.get(original.key),row.bytes);
                assert.equal(row.copy.documentRevision,original.revision);
                assert.equal(row.copy.documentId,row.documentId);
                assert.equal(row.copy.sourceVersion,(await sources.binding.get(original.key)).version);
                assert.equal(row.copy.sourceSha256,createHash('sha256').update(row.bytes).digest('hex'));
            }
        }
        assert.equal(new Set(seen.map(row=>row.documentId)).size,15);
        assert.equal(target.sqlite.prepare('SELECT COUNT(*) AS n FROM documents WHERE searchable_at IS NOT NULL').get().n,0);
        assert.equal(sources.writes,30);
        assert.deepEqual(scratch.sqlite.prepare('PRAGMA foreign_key_check').all(),[]);
    }finally{target.sqlite.close();scratch.sqlite.close();live.sqlite.close();}
});

test('disallows a false claim, a live resource, missing configuration and a shard at the storage limit before writing',async()=>{
    const impostor={shard:0,resource:id(401),...database(0,id(400))};
    const full={shard:0,resource:id(405),...database(0,id(405),9_000_000_000)};
    const sources=bucket();
    const fixture=await keyFor(0);
    try {
        for(const config of [staged([impostor],sources),staged([full],sources),{},
            staged([{...impostor,resource:id(0)}],sources),{...staged([impostor],sources),SOURCE_BUCKET:sources.binding}])
            assert.equal((await handleCorpusUploadIntake(upload(fixture.key),config)).status,503);
        assert.equal(count(impostor.sqlite,'ingestion_requests'),0);
        assert.equal(count(full.sqlite,'ingestion_requests'),0);
        assert.equal(sources.writes,0);
    } finally {impostor.sqlite.close();full.sqlite.close();}
});

test('the intake hash uses the published routing function for all partitions',async()=>{
    const coverage=new Set();
    for (let n=0;n<1024;n++) {
        const route=await routeCorpusUpload(await ingestionRequestId('decision_docx',id(n),'corpus-intake'));
        const expected=createHash('sha256').update(route.documentId).digest().readUInt32BE(0)%32;
        assert.equal(route.partitionIndex,expected);
        coverage.add(expected);
    }
    assert.equal(coverage.size,32);
});

test('one shard has one writer and gates actual allocation again after taking its lease',async()=>{
    const owner={shard:0,resource:id(480),...database(0,id(480))};
    const grown={shard:0,resource:id(481),...database(0,id(481),1_000_000,512*1024*1024)};
    const sources=bucket();
    const first=await keyFor(0), second=await keyFor(0,first.key);
    const entered=Promise.withResolvers(), unblock=Promise.withResolvers();
    const store=sources.binding.put;
    sources.binding.put=async (...args)=>{entered.resolve();await unblock.promise;return store(...args);};
    const env=staged([owner],sources);
    const active=handleCorpusUploadIntake(upload(first.key),env);
    try {
        assert.equal(await Promise.race([entered.promise.then(()=>true),active.then(()=>false)]),true);
        assert.equal((await handleCorpusUploadIntake(upload(second.key),env)).status,429);
        assert.equal((await handleCorpusUploadIntake(upload(first.key),env)).status,202);
        assert.equal(owner.sqlite.prepare('SELECT state FROM ingestion_requests WHERE request_id=?').get(second.requestId).state,'retryable');
        assert.equal(owner.sqlite.prepare('SELECT COUNT(*) n FROM documents WHERE id=?').get(second.documentId).n,0);
        assert.equal(sources.writes,0);
        unblock.resolve();
        assert.equal((await active).status,201);
        assert.equal((await handleCorpusUploadIntake(upload(second.key),env)).status,201);
        assert.equal((await handleCorpusUploadIntake(upload(first.key),staged([grown],sources))).status,503);
        assert.equal(count(grown.sqlite,'documents'),0);
        assert.equal(grown.sqlite.prepare('SELECT state FROM ingestion_requests').get().state,'retryable');
        assert.equal(sources.writes,2);
    } finally { unblock.resolve(); await active; owner.sqlite.close(); grown.sqlite.close(); }
});

test('private intake caps source size and extracted paragraph fanout before creating a draft',async()=>{
    const target={shard:0,resource:id(482),...database(0,id(482))};
    const sources=bucket();
    const fixture=await keyFor(0);
    const env=staged([target],sources);
    try {
        assert.equal((await handleCorpusUploadIntake(upload(fixture.key,{bytes:new Uint8Array(512*1024+1)}),env)).status,413);
        assert.equal(count(target.sqlite,'ingestion_requests'),0);
        const text='# Findings of Fact\n\n'+Array.from({length:2350},(_,i)=>`The synthetic facts for paragraph ${i}.`).join('\n\n');
        assert.equal((await handleCorpusUploadIntake(upload(fixture.key,{bytes:new TextEncoder().encode(text)}),env)).status,400);
        assert.equal(count(target.sqlite,'documents'),0);
        assert.equal(sources.writes,0);
    } finally {target.sqlite.close();}
});

test('a genuine SQLite page allocation failure keeps the receipt retryable and search unpublished',async()=>{
    const target={shard:0,resource:id(460),...database(0,id(460))};
    const {sqlite,DB}=target;
    const sources=bucket();
    const env=staged([target],sources);
    const {key,requestId}=await keyFor(0);
    sqlite.exec('CREATE TABLE storage_pressure (payload BLOB)');
    let oneLimit=true;
    let fullExtendedCode;
    DB.batch=async statements=>{
        const pressure=oneLimit&&statements.some(s=>/UPDATE documents SET ingestion_state = 'ready'/.test(s.sql));
        if(pressure) {
            oneLimit=false;
            const {page_count:count}=sqlite.prepare('PRAGMA page_count').get();
            assert.equal(sqlite.prepare(`PRAGMA max_page_count=${count}`).get().max_page_count,count);
        }
        sqlite.exec('BEGIN');
        try {
            const rows=statements.map(stmt=>stmt._run());
            if(pressure)sqlite.exec('INSERT INTO storage_pressure VALUES (zeroblob(8000000))');
            sqlite.exec('COMMIT');
            return rows;
        } catch(error) {
            if(error.errcode===13)fullExtendedCode=error.errcode;
            if(sqlite.isTransaction)sqlite.exec('ROLLBACK');
            throw error;
        }
    };
    try {
        const failed=await handleCorpusUploadIntake(upload(key),env);
        assert.equal(failed.status,500);
        assert.equal(fullExtendedCode,13);
        assert.equal(count(sqlite,'documents'),0);
        const status=new Request(origin+'/ingest/requests/'+requestId);
        assert.equal((await (await handleCorpusUploadIntake(status,env)).json()).state,'retryable');
        assert.equal(sources.writes,1);
        assert.equal(count(sqlite,'storage_pressure'),0);
        sqlite.prepare('PRAGMA max_page_count=2147483646').get();
        const result=await handleCorpusUploadIntake(upload(key),env);
        assert.equal(result.status,201);
        assert.equal((await result.json()).searchable,false);
        assert.equal(count(sqlite,'documents'),1);
        assert.equal(sources.writes,1);
        assert.deepEqual(sqlite.prepare('PRAGMA foreign_key_check').all(),[]);
    } finally { sqlite.close(); }
});

test('an exact intake retry removes retained text in order and reuses the original source',async()=>{
    const target={shard:0,resource:id(461),...database(0,id(461))};
    const {sqlite}=target;
    const sources=bucket();
    const env=staged([target],sources);
    const {key,requestId}=await keyFor(0);
    sqlite.exec(`CREATE TRIGGER test_abort_completion BEFORE UPDATE OF state ON ingestion_requests
        WHEN NEW.state='complete' BEGIN SELECT RAISE(ABORT,'late staging write rejected'); END;
        CREATE TRIGGER test_require_chunks_removed BEFORE DELETE ON documents
        WHEN EXISTS(SELECT 1 FROM document_chunks WHERE document_id=OLD.id)
        BEGIN SELECT RAISE(ABORT,'cleanup must remove chunks first'); END;`);
    try {
        const failure=await handleCorpusUploadIntake(upload(key),env);
        assert.equal(failure.status,500);
        assert.equal(count(sqlite,'documents'),1);
        assert.equal(sqlite.prepare('SELECT ingestion_state FROM documents').get().ingestion_state,'preparing');
        assert.equal(sqlite.prepare('SELECT result_json FROM ingestion_requests').get().result_json,null);
        assert.equal(sources.writes,1);
        // Let this fixture's already-stopped attempt become stale before the next request.
        sqlite.exec(`UPDATE ingestion_requests SET lease_expires_at='2000-01-01T00:00:00.000Z'; DROP TRIGGER test_abort_completion`);
        const response=await handleCorpusUploadIntake(upload(key),env);
        assert.equal(response.status,201);
        const completed=await response.json();
        assert.equal(completed.ingestionRequestId,requestId);
        assert.equal(completed.searchable,false);
        assert.equal(count(sqlite,'documents'),1);
        assert.equal(sources.writes,1);
        assert.deepEqual(sqlite.prepare('PRAGMA foreign_key_check').all(),[]);
    } finally {sqlite.close();}
});

test('the public Worker stays read-only even when intake bindings are present',async()=>{
    const {default:publicWorker}=loadTs('src/index.ts');
    const isolated = new Proxy({}, {get(){throw new Error('No intake storage call is allowed');}});
    const published = Array.from({length:32},()=>({
        prepare(){assert.fail('Public upload must fail before SQL');},batch(){assert.fail('Public upload must fail before SQL');},
    }));
    const env={APP_ENV:'preview',DEPLOYMENT_READY:'true',VECTOR_NAMESPACE:'beedle-docs-preview',
        CORPUS_PARTITIONS_JSON:manifest(),CORPUS_UPLOAD_TARGETS_JSON:JSON.stringify([[0,id(400)]]),
        CORPUS_UPLOAD_SOURCE_BUCKET:isolated,CORPUS_UPLOAD_DB_00:isolated,DB:published[0]};
    for(let n=1;n<32;n++)env[`CORPUS_DB_${String(n).padStart(2,'0')}`]=published[n];
    const response=await publicWorker.fetch(upload(id(44)),env,{waitUntil:()=>{}});
    assert.equal(response.status,503);
    assert.match((await response.json()).error,/read-only/);
});

test('production configuration requires all claims and exposes no public listener or live storage binding',async()=>{
    const config=JSON.parse(readFileSync(new URL('../wrangler.json',import.meta.url),'utf8'));
    const published=Object.fromEntries(['preview','production'].map((env,k)=>[env,{
        partitionManifest:manifest(k*100),sourceBucket:`published-${env}`,
        databases:Array.from({length:32},(_,i)=>({binding:i?`CORPUS_DB_${String(i).padStart(2,'0')}`:'DB',
            database_name:`published-${env}-${i}`,database_id:id(k*100+i)})),
    }]));
    const profile={worker:'beedle-isolated-intake',sourceBucket:'beedle-private-intake',
        databases:Array.from({length:32},(_,i)=>({partitionIndex:i,database_name:`intake-${i}`,database_id:id(i+400)}))};
    const deployed=buildCorpusUploadDeployment(config,published,profile,'production');
    assert.equal(deployed.workers_dev,false);
    assert.equal(deployed.preview_urls,false);
    assert.equal(deployed.routes,undefined);
    assert.equal(deployed.vars.CORPUS_PARTITIONS_JSON,published.production.partitionManifest);
    assert.equal(deployed.d1_databases.length,32);
    await inspectCorpusUploadClaims(deployed,async binding=>{
        const index=Number(binding.slice(-2));
        return [{partitionIndex:index,resourceId:id(400+index)}];
    });
    await assert.rejects(()=>inspectCorpusUploadClaims(deployed,async()=>[]),/missing its exact physical claim/);
    assert.throws(()=>buildCorpusUploadDeployment(config,published,{...profile,databases:profile.databases.slice(1)},'production'),/incomplete/);
    assert.throws(()=>buildCorpusUploadDeployment(config,published,{...profile,sourceBucket:published.preview.sourceBucket},'production'),/published bucket/);
    assert.throws(()=>buildCorpusUploadDeployment(config,published,{...profile,databases:[{...profile.databases[0],database_id:id(100)},...profile.databases.slice(1)]},'production'),/isolated/);
});
