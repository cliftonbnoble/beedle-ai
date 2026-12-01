import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { mkdtempSync,readFileSync,rmSync,statSync,writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';
import { protectedBindingsFixture } from './helpers/protected-release-bindings-fixture.mjs';
import { prepareReviewedUploadRelease } from '../scripts/lib/reviewed-upload-release.mjs';
import { parseCorpusPartitionManifest } from '../scripts/lib/corpus-partition-contract.mjs';

const template=JSON.parse(readFileSync(new URL('../wrangler.json',import.meta.url),'utf8'));
const sha=value=>createHash('sha256').update(value).digest('hex');
const environments=['preview','production'];
const smoke={version:2,capability:'lexical_only',corpusMode:'trusted_plus_provisional',
    publicationPolicy:'unreviewed-provisional-v1',cases:[
        {id:'positive',category:'positive',query:'retained decision',filters:{approvedOnly:false},expectedDocumentIds:['fixture-retained']},
        {id:'negative',category:'negative',query:'no matching fixture',filters:{approvedOnly:false},expectedDocumentIds:[]},
        {id:'filtered',category:'filtered',query:'retained decision',filters:{approvedOnly:false,jurisdiction:'Fixture'},expectedDocumentIds:['fixture-retained']},
    ],sources:[{documentId:'fixture-retained',sha256:sha('retained original')}]
};

function fixture(size=10){
    const previous=protectedBindingsFixture(template);
    const candidate=structuredClone(previous);
    const documents=Array.from({length:size},(_,index)=>{
        const requestId=sha('request '+index), bytes=Buffer.from('Fictional source '+index);
        const documentId='doc_'+requestId.slice(0,32).match(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/).slice(1).join('-');
        const partitionIndex=Number.parseInt(sha(documentId).slice(0,8),16)%32;
        const source={format:'markdown',version:'original version '+index,bytes:bytes.length,sha256:sha(bytes),
            download:'/ingest/requests/'+requestId+'/source'};
        const contentSha256=sha('extracted '+index),reviewSha256=sha(JSON.stringify([1,requestId,1,source.version,contentSha256]));
        const packet={schemaVersion:1,publicReleaseRequired:true,requestId,documentId,partitionIndex,
            revision:1,contentSha256,reviewSha256,source,citation:'Fictional '+index,
            approval:{reviewer:'reviewer@example.test',approvedAt:'2026-11-30T10:00:00Z'}};
        return{bytes,candidates:{},observedApproval:{exactProductionApprovalObserved:true,publicReleaseAuthorized:false,packet}};
    });
    for(const environment of environments){
        const before=JSON.parse(previous[environment].partitionManifest);
        const affected=new Map();
        for(const document of documents){
            const {partitionIndex}=document.observedApproval.packet;
            affected.set(partitionIndex,(affected.get(partitionIndex)??0)+1);
        }
        const replacement=candidate[environment];
        const {sourceManifestSha256,restoreOwnerId,restorePlanSha256}=before;
        const next={...before,version:2,sourceManifestSha256:sha('next sources '+environment),
            restoreOwnerId:crypto.randomUUID(),restorePlanSha256:sha('next plan '+environment),
            documents:before.documents+size,publishedDocuments:before.publishedDocuments+size,
            inheritedSeals:[{sourceManifestSha256,restoreOwnerId,restorePlanSha256}],
            partitions:before.partitions.map(({index,documents,publishedDocuments,revision})=>{
                const count=affected.get(index)??0;
                const fresh=index===0||count>0;
                if(fresh)Object.assign(replacement.databases[index],{database_name:'next-'+environment+'-'+index,database_id:crypto.randomUUID()});
                return[documents+count,publishedDocuments+count,revision+(fresh?1:0),replacement.databases[index].database_id,fresh?null:0];
            })
        };
        replacement.partitionManifest=JSON.stringify(next);
        replacement.collectionInventory=JSON.stringify({inventoryDocuments:next.documents,sourceManifestSha256:next.sourceManifestSha256,
            restorePlanSha256:next.restorePlanSha256});
        for(const document of documents){
            const {documentId,reviewSha256,contentSha256,source,partitionIndex}=document.observedApproval.packet;
            document.candidates[environment]={documentId,reviewSha256,contentSha256,sourceSha256:source.sha256,
                sourceVersion:environment+' version for '+partitionIndex,documentRevision:3,
                resourceId:replacement.databases[partitionIndex].database_id};
        }
    }
    return{template,previous,candidate,documents,priorReviews:{preview:[],production:[]},
        previousSmoke:{preview:smoke,production:smoke}};
}

test('private release CLI preserves the existing corpus and plans the same ten reviews for both environments',()=>{
    const input=fixture();
    const dir=mkdtempSync(join(tmpdir(),'beedle-reviewed-plan-'));
    try{
        const write=(name,bytes)=>writeFileSync(join(dir,name),bytes,{flag:'wx',mode:0o600});
        const json=(name,value)=>write(name,JSON.stringify(value));
        json('before.json',input.previous);
        json('candidate.json',input.candidate);
        const documents=input.documents.map(({bytes,observedApproval,candidates},index)=>{
            const approval='approval-'+index+'.json',original='original-'+index+'.md';
            json(approval,observedApproval);write(original,bytes);
            return{approval,original,candidates};
        });
        json('request.json',{version:1,previousBindings:'before.json',candidateBindings:'candidate.json',documents,
            priorReviews:input.priorReviews,previousSmoke:input.previousSmoke});
        const script=fileURLToPath(new URL('../scripts/prepare-reviewed-upload-release.mjs',import.meta.url));
        const releasePath=join(dir,'prepared.json'),args=[script,'--request',join(dir,'request.json'),'--out',releasePath];
        const result=execFileSync(process.execPath,args,{encoding:'utf8'});
        assert.match(result,/10 reviewed documents/);
        assert.throws(()=>execFileSync(process.execPath,args,{stdio:'pipe'}),/Invalid private release request/);
        const plan=JSON.parse(readFileSync(releasePath));
        assert.equal(statSync(releasePath).mode&0o777,0o600);
        assert.equal(plan.publicReleaseAuthorized,false);
        assert.equal(plan.sourceCopies.length,10);
        assert.ok(plan.sourceCopies.every(row=>row.intakeVersion&&row.copies.preview.sourceVersion!==row.copies.production.sourceVersion));
        const preview=parseCorpusPartitionManifest(plan.bindings.preview.partitionManifest);
        const production=parseCorpusPartitionManifest(plan.bindings.production.partitionManifest);
        assert.equal(preview.reviewedBatch.sha256,production.reviewedBatch.sha256);
        assert.notEqual(preview.reviewedBatch.inventorySha256,production.reviewedBatch.inventorySha256);
        for(const environment of environments){
            const manifest=parseCorpusPartitionManifest(plan.bindings[environment].partitionManifest);
            assert.equal(manifest.publishedDocuments,42);
            assert.equal(plan.smoke[environment].reviewedDocuments.length,10);
            assert.deepEqual(plan.smoke[environment].sources,smoke.sources);
            assert.equal(plan.approvalLedgers[environment].length,10);
            assert.deepEqual(plan.replacementPartitions[environment].flatMap(row=>row.documents).sort(),
                input.documents.map(row=>row.observedApproval.packet.documentId).sort());
        }
    }finally{rmSync(dir,{recursive:true,force:true});}
});

test('release preparation rejects stale approval bytes, mixed copies, and changed inherited or extra documents',async()=>{
    const input=fixture(5);
    const changes=[
        [plan=>plan.documents[0].bytes[0]^=1,/exact original/],
        [plan=>plan.documents[0].observedApproval.packet.source.version='different version',/review, original version/],
        [plan=>plan.documents[0].candidates.preview.contentSha256=sha('different extraction'),/approved content/],
        [plan=>plan.documents[0].candidates.production.resourceId=crypto.randomUUID(),/different database/],
        [plan=>plan.documents[1]=plan.documents[0],/duplicate documents/],
        [plan=>{
            const target=plan.candidate.production, manifest=JSON.parse(target.partitionManifest);
            const index=manifest.partitions.findIndex(row=>row[4]!==null);
            manifest.partitions[index][2]++;
            target.partitionManifest=JSON.stringify(manifest);
        },/original seal/],
        [plan=>{
            const target=plan.candidate.preview, manifest=JSON.parse(target.partitionManifest);
            manifest.partitions[0][0]++;
            manifest.partitions[0][1]++;
            manifest.documents++;manifest.publishedDocuments++;
            target.partitionManifest=JSON.stringify(manifest);
            target.collectionInventory=JSON.stringify({...JSON.parse(target.collectionInventory),inventoryDocuments:manifest.documents});
        },/approved document count/],
    ];
    for(const [mutate,message] of changes){
        const candidate=structuredClone(input);
        mutate(candidate);
        await assert.rejects(prepareReviewedUploadRelease(candidate),message);
    }
});
