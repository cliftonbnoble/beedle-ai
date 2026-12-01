import { createHash } from 'node:crypto';
import { bindProtectedReleaseTargets } from './protected-release-bindings.mjs';
import { composeReviewedBatch, parseCorpusPartitionManifest, reviewedBatchLimit,
    reviewedBatchPublicationPolicy } from './corpus-partition-contract.mjs';
import { assertReviewedBatchPlan, readSmokePlan } from './release-smoke.mjs';

const environments=['preview','production'];
const sha256=value=>createHash('sha256').update(value).digest('hex');
const digest=value=>typeof value==='string'&&/^[a-f0-9]{64}$/.test(value);
const version=value=>typeof value==='string'&&value.length>0&&value.length<=512;
const revision=value=>Number.isSafeInteger(value)&&value>0;

function checkApprovedOriginal({observedApproval,bytes,candidates}){
    const packet=observedApproval?.packet, source=packet?.source;
    if(observedApproval?.exactProductionApprovalObserved!==true||observedApproval.publicReleaseAuthorized!==false||
        packet?.schemaVersion!==1||packet.publicReleaseRequired!==true||!digest(packet.requestId)||
        !digest(packet.contentSha256)||!revision(packet.revision)||!source||
        !version(source.version)||!Number.isFinite(Date.parse(packet.approval?.approvedAt))||
        typeof packet.approval?.reviewer!=='string'||!packet.approval.reviewer.trim()||
        !['docx','markdown'].includes(source.format)||!(bytes instanceof Uint8Array)||!bytes.length||
        bytes.length>512*1024||source.bytes!==bytes.length||source.sha256!==sha256(bytes))
        throw Error('Expected reconciled private approval evidence and its exact original');
    const prefix=packet.requestId.slice(0,32);
    const id='doc_'+[prefix.slice(0,8),prefix.slice(8,12),prefix.slice(12,16),prefix.slice(16,20),prefix.slice(20)].join('-');
    const partitionIndex=Number.parseInt(sha256(id).slice(0,8),16)%32;
    if(packet.documentId!==id||packet.partitionIndex!==partitionIndex||
        source.download!=='/ingest/requests/'+packet.requestId+'/source'||
        sha256(JSON.stringify([1,packet.requestId,packet.revision,source.version,packet.contentSha256]))!==packet.reviewSha256)
        throw Error('The intake review, original version or partition does not match');
    const searchQuery=[packet.citation,packet.title].find(value=>typeof value==='string'&&value.trim().length>=3);
    if(!searchQuery)throw Error('The reviewed draft needs a search canary');
    for(const environment of environments){
        const copy=candidates?.[environment];
        if(copy?.documentId!==id||copy.reviewSha256!==packet.reviewSha256||copy.contentSha256!==packet.contentSha256||
            copy.sourceSha256!==source.sha256||!version(copy.sourceVersion)||!revision(copy.documentRevision))
            throw Error('The candidate copy must match the exact approved content and original');
    }
    return {packet,searchQuery,candidates};
}

function verifySuccessor(before,after,previousTarget,candidateTarget,selected,priorResourceIds,environment){
    if(after.version!==2||after.reviewedDraft||after.reviewedBatch||
        after.sourceManifestSha256===before.sourceManifestSha256||
        after.catalogVersion!==before.catalogVersion||after.catalogSha256!==before.catalogSha256)
        throw Error('Expected a new candidate manifest with the same legal catalog');
    const selections=new Map();
    for(const document of selected){
        const index=document.packet.partitionIndex;
        const list=selections.get(index)??[];
        if(document.candidates[environment].resourceId!==after.partitions[index].resourceId)
            throw Error('The candidate copy belongs to a different database');
        list.push(document.packet.documentId);
        selections.set(index,list);
    }
    const changed=[];
    for(const next of after.partitions){
        const old=before.partitions[next.index], additions=selections.get(next.index)??[];
        const oldResource=previousTarget.databases[old.index], newResource=candidateTarget.databases[next.index];
        if(next.documents!==old.documents+additions.length||next.publishedDocuments!==old.publishedDocuments+additions.length)
            throw Error('A candidate partition changed outside its approved document count');
        if(next.inheritedSeal){
            const inherited=old.inheritedSeal??before;
            if(additions.length||next.revision!==old.revision||
                newResource.database_id!==oldResource.database_id||newResource.database_name!==oldResource.database_name||
                ['restoreOwnerId','restorePlanSha256','sourceManifestSha256'].some(key=>next.inheritedSeal[key]!==inherited[key]))
                throw Error('An inherited partition must retain its physical resource and original seal');
        }else{
            if(priorResourceIds.has(newResource.database_id)||priorResourceIds.has(newResource.database_name)||
                ((additions.length||next.index===0)&&next.revision<=old.revision))
                throw Error('A replacement partition must have isolated storage and a fresh revision');
            changed.push({partitionIndex:next.index,documents:additions,priorDocuments:old.documents,
                candidateResourceId:newResource.database_id});
        }
    }
    return changed;
}

function reviewedSmoke(previous,documents){
    const plan=readSmokePlan(previous);
    if(plan.version===1)throw Error('Expected the exact phased corpus smoke plan');
    const {reviewedDraft,reviewedDocuments,...fields}=plan;
    const earlier=reviewedDraft?.documentId;
    const cases=plan.cases.map(row=>({...row,expectedTrustedDocumentIds:row.expectedTrustedDocumentIds??
        row.expectedDocumentIds.filter(id=>id===earlier)}));
    return readSmokePlan({...fields,cases,version:4,publicationPolicy:reviewedBatchPublicationPolicy,reviewedDocuments:documents});
}

export async function prepareReviewedUploadRelease({template,previous,candidate,documents,priorReviews,previousSmoke}){
    bindProtectedReleaseTargets(template,previous);
    bindProtectedReleaseTargets(template,candidate);
    if(!Array.isArray(documents)||!documents.length||documents.length>reviewedBatchLimit)
        throw Error('Select between one and ten approved originals');
    const selected=documents.map(checkApprovedOriginal);
    if(new Set(selected.map(entry=>entry.packet.documentId)).size!==selected.length)
        throw Error('The approved selection contains duplicate documents');
    const priorResourceIds=new Set(environments.flatMap(environment=>
        previous[environment].databases.flatMap(row=>[row.database_id,row.database_name])));
    const bindings={version:1}, smoke={}, replacementPartitions={}, approvalLedgers={};
    for(const environment of environments){
        if(environments.some(other=>other!==environment&&candidate[environment].sourceBucket===previous[other].sourceBucket))
            throw Error('A source bucket from the other environment cannot be reused');
        const before=parseCorpusPartitionManifest(previous[environment].partitionManifest);
        const after=parseCorpusPartitionManifest(candidate[environment].partitionManifest);
        replacementPartitions[environment]=verifySuccessor(before,after,previous[environment],candidate[environment],
            selected,priorResourceIds,environment);
        const legacy=before.reviewedBatch?.legacyPartition??before.reviewedDraft?.partitionIndex??null;
        const additions=selected.map(({packet,candidates,searchQuery})=>({documentId:packet.documentId,
            partitionIndex:packet.partitionIndex,documentRevision:candidates[environment].documentRevision,
            reviewSha256:packet.reviewSha256,sourceSha256:packet.source.sha256,searchQuery}));
        const prior=priorReviews?.[environment];
        if(!Array.isArray(prior))throw Error('Supply the independently verified prior review inventory');
        const {batch,rows}=await composeReviewedBatch(before,prior,after,additions,
            legacy!==null&&after.partitions[legacy].inheritedSeal?legacy:null);
        const raw=JSON.parse(candidate[environment].partitionManifest);
        const partitionManifest=JSON.stringify({...raw,reviewedBatch:batch});
        bindings[environment]={...candidate[environment],partitionManifest};
        smoke[environment]=reviewedSmoke(previousSmoke?.[environment],additions);
        await assertReviewedBatchPlan(smoke[environment],batch);
        approvalLedgers[environment]=rows.filter(row=>!after.partitions[row.partitionIndex].inheritedSeal);
    }
    const preview=parseCorpusPartitionManifest(bindings.preview.partitionManifest).reviewedBatch;
    const production=parseCorpusPartitionManifest(bindings.production.partitionManifest).reviewedBatch;
    if(preview.sha256!==production.sha256)throw Error('Preview and production must prove the same approved batch');
    bindProtectedReleaseTargets(template,bindings);
    const sourceCopies=selected.map(({packet,candidates})=>({
        requestId:packet.requestId,documentId:packet.documentId,partitionIndex:packet.partitionIndex,
        intakeVersion:packet.source.version,sourceSha256:packet.source.sha256,sourceBytes:packet.source.bytes,
        reviewSha256:packet.reviewSha256,contentSha256:packet.contentSha256,
        copies:Object.fromEntries(environments.map(environment=>[environment,{
            resourceId:candidates[environment].resourceId,sourceVersion:candidates[environment].sourceVersion,
            documentRevision:candidates[environment].documentRevision,
        }]))
    }));
    return {bindings,smoke,replacementPartitions,approvalLedgers,sourceCopies,publicReleaseAuthorized:false};
}
