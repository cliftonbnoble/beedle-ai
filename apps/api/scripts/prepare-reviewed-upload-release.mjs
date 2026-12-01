import { closeSync, constants, fstatSync, openSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { reviewedBatchLimit } from './lib/corpus-partition-contract.mjs';
import { prepareReviewedUploadRelease } from './lib/reviewed-upload-release.mjs';

function privateInput(file,limit){
    const fd=openSync(file,constants.O_RDONLY|constants.O_NOFOLLOW|constants.O_NONBLOCK);
    try {
        const info=fstatSync(fd);
        if(!info.isFile()||(info.mode&0o077)||info.size<1||info.size>limit)
            throw Error('Use regular private input files within the declared size limits');
        const buffer=readFileSync(fd);
        if(buffer.length!==info.size)throw Error('An input file changed during preparation');
        return buffer;
    }finally{
        closeSync(fd);
    }
}

try{
    const {values}=parseArgs({options:{request:{type:'string'},out:{type:'string'}}});
    if(!values.request||!values.out)throw Error('Supply --request and a new --out file');
    const directory=dirname(resolve(values.request));
    const json=(file,limit)=>JSON.parse(privateInput(resolve(directory,file),limit));
    const request=json(resolve(values.request),256*1024);
    if(request.version!==1||!Array.isArray(request.documents)||!request.documents.length||
        request.documents.length>reviewedBatchLimit)throw Error('Select between one and ten reconciled drafts');
    const template=JSON.parse(readFileSync(new URL('../wrangler.json',import.meta.url),'utf8'));
    const previous=json(request.previousBindings,40*1024), candidate=json(request.candidateBindings,40*1024);
    const documents=request.documents.map(document=>({
        observedApproval:json(document.approval,64*1024),
        bytes:privateInput(resolve(directory,document.original),512*1024),
        candidates:document.candidates,
    }));
    const plan=await prepareReviewedUploadRelease({template,previous,candidate,documents,
        priorReviews:request.priorReviews,previousSmoke:request.previousSmoke});
    writeFileSync(values.out,JSON.stringify(plan,null,2)+'\n',{flag:'wx',mode:0o600});
    console.log('Prepared private release inputs for '+documents.length+' reviewed documents.');
}catch(error){
    console.error(error.name==='SyntaxError'||error.name==='TypeError'||error.code?
        'Invalid private release request, input files, or output destination.':error.message);
    process.exitCode=1;
}
