// Local checks only. Supply the settings files, never the OAuth secret,
// API token or service-token secret. No provider calls, deployment or writes.
import {readPrivateInput} from './lib/private-input.mjs';
import {isDeepStrictEqual} from 'node:util';
import {pathToFileURL} from 'node:url';
import {machineSettings, operatorSettings, readWorkspaceConfig} from '../src/workspace/identity.ts';

export function checkPilot(paths) {
  try {
    if (paths.length !== 4) throw Error();
    const seen=new Set();
    const [pages,worker,operator,probe]=paths.map(path=>readPrivateInput(path,32768,seen));
    const people=readWorkspaceConfig(pages);
    const bound=readWorkspaceConfig(worker);
    const portal=operatorSettings.parse(JSON.parse(operator));
    const machine=machineSettings.parse(JSON.parse(probe));
    if (!isDeepStrictEqual(people,bound)) throw Error();
    if (people.issuer!==machine.issuer || people.issuer!==portal.issuer ||
        people.origin!==portal.memberOrigin ||
        people.audience!==machine.memberAudience || people.audience!==portal.memberAudience ||
        machine.audience===portal.audience) throw Error();
    // An operator can have a different signed subject in each application.
    // Match the configured operator link by address. Never transfer a login.
    const operators=people.members.filter(m=>m.operator);
    if (operators.length!==1 || operators[0].email!==portal.operator.email ||
        !people.members.some(m=>!m.operator)) throw Error();
    return {settingsAgree:true,members:people.members.length,hostedVerified:false};
  } catch { throw Error('Check private file permissions, preview origin, rosters and three distinct application audiences.'); }
}

// Owner-only sign-in is a smaller, separate check. The third file is an
// independently recorded invitation. Never derive it from either deployment.
export function checkSingleReader(paths) {
  try {
    if (paths.length!==3) throw Error();
    const seen=new Set();
    const [pages,bound,invitation]=paths.map(path=>readWorkspaceConfig(readPrivateInput(path,32768,seen)));
    if (pages.members.length!==1 || pages.members[0].operator ||
        !isDeepStrictEqual(pages,bound) || !isDeepStrictEqual(pages,invitation)) throw Error();
    return {settingsAgree:true,members:1,mode:'reader-only',fullPilot:false,hostedVerified:false};
  } catch { throw Error('Check private file permissions, owner invitation and both single-reader settings.'); }
}

// Each invitation pins a single independently verified identity to this
// application's issuer, audience and hostname. Keep the owner in slot zero.
export function checkTwoReaders(paths) {
  try {
    if (paths.length!==4) throw Error();
    const seen=new Set();
    const [pages,bound,owner,guest]=paths.map(path=>readWorkspaceConfig(readPrivateInput(path,32768,seen)));
    if (pages.pilotMode!=='two-readers' || !isDeepStrictEqual(pages,bound)) throw Error();
    const {pilotMode,members,...app}=pages;
    if (!isDeepStrictEqual(owner,{...app,members:[members[0]]}) ||
        !isDeepStrictEqual(guest,{...app,members:[members[1]]})) throw Error();
    return {settingsAgree:true,members:2,mode:pilotMode,fullPilot:false,hostedVerified:false};
  } catch { throw Error('Check private file permissions, both reader invitations and both pilot settings.'); }
}

if (process.argv[1] && import.meta.url===pathToFileURL(process.argv[1]).href) {
  try {
    const result=process.argv[2]==='--single-reader' ? checkSingleReader(process.argv.slice(3))
      : process.argv[2]==='--two-readers' ? checkTwoReaders(process.argv.slice(3))
      : checkPilot(process.argv.slice(2));
    console.log(JSON.stringify(result));
  }
  catch (error) { console.error(error.message); process.exitCode=1; }
}
