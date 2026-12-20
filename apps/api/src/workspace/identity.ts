import { createRemoteJWKSet, jwtVerify, type JWTVerifyGetKey } from 'jose';
import { z } from 'zod';

// Private, independently provisioned on the Pages gateway and its bound API.
// A matching Access email alone must never claim an existing account.
export const audience = z.string().regex(/^[a-f0-9]{64}$/);
export const member = z.object({
  subject: z.string().trim().min(1).max(256),
  email: z.string().email().transform(value => value.toLowerCase()),
  name: z.string().trim().min(1).max(80),
  operator: z.boolean().default(false)
}).strict();
export const teamIssuer = z.string().regex(/^https:\/\/[a-z0-9](?:[a-z0-9-]{0,60}[a-z0-9])?\.cloudflareaccess\.com$/);
const previewOrigin = z.string().regex(/^https:\/\/[a-z0-9][a-z0-9-]{0,61}\.beedle-ai\.pages\.dev$/);

export const machineSettings = z.object({
  issuer: teamIssuer, audience, memberAudience: audience,
  clientId: z.string().regex(/^[a-f0-9]{32}\.access$/)
}).strict().refine(c => c.audience !== c.memberAudience);

export const operatorSettings = z.object({
  issuer: teamIssuer, audience, memberAudience: audience,
  memberOrigin: previewOrigin, operator: member
}).strict().refine(c => c.audience !== c.memberAudience && c.operator.operator);

// The isolated pilot defaults to the owner alone. Adding a second reader
// requires explicit agreement on both sides of the private service binding.
const ownerOrigin = 'https://owner.beedle-owner-pilot.pages.dev';
const config = z.object({
  issuer: teamIssuer,
  origin: z.union([previewOrigin,z.literal(ownerOrigin)]),
  audience,
  pilotMode: z.literal('two-readers').optional(),
  members: z.array(member).min(1).max(50)
}).strict().refine(({origin,members,pilotMode}) =>
  (origin === ownerOrigin
    ? members.length === (pilotMode === 'two-readers' ? 2 : 1) && members.every(m => !m.operator)
    : pilotMode === undefined) &&
  new Set(members.map(m => m.subject)).size === members.length &&
  new Set(members.map(m => m.email)).size === members.length, 'Ambiguous roster');

export type WorkspaceConfig = z.infer<typeof config>;
export function readWorkspaceConfig(raw: unknown): WorkspaceConfig {
  if (typeof raw !== 'string' || raw.length > 32_768) throw new Error('Missing workspace configuration');
  try { return config.parse(JSON.parse(raw)); }
  catch { throw new Error('Invalid workspace configuration'); }
}

// Build-time pins are supplied by the private packager only. A binding or a
// request header cannot turn a preview into the production entry point.
type Release = {target:'preview'|'production'; revision:string; roster:string; corpus:string; audience:string};
declare const __BEEDLE_PRIVATE_RELEASE__: Release | undefined;
export const release=typeof __BEEDLE_PRIVATE_RELEASE__==='undefined' ? undefined : __BEEDLE_PRIVATE_RELEASE__;
const productionRoster=z.object({
  issuer:teamIssuer, audience, origin:z.literal('https://beedle-ai.pages.dev'),
  members:z.array(member).min(2).max(50)
}).strict().refine(({members})=>members.filter(m=>m.operator).length===1 &&
  new Set(members.map(m=>m.email)).size===members.length &&
  new Set(members.map(m=>m.subject)).size===members.length);

export async function matchesPin(value:unknown, expected:string) {
  if(typeof value!=='string' || value.length>65536)return false;
  const bytes=await crypto.subtle.digest('SHA-256',new TextEncoder().encode(value));
  return Array.from(new Uint8Array(bytes),v=>v.toString(16).padStart(2,'0')).join('')===expected;
}
export async function runtimeConfig(raw:unknown):Promise<WorkspaceConfig> {
  if(!release)return readWorkspaceConfig(raw);
  if(typeof raw!=='string'||raw.length>32768||!await matchesPin(raw,release.roster))throw Error('Roster mismatch');
  const parsed:WorkspaceConfig=release.target==='production'?productionRoster.parse(JSON.parse(raw)):readWorkspaceConfig(raw);
  if(parsed.issuer!=='https://clifton23.cloudflareaccess.com'||!await matchesPin(parsed.audience,release.audience)||
     (release.target==='preview'&&parsed.pilotMode!=='two-readers'))throw Error('Unexpected workspace');
  return parsed;
}

// Only public verification keys are shared across requests. No token, principal
// or permission is stored in the cache.
let cached: {issuer: string; keys: JWTVerifyGetKey} | undefined;
export function remoteKeys(issuer: string) {
  if (!cached || cached.issuer !== issuer) {
    cached = {issuer, keys: createRemoteJWKSet(new URL('/cdn-cgi/access/certs', issuer), {
      timeoutDuration: 3_000, cooldownDuration: 30_000, cacheMaxAge: 300_000
    })};
  }
  return cached.keys;
}

export const assertionHeader = 'Cf-Access-Jwt-Assertion';
export async function resolveMember(request: Request, settings: WorkspaceConfig, key?: JWTVerifyGetKey, lifetimeSeconds=28800) {
  const token = request.headers.get(assertionHeader);
  if (!token || token.length > 16_384 || token.includes(',')) return null;
  const {issuer, audience, origin} = settings;
  try {
    const {payload, protectedHeader} = await jwtVerify(token, key ?? remoteKeys(issuer), {
      issuer, audience, algorithms: ['RS256'], requiredClaims: ['sub','iat','exp','email','type'],
      maxTokenAge: lifetimeSeconds, clockTolerance: 0
    });
    if (!protectedHeader.kid || (Array.isArray(payload.aud) && payload.aud.length !== 1) || payload.type !== 'app' || payload.common_name !== undefined ||
        typeof payload.email !== 'string' || !payload.sub || !payload.exp ||
        payload.exp <= (payload.iat ?? 0) || payload.exp - (payload.iat ?? 0) > lifetimeSeconds) return null;
    const email = payload.email.toLowerCase();
    const entry = settings.members.find(m => m.subject === payload.sub && m.email === email);
    if (!entry) return null;
    const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(
      JSON.stringify(['beedle-workspace-v1', issuer, origin, audience, entry.subject])
    ));
    const account = Array.from(new Uint8Array(digest), b => b.toString(16).padStart(2, '0')).join('');
    return {account, name: entry.name, operator: entry.operator, expiresAt: payload.exp * 1000};
  } catch {
    // Verification failures, including unavailable keys, never grant access.
    return null;
  }
}
export type Member = NonNullable<Awaited<ReturnType<typeof resolveMember>>>;
