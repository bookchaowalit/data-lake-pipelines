// meta-capture: the owner's private Telegram bot for Meta posts (spec docs/specs/meta-intake.md).
// POST /telegram stores one landing JSON per message (plus screenshots) in R2 under
// <LAKE_PREFIX>/meta/landing/; the x-lakehouse cron parses, merges, OCRs and labels them.
// Logs carry the event, update id and counts only: never text, links or images.
// Property posts get an instant lead reply and a lead record (spec docs/specs/property-leads.md, src/property.ts).
import { classify, contactsOf, isLead, leadReply, linksSplit, postKey, profileKey } from './property';

export interface Env {
  LAKE: R2Bucket;
  META_CAPTURE_BOT_TOKEN: string;
  META_CAPTURE_WEBHOOK_SECRET: string;
  META_CAPTURE_CHAT_IDS: string;
  LAKE_PREFIX?: string;
  // Tier 2 of the poster (name, phones, LINE IDs): "on" only after the owner signs the LIA in property-leads.md.
  PROPERTY_LEAD_CONTACTS?: string;
  CF_VERSION_METADATA?: { id: string };
}

interface Entity { type: string; offset: number; length: number; url?: string }
interface PhotoSize { file_id: string; file_size?: number }
interface TelegramMessage {
  message_id: number;
  date: number;
  chat: { id: number };
  from?: { id: number; is_bot?: boolean };
  text?: string;
  caption?: string;
  entities?: Entity[];
  caption_entities?: Entity[];
  photo?: PhotoSize[];
  document?: { file_id: string; mime_type?: string; file_size?: number };
  media_group_id?: string;
  reply_to_message?: TelegramMessage;
}
interface TelegramUpdate { update_id: number; message?: TelegramMessage }

const MAX_IMAGE_BYTES = 10_000_000;
const TELEGRAM_TIMEOUT_MS = 8_000;
const CAPTURE_ID = /tg-[0-9a-f]{8}-g?\d+/;
const ICT_OFFSET_MS = 7 * 3_600_000;

function log(env: Env, event: string, fields: Record<string, unknown> = {}): void {
  console.log(JSON.stringify({ event, ...fields, version: env.CF_VERSION_METADATA?.id ?? 'unknown' }));
}

const errorName = (error: unknown) =>
  error instanceof Error && /^[A-Za-z][A-Za-z0-9_]{0,39}$/.test(error.name) ? error.name : 'unknown';

function safeEqual(a: string, b: string): boolean {
  const x = new TextEncoder().encode(a);
  const y = new TextEncoder().encode(b);
  let diff = x.length ^ y.length;
  for (let i = 0; i < Math.max(x.length, y.length); i++) diff |= (x[i] ?? 0) ^ (y[i] ?? 0);
  return diff === 0;
}

async function chatHash(chatId: number): Promise<string> {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(`meta-capture:${chatId}`));
  return [...new Uint8Array(digest).slice(0, 4)].map((b) => b.toString(16).padStart(2, '0')).join('');
}

export function ictDate(unixSeconds: number): string {
  return new Date(unixSeconds * 1000 + ICT_OFFSET_MS).toISOString().slice(0, 10);
}

/** Links in the message: Telegram url / text_link entities (UTF-16 offsets, as JS strings use). */
export function linksOf(text: string, entities: Entity[] = []): string[] {
  const out: string[] = [];
  for (const e of entities) {
    if (e.type === 'text_link' && e.url) out.push(e.url);
    else if (e.type === 'url') out.push(text.slice(e.offset, e.offset + e.length));
  }
  return [...new Set(out)];
}

const FOLD: Record<string, string> = { 'fb.com': 'facebook.com', 'instagr.am': 'instagram.com', 'threads.net': 'threads.com' };
const PLATFORM: Record<string, string> = { 'facebook.com': 'facebook', 'fb.watch': 'facebook', 'instagram.com': 'instagram', 'threads.com': 'threads' };

function hostOf(url: string): string {
  try {
    let host = new URL(url).hostname.toLowerCase();
    for (const p of ['www.', 'm.', 'web.', 'mbasic.', 'touch.', 'business.']) if (host.startsWith(p)) host = host.slice(p.length);
    return FOLD[host] ?? host;
  } catch {
    return '';
  }
}

/** A light guess for the reply only; the cron's parser (meta.py) is the one that is stored. */
export function describe(text: string, links: string[]): { platform: string; surface: string; authorIgnored: boolean } {
  const meta = links.find((u) => PLATFORM[hostOf(u)]);
  const tags = new Set([...text.matchAll(/(?<![\w#])#([^\s#]+)/g)].map((m) => m[1].toLowerCase()));
  let platform = meta ? PLATFORM[hostOf(meta)] : tags.has('ig') ? 'instagram' : tags.has('threads') ? 'threads' : 'unknown';
  let surface = tags.has('g') ? 'group' : tags.has('feed') ? 'feed' : tags.has('page') ? 'page' : tags.has('profile') ? 'profile' : 'unknown';
  if (surface === 'unknown' && meta) {
    try {
      if (new URL(meta).pathname.startsWith('/groups/')) surface = 'group';
    } catch { /* not a URL */ }
  }
  return { platform, surface, authorIgnored: surface === 'group' && tags.has('author') };
}

async function telegram(env: Env, method: string, body: Record<string, unknown>): Promise<Response> {
  return fetch(`https://api.telegram.org/bot${env.META_CAPTURE_BOT_TOKEN}/${method}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(TELEGRAM_TIMEOUT_MS),
  });
}

/** 'ok'; 'retry' when Telegram definitely did not send it (429 or 5xx); 'failed' for any other refusal
 *  (retrying cannot help); 'unknown' on a network error or timeout (it may have been sent: never resent). */
async function reply(env: Env, msg: TelegramMessage, text: string): Promise<'ok' | 'retry' | 'failed' | 'unknown'> {
  try {
    const r = await telegram(env, 'sendMessage', { chat_id: msg.chat.id, text, disable_web_page_preview: true,
      reply_parameters: { message_id: msg.message_id, allow_sending_without_reply: true } });
    if (r.ok) return 'ok';
    log(env, 'reply_failed', { status: r.status });
    return r.status === 429 || r.status >= 500 ? 'retry' : 'failed';
  } catch (error) {
    log(env, 'reply_failed', { error: errorName(error) });
    return 'unknown';
  }
}

class ReplyFailed extends Error {
  override name = 'ReplyFailed';
}

class TransientTelegram extends Error {
  override name = 'TransientTelegram';
}

const transient = (status: number) => status === 429 || status >= 500;

/** Download one Telegram file; null when it is too big or Telegram refuses for good. A 429/5xx or a network
 *  error throws, so the update is answered 500 and resent before any landing file is written. */
async function download(env: Env, fileId: string): Promise<ArrayBuffer | null> {
  let r: Response;
  try {
    r = await telegram(env, 'getFile', { file_id: fileId });
  } catch {
    throw new TransientTelegram();
  }
  if (transient(r.status)) throw new TransientTelegram();
  if (!r.ok) return null;
  const info = (await r.json()) as { ok?: boolean; result?: { file_path?: string; file_size?: number } };
  const path = info.result?.file_path;
  if (!info.ok || !path || (info.result?.file_size ?? 0) > MAX_IMAGE_BYTES) return null;
  let f: Response;
  try {
    f = await fetch(`https://api.telegram.org/file/bot${env.META_CAPTURE_BOT_TOKEN}/${path}`, { signal: AbortSignal.timeout(TELEGRAM_TIMEOUT_MS) });
  } catch {
    throw new TransientTelegram();
  }
  if (transient(f.status)) throw new TransientTelegram();
  if (!f.ok) return null;
  const data = await f.arrayBuffer();
  return data.byteLength > MAX_IMAGE_BYTES ? null : data;
}

function landingKey(env: Env, rel: string): string {
  const prefix = (env.LAKE_PREFIX ?? '').replace(/^\/+|\/+$/g, '');
  return [prefix, 'meta', rel].filter(Boolean).join('/');
}

/** Write once: false when the key already exists (Telegram resent the update). */
async function putNew(env: Env, key: string, body: ArrayBuffer | string, contentType: string): Promise<boolean> {
  const r = await env.LAKE.put(key, body, { onlyIf: { etagDoesNotMatch: '*' }, httpMetadata: { contentType } });
  return r !== null;
}

function leadKey(env: Env, captureId: string): string {
  return landingKey(env, `leads/property/${captureId}.json`);
}

function tombstoneKey(env: Env, captureId: string): string {
  return landingKey(env, `leads/property/deleted/${captureId}`);
}

async function sha(text: string): Promise<string> {
  const d = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(text));
  return [...new Uint8Array(d)].map((b) => b.toString(16).padStart(2, '0')).join('');
}

// Opt-out keys: the post (canonical link), the poster's profile (canonical link) and the post's text (normalised).
// Each key has an index of its leads and, after an opt-out, a tombstone, so every copy is found without a scan
// and none comes back: a share link that hashes differently from the post still shares the text or profile.
type KeyKind = 'post' | 'profile' | 'content';
type Keys = Partial<Record<KeyKind, string>>;
const KINDS: KeyKind[] = ['post', 'profile', 'content'];
const keyIndex = (env: Env, kind: KeyKind, h: string) => landingKey(env, `leads/property/by-${kind}/${h}/`);
const keyTombstone = (env: Env, kind: KeyKind, h: string) => landingKey(env, `leads/property/deleted-${kind}/${h}`);

/** Text with links, #tags, punctuation and spacing removed; null when too short to identify a post. */
export function contentKey(text: string): string | null {
  // The post's own words only: links, the team's #note / #g / #author values (to the end of the line or the next
  // #tag, as meta.py reads them), other #tags, punctuation and spacing are dropped.
  // Links with or without a scheme (Telegram url entities may come without one).
  const body = text.replace(/(?:https?:\/\/|\b(?:www|m|web|l)\.)\S+|\b[\w-]+(?:\.[\w-]+)*\.(?:com|net|me|watch|am|th)\/\S*/gi, ' ')
    .replace(/(?<![\w#])#(note|g|author)[ \t]+[^\n#]*/gi, ' ')
    .replace(/(?<![\w#])#\S+/g, ' ')
    .toLowerCase().replace(/[\s\p{P}\p{S}]+/gu, '');
  // 40 letters: a short template ("หาคอนโดเช่า ห้วยขวาง") from two people must not share a key.
  return body.length >= 40 ? body : null;
}

async function keysOf(text: string, postUrl: string | null, profileUrl: string | null): Promise<Keys> {
  const keys: Keys = {};
  const post = postKey(postUrl);
  const profile = profileKey(profileUrl);
  const content = contentKey(text);
  if (post) keys.post = await sha(post);
  if (profile) keys.profile = await sha(profile);
  if (content) keys.content = await sha(content);
  return keys;
}

/** Keys of a lead or tombstone, reading the first release's single post_hash too. */
function keysFrom(body: { keys?: Keys; post_hash?: string | null } | null): Keys {
  const keys: Keys = { ...(body?.keys ?? {}) };
  if (!keys.post && body?.post_hash) keys.post = body.post_hash;
  return keys;
}

async function readJson<T>(env: Env, key: string): Promise<T | null> {
  const obj = await env.LAKE.get(key);
  if (!obj) return null;
  try {
    return (await obj.json()) as T;
  } catch {
    return null;
  }
}

/** Two leads by different known posters never match on text alone (a shared template). */
const conflictingPoster = (a: Keys, b: Keys) => Boolean(a.profile && b.profile && a.profile !== b.profile);

/** True when this capture, or any of its keys, was deleted with #del. A text tombstone does not block a lead from
 *  a different known poster. */
async function deleted(env: Env, captureId: string, keys: Keys): Promise<boolean> {
  return (await deletedBy(env, captureId, keys)) !== null;
}

/** How this capture is deleted: 'capture' or 'post'/'profile' (strong), 'content' (text only), or null. */
async function deletedBy(env: Env, captureId: string, keys: Keys): Promise<'capture' | KeyKind | null> {
  if (await env.LAKE.head(tombstoneKey(env, captureId))) return 'capture';
  for (const kind of KINDS) {
    const h = keys[kind];
    if (!h) continue;
    if (kind === 'content') {
      const stone = await readJson<{ profile?: string | null }>(env, keyTombstone(env, kind, h));
      if (stone && !conflictingPoster(keys, { profile: stone.profile ?? undefined })) return kind;
      if (!stone && (await env.LAKE.head(keyTombstone(env, kind, h)))) return kind;
    } else if (await env.LAKE.head(keyTombstone(env, kind, h))) {
      return kind;
    }
  }
  return null;
}

async function tombstone(env: Env, keys: Keys): Promise<void> {
  for (const kind of KINDS) {
    const h = keys[kind];
    if (!h) continue;
    const body = kind === 'content' ? JSON.stringify({ profile: keys.profile ?? null }) : '';
    await env.LAKE.put(keyTombstone(env, kind, h), body, { httpMetadata: { contentType: 'application/json' } });
  }
}

/** #del: the capture tombstone first (it records the keys, so a retry after a partial failure finishes the job),
 *  then every lead sharing a key, from any team chat: an opt-out covers every copy the team kept. A copy found
 *  through a key gets its own keys tombstoned too (a share link stays blocked) and is returned, so the caller
 *  asks the cron to delete it as well. Only chats in META_CAPTURE_CHAT_IDS reach this. */
async function deleteLeads(env: Env, captureId: string, onCopy: (other: string) => Promise<void>): Promise<void> {
  let keys = keysFrom(await readJson(env, tombstoneKey(env, captureId)));
  if (!Object.keys(keys).length) keys = keysFrom(await readJson(env, leadKey(env, captureId)));
  await env.LAKE.put(tombstoneKey(env, captureId), JSON.stringify({ keys }), { httpMetadata: { contentType: 'application/json' } });
  await env.LAKE.delete(leadKey(env, captureId));
  await tombstone(env, keys);
  // Work list: the lead's own keys, then the post key of every copy found (one level: a copy's profile found
  // through a text match is never followed).
  const work: [KeyKind, string][] = KINDS.filter((k) => keys[k]).map((k) => [k, keys[k] as string]);
  const seen = new Set(work.map(([k, h]) => `${k}:${h}`));
  while (work.length) {
    const [kind, h] = work.shift()!;
    const prefix = keyIndex(env, kind, h);
    let cursor: string | undefined;
    do {
      const page = await env.LAKE.list({ prefix, cursor });
      for (const obj of page.objects) {
        const other = obj.key.slice(prefix.length);
        if (other === captureId) { // the lead itself: its tombstone already holds the keys
          await env.LAKE.delete(obj.key);
          continue;
        }
        // The index entry carries the copy's profile, so a lead still being written is compared too.
        const entry = await readJson<{ profile?: string | null }>(env, obj.key);
        const otherKeys = keysFrom(await readJson(env, leadKey(env, other)));
        const otherProfile = otherKeys.profile ?? entry?.profile ?? undefined;
        if (kind === 'content' && conflictingPoster(keys, { profile: otherProfile })) continue; // another poster
        // A copy found by its text alone is a weak match: its lead goes, but its raw data, its post key and any
        // further shares are touched only when the same poster is known on both sides.
        const strong = kind !== 'content' || Boolean(keys.profile && otherProfile === keys.profile);
        if (strong) await onCopy(other); // the cron request first, while the index still finds this copy on a retry
        await env.LAKE.put(tombstoneKey(env, other), JSON.stringify({ keys: otherKeys }), { httpMetadata: { contentType: 'application/json' } });
        if (strong) await tombstone(env, { post: otherKeys.post });
        if (strong && otherKeys.post && !seen.has(`post:${otherKeys.post}`)) {
          seen.add(`post:${otherKeys.post}`);
          work.push(['post', otherKeys.post]);
        }
        await env.LAKE.delete(leadKey(env, other));
        await env.LAKE.delete(obj.key);
      }
      cursor = page.truncated ? page.cursor : undefined;
    } while (cursor);
  }
}

/** The lead record (write-once) and the reply text, or null when the capture is not a property post. */
async function propertyLead(env: Env, msg: TelegramMessage, id: string, text: string, links: string[]): Promise<string | null> {
  const lead = classify(text);
  if (!isLead(text, lead)) return null;
  const split = linksSplit(links);
  const keys = await keysOf(text, split.post_url, split.profile_url);
  if (await deleted(env, id, keys)) return null; // deleted with #del: never written again
  const contactsOn = (env.PROPERTY_LEAD_CONTACTS ?? '').trim().toLowerCase() === 'on';
  const contacts = contactsOn ? contactsOf(text) : null;
  const author = contactsOn ? (text.match(/(?<![\w#])#author\s+([^\n#]{1,80})/i)?.[1].trim() ?? null) : null;
  const rec = {
    v: 1, kind: 'property_lead', capture_id: id, date: msg.date, ...lead,
    // The median shown in the reply is kept, so a later read sees what the bot said even after Gold changes.
    areas: lead.areas.map((a) => ({ district: a.district, province: a.province, median: a.median, station: a.station ?? null })),
    post_url: split.post_url, profile_url: split.profile_url, keys,
    // Tier 2 stays null unless PROPERTY_LEAD_CONTACTS=on.
    author_name: author, contact: contacts,
  };
  // The index entries first, so a #del that starts now finds this lead; then the lead; then check again.
  for (const kind of KINDS) {
    const h = keys[kind];
    if (h) await env.LAKE.put(`${keyIndex(env, kind, h)}${id}`, JSON.stringify({ profile: keys.profile ?? null }),
      { httpMetadata: { contentType: 'application/json' } });
  }
  await putNew(env, leadKey(env, id), JSON.stringify(rec), 'application/json');
  if (await deleted(env, id, keys)) { // a #del landed while this was written
    await env.LAKE.delete(leadKey(env, id));
    return null;
  }
  return leadReply(lead, split, id, contacts);
}

function captureIdOf(hash: string, msg: TelegramMessage): string {
  return msg.media_group_id ? `tg-${hash}-g${msg.media_group_id}` : `tg-${hash}-${msg.message_id}`;
}

async function handleDelete(env: Env, msg: TelegramMessage, hash: string): Promise<string> {
  const target = msg.reply_to_message;
  let id: string | undefined;
  if (target?.from?.is_bot) id = (target.text ?? '').match(CAPTURE_ID)?.[0];
  else if (target) id = captureIdOf(hash, target);
  if (!id || !id.startsWith(`tg-${hash}-`)) {
    await reply(env, msg, 'ลบไม่ได้: ตอบกลับ (reply) ข้อความยืนยันของบอต หรือโพสต์ที่ส่งไว้ แล้วพิมพ์ #del');
    return 'delete_refused';
  }
  // An opt-out or a wrong lead: the lead goes at once (the cron handles the capture itself), with every other
  // lead of the same post (the cron merges shares of one post), and a tombstone stops a resent update or a
  // write in flight from bringing it back.
  // Copies found by key lose their lead in every chat. The cron is asked to delete raw and curated rows only for
  // copies this chat captured itself: another chat's raw data is never removed on a key match alone.
  await deleteLeads(env, id, async (other) => {
    if (!other.startsWith(`tg-${hash}-`)) return;
    const extra = { v: 1, kind: 'delete', capture_id: other, message_id: msg.message_id, chat_hash: hash, date: msg.date, via: id };
    await env.LAKE.put(landingKey(env, `landing/meta_capture_del/date=${ictDate(msg.date)}/${other}/${msg.message_id}.json`),
      JSON.stringify(extra), { httpMetadata: { contentType: 'application/json' } });
  });
  const rec = { v: 1, kind: 'delete', capture_id: id, message_id: msg.message_id, chat_hash: hash, date: msg.date };
  const fresh = await putNew(env, landingKey(env, `landing/meta_capture_del/date=${ictDate(msg.date)}/${id}/${msg.message_id}.json`), JSON.stringify(rec), 'application/json');
  if (fresh) await reply(env, msg, `จะลบ ${id} ในรอบประมวลผลถัดไป`);
  return 'delete_requested';
}

async function handleCapture(env: Env, msg: TelegramMessage, hash: string): Promise<{ status: string; images: number }> {
  const text = msg.text ?? msg.caption ?? '';
  const links = linksOf(text, msg.entities ?? msg.caption_entities ?? []);
  const fileId = msg.photo?.length ? msg.photo[msg.photo.length - 1].file_id
    : msg.document?.mime_type?.startsWith('image/') ? msg.document.file_id : undefined;
  if (!text.trim() && !links.length && !fileId) {
    await reply(env, msg, 'ไม่ได้เก็บ: ไม่มีลิงก์ ข้อความ หรือรูป');
    return { status: 'empty', images: 0 };
  }
  const id = captureIdOf(hash, msg);
  const day = ictDate(msg.date);
  const imageKeys: string[] = [];
  if (fileId) {
    const data = await download(env, fileId);
    if (data) {
      const k = landingKey(env, `landing/meta_capture_media/date=${day}/${id}/${msg.message_id}-0.jpg`);
      await putNew(env, k, data, 'image/jpeg');
      imageKeys.push(k);
    }
  }
  const rec = { v: 1, kind: 'capture', capture_id: id, message_id: msg.message_id, chat_hash: hash, date: msg.date,
    media_group_id: msg.media_group_id ?? null, text, urls: links, image_keys: imageKeys };
  const fresh = await putNew(env, landingKey(env, `landing/meta_capture/date=${day}/${id}/${msg.message_id}.json`), JSON.stringify(rec), 'application/json');
  // One reply per capture: an album arrives as one update per photo, captioned or not, so the first
  // update to claim the capture's ack marker replies. The marker is claimed after the landing write and
  // whether or not that write was fresh, so a retry after a crash between the two still replies once.
  // A share of a post whose owner opted out: the landing copy was written above, so the cron is asked to delete
  // it at once and no lead is made (meta.py only knows the ids it deleted before).
  const split = linksSplit(links);
  const optedOut = await deletedBy(env, id, await keysOf(text, split.post_url, split.profile_url));
  if (optedOut === 'content') {
    // Text alone matches an opted-out post: no lead, but the raw capture stays (the cron keeps its own rules).
    const optAck = landingKey(env, `landing/meta_capture/date=${day}/${id}/ack`);
    if (await putNew(env, optAck, '', 'text/plain')) await reply(env, msg, `เก็บแล้ว · ไม่ทำลีด: ข้อความตรงกับโพสต์ที่ขอให้ลบ · ${id}`);
    return { status: 'opted_out_text', images: imageKeys.length };
  }
  if (optedOut) {
    const rec = { v: 1, kind: 'delete', capture_id: id, message_id: msg.message_id, chat_hash: hash, date: msg.date, via: 'opt-out' };
    await env.LAKE.put(landingKey(env, `landing/meta_capture_del/date=${day}/${id}/${msg.message_id}.json`),
      JSON.stringify(rec), { httpMetadata: { contentType: 'application/json' } });
    const optAck = landingKey(env, `landing/meta_capture/date=${day}/${id}/ack`);
    if (await putNew(env, optAck, '', 'text/plain')) await reply(env, msg, `ไม่เก็บ: เจ้าของโพสต์นี้ขอให้ลบแล้ว · ${id}`);
    return { status: 'opted_out', images: imageKeys.length };
  }
  // The lead record is written (once) before the ack marker, so a crash between the two still leaves the lead.
  const lead = await propertyLead(env, msg, id, text, links);
  const ackKey = landingKey(env, `landing/meta_capture/date=${day}/${id}/ack`);
  // An album whose captioned photo arrives after an uncaptioned one: the plain ack is already sent, so the
  // lead gets its own reply, once (its own marker).
  const leadAckKey = landingKey(env, `landing/meta_capture/date=${day}/${id}/lead_ack`);
  const ack = await putNew(env, ackKey, '', 'text/plain');
  if (lead) {
    // Whichever update claims lead_ack sends the lead, once; a transient refusal releases it to be retried.
    if (await putNew(env, leadAckKey, '', 'text/plain')) {
      const lost = fileId && !imageKeys.length ? '\n(โหลดรูปไม่ได้ ส่งใหม่ได้)' : '';
      if ((await reply(env, msg, `${lead}${lost}`)) === 'retry') {
        await env.LAKE.delete(leadAckKey);
        if (ack) await env.LAKE.delete(ackKey);
        throw new ReplyFailed();
      }
    }
  } else if (ack) {
    const d = describe(text, links);
    const lost = fileId && !imageKeys.length ? '\n(โหลดรูปไม่ได้ ส่งใหม่ได้)' : '';
    const author = d.authorIgnored ? '\n(ไม่เก็บชื่อผู้โพสต์ในกลุ่ม)' : '';
    // A screenshot alone is read later by the cron's OCR: say how to get an instant property lead.
    const hint = fileId && !text.trim() ? '\n(ถ้าเป็นโพสต์อสังหาฯ วางข้อความโพสต์มาด้วย จะได้ลีดทันที)' : '';
    const body = `เก็บแล้ว · ${d.platform}/${d.surface} · ${id}${author}${lost}${hint}`;
    if ((await reply(env, msg, body)) === 'retry') {
      // Transient refusal: release the marker and answer 500, so Telegram resends the update and the
      // confirmation is tried again (landing files are write-once: the resend stores nothing twice).
      // A permanent refusal keeps the marker and answers 200, so a bad update never loops.
      await env.LAKE.delete(ackKey);
      throw new ReplyFailed();
    }
  }
  return { status: fresh ? 'stored' : 'duplicate', images: imageKeys.length };
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    if (request.method === 'GET' && url.pathname === '/health') return Response.json({ ok: true });
    if (request.method !== 'POST' || url.pathname !== '/telegram') return new Response('not found', { status: 404 });
    // Wrong secret or chat: 200 with nothing written and no reply, so the bot gives nothing away.
    // An unset or short secret refuses everything (never fail open on a missing setting).
    const secret = env.META_CAPTURE_WEBHOOK_SECRET ?? '';
    const header = request.headers.get('x-telegram-bot-api-secret-token');
    if (secret.length < 24 || header === null) {
      log(env, 'refused', { reason: secret.length < 24 ? 'unconfigured' : 'secret' });
      return new Response('', { status: 200 });
    }
    if (!safeEqual(request.headers.get('x-telegram-bot-api-secret-token') ?? '', env.META_CAPTURE_WEBHOOK_SECRET)) {
      log(env, 'refused', { reason: 'secret' });
      return new Response('', { status: 200 });
    }
    let update: TelegramUpdate;
    try {
      update = (await request.json()) as TelegramUpdate;
    } catch {
      return new Response('', { status: 200 });
    }
    const msg = update.message;
    const allowed = new Set((env.META_CAPTURE_CHAT_IDS ?? '').split(',').map((s) => s.trim()).filter(Boolean));
    if (!msg || !allowed.has(String(msg.chat?.id))) {
      log(env, 'refused', { reason: msg ? 'chat' : 'no_message', update_id: update.update_id });
      return new Response('', { status: 200 });
    }
    try {
      const hash = await chatHash(msg.chat.id);
      const text = (msg.text ?? msg.caption ?? '').trim();
      if (/^#del\b/i.test(text)) {
        log(env, await handleDelete(env, msg, hash), { update_id: update.update_id });
      } else if (text === '/start') {
        await reply(env, msg, 'พร้อมรับโพสต์ · ส่งลิงก์ ข้อความ หรือ screenshot · #g ชื่อกลุ่ม · #note ข้อความ · ตอบกลับด้วย #del เพื่อลบ');
        log(env, 'start', { update_id: update.update_id });
      } else {
        const r = await handleCapture(env, msg, hash);
        log(env, r.status, { update_id: update.update_id, images: r.images });
      }
      return new Response('', { status: 200 });
    } catch (error) {
      // 500: Telegram retries the update; every write is write-once, so a retry never duplicates.
      log(env, 'error', { update_id: update.update_id, error: errorName(error) });
      return new Response('', { status: 500 });
    }
  },
};
