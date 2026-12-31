// meta-capture: the owner's private Telegram bot for Meta posts (spec docs/specs/meta-intake.md).
// POST /telegram stores one landing JSON per message (plus screenshots) in R2 under
// <LAKE_PREFIX>/meta/landing/; the x-lakehouse cron parses, merges, OCRs and labels them.
// Logs carry the event, update id and counts only: never text, links or images.
// Property posts get an instant lead reply and a lead record (spec docs/specs/property-leads.md, src/property.ts).
import { classify, contactsOf, isLead, leadReply, linksSplit, postKey } from './property';
import { reportError, withOptionalSentry } from './sentry';

export interface Env {
  LAKE: R2Bucket;
  META_CAPTURE_BOT_TOKEN: string;
  META_CAPTURE_WEBHOOK_SECRET: string;
  META_CAPTURE_CHAT_IDS: string;
  LAKE_PREFIX?: string;
  // Tier 2 of the poster (name, phones, LINE IDs): "on" only after the owner signs the LIA in property-leads.md.
  PROPERTY_LEAD_CONTACTS?: string;
  CF_VERSION_METADATA?: { id: string };
  // Optional Sentry error reporting (a secret); unset = Sentry off (meta-intake.md, Error reporting)
  SENTRY_DSN?: string;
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
const INLINE_URL = /https?:\/\/[^\s<>"']+/gi;
const AUTHOR_TAG = new RegExp(String.raw`(?<![\p{L}\p{N}_#])#author(?=\s|#|$)(?:${INLINE_URL.source}|[^\r\n#])*`, 'giu');
const AUTHOR_OR_URL = new RegExp(`(${INLINE_URL.source})|${AUTHOR_TAG.source}`, 'giu');

function hostOf(url: string): string {
  try {
    let host = new URL(url).hostname.toLowerCase();
    for (const p of ['www.', 'm.', 'web.', 'mbasic.', 'touch.', 'business.']) if (host.startsWith(p)) host = host.slice(p.length);
    return FOLD[host] ?? host;
  } catch {
    return '';
  }
}

function metaLink(input: string): { url: URL; platform: string } | undefined {
  for (let hop = 0; hop < 5; hop++) {
    let url: URL;
    try {
      url = new URL(/^[a-z][a-z0-9+.-]*:\/\//i.test(input) ? input : `https://${input.replace(/^\/+/, '')}`);
    } catch {
      return undefined;
    }
    const host = hostOf(url.href);
    if (['l.facebook.com', 'lm.facebook.com', 'l.instagram.com'].includes(host)
        || (host === 'facebook.com' && url.pathname === '/l.php')) {
      const target = url.searchParams.get('u');
      if (!target) return undefined;
      try {
        input = decodeURIComponent(target);
      } catch {
        input = target;
      }
      continue;
    }
    if (PLATFORM[host]) {
      url.hostname = host;
      return { url, platform: PLATFORM[host] };
    }
    return undefined;
  }
  return undefined;
}

/** Classify a capture before its author metadata reaches the lake. */
export function describe(text: string, links: string[]): { platform: string; surface: string; authorIgnored: boolean } {
  const meta = [...links, ...(text.match(INLINE_URL) ?? [])].map(metaLink).filter((link) => link !== undefined);
  const body = text.replace(INLINE_URL, ' ');
  const tags = new Set([...body.matchAll(/(?<![\w#])#([^\s#]+)/g)].map((m) => m[1].toLowerCase()));
  const platform = meta[0]?.platform ?? (tags.has('ig') ? 'instagram' : tags.has('threads') ? 'threads' : 'unknown');
  let surface = tags.has('g') ? 'group' : tags.has('feed') ? 'feed' : tags.has('page') ? 'page' : tags.has('profile') ? 'profile' : 'unknown';
  if (surface === 'unknown') {
    // A profile may precede the post. A later group reference should not reclassify a public post.
    const primary = meta.find(({ url }) => url.pathname.startsWith('/groups/') || linksSplit([url.href]).post_url);
    if (primary?.url.pathname.startsWith('/groups/')) surface = 'group';
  }
  return { platform, surface, authorIgnored: surface === 'group' && body.match(AUTHOR_TAG) !== null };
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

// One folder per post (sha256 of the canonical post link): an index of the leads of that post, and the
// post's tombstone after an opt-out, so every share of it is found without a scan and none comes back.
const postIndex = (env: Env, h: string) => landingKey(env, `leads/property/by-post/${h}/`);
const postTombstone = (env: Env, h: string) => landingKey(env, `leads/property/deleted-post/${h}`);

/** True when this capture or its post was deleted with #del. */
async function deleted(env: Env, captureId: string, postHash: string | null): Promise<boolean> {
  if (await env.LAKE.head(tombstoneKey(env, captureId))) return true;
  return postHash !== null && (await env.LAKE.head(postTombstone(env, postHash))) !== null;
}

/** #del: tombstone first (it records the post, so a retry after a partial failure finishes the job), then
 *  every lead of the same post, from any team chat: an opt-out covers every copy the team kept. Only chats in
 *  META_CAPTURE_CHAT_IDS reach this. */
async function deleteLeads(env: Env, captureId: string): Promise<void> {
  let postHash: string | null = null;
  const stone = await env.LAKE.get(tombstoneKey(env, captureId));
  if (stone) postHash = ((await stone.json().catch(() => ({}))) as { post_hash?: string | null }).post_hash ?? null;
  if (!postHash) {
    const own = await env.LAKE.get(leadKey(env, captureId));
    if (own) postHash = ((await own.json()) as { post_hash?: string | null }).post_hash ?? null;
  }
  await env.LAKE.put(tombstoneKey(env, captureId), JSON.stringify({ post_hash: postHash }),
    { httpMetadata: { contentType: 'application/json' } });
  await env.LAKE.delete(leadKey(env, captureId));
  if (!postHash) return;
  await env.LAKE.put(postTombstone(env, postHash), '', { httpMetadata: { contentType: 'text/plain' } });
  const prefix = postIndex(env, postHash);
  let cursor: string | undefined;
  do {
    const page = await env.LAKE.list({ prefix, cursor });
    for (const obj of page.objects) {
      const other = obj.key.slice(prefix.length);
      await env.LAKE.delete(leadKey(env, other));
      await env.LAKE.delete(obj.key);
    }
    cursor = page.truncated ? page.cursor : undefined;
  } while (cursor);
}

/** The lead record (write-once) and the reply text, or null when the capture is not a property post. */
async function propertyLead(env: Env, msg: TelegramMessage, id: string, text: string, links: string[]): Promise<string | null> {
  const lead = classify(text);
  if (!isLead(text, lead)) return null;
  const split = linksSplit(links);
  const key = postKey(split.post_url);
  const postHash = key ? await sha(key) : null;
  if (await deleted(env, id, postHash)) return null; // deleted with #del: never written again
  const contactsOn = (env.PROPERTY_LEAD_CONTACTS ?? '').trim().toLowerCase() === 'on';
  const contacts = contactsOn ? contactsOf(text) : null;
  const author = contactsOn ? (text.match(/(?<![\w#])#author\s+([^\n#]{1,80})/i)?.[1].trim() ?? null) : null;
  const rec = {
    v: 1, kind: 'property_lead', capture_id: id, date: msg.date, ...lead,
    // The median shown in the reply is kept, so a later read sees what the bot said even after Gold changes.
    areas: lead.areas.map((a) => ({ district: a.district, province: a.province, median: a.median })),
    post_url: split.post_url, post_hash: postHash, profile_url: split.profile_url,
    // Tier 2 stays null unless PROPERTY_LEAD_CONTACTS=on.
    author_name: author, contact: contacts,
  };
  // The index entry first, so a #del that starts now finds this lead; then the lead; then check again.
  if (postHash) await env.LAKE.put(`${postIndex(env, postHash)}${id}`, '', { httpMetadata: { contentType: 'text/plain' } });
  await putNew(env, leadKey(env, id), JSON.stringify(rec), 'application/json');
  if (await deleted(env, id, postHash)) { // a #del landed while this was written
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
  await deleteLeads(env, id);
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
  const description = describe(text, links);
  const capturedText = description.authorIgnored
    ? text.replace(AUTHOR_OR_URL, (token, url) => url ?? (token.match(INLINE_URL) ?? []).join(' '))
    : text;
  const rec = { v: 1, kind: 'capture', capture_id: id, message_id: msg.message_id, chat_hash: hash, date: msg.date,
    media_group_id: msg.media_group_id ?? null, text: capturedText, urls: links, image_keys: imageKeys };
  const fresh = await putNew(env, landingKey(env, `landing/meta_capture/date=${day}/${id}/${msg.message_id}.json`), JSON.stringify(rec), 'application/json');
  // One reply per capture: an album arrives as one update per photo, captioned or not, so the first
  // update to claim the capture's ack marker replies. The marker is claimed after the landing write and
  // whether or not that write was fresh, so a retry after a crash between the two still replies once.
  // The lead record is written (once) before the ack marker, so a crash between the two still leaves the lead.
  // It reads the original text: its author field has its own rule (PROPERTY_LEAD_CONTACTS, property-leads.md).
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
    const lost = fileId && !imageKeys.length ? '\n(โหลดรูปไม่ได้ ส่งใหม่ได้)' : '';
    const author = description.authorIgnored ? '\n(ไม่เก็บชื่อผู้โพสต์ในกลุ่ม)' : '';
    const body = `เก็บแล้ว · ${description.platform}/${description.surface} · ${id}${author}${lost}`;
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

const handler = {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    if (request.method === 'GET' && url.pathname === '/health') return Response.json({ ok: true });
    if (request.method === 'GET' && url.pathname === '/readyz') { // can it reach the lake? yes or no, nothing else
      const up = await (async () => env.LAKE.head('readyz'))().then(() => true, () => false);
      return Response.json({ status: up ? 'ready' : 'not_ready' }, { status: up ? 200 : 503, headers: { 'cache-control': 'no-store' } });
    }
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
      reportError(error, 'telegram');
      return new Response('', { status: 500 });
    }
  },
};

// Sentry only when the SENTRY_DSN secret is set; otherwise the handler runs exactly as before.
export default withOptionalSentry(handler);
