// Property leads from shared posts (spec docs/specs/property-leads.md): deterministic Thai rules, no AI call,
// so a post's text never leaves the Worker. Tested in test/property.test.ts.
import AREAS from './property-areas.json';
import STATIONS from './property-stations.json';

export type Intent = 'want_rent' | 'want_buy' | 'offer_rent' | 'offer_sale' | 'coagent';
export type PropertyType = 'condo' | 'house' | 'townhouse' | 'land' | 'apartment' | 'unknown';

export interface Area {
  district: string; province: string; slug: string; province_slug: string; median: number | null;
  station?: string; // set when the district came from a BTS/MRT station name (Wikidata, approximate)
}

export interface Lead {
  intent: Intent | null;
  coagent: boolean; // the poster accepts co-agents ("ไม่รับ co-agent" is false)
  property_type: PropertyType;
  budget_thb: { min: number; max: number } | null;
  bedrooms: number | null;
  areas: Area[];
}

const COAGENT = /co[\s-]?agent|โค\s?เอเจ[้]?น|เอเจ[้]?นท์?/i;
const NO_COAGENT = /(ไม่รับ|no)\s*(co[\s-]?agent|โค\s?เอเจ[้]?น|เอเจ[้]?นท์?)/i;

const AREA_LIST: Area[] = [...(AREAS as { areas: Area[] }).areas].sort((a, b) => b.district.length - a.district.length);

// Owners looking for a tenant or buyer first ("หาคนเช่า" is supply), then demand ("หาคอนโดเช่า" also contains
// "เช่า"), then supply. Co-agent is a flag on top; it is the intent only when nothing else is said.
const INTENTS: [Intent, RegExp][] = [
  ['offer_rent', /หา(คน|ผู้)เช่า/],
  ['offer_sale', /หา(คน|ผู้)ซื้อ/],
  // "หา" never as part of "หาก" (if): "หากสนใจเช่าทักได้" is an owner's invitation, not a tenant's request.
  ['want_rent', /(หา(?!ก)|ต้องการ|อยากได้|อยาก|มองหา|ตามหา)[^\n]{0,30}?เช่า|looking\s+for[^\n]{0,30}rent|want\s+to\s+rent/i],
  ['want_buy', /(หา(?!ก)|ต้องการ|อยากได้|อยาก|มองหา|ตามหา)[^\n]{0,30}?ซื้อ|looking\s+to\s+buy|want\s+to\s+buy/i],
  ['offer_rent', /ให้เช่า|ปล่อยเช่า|for\s+rent/i],
  ['offer_sale', /ขาย|for\s+sale/i],
];

const TYPES: [PropertyType, RegExp][] = [
  ['condo', /คอนโด|condo|ห้องชุด/i],
  ['townhouse', /ทาวน์(โฮม|เฮ้าส์|เฮาส์)|townho(me|use)/i],
  ['apartment', /อพาร์ท|อพาร์ต|apartment|หอพัก/i],
  ['land', /ที่ดิน|\bland\b/i],
  ['house', /บ้านเดี่ยว|บ้านแฝด|บ้าน|house|villa/i],
];

const UNIT: Record<string, number> = { 'ล้าน': 1_000_000, 'ลบ': 1_000_000, m: 1_000_000, 'หมื่น': 10_000, 'พัน': 1_000, k: 1_000 };
// A number (with , or .), an optional range end, then an optional unit. Lookarounds keep phone numbers whole.
const MONEY = /(?<![\d.])(\d{1,3}(?:,\d{3})+|\d+(?:\.\d+)?)(?:\s*[-–]\s*(\d{1,3}(?:,\d{3})+|\d+(?:\.\d+)?))?\s*(ล้าน|ลบ\.?|หมื่น|พัน|k\b|m\b)?(?![\d])/gi;
const MONEY_HINT = /(บาท|฿|งบ|ราคา|ค่าเช่า|ล้าน|ลบ|หมื่น|พัน|\d\s*k\b|\/\s*เดือน|ต่อเดือน)/i;

function amount(raw: string, unit: string | undefined): number {
  const n = Number(raw.replace(/,/g, ''));
  const u = (unit ?? '').toLowerCase().replace('.', '');
  return n * (UNIT[u] ?? 1);
}

// Thai numbers as 0xx or +66 (also "(+66)" and "66-"), with spaces or dashes.
const PHONE = /(?:(?<![\d+])\(?\+?66\)?[-\s]?|(?<!\d)0)\d{1,2}[-\s]?\d{3}[-\s]?\d{3,4}(?!\d)/g;
const NOT_MONEY = /(ห้อง(เลขที่)?|เลขที่|ชั้น|ซอย|ซ\.|room|unit|no\.?)\s*$/i;

export function budgetOf(text: string): { min: number; max: number } | null {
  const values: number[] = [];
  // Phone numbers go first, so "โทร 081-234-5678" never reads as 5,678 baht.
  const clean = text.replace(PHONE, (m) => ' '.repeat(m.length));
  for (const m of clean.matchAll(MONEY)) {
    const unit = m[3];
    const start = m.index ?? 0;
    const end = start + m[0].length;
    // A bare number needs a money word within a few characters and at least 4 digits ("2 ห้องนอน" is not money),
    // and never follows a room, floor or street label.
    const around = clean.slice(Math.max(0, start - 14), Math.min(clean.length, end + 12));
    if (!unit && (!MONEY_HINT.test(around) || m[1].replace(/[,.]/g, '').length < 4)) continue;
    if (NOT_MONEY.test(clean.slice(Math.max(0, start - 12), start))) continue;
    {
      for (const raw of [m[1], m[2]].filter(Boolean) as string[]) {
        if (raw.replace(/\D/g, '').length > 12) continue; // each side on its own
        const v = amount(raw, unit);
        if (v >= 1_000 && v <= 1_000_000_000) values.push(Math.round(v));
      }
    }
  }
  return values.length ? { min: Math.min(...values), max: Math.max(...values) } : null;
}

export function bedroomsOf(text: string): number | null {
  const m = text.match(/(?<!\d)(\d{1,2})\s*(ห้องนอน|นอน|bed(room)?s?\b|br\b)/i);
  if (m) return Number(m[1]);
  return /สตูดิโอ|studio/i.test(text) ? 0 : null;
}

// Station → district from Wikidata (src/property-stations.json): only stations whose district Wikidata names
// directly, longest name first. A station counts only after a transit word, since many share a district's name.
const STATION_LIST = [...(STATIONS as { stations: { station: string; province: string; district: string }[] }).stations]
  .sort((a, b) => b.station.length - a.station.length);
const TRANSIT = '(?:BTS|MRT|ARL|SRT|บีทีเอส|เอ็มอาร์ที|รถไฟฟ้า(?:สาย\\S+)?|สถานี)\\s*';
const escapeRe = (s: string) => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');

export function areasOf(text: string): Area[] {
  // Station names come out of the text first ("BTS พระโขนง" is a station, not the district of that name), then
  // districts are read from what is left, then the stations add their own districts.
  const stations: { station: string; area: Area }[] = [];
  let rest = text;
  for (const s of STATION_LIST) {
    // The full name, not followed by a number or more letters ("BTS พหลโยธิน 59" is another station).
    // A number right after is another station ("พหลโยธิน 59") unless it is a distance or time ("สยาม 300 ม.").
    const re = new RegExp(`${TRANSIT}${escapeRe(s.station)}(?![\\d\\p{L}\\p{M}]|\\s*\\d+(?![\\d.,]*\\s*(?:ม\\.|เมตร|m\\b|กม|km|นาที|min)))`, 'iu');
    if (!re.test(rest)) continue;
    rest = rest.replace(new RegExp(`${TRANSIT}${escapeRe(s.station)}`, 'giu'), ' ');
    const area = AREA_LIST.find((a) => a.district === s.district && a.province === s.province);
    if (area) stations.push({ station: s.station, area });
  }
  const found = districtsOf(rest);
  for (const { station, area } of stations) {
    if (found.length >= 3) break;
    if (!found.some((f) => f.district === area.district && f.province === area.province)) found.push({ ...area, station });
  }
  return found;
}

function districtsOf(text: string): Area[] {
  const found: Area[] = [];
  let rest = text;
  for (const a of AREA_LIST) {
    // A short name ("เสนา") must stand alone, or it matches inside a project name ("เสนาคิทท์").
    const hit = a.district.length <= 4
      ? new RegExp(`(^|[\\s,.(/\\-]|เขต|อ\\.|อำเภอ|แขวง|ย่าน)${a.district}($|[\\s,.)/\\-])`).test(rest)
      : rest.includes(a.district);
    if (hit) {
      found.push(a);
      rest = rest.split(a.district).join(' '); // "บางนา" inside "บางนาใต้"? longest first, then blanked out
      if (found.length === 3) break;
    }
  }
  return found;
}

export function classify(text: string): Lead {
  const coagent = COAGENT.test(text) && !NO_COAGENT.test(text);
  const intent = INTENTS.find(([, re]) => re.test(text))?.[0] ?? (coagent ? 'coagent' : null);
  const property_type = TYPES.find(([, re]) => re.test(text))?.[0] ?? 'unknown';
  return { intent, coagent, property_type, budget_thb: budgetOf(text), bedrooms: bedroomsOf(text), areas: areasOf(text) };
}

/** A lead when forced with #p, or when an intent comes with a property type or a budget. */
export function isLead(text: string, lead: Lead): boolean {
  if (/(?<![\w#])#p(?![\w])/i.test(text)) return true;
  return lead.intent !== null && (lead.property_type !== 'unknown' || lead.budget_thb !== null);
}

const META_HOSTS = ['facebook.com', 'fb.com', 'fb.watch', 'instagram.com', 'instagr.am', 'threads.com', 'threads.net'];
// A real post: group/page posts, permalinks, photos, reels, videos, shares, Marketplace items, IG /p/, Threads /post/.
const POST_PATH = /(^|\/)(posts|permalink\.php|story\.php|photo\.php|photo|photos|reel|reels|videos|watch|share|p|tv|post)(\/|$)|\/marketplace\/item\//;
// Not a person: a group's or Marketplace's own page.
const NOT_PROFILE = /^\/(groups|marketplace|pages|events|hashtag|explore|search)(\/|$)/;

const FOLD_HOST: Record<string, string> = { 'fb.com': 'facebook.com', 'instagr.am': 'instagram.com', 'threads.net': 'threads.com' };
const KEEP_PARAMS = new Set(['story_fbid', 'id', 'fbid', 'v', 'set', 'multi_permalinks']);

/** The post's canonical form, as meta.py normalize_url makes it: host folded, tracking params dropped. */
export function postKey(url: string | null): string | null {
  if (!url) return null;
  let u: URL;
  try {
    u = new URL(url);
  } catch {
    return null;
  }
  let host = u.hostname.toLowerCase();
  for (const pre of ['www.', 'm.', 'web.', 'mbasic.', 'touch.', 'business.']) if (host.startsWith(pre)) host = host.slice(pre.length);
  host = FOLD_HOST[host] ?? host;
  if (['l.facebook.com', 'lm.facebook.com', 'l.instagram.com'].includes(host) || (host === 'facebook.com' && u.pathname === '/l.php')) {
    const target = u.searchParams.get('u');
    if (target) return postKey(target);
  }
  const params = [...u.searchParams.entries()].filter(([k]) => KEEP_PARAMS.has(k)).sort(([a, x], [b, y]) => (a + x < b + y ? -1 : 1));
  const query = params.length ? `?${new URLSearchParams(params).toString()}` : '';
  return `https://${host}${u.pathname.replace(/\/+$/, '') || '/'}${query}`;
}

const RESERVED_SEGMENTS = new Set(['login', 'home', 'help', 'stories', 'watch', 'groups', 'pages', 'events', 'marketplace',
  'share', 'sharer', 'photo', 'photos', 'videos', 'reel', 'reels', 'p', 'tv', 'explore', 'accounts', 'hashtag', 'search',
  'privacy', 'policies', 'settings', 'notifications', 'messages', 'friends', 'gaming', 'live', 'ads', 'business',
  'direct', 'about', 'legal', 'developer', 'web', 'emails', 'challenge', 'oauth', 'dialog']);

/** A stable id for a real profile link, or null: profile.php with a numeric id, one username segment, or a
 *  Threads "@user". Login, share, help and other site pages never become an opt-out key for many leads. */
export function profileKey(url: string | null): string | null {
  if (!url) return null;
  let u: URL;
  try {
    u = new URL(url);
  } catch {
    return null;
  }
  let host = u.hostname.toLowerCase().replace(/^(www|m|web|mbasic|touch)\./, '');
  host = FOLD_HOST[host] ?? host;
  const segs = u.pathname.split('/').filter(Boolean);
  if (host === 'facebook.com') {
    if (segs.length === 1 && segs[0] === 'profile.php') {
      const id = u.searchParams.get('id') ?? '';
      return /^\d{5,20}$/.test(id) ? `facebook:${id}` : null;
    }
    if (segs.length === 1 && /^[A-Za-z0-9.]{5,50}$/.test(segs[0]) && !segs[0].includes('.php')
      // Facebook ignores dots and case in usernames: john.smith55 is johnsmith55.
      && !RESERVED_SEGMENTS.has(segs[0].toLowerCase())) return `facebook:${segs[0].toLowerCase().replace(/\./g, '')}`;
    return null;
  }
  if (host === 'instagram.com' && segs.length === 1 && /^[A-Za-z0-9._]{1,30}$/.test(segs[0])
    && !RESERVED_SEGMENTS.has(segs[0].toLowerCase())) return `instagram:${segs[0].toLowerCase()}`;
  if (host === 'threads.com' && segs.length === 1 && /^@[A-Za-z0-9._]{1,30}$/.test(segs[0])) return `threads:${segs[0].toLowerCase()}`;
  return null;
}

/** Tier 3: the first Meta post link. Tier 1: a Meta link that is not a post, group, photo or share link. */
export function linksSplit(links: string[]): { post_url: string | null; profile_url: string | null } {
  let post: string | null = null;
  let profile: string | null = null;
  for (const raw of links) {
    let u: URL;
    try {
      u = new URL(raw);
    } catch {
      continue;
    }
    const host = u.hostname.toLowerCase().replace(/^(www|m|web|mbasic|touch)\./, '');
    if (!META_HOSTS.includes(host)) continue;
    const path = u.pathname.endsWith('/') ? u.pathname : `${u.pathname}/`;
    if (host === 'fb.watch' || POST_PATH.test(path)) post ??= raw;
    // The first link that is a real profile (a login or help link before it is skipped).
    else if (!NOT_PROFILE.test(u.pathname) && profileKey(raw)) profile ??= raw;
  }
  return { post_url: post, profile_url: profile };
}

/** Tier 2, only when the owner turned contacts on: phone numbers and LINE IDs in the text. */
export function contactsOf(text: string): { phones: string[]; line_ids: string[] } {
  const phones = [...text.matchAll(/(?<!\d)0\d{1,2}[-\s]?\d{3}[-\s]?\d{3,4}(?!\d)/g)].map((m) => m[0].replace(/[-\s]/g, ''));
  // A LINE label on its own ("Skyline" is not one), then an id; line.me links give the id after "~".
  const urls = [...text.matchAll(/line\.me\/(?:ti\/p|R\/ti\/p)\/~?(@?[A-Za-z0-9._-]{3,30})/gi)].map((m) => m[1]);
  const body = text.replace(/https?:\/\/\S+/g, ' ');
  const labelled = [...body.matchAll(/(?<![A-Za-z])(?:line|ไลน์)(?![A-Za-z])\s*(?:id)?\s*[:：]?\s*(@?[A-Za-z0-9._-]{3,30})/gi)]
    .map((m) => m[1]).filter((v) => !/^(id|https?)$/i.test(v));
  const lines = [...urls, ...labelled];
  return { phones: [...new Set(phones)], line_ids: [...new Set(lines)] };
}

const INTENT_TH: Record<Intent, string> = {
  want_rent: 'หาเช่า', want_buy: 'หาซื้อ', offer_rent: 'ปล่อยเช่า', offer_sale: 'ขาย', coagent: 'รับ co-agent',
};
const TYPE_TH: Record<PropertyType, string> = {
  condo: 'คอนโด', house: 'บ้าน', townhouse: 'ทาวน์โฮม', land: 'ที่ดิน', apartment: 'อพาร์ทเม้นท์', unknown: 'ไม่ระบุประเภท',
};
const SITE = 'https://property-insights.pages.dev';

const baht = (n: number) => n.toLocaleString('en-US');

export function leadReply(lead: Lead, links: { post_url: string | null; profile_url: string | null }, captureId: string,
  contacts: { phones: string[]; line_ids: string[] } | null): string {
  const coagent = lead.coagent && lead.intent !== 'coagent' ? ' · รับ co-agent' : '';
  const lines = [`ลีดอสังหาฯ · ${lead.intent ? INTENT_TH[lead.intent] : 'ไม่ทราบความต้องการ'} ${TYPE_TH[lead.property_type]}${coagent}`];
  // The district median comes from condo projects only: shown for condo-like leads, never for a house or land.
  const condoLike = ['condo', 'apartment', 'unknown'].includes(lead.property_type);
  if (lead.areas.length) {
    for (const a of lead.areas) {
      const price = condoLike && a.median ? ` · ราคาประเมินห้องชุดกลางของเขต ${baht(a.median)} บ./ตร.ม.` : '';
      const near = a.station ? ` · จากสถานี${a.station} (เขตตาม Wikidata โดยประมาณ)` : '';
      lines.push(`ทำเล: ${a.district} (${a.province})${near}${price}`);
      lines.push(`${SITE}/p/${a.province_slug}/d/${a.slug}/`);
    }
  } else {
    lines.push('ทำเล: ไม่พบชื่อเขตที่รู้จัก');
  }
  if (lead.budget_thb) {
    const { min, max } = lead.budget_thb;
    lines.push(`งบ/ราคา: ${min === max ? baht(min) : `${baht(min)}–${baht(max)}`} บาท`);
  }
  if (lead.bedrooms !== null) lines.push(`ห้องนอน: ${lead.bedrooms === 0 ? 'สตูดิโอ' : lead.bedrooms}`);
  lines.push(`โพสต์: ${links.post_url ? cut(links.post_url) : 'ไม่มีลิงก์'}`);
  if (links.profile_url) lines.push(`โปรไฟล์: ${cut(links.profile_url)}`);
  // Contacts stay in the lead record only: a Telegram message cannot be deleted by #del or the 90-day rule.
  if (contacts && (contacts.phones.length || contacts.line_ids.length)) lines.push('ติดต่อ: เก็บไว้ในลีดแล้ว (ไม่แสดงในแชต)');
  lines.push('ราคาประเมินกรมธนารักษ์ ไม่ใช่ราคาตลาด · ลบ: ตอบกลับด้วย #del');
  lines.push(captureId);
  // Telegram refuses a message over 4,096 characters: keep the head and always the capture id.
  const body = lines.join('\n');
  return body.length <= 4000 ? body : `${body.slice(0, 3900)}\n…\n${captureId}`;
}

const cut = (url: string) => (url.length <= 300 ? url : `${url.slice(0, 300)}…`);
