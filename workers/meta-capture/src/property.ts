// Property leads from shared posts (spec docs/specs/property-leads.md): deterministic Thai rules, no AI call,
// so a post's text never leaves the Worker. Tested in test/property.test.ts.
import AREAS from './property-areas.json';

export type Intent = 'want_rent' | 'want_buy' | 'offer_rent' | 'offer_sale' | 'coagent';
export type PropertyType = 'condo' | 'house' | 'townhouse' | 'land' | 'apartment' | 'unknown';

export interface Area { district: string; province: string; slug: string; province_slug: string; median: number | null }

export interface Lead {
  intent: Intent | null;
  property_type: PropertyType;
  budget_thb: { min: number; max: number } | null;
  bedrooms: number | null;
  areas: Area[];
}

const AREA_LIST: Area[] = [...(AREAS as { areas: Area[] }).areas].sort((a, b) => b.district.length - a.district.length);

// Demand first: "หาคอนโดเช่า" also contains "เช่า".
const INTENTS: [Intent, RegExp][] = [
  ['coagent', /co[\s-]?agent|โค\s?เอเจ[้]?น|รับเอเจ[้]?น/i],
  ['want_rent', /(หา|ต้องการ|อยากได้|อยาก|มองหา|ตามหา)[^\n]{0,30}?เช่า|looking\s+for[^\n]{0,30}rent|want\s+to\s+rent/i],
  ['want_buy', /(หา|ต้องการ|อยากได้|อยาก|มองหา|ตามหา)[^\n]{0,30}?ซื้อ|looking\s+to\s+buy|want\s+to\s+buy/i],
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

export function budgetOf(text: string): { min: number; max: number } | null {
  const values: number[] = [];
  for (const line of text.split(/\n/)) {
    if (!MONEY_HINT.test(line)) continue;
    for (const m of line.matchAll(MONEY)) {
      const unit = m[3];
      // A bare number needs a money word on its line and at least 4 digits ("2 ห้องนอน" is not money).
      if (!unit && m[1].replace(/[,.]/g, '').length < 4) continue;
      const digits = (m[1] + (m[2] ?? '')).replace(/\D/g, '');
      if (!unit && /^0\d{8,9}$/.test(m[1].replace(/\D/g, ''))) continue; // a phone number
      if (digits.length > 12) continue;
      for (const raw of [m[1], m[2]].filter(Boolean) as string[]) {
        const v = amount(raw, unit);
        if (v >= 1_000 && v <= 1_000_000_000) values.push(Math.round(v));
      }
    }
  }
  return values.length ? { min: Math.min(...values), max: Math.max(...values) } : null;
}

export function bedroomsOf(text: string): number | null {
  if (/สตูดิโอ|studio/i.test(text)) return 0;
  const m = text.match(/(\d)\s*(ห้องนอน|นอน|bed(room)?s?\b|br\b)/i);
  return m ? Number(m[1]) : null;
}

export function areasOf(text: string): Area[] {
  const found: Area[] = [];
  let rest = text;
  for (const a of AREA_LIST) {
    if (rest.includes(a.district)) {
      found.push(a);
      rest = rest.split(a.district).join(' '); // "บางนา" inside "บางนาใต้"? longest first, then blanked out
      if (found.length === 3) break;
    }
  }
  return found;
}

export function classify(text: string): Lead {
  const intent = INTENTS.find(([, re]) => re.test(text))?.[0] ?? null;
  const property_type = TYPES.find(([, re]) => re.test(text))?.[0] ?? 'unknown';
  return { intent, property_type, budget_thb: budgetOf(text), bedrooms: bedroomsOf(text), areas: areasOf(text) };
}

/** A lead when forced with #p, or when an intent comes with a property type or a budget. */
export function isLead(text: string, lead: Lead): boolean {
  if (/(?<![\w#])#p(?![\w])/i.test(text)) return true;
  return lead.intent !== null && (lead.property_type !== 'unknown' || lead.budget_thb !== null);
}

const POST_PATH = /\/(groups\/|posts\/|permalink|story\.php|photo|photos\/|reel\/|p\/|share\/|watch|videos\/|marketplace\/)/;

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
    const host = u.hostname.toLowerCase().replace(/^(www|m|web|mbasic)\./, '');
    if (!['facebook.com', 'fb.com', 'instagram.com', 'threads.com', 'threads.net'].includes(host)) continue;
    const isPost = POST_PATH.test(u.pathname + (u.pathname.endsWith('/') ? '' : '/')) || u.pathname.includes('/post/');
    if (isPost) post ??= raw;
    else if (u.pathname.length > 1 || u.searchParams.has('id')) profile ??= raw;
  }
  return { post_url: post, profile_url: profile };
}

/** Tier 2, only when the owner turned contacts on: phone numbers and LINE IDs in the text. */
export function contactsOf(text: string): { phones: string[]; line_ids: string[] } {
  const phones = [...text.matchAll(/(?<!\d)0\d{1,2}[-\s]?\d{3}[-\s]?\d{3,4}(?!\d)/g)].map((m) => m[0].replace(/[-\s]/g, ''));
  const lines = [...text.matchAll(/(?:line|ไลน์)\s*(?:id)?\s*[:：]?\s*(@?[A-Za-z0-9._-]{3,30})/gi)].map((m) => m[1]);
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
  const lines = [`ลีดอสังหาฯ · ${lead.intent ? INTENT_TH[lead.intent] : 'ไม่ทราบความต้องการ'} ${TYPE_TH[lead.property_type]}`];
  if (lead.areas.length) {
    for (const a of lead.areas) {
      const price = a.median ? ` · ราคาประเมินกลาง ${baht(a.median)} บ./ตร.ม.` : '';
      lines.push(`ทำเล: ${a.district} (${a.province})${price}`);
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
  lines.push(`โพสต์: ${links.post_url ?? 'ไม่มีลิงก์'}`);
  if (links.profile_url) lines.push(`โปรไฟล์: ${links.profile_url}`);
  if (contacts && (contacts.phones.length || contacts.line_ids.length)) {
    lines.push(`ติดต่อ: ${[...contacts.phones, ...contacts.line_ids.map((l) => `LINE ${l}`)].join(', ')}`);
  }
  lines.push('ราคาประเมินกรมธนารักษ์ ไม่ใช่ราคาตลาด · ลบ: ตอบกลับด้วย #del');
  lines.push(captureId);
  return lines.join('\n');
}
