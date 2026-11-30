// Property leads (spec docs/specs/property-leads.md L1-L5).
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import worker, { LEAD_DAYS, sweepLeads, type Env } from '../src/worker';
import { areasOf, bedroomsOf, budgetOf, classify, contactsOf, isLead, linksSplit } from '../src/property';

class FakeBucket {
  objects = new Map<string, { body: string | ArrayBuffer }>();
  async delete(key: string) {
    this.objects.delete(key);
  }
  async head(key: string) {
    return this.objects.has(key) ? { key } : null;
  }
  async get(key: string) {
    const o = this.objects.get(key);
    return o ? { json: async () => JSON.parse(String(o.body)) } : null;
  }
  async list(opts: { prefix?: string; cursor?: string }) {
    const objects = [...this.objects.entries()].filter(([k]) => k.startsWith(opts.prefix ?? ''))
      .map(([key, v]) => ({ key, uploaded: (v as { uploaded?: Date }).uploaded ?? new Date() }));
    return { objects, truncated: false, cursor: undefined };
  }
  async put(key: string, body: string | ArrayBuffer, opts?: { onlyIf?: { etagDoesNotMatch?: string } }) {
    if (opts?.onlyIf?.etagDoesNotMatch === '*' && this.objects.has(key)) return null;
    this.objects.set(key, { body });
    return { key };
  }
}

const SECRET = 'hook-secret-0123456789abcdef';
const CHAT = 4242;
const DATE = Date.UTC(2026, 10, 30, 2, 0) / 1000;
const GROUP_POST = 'https://www.facebook.com/groups/123/posts/456/';
let bucket: FakeBucket;
let env: Env;
let sent: { method: string; body: any }[];

beforeEach(() => {
  bucket = new FakeBucket();
  env = { LAKE: bucket as unknown as R2Bucket, META_CAPTURE_BOT_TOKEN: 'bot', META_CAPTURE_WEBHOOK_SECRET: SECRET,
    META_CAPTURE_CHAT_IDS: `${CHAT}`, LAKE_PREFIX: '' };
  sent = [];
  vi.spyOn(console, 'log').mockImplementation(() => {});
  vi.stubGlobal('fetch', vi.fn(async (input: string | URL, init: RequestInit = {}) => {
    sent.push({ method: String(input).split('/').pop()!, body: init.body ? JSON.parse(String(init.body)) : {} });
    return Response.json({ ok: true, result: { message_id: 999 } });
  }));
});
afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

function post(text: string, links: string[] = [], messageId = 10, updateId = 1, replyTo?: Record<string, unknown>) {
  const body = [text, ...links].join(' ');
  const entities = links.map((l) => ({ type: 'url', offset: body.indexOf(l), length: l.length }));
  const message = { message_id: messageId, date: DATE, chat: { id: CHAT }, from: { id: CHAT }, text: body, entities,
    ...(replyTo ? { reply_to_message: replyTo } : {}) };
  return worker.fetch(new Request('https://w.test/telegram', { method: 'POST',
    headers: { 'x-telegram-bot-api-secret-token': SECRET }, body: JSON.stringify({ update_id: updateId, message }) }), env);
}
const replies = () => sent.filter((s) => s.method === 'sendMessage').map((s) => s.body.text as string);
const leads = () => [...bucket.objects.keys()].filter((k) => k.startsWith('meta/leads/property/') && k.endsWith('.json'));
const lead = () => JSON.parse(String(bucket.objects.get(leads()[0])!.body));

describe('rules', () => {
  it('owners looking for tenants are supply; co-agent is a flag unless nothing else is said', () => {
    expect(classify('หาคนเช่าคอนโด งบ 15,000').intent).toBe('offer_rent');
    expect(classify('หาผู้ซื้อบ้าน 3 ล้าน').intent).toBe('offer_sale');
    const sale = classify('ขายคอนโด 2.5 ล้าน ไม่รับ co-agent');
    expect([sale.intent, sale.coagent]).toEqual(['offer_sale', false]);
    const withAgent = classify('ขายคอนโด 2.5 ล้าน รับ co-agent');
    expect([withAgent.intent, withAgent.coagent]).toEqual(['offer_sale', true]);
    expect(classify('รับ co-agent แบ่ง 50/50').intent).toBe('coagent');
  });
  it('reads intent with demand before supply', () => {
    expect(classify('หาคอนโดเช่า ใกล้ BTS').intent).toBe('want_rent');
    expect(classify('ต้องการซื้อบ้านเดี่ยว').intent).toBe('want_buy');
    expect(classify('ปล่อยเช่าคอนโด 1 ห้องนอน').intent).toBe('offer_rent');
    expect(classify('ขายดาวน์ คอนโด').intent).toBe('offer_sale');
    expect(classify('รับ co-agent แบ่ง 50/50').intent).toBe('coagent');
    expect(classify('ข่าวเศรษฐกิจวันนี้').intent).toBeNull();
  });
  it('reads budgets in Thai units and skips phones and small numbers', () => {
    expect(budgetOf('งบ 15,000 บาท/เดือน')).toEqual({ min: 15000, max: 15000 });
    expect(budgetOf('งบ 12k-15k')).toEqual({ min: 12000, max: 15000 });
    expect(budgetOf('ราคา 2.5 ล้าน')).toEqual({ min: 2500000, max: 2500000 });
    expect(budgetOf('งบ 2-3 ล้าน')).toEqual({ min: 2000000, max: 3000000 });
    expect(budgetOf('ค่าเช่า 8 พัน')).toEqual({ min: 8000, max: 8000 });
    expect(budgetOf('2 ห้องนอน โทร 0812345678 ราคาคุยได้')).toBeNull();
    expect(budgetOf('ชั้น 12 ห้อง 1205')).toBeNull(); // no money word near it
    expect(budgetOf('งบ 15,000 โทร 081-234-5678')).toEqual({ min: 15000, max: 15000 });
    expect(budgetOf('ราคา 3,500,000 บาท ห้อง 1205')).toEqual({ min: 3500000, max: 3500000 });
  });
  it('reads bedrooms and studio', () => {
    expect(bedroomsOf('2 ห้องนอน')).toBe(2);
    expect(bedroomsOf('1 bed')).toBe(1);
    expect(bedroomsOf('ห้องสตูดิโอ')).toBe(0);
    expect(bedroomsOf('คอนโด')).toBeNull();
    expect(bedroomsOf('ขายบ้านเดี่ยว 10 ห้องนอน')).toBe(10);
  });
  it('finds known districts, longest first, at most 3', () => {
    const names = areasOf('แถวห้วยขวาง หรือ บางนา').map((a) => a.district);
    expect(names).toContain('ห้วยขวาง');
    expect(names).toContain('บางนา');
    expect(areasOf('ไม่มีชื่อเขต')).toEqual([]);
    expect(areasOf('ปล่อยเช่าคอนโด เสนาคิทท์ บางนา').map((a) => a.district)).toEqual(['บางนา']); // not อ.เสนา
    expect(areasOf('ขายบ้าน อ.เสนา อยุธยา').map((a) => a.district)).toEqual(['เสนา']);
  });
  it('a lead needs an intent with a type or a budget, or #p', () => {
    expect(isLead('หาคอนโดเช่า', classify('หาคอนโดเช่า'))).toBe(true);
    expect(isLead('ขาย 2 ล้าน', classify('ขาย 2 ล้าน'))).toBe(true);
    expect(isLead('ขายของมือสอง', classify('ขายของมือสอง'))).toBe(false);
    expect(isLead('#p อะไรก็ได้', classify('#p อะไรก็ได้'))).toBe(true);
  });
  it('splits post links from profile links', () => {
    expect(linksSplit([GROUP_POST, 'https://www.facebook.com/profile.php?id=100012345']))
      .toEqual({ post_url: GROUP_POST, profile_url: 'https://www.facebook.com/profile.php?id=100012345' });
    expect(linksSplit(['https://www.facebook.com/some.name', 'https://www.threads.com/@a/post/b']))
      .toEqual({ post_url: 'https://www.threads.com/@a/post/b', profile_url: 'https://www.facebook.com/some.name' });
    expect(linksSplit(['https://example.com/x'])).toEqual({ post_url: null, profile_url: null });
    expect(linksSplit(['https://www.facebook.com/groups/123/', GROUP_POST]))
      .toEqual({ post_url: GROUP_POST, profile_url: null }); // a group's own page is neither
    expect(linksSplit(['https://fb.watch/abc123/']).post_url).toBe('https://fb.watch/abc123/');
  });
  it('finds phones and LINE ids', () => {
    expect(contactsOf('โทร 081-234-5678 line id: abc_123')).toEqual({ phones: ['0812345678'], line_ids: ['abc_123'] });
  });
});

describe('bot', () => {
  it('L1 replies with the lead at once and stores it without contacts', async () => {
    await post('หาคอนโดเช่า ห้วยขวาง งบ 15,000 1 ห้องนอน โทร 0812345678', [GROUP_POST]);
    const [text] = replies();
    expect(text).toMatch(/^ลีดอสังหาฯ · หาเช่า คอนโด/);
    expect(text).toContain('ทำเล: ห้วยขวาง (กรุงเทพมหานคร) · ราคาประเมินห้องชุดกลางของเขต');
    expect(text).toContain('https://property-insights.pages.dev/p/');
    expect(text).toContain('งบ/ราคา: 15,000 บาท');
    expect(text).toContain('ห้องนอน: 1');
    expect(text).toContain(`โพสต์: ${GROUP_POST}`);
    expect(text).not.toContain('0812345678');
    expect(text).toMatch(/tg-[0-9a-f]{8}-10$/);
    expect(lead()).toMatchObject({ kind: 'property_lead', intent: 'want_rent', property_type: 'condo',
      budget_thb: { min: 15000, max: 15000 }, bedrooms: 1,
      areas: [{ district: 'ห้วยขวาง', province: 'กรุงเทพมหานคร', median: expect.any(Number) }],
      post_url: GROUP_POST, profile_url: null, author_name: null, contact: null });
  });

  it('L2 a sale with a budget is a lead; a news capture keeps the plain reply', async () => {
    await post('ขายดาวน์ คอนโด 2.5 ล้าน');
    expect(lead()).toMatchObject({ intent: 'offer_sale', budget_thb: { min: 2500000, max: 2500000 } });
    await post('ข่าวเศรษฐกิจวันนี้', [], 11, 2);
    expect(replies()[1]).toMatch(/^เก็บแล้ว · /);
    expect(leads()).toHaveLength(1);
  });

  it('L3 contacts and author are kept only when the owner turned them on', async () => {
    env.PROPERTY_LEAD_CONTACTS = 'on';
    await post('หาบ้านเช่า งบ 20,000 บาท โทร 081-234-5678 line: somchai01 #author สมชาย');
    expect(lead()).toMatchObject({ author_name: 'สมชาย', contact: { phones: ['0812345678'], line_ids: ['somchai01'] } });
    expect(replies()[0]).toContain('ติดต่อ: 0812345678, LINE somchai01');
  });

  it('L4 #del on the lead reply removes the lead record', async () => {
    await post('หาคอนโดเช่า ห้วยขวาง');
    expect(leads()).toHaveLength(1);
    await post('#del', [], 11, 2, { message_id: 999, from: { id: 1, is_bot: true }, text: replies()[0] });
    expect(leads()).toHaveLength(0);
  });

  it('L4b a resent update after #del does not bring the lead back; other shares of the post go too', async () => {
    await post('หาคอนโดเช่า ห้วยขวาง', [GROUP_POST]);
    await post('หาคอนโดเช่า ห้วยขวาง อีกครั้ง', [GROUP_POST], 12, 3); // the same post shared again
    expect(leads()).toHaveLength(2);
    await post('#del', [], 11, 2, { message_id: 999, from: { id: 1, is_bot: true }, text: replies()[0] });
    expect(leads()).toHaveLength(0);
    await post('หาคอนโดเช่า ห้วยขวาง', [GROUP_POST]); // Telegram resends the first update
    expect(leads()).toHaveLength(0);
  });

  it('a house lead shows no condo median', async () => {
    await post('ขายบ้านเดี่ยว ห้วยขวาง 5 ล้าน');
    expect(replies()[0]).not.toContain('ราคาประเมินห้องชุด');
    expect(replies()[0]).toContain('ทำเล: ห้วยขวาง');
  });

  it('an album whose caption comes after an uncaptioned photo still gets the lead reply, once', async () => {
    const album = (id: number, caption?: string) => worker.fetch(new Request('https://w.test/telegram', { method: 'POST',
      headers: { 'x-telegram-bot-api-secret-token': SECRET }, body: JSON.stringify({ update_id: id, message: {
        message_id: id, date: DATE, chat: { id: CHAT }, from: { id: CHAT }, media_group_id: '55', photo: [{ file_id: `p${id}` }],
        ...(caption ? { caption } : {}) } }) }), env);
    await album(30);
    await album(31, 'หาคอนโดเช่า ห้วยขวาง งบ 12,000');
    await album(31, 'หาคอนโดเช่า ห้วยขวาง งบ 12,000'); // resent
    expect(replies()).toHaveLength(2);
    expect(replies()[0]).toMatch(/^เก็บแล้ว/);
    expect(replies()[1]).toMatch(/^ลีดอสังหาฯ · หาเช่า คอนโด/);
  });

  it('a very long post link keeps the reply under the Telegram limit', async () => {
    const long = `${GROUP_POST}?x=${'a'.repeat(3800)}`;
    await post('หาคอนโดเช่า ห้วยขวาง', [long]);
    expect(replies()[0].length).toBeLessThanOrEqual(4096);
    expect(replies()[0]).toMatch(/tg-[0-9a-f]{8}-10$/);
  });

  it('the daily sweep removes leads older than 90 days', async () => {
    await post('หาคอนโดเช่า ห้วยขวาง');
    const key = leads()[0];
    (bucket.objects.get(key) as { uploaded?: Date }).uploaded = new Date(Date.now() - (LEAD_DAYS + 1) * 86_400_000);
    expect(await sweepLeads(env, Date.now())).toBeGreaterThanOrEqual(1);
    expect(bucket.objects.has(key)).toBe(false);
  });

  it('L5 a resent update writes no second lead and sends no second reply', async () => {
    await post('หาคอนโดเช่า ห้วยขวาง', [GROUP_POST]);
    await post('หาคอนโดเช่า ห้วยขวาง', [GROUP_POST]);
    expect(leads()).toHaveLength(1);
    expect(replies()).toHaveLength(1);
  });
});
