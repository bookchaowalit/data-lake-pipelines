// Property leads (spec docs/specs/property-leads.md L1-L5).
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import worker, { contentKey, type Env } from '../src/worker';
import { areasOf, bedroomsOf, budgetOf, classify, contactsOf, isLead, linksSplit, postKey, profileKey } from '../src/property';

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
    expect(classify('ให้เช่าคอนโดสวย หากสนใจเช่าทักได้เลย').intent).toBe('offer_rent'); // "หาก" is not "หา"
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
    expect(budgetOf('งบ 15000 บาท โทร (+66) 81 234 5678 ราคาคุยได้')).toEqual({ min: 15000, max: 15000 });
    expect(budgetOf('ราคา 1500000-2000000 บาท')).toEqual({ min: 1500000, max: 2000000 });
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
    expect(linksSplit(['https://www.instagram.com/photographybyann/', 'https://www.instagram.com/p/Cx1/']))
      .toEqual({ post_url: 'https://www.instagram.com/p/Cx1/', profile_url: 'https://www.instagram.com/photographybyann/' });
  });
  it('finds phones and LINE ids', () => {
    expect(contactsOf('โทร 081-234-5678 line id: abc_123')).toEqual({ phones: ['0812345678'], line_ids: ['abc_123'] });
    expect(contactsOf('ให้เช่า Skyline Condo').line_ids).toEqual([]);
    expect(contactsOf('LINE: https://line.me/ti/p/~agent_12').line_ids).toEqual(['agent_12']);
  });
  it('post keys fold hosts and drop tracking params like meta.py', () => {
    expect(postKey('https://m.facebook.com/groups/1/posts/2/?fbclid=abc&mibextid=z'))
      .toBe(postKey('https://www.facebook.com/groups/1/posts/2'));
    expect(postKey('https://www.threads.net/@a/post/b')).toBe(postKey('https://threads.com/@a/post/b/'));
    expect(postKey('https://www.facebook.com/permalink.php?story_fbid=9&id=8&fbclid=x'))
      .toBe('https://facebook.com/permalink.php?id=8&story_fbid=9');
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
    // contacts never go into the chat, where #del and the 90-day rule cannot reach them
    expect(replies()[0]).not.toContain('0812345678');
    expect(replies()[0]).not.toContain('somchai01');
    expect(replies()[0]).toContain('ติดต่อ: เก็บไว้ในลีดแล้ว');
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

  it('#del reaches shares of the same post with other tracking params or host spellings', async () => {
    await post('หาคอนโดเช่า ห้วยขวาง', ['https://m.facebook.com/groups/123/posts/456/?fbclid=one']);
    await post('หาคอนโดเช่า ห้วยขวาง', ['https://www.facebook.com/groups/123/posts/456?fbclid=two'], 12, 3);
    expect(leads()).toHaveLength(2);
    await post('#del', [], 11, 2, { message_id: 999, from: { id: 1, is_bot: true }, text: replies()[0] });
    expect(leads()).toHaveLength(0);
    await post('หาคอนโดเช่า ห้วยขวาง', ['https://facebook.com/groups/123/posts/456'], 13, 4); // shared again later
    expect(leads()).toHaveLength(0);
  });

  it('a #del retried after a failure part-way still removes every share', async () => {
    await post('หาคอนโดเช่า ห้วยขวาง', [GROUP_POST]);
    await post('หาคอนโดเช่า ห้วยขวาง', [GROUP_POST], 12, 3);
    const del = () => post('#del', [], 11, 2, { message_id: 999, from: { id: 1, is_bot: true }, text: replies()[0] });
    const list = bucket.list.bind(bucket);
    let fail = true;
    bucket.list = async (opts) => {
      if (fail) {
        fail = false;
        throw new Error('R2 down');
      }
      return list(opts);
    };
    expect((await del()).status).toBe(500); // Telegram resends it
    expect((await del()).status).toBe(200);
    expect(leads()).toHaveLength(0);
  });

  it('a lead whose lead_ack is already claimed is not sent again', async () => {
    await post('หาคอนโดเช่า ห้วยขวาง', [GROUP_POST]);
    const before = replies().length;
    for (const k of [...bucket.objects.keys()]) if (k.endsWith('/ack')) bucket.objects.delete(k); // plain ack lost
    await post('หาคอนโดเช่า ห้วยขวาง', [GROUP_POST]);
    expect(replies().length).toBe(before);
  });

  it('#del reaches a share link through the profile or the post text', async () => {
    const profile = 'https://www.facebook.com/profile.php?id=100012345';
    const long = 'หาคอนโดเช่า ห้วยขวาง งบ 15,000 บาท ใกล้รถไฟฟ้า ย้ายเข้าได้ต้นเดือนหน้า ติดต่อในโพสต์';
    await post(long, [GROUP_POST, profile]);
    await post(long, ['https://www.facebook.com/share/p/AbCdEf/'], 12, 3); // same text, a share link
    await post('หาบ้านเช่า บางนา งบ 20,000 บาท', ['https://www.facebook.com/share/p/XyZ/', profile], 13, 4); // same poster
    expect(leads()).toHaveLength(3);
    await post('#del', [], 11, 2, { message_id: 999, from: { id: 1, is_bot: true }, text: replies()[0] });
    expect(leads()).toHaveLength(0);
  });

  it('a short template from someone else is not caught by another opt-out', async () => {
    await post('หาคอนโดเช่า ห้วยขวาง', [GROUP_POST]);
    await post('#del', [], 11, 2, { message_id: 999, from: { id: 1, is_bot: true }, text: replies()[0] });
    await post('หาคอนโดเช่า ห้วยขวาง', ['https://www.facebook.com/groups/9/posts/8/'], 14, 5);
    expect(leads()).toHaveLength(1);
  });

  it('a BTS/MRT station gives its district only after a transit word', async () => {
    const st = (await import('../src/property-stations.json')).default.stations[0];
    const viaStation = areasOf(`หาคอนโดเช่า ใกล้ BTS ${st.station}`);
    expect(viaStation.some((a) => a.station === st.station && a.district === st.district)).toBe(true);
    expect(areasOf(`ร้าน${st.station}อร่อย`).some((a) => a.station)).toBe(false);
  });

  it('a screenshot with no text gets a hint for an instant lead', async () => {
    await worker.fetch(new Request('https://w.test/telegram', { method: 'POST', headers: { 'x-telegram-bot-api-secret-token': SECRET },
      body: JSON.stringify({ update_id: 70, message: { message_id: 70, date: DATE, chat: { id: CHAT }, from: { id: CHAT },
        photo: [{ file_id: 'x' }] } }) }), env);
    expect(replies()[0]).toContain('วางข้อความโพสต์มาด้วย จะได้ลีดทันที');
  });

  it('a station named like another district counts as the station only', () => {
    const areas = areasOf('หาคอนโดเช่า ใกล้ BTS บางเขน');
    expect(areas.map((a) => [a.district, a.station])).toEqual([['จตุจักร', 'บางเขน']]); // not the district บางเขน
    expect(areasOf('หาคอนโด BTS พหลโยธิน 59').some((a) => a.station === 'พหลโยธิน')).toBe(false);
  });

  it('only real profile links become opt-out keys', () => {
    expect(profileKey('https://www.facebook.com/profile.php?id=100012345')).toBe('facebook:100012345');
    expect(profileKey('https://www.facebook.com/some.name')).toBe('facebook:somename');
    expect(profileKey('https://www.facebook.com/SomeName')).toBe('facebook:somename');
    expect(profileKey('https://www.instagram.com/direct/')).toBeNull();
    expect(linksSplit(['https://www.facebook.com/login.php?next=x', 'https://www.facebook.com/real.person']).profile_url)
      .toBe('https://www.facebook.com/real.person');
    expect(profileKey('https://www.facebook.com/login.php?next=x')).toBeNull();
    expect(profileKey('https://www.facebook.com/help')).toBeNull();
    expect(profileKey('https://www.threads.com/@agent')).toBe('threads:@agent');
  });

  it('a distance after a station name is not another station', () => {
    expect(areasOf('ใกล้ BTS สะพานควาย 300 ม.').map((a) => a.district)).toEqual(['พญาไท']);
  });

  it('links without a scheme do not change the text key', () => {
    const t = 'หาคอนโดเช่า ห้วยขวาง งบ 15,000 บาท ใกล้รถไฟฟ้า ย้ายเข้าได้ต้นเดือนหน้า';
    expect(contentKey(`${t} www.facebook.com/share/p/Ab/`)).toBe(contentKey(`${t} https://facebook.com/groups/1/posts/2`));
  });

  it('team notes do not change the text key', () => {
    const t = 'หาคอนโดเช่า ห้วยขวาง งบ 15,000 บาท ใกล้รถไฟฟ้า ย้ายเข้าได้ต้นเดือนหน้า';
    expect(contentKey(`${t}\n#note นัดพรุ่งนี้`)).toBe(contentKey(t));
  });

  it('a lead from the first release (post_hash only) is still deleted with its other shares', async () => {
    await post('หาคอนโดเช่า ห้วยขวาง', [GROUP_POST]);
    await post('หาคอนโดเช่า ห้วยขวาง อีก', [GROUP_POST], 12, 3);
    const first = leads().find((k) => k.endsWith('-10.json'))!;
    const rec = JSON.parse(String(bucket.objects.get(first)!.body));
    rec.post_hash = rec.keys.post;
    delete rec.keys;
    bucket.objects.set(first, { body: JSON.stringify(rec) });
    await post('#del', [], 11, 2, { message_id: 999, from: { id: 1, is_bot: true }, text: replies()[0] });
    expect(leads()).toHaveLength(0);
  });

  it('the same long template from two different posters stays two leads', async () => {
    const tpl = 'หาคอนโดเช่า ห้วยขวาง งบ 15,000 บาท ใกล้รถไฟฟ้า ย้ายเข้าได้ต้นเดือนหน้า ติดต่อในโพสต์';
    await post(tpl, [GROUP_POST, 'https://www.facebook.com/profile.php?id=111111']);
    await post(tpl, ['https://www.facebook.com/groups/9/posts/8/', 'https://www.facebook.com/profile.php?id=222222'], 12, 3);
    await post('#del', [], 11, 2, { message_id: 999, from: { id: 1, is_bot: true }, text: replies()[0] });
    expect(leads()).toHaveLength(1);
    await post(tpl, ['https://www.facebook.com/groups/7/posts/6/', 'https://www.facebook.com/profile.php?id=222222'], 13, 4);
    expect(leads()).toHaveLength(2); // the other poster is not blocked
  });

  it('a copy found by text alone loses its lead only; with the same poster it is fully deleted', async () => {
    const long = 'หาคอนโดเช่า ห้วยขวาง งบ 15,000 บาท ใกล้รถไฟฟ้า ย้ายเข้าได้ต้นเดือนหน้า ติดต่อในโพสต์';
    const share = 'https://www.facebook.com/share/p/AbCdEf/';
    await post(long, [GROUP_POST]);
    await post(long, [share], 12, 3);
    await post('#del', [], 11, 2, { message_id: 999, from: { id: 1, is_bot: true }, text: replies()[0] });
    expect(leads()).toHaveLength(0);
    const dels = () => [...bucket.objects.keys()].filter((k) => k.includes('meta_capture_del/'));
    expect(dels().some((k) => k.includes('-12/'))).toBe(false); // weak match: raw data stays
    const profile = 'https://www.facebook.com/profile.php?id=100099';
    const other = 'ขายคอนโด บางนา ราคา 2.5 ล้าน ใกล้รถไฟฟ้า พร้อมเฟอร์นิเจอร์ครบ ติดต่อในโพสต์';
    await post(other, ['https://www.facebook.com/groups/5/posts/6/', profile], 16, 7);
    await post(other, ['https://www.facebook.com/share/p/Zz/', profile], 17, 8);
    const firstReply = replies().find((r) => r.includes('-16'))!;
    await post('#del', [], 18, 9, { message_id: 998, from: { id: 1, is_bot: true }, text: firstReply });
    expect(dels().some((k) => k.includes('-17/'))).toBe(true); // same poster: strong
  });

  it('a new share matching an opted-out post: by link it is deleted, by text alone it only gets no lead', async () => {
    const long = 'หาคอนโดเช่า ห้วยขวาง งบ 15,000 บาท ใกล้รถไฟฟ้า ย้ายเข้าได้ต้นเดือนหน้า ติดต่อในโพสต์';
    await post(long, [GROUP_POST]);
    await post('#del', [], 11, 2, { message_id: 999, from: { id: 1, is_bot: true }, text: replies()[0] });
    await post('หาคอนโดเช่า', [GROUP_POST], 15, 6); // the same post link again
    expect([...bucket.objects.keys()].some((k) => k.includes('meta_capture_del/') && k.includes('-15/'))).toBe(true);
    expect(replies().at(-1)).toMatch(/^ไม่เก็บ: เจ้าของโพสต์นี้ขอให้ลบแล้ว/);
    await post(long, ['https://www.facebook.com/share/p/New1/'], 19, 10); // the same text, another link
    expect(leads()).toHaveLength(0);
    expect([...bucket.objects.keys()].some((k) => k.includes('meta_capture_del/') && k.includes('-19/'))).toBe(false);
    expect(replies().at(-1)).toMatch(/ไม่ทำลีด: ข้อความตรงกับโพสต์ที่ขอให้ลบ/);
  });

  it('a #del never asks the cron to delete another chat\'s capture', async () => {
    env.META_CAPTURE_CHAT_IDS = `${CHAT},5555`;
    await post('หาคอนโดเช่า ห้วยขวาง', [GROUP_POST]);
    const other = { message_id: 20, date: DATE, chat: { id: 5555 }, from: { id: 5555 },
      text: `หาคอนโดเช่า ห้วยขวาง ${GROUP_POST}`, entities: [{ type: 'url', offset: 20, length: GROUP_POST.length }] };
    await worker.fetch(new Request('https://w.test/telegram', { method: 'POST', headers: { 'x-telegram-bot-api-secret-token': SECRET },
      body: JSON.stringify({ update_id: 50, message: other }) }), env);
    expect(leads()).toHaveLength(2);
    await post('#del', [], 11, 2, { message_id: 999, from: { id: 1, is_bot: true }, text: replies()[0] });
    expect(leads()).toHaveLength(0); // both leads go
    const dels = [...bucket.objects.keys()].filter((k) => k.includes('meta_capture_del/'));
    expect(dels.every((k) => !k.includes('-20/'))).toBe(true); // but no raw delete for the other chat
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

  it('L5 a resent update writes no second lead and sends no second reply', async () => {
    await post('หาคอนโดเช่า ห้วยขวาง', [GROUP_POST]);
    await post('หาคอนโดเช่า ห้วยขวาง', [GROUP_POST]);
    expect(leads()).toHaveLength(1);
    expect(replies()).toHaveLength(1);
  });
});
