---
title: "SPEC — Property leads from shared social posts (instant reply in the meta-capture bot)"
status: approved
created: 2026-11-30
owner: bookchaowalit
related: [meta-intake.md, property-bi.md, ../../systems/ai-data/crawl-legal-packets/property-coagent-th.yaml]
---

# SPEC — Property leads from shared social posts

On 2026-11-30 the owner asked for social posts about renting or buying condos and houses, with the person who
posted, captured "easily and at once". Facebook groups and Marketplace have no API and sit behind a login.
Collecting them automatically is ruled out (Meta terms, the computer crime act on evading bot checks, PDPA),
as the meta-intake spec already says. The fast lawful route is the owner's own bot, `@meta_capture_bot`. A
person on the team sees a post, copies its text and link into the bot, and the bot answers within seconds with
the lead.

## Behaviour

1. **Detection.** A capture is a property lead when its text carries `#p`, or when the rules below find an
   intent and a property type (or an intent and a budget). Other captures keep today's reply.
2. **Fields** (Thai text, deterministic rules in `workers/meta-capture/src/property.ts`, no AI call, so nothing
   leaves the Worker):
   - `intent`: `want_rent` (หาเช่า, ต้องการเช่า, อยากเช่า), `want_buy` (หาซื้อ, ต้องการซื้อ), `offer_rent`
     (ให้เช่า, ปล่อยเช่า, หาคนเช่า, หาผู้เช่า, for rent), `offer_sale` (ขาย, ขายดาวน์, หาคนซื้อ, for sale), or
     `coagent`. An owner looking for a tenant or buyer is supply. Demand wins over plain supply words,
     because "หาคอนโดเช่า" contains "เช่า".
   - `coagent`: a flag, true when the post accepts co-agents. "ไม่รับ co-agent" makes it false. It is
     the intent only when the post says nothing else.
   - `property_type`: condo, house, townhouse, land, apartment or unknown.
   - `budget_thb`: the smallest and largest money figure. It understands 15,000 / 15k / 1.5 ล้าน / 2-3 ล้าน
     / หมื่น / พัน, and keeps values from 1,000 to 1,000,000,000. Phone numbers are removed first. A bare
     number needs a money word close to it and at least 4 digits, and it is skipped after a room, floor or
     street label.
   - `bedrooms`: "2 ห้องนอน", "10 ห้องนอน", "2 นอน", "2 bed", or studio (0) when no count is given.
   - Stations are read first and taken out of the text, so "BTS บางเขน" is not also read as the district
     บางเขน. The full name must match: "BTS พหลโยธิน 59" is not the station พหลโยธิน.
   - Stations: when fewer than 3 districts are named, a BTS, MRT, ARL or SRT station named right after a
     transit word (BTS, MRT, รถไฟฟ้า, สถานี) adds its district. The list is `src/property-stations.json`: 56
     stations whose district Wikidata (CC0) names directly, fetched 2026-11-30. Stations that Wikidata places
     only in a แขวง were left out. The reply marks these areas "เขตตาม Wikidata โดยประมาณ".
   - `areas`: the district names the property marts know (`src/property-areas.json`, generated from Gold by
     `infra/scripts/data_lake/property_areas_export.py`), longest name first, at most 3. A name of
     up to 4 letters must stand alone, after a space, `เขต` or `อ.`, so that "เสนา" is not read inside
     "เสนาคิทท์". Each area comes with the district median appraisal of condo units from the marts.
3. **Instant reply** (one reply per capture, replacing the plain `เก็บแล้ว`): intent and type, a co-agent
   mark, the area with its link on the property site, budget, bedrooms, the post link, the profile link when
   kept, and the capture id. The district's median condo appraisal is shown only for condo, apartment and
   unknown types, labelled as the Treasury appraisal of condo units and not the market price. It is never
   shown for a house or land. Links over 300 characters are cut, and the reply stays under Telegram's 4,096
   characters with the capture id last. In an album where an uncaptioned photo arrived first, the plain ack
   has already gone out, so the lead gets its own reply, once (marker `lead_ack`).
4. **Lead record**: R2 `meta/leads/property/<capture_id>.json` in `x-intel-lake`, written once. Area entries
   keep the median that was shown.
5. **Opt-out keys**: the post (`post`), the poster's profile (`profile`, the same canonical form) and the
   post's text (`content`: links, #tags, punctuation and spaces removed, kept only from 40 letters up, so two
   people's short template posts never share a key). The lead stores them as `keys`, each with an index
   `by-<kind>/<sha256>/<capture_id>` and, after an opt-out, a tombstone `deleted-<kind>/<sha256>`. A share link
   (`facebook.com/share/…`) that hashes differently from the post is still caught through the profile or the
   text.
   - The profile key only comes from a real profile: `profile.php` with a numeric id, one username segment that
     is not a site page (login, help, share and the like), or a Threads `@user`.
   - The text key ignores the team's `#note`, `#g` and `#author` values. It never joins two leads whose known
     profiles differ: a shared template from another poster is neither deleted nor blocked.
   - A copy found through a key is tombstoned by its own post key, so the share link stays blocked. The cron
     gets a delete request for it too. Its poster's profile is not blocked on a text match alone.
   - Leads and tombstones from the first release, which carry only `post_hash`, are read as the post key.
   - Profile keys ignore dots and case in Facebook usernames, skip site pages (Instagram `direct` too), and
     take the first real profile link when a login or help link comes first. Text keys drop links with or
     without a scheme.
   - Each index entry holds the poster's profile key, so a copy still being written is compared too. A copy
     found by key has its post key followed one level, so an older short-caption share of it goes too.
   - The cron gets a delete request only for copies the same chat captured, written before that copy's index
     entry is removed, so a retry still finds it. Copies in other team chats lose their lead only: raw data in
     another chat is never deleted on a key match.
   - A text match alone is weak. The copy's lead goes, but its raw data, its post key and its other shares are
     touched only when the same poster's profile is known on both sides.
   - A new share of an opted-out post is stored by the landing step as always. When it matches by post link or
     profile, the Worker sends the cron a delete request and replies "ไม่เก็บ: เจ้าของโพสต์นี้ขอให้ลบแล้ว". When
     only the text matches, no lead is made and the raw capture stays.
6. **Post key**: the post link in canonical form (`postKey`, the same rules as meta.py `normalize_url`:
   Meta hosts folded, `l.facebook.com` unwrapped, only post-identifying params kept, trailing slash
   dropped). Its sha256 is `post_hash` in the lead. Before the lead is written, an index entry
   `meta/leads/property/by-post/<post_hash>/<capture_id>` is written.
7. **Delete**: `#del` as a reply first writes the capture tombstone
   `meta/leads/property/deleted/<capture_id>` holding the `post_hash`, so a retry after a failure part-way
   still knows the keys. It then deletes the lead, writes a tombstone for each key, and deletes every lead in
   each key's index, so shares with other tracking params, host spellings or share links go too. A resent update, a write still in flight, or a later
   share of the same post never brings a lead back: the Worker checks both tombstones before writing and
   again after. A `#del` from any allowed chat covers the copies other team chats kept, because an opt-out
   must reach every copy. Only chats in `META_CAPTURE_CHAT_IDS` can send one.
8. **One lead reply**: whichever update claims `lead_ack` sends the lead reply. A transient Telegram refusal
   releases the claim, so the resend tries again. Two updates racing never both send.

## The poster: three tiers (owner, 2026-11-30, "1 2 3")

| Tier | What is kept | When |
|---|---|---|
| 3 | the post link | always, when the message has one |
| 1 | a profile link: a facebook.com, instagram.com or threads.com link that is not a post, group or photo link | always, when the sender pasted one |
| 2 | the poster's name (`#author <name>`), and phone numbers (0xx and +66) and LINE IDs (a standalone LINE label, or a line.me link) found in the text | only when `PROPERTY_LEAD_CONTACTS=on`, which is off until the owner signs the LIA below. Kept in the lead record only, never in the chat reply, because a Telegram message cannot be deleted by `#del` or the 90-day rule |

- Purpose: to answer the poster's own published request to rent, buy, let or sell, once, through the channel
  they published. No marketing list, no resale, and no message to anyone who did not post a request.
- Retention: lead records, index entries and tombstones are deleted after 90 days by the R2 lifecycle rule
  `property-leads-90d` on `meta/leads/property/` (added and checked with `wrangler r2 bucket lifecycle list
  x-intel-lake` on 2026-11-30, before the first lead). A Worker cron backup was dropped, because the account
  already uses the 5 cron triggers of the Workers free plan. A lead also goes at once with `#del`. An opt-out is a `#del` on that lead. The raw landing copy
  keeps the meta-intake rule of 30 days.
- The bot replies only to chats in `META_CAPTURE_CHAT_IDS`, so leads reach only the owner and the team chats
  added there.
- Tier 2 LIA (draft, for the owner): the purpose is the reply above. Necessity: without a contact, the request
  cannot be answered outside the group. Balance: the contact was published by the person for exactly this,
  it is used once, it is deleted after 90 days, and opt-out is immediate. A lawyer review is recommended
  before commercial use (D-2).

## Not in scope

- Automatic collection from Facebook groups, Marketplace, Instagram or TikTok.
- Threads keyword search API: automatic and lawful, but it needs the owner's Meta app (O-3). It gets its own
  spec once the app exists.
- Reading screenshots at once. The cron still OCRs them later. A screenshot sent without text gets a reply
  that says to paste the post's text for an instant lead.

## Acceptance

- L1: "หาคอนโดเช่า ห้วยขวาง งบ 15,000 1 ห้องนอน" plus a group post link replies want_rent condo,
  ห้วยขวาง with its median, budget 15,000, 1 bedroom, and the post link. The lead record has the same fields,
  and contact is null.
- L2: "ขายดาวน์ คอนโด 2.5 ล้าน" is offer_sale with a budget of 2,500,000. A news capture with no property
  words keeps the plain reply.
- L3: with contacts off, a phone number in the text is not in the lead record. With contacts on, it is.
- L4: `#del` on the lead reply deletes the lead record.
- L5: a retried update writes no second lead and sends no second reply.
