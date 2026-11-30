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
     (ให้เช่า, ปล่อยเช่า, for rent), `offer_sale` (ขาย, ขายดาวน์, for sale), or `coagent` (รับ co-agent,
     โคเอเจน). Demand wins over supply when both appear, because "หาคอนโดเช่า" contains "เช่า".
   - `property_type`: condo, house, townhouse, land, apartment or unknown.
   - `budget_thb`: the smallest and largest money figure. It understands 15,000 / 15k / 1.5 ล้าน / 2-3 ล้าน
     / หมื่น / พัน, and keeps values from 1,000 to 1,000,000,000.
   - `bedrooms`: "2 ห้องนอน", "2 นอน", "2 bed", or studio (0).
   - `areas`: the district names the property marts know (`src/property-areas.json`, generated from Gold by
     `infra/scripts/data_lake/property_areas_export.py`), longest name first, at most 3. Each area comes
     with the district median appraisal from the marts.
3. **Instant reply** (one reply per capture, replacing the plain `เก็บแล้ว`): intent and type, area with the
   district median (labelled as the Treasury appraisal, not the market price), budget, bedrooms, the post
   link, the profile link when kept, and the capture id. `#del` as a reply removes the capture and the lead.
4. **Lead record**: R2 `meta/leads/property/<capture_id>.json` in `x-intel-lake`, written once.

## The poster: three tiers (owner, 2026-11-30, "1 2 3")

| Tier | What is kept | When |
|---|---|---|
| 3 | the post link | always, when the message has one |
| 1 | a profile link: a facebook.com, instagram.com or threads.com link that is not a post, group or photo link | always, when the sender pasted one |
| 2 | the poster's name (`#author <name>`), and phone numbers and LINE IDs found in the text | only when `PROPERTY_LEAD_CONTACTS=on`, which is off until the owner signs the LIA below |

- Purpose: to answer the poster's own published request to rent, buy, let or sell, once, through the channel
  they published. No marketing list, no resale, and no message to anyone who did not post a request.
- Retention: lead records are deleted after 90 days by the R2 lifecycle rule `property-leads-90d` on
  `meta/leads/property/`, or at once with `#del`. An opt-out is a `#del` on that lead. The raw landing copy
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
- Reading screenshots at once. The cron still OCRs them later. For an instant lead, paste the text.

## Acceptance

- L1: "หาคอนโดเช่า ห้วยขวาง งบ 15,000 1 ห้องนอน" plus a group post link replies want_rent condo,
  ห้วยขวาง with its median, budget 15,000, 1 bedroom, and the post link. The lead record has the same fields,
  and contact is null.
- L2: "ขายดาวน์ คอนโด 2.5 ล้าน" is offer_sale with a budget of 2,500,000. A news capture with no property
  words keeps the plain reply.
- L3: with contacts off, a phone number in the text is not in the lead record. With contacts on, it is.
- L4: `#del` on the lead reply deletes the lead record.
- L5: a retried update writes no second lead and sends no second reply.
