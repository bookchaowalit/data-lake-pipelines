// Optional Sentry error reporting (docs/specs/meta-intake.md, "Error reporting"). Off without SENTRY_DSN;
// with it, nothing from the webhook (headers, body, post text, links, chat id) or a token reaches Sentry.
import { describe, expect, it, vi } from 'vitest';
import { reportError, scrubEvent, sentryOptions, withOptionalSentry, type SentryEnv, type WorkerHandler } from '../src/sentry';

const BOT_TOKEN = '123456789:AAH-SENTINEL_bot_token';
const WEBHOOK_SECRET = 'SENTINEL-webhook-secret';
const CHAT_ID = '987654321';
const MESSAGE_TEXT = 'SENTINEL ขายคอนโด https://facebook.com/groups/1/posts/2 โทร 0812345678';

describe('sentryOptions', () => {
  it('stays disabled when no DSN is configured', () => {
    expect(sentryOptions(undefined).enabled).toBe(false);
  });

  it('reports errors only: no PII, tracing, trace headers or breadcrumbs', () => {
    const options = sentryOptions('https://key@o0.ingest.sentry.io/1');
    expect(options.enabled).toBe(true);
    expect(options.tracesSampleRate).toBe(0);
    expect(options.tracePropagationTargets).toEqual([]);
    expect(options.maxBreadcrumbs).toBe(0);
    expect(options.beforeSendTransaction()).toBe(null);
    expect(options.traceLifecycle).toBe('static');
    expect(options.ignoreSpans).toEqual([/.*/]);
    expect(options.beforeSend).toBe(scrubEvent);
    expect(options.dataCollection).toMatchObject({
      userInfo: false,
      cookies: false,
      httpHeaders: false,
      httpBodies: [],
      urlQueryParams: false,
      stackFrameVariables: false,
      frameContextLines: 0,
    });
  });
});

describe('scrubEvent', () => {
  it('drops the Telegram webhook: secret header, body, message text, chat id and bot token', () => {
    const update = { message: { chat: { id: Number(CHAT_ID) }, text: MESSAGE_TEXT } };
    const event = scrubEvent({
      message: `parse failed: ${MESSAGE_TEXT}`,
      logentry: { message: 'chat %s', params: [CHAT_ID] },
      fingerprint: [CHAT_ID],
      request: {
        url: 'https://meta-capture.bookchaowalit.workers.dev/telegram?x=1',
        method: 'POST',
        headers: { 'x-telegram-bot-api-secret-token': WEBHOOK_SECRET },
        data: JSON.stringify(update),
      },
      user: { id: CHAT_ID, ip_address: '1.2.3.4' },
      breadcrumbs: [{ message: `fetch https://api.telegram.org/bot${BOT_TOKEN}/sendMessage` }],
      extra: { update },
      transaction: `POST /telegram?chat=${CHAT_ID}`,
      tags: { url: `https://api.telegram.org/bot${BOT_TOKEN}/sendMessage`, where: 'telegram', path: `/bot${BOT_TOKEN}/x?chat=${CHAT_ID}` },
      contexts: { runtime: { name: 'cloudflare' }, cloud_resource: { id: CHAT_ID }, response: { body: MESSAGE_TEXT }, trace: { trace_id: 't' } },
      exception: {
        values: [
          {
            type: 'Error',
            value: `bad reply ${MESSAGE_TEXT} from ${CHAT_ID} via https://api.telegram.org/bot${BOT_TOKEN}/sendMessage`,
            mechanism: { data: { chat: CHAT_ID } },
            stacktrace: {
              frames: [
                {
                  filename: `https://api.telegram.org/file/bot${BOT_TOKEN}/w.js?chat=${CHAT_ID}`,
                  abs_path: '/worker.js?secret=1',
                  function: 'handleCapture',
                  vars: { text: MESSAGE_TEXT, secret: WEBHOOK_SECRET },
                  pre_context: [MESSAGE_TEXT],
                  context_line: WEBHOOK_SECRET,
                  post_context: [CHAT_ID],
                },
              ],
            },
          },
          { type: `Error: ${MESSAGE_TEXT}`, value: CHAT_ID },
        ],
      },
      debug_meta: { images: [{ code_file: `/w.js?chat=${CHAT_ID}` }] },
    });
    const sent = JSON.stringify(event);
    for (const sentinel of [BOT_TOKEN, 'SENTINEL', WEBHOOK_SECRET, CHAT_ID, MESSAGE_TEXT, '1.2.3.4']) expect(sent).not.toContain(sentinel);
    expect(event).toEqual({
      transaction: 'POST /telegram',
      tags: { where: 'telegram', path: '/bot[redacted]/x' },
      contexts: { runtime: { name: 'cloudflare' } },
      exception: {
        values: [
          {
            type: 'Error',
            mechanism: {},
            stacktrace: { frames: [{ filename: 'https://api.telegram.org/file/bot[redacted]/w.js', abs_path: '/worker.js', function: 'handleCapture' }] },
          },
          { type: 'Error' },
        ],
      },
      debug_meta: { images: [{ code_file: '/w.js' }] },
    });
  });

  it('keeps an event without optional parts as it is', () => {
    expect(scrubEvent({ exception: { values: [{ type: 'TypeError' }] } })).toEqual({ exception: { values: [{ type: 'TypeError' }] } });
  });
});

describe('reportError', () => {
  it('passes the error and a fixed where tag only', () => {
    const capture = vi.fn();
    const error = new Error(MESSAGE_TEXT);
    reportError(error, 'telegram', capture as never);
    expect(capture).toHaveBeenCalledWith(error, { tags: { where: 'telegram' } });
  });

  it('never throws, even when the SDK does', () => {
    expect(() => reportError(new Error('x'), 'telegram', (() => { throw new Error('sdk'); }) as never)).not.toThrow();
  });

  it('is a no-op without a Sentry client (SENTRY_DSN unset)', () => {
    expect(() => reportError(new Error('x'), 'fetch')).not.toThrow();
  });
});

describe('withOptionalSentry', () => {
  const ctx = { waitUntil: () => {}, passThroughOnException: () => {}, props: {} } as unknown as ExecutionContext;

  function setup() {
    const handler: WorkerHandler<SentryEnv> = { fetch: vi.fn(async () => new Response('plain')) };
    const seen: unknown[] = [];
    // Stand-in for withSentry: records the options and returns the handler it was given.
    const wrap = vi.fn((optionsCallback: (env: SentryEnv) => unknown, wrapped: unknown) => {
      seen.push(optionsCallback({ SENTRY_DSN: ' https://key@o0.ingest.sentry.io/1 ' }));
      return wrapped;
    });
    return { handler, wrap, seen, exported: withOptionalSentry(handler, wrap as never) };
  }

  it('never touches Sentry without a DSN: the plain handler gets the same arguments', async () => {
    const { handler, wrap, exported } = setup();
    const req = new Request('https://capture.test/health');
    for (const env of [{}, { SENTRY_DSN: '' }, { SENTRY_DSN: '   ' }]) {
      expect(await (await exported.fetch(req, env, ctx)).text()).toBe('plain');
      expect(handler.fetch).toHaveBeenLastCalledWith(req, env, ctx);
    }
    expect(wrap).not.toHaveBeenCalled();
  });

  it('wraps once with a DSN and routes fetch through the wrapped handler', async () => {
    const { handler, wrap, exported, seen } = setup();
    const env = { SENTRY_DSN: 'https://key@o0.ingest.sentry.io/1' };
    const req = new Request('https://capture.test/health');
    await exported.fetch(req, env, ctx);
    await exported.fetch(req, env, ctx);
    expect(wrap).toHaveBeenCalledTimes(1);
    expect(seen[0]).toMatchObject({ enabled: true, dsn: 'https://key@o0.ingest.sentry.io/1' });
    expect(handler.fetch).toHaveBeenCalledTimes(2);
    expect(handler.fetch).toHaveBeenCalledWith(req, env, ctx);
  });

  it('the real withSentry wrapper still answers like the plain handler', async () => {
    const handler: WorkerHandler<SentryEnv> = { fetch: async () => new Response('plain') };
    const exported = withOptionalSentry(handler);
    const pending: Promise<unknown>[] = [];
    const realCtx = { waitUntil: (p: Promise<unknown>) => pending.push(p), passThroughOnException: () => {}, props: {} } as unknown as ExecutionContext;
    // A DSN that points nowhere reachable: the SDK queues the (empty) flush, nothing is sent.
    const res = await exported.fetch(new Request('https://capture.test/health'), { SENTRY_DSN: 'https://key@127.0.0.1/1' }, realCtx);
    expect(await res.text()).toBe('plain');
  });
});
