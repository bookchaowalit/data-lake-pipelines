// Optional Sentry error reporting (docs/specs/meta-intake.md, "Error reporting"). Off without SENTRY_DSN;
// with it, nothing from the webhook (headers, body, post text, links, chat id) or a token reaches Sentry.
import { describe, expect, it, vi } from 'vitest';
import { reportError, scrubEvent, sentryDsn, sentryOptions, withOptionalSentry, withoutTraceHeaders, type SentryEnv, type WorkerHandler } from '../src/sentry';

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

describe('sentryDsn (a bad SENTRY_DSN means off, never a crash)', () => {
  it('accepts a well-formed DSN and trims it', () => {
    expect(sentryDsn(' https://key@o1.ingest.sentry.io/42 ')).toBe('https://key@o1.ingest.sentry.io/42');
  });

  it('treats a number, an object, an empty string and a malformed DSN as off', () => {
    for (const value of [42, { dsn: 'https://key@o1.ingest.sentry.io/42' }, ['x'], null, true, '', '   ', 'not a dsn',
      'https://o1.ingest.sentry.io/42', 'https://key@o1.ingest.sentry.io/', 'ftp://key@host/1', 'https://key@host/1?x=1']) {
      expect(sentryDsn(value)).toBe(undefined);
    }
  });

  it('runs the plain handler, without throwing, for a SENTRY_DSN that is not a usable string', async () => {
    const wrap = vi.fn();
    const plain: WorkerHandler<SentryEnv> = { fetch: vi.fn(async () => new Response('plain')) } as unknown as WorkerHandler<SentryEnv>;
    const exported = withOptionalSentry(plain, wrap as never);
    const ctx = { waitUntil: () => {}, passThroughOnException: () => {}, props: {} } as unknown as ExecutionContext;
    for (const SENTRY_DSN of [42, { a: 1 }, '', 'not a dsn']) {
      const env = { SENTRY_DSN } as unknown as SentryEnv;
      expect(await (await exported.fetch(new Request('https://w.test/health'), env, ctx)).text()).toBe('plain');
    }
    expect(wrap).not.toHaveBeenCalled();
  });
});

describe('incoming trace headers never reach Sentry', () => {
  const BAGGAGE_SENTINEL = 'BAGGAGESENTINEL';

  it('withoutTraceHeaders drops sentry-trace, baggage, traceparent and tracestate and keeps the rest', async () => {
    const req = new Request('https://w.test/telegram', {
      method: 'POST',
      body: '{"x":1}',
      headers: {
        'sentry-trace': '0123456789abcdef0123456789abcdef-0123456789abcdef-1',
        baggage: `sentry-trace_id=0123456789abcdef0123456789abcdef,sentry-release=${BAGGAGE_SENTINEL}`,
        traceparent: '00-0123456789abcdef0123456789abcdef-0123456789abcdef-01',
        tracestate: `x=${BAGGAGE_SENTINEL}`,
        'content-type': 'application/json',
      },
    });
    const out = withoutTraceHeaders(req);
    for (const name of ['sentry-trace', 'baggage', 'traceparent', 'tracestate']) expect(out.headers.has(name)).toBe(false);
    expect(out.headers.get('content-type')).toBe('application/json');
    expect(await out.text()).toBe('{"x":1}');
    const plain = new Request('https://w.test/health');
    expect(withoutTraceHeaders(plain)).toBe(plain);
  });

  it('scrubEvent drops the dynamic sampling context (the envelope trace header)', () => {
    const event = scrubEvent({ sdkProcessingMetadata: { dynamicSamplingContext: { release: BAGGAGE_SENTINEL } } });
    expect(JSON.stringify(event)).not.toContain(BAGGAGE_SENTINEL);
  });

  it('a request with baggage sends none of its values in the envelope (headers or body)', async () => {
    const sent: string[] = [];
    const realFetch = globalThis.fetch;
    const stub = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = input instanceof Request ? input.url : String(input);
      const body = init?.body ?? (input instanceof Request ? await input.text() : '');
      sent.push(`${url}\n${JSON.stringify(init?.headers ?? {})}\n${typeof body === 'string' ? body : new TextDecoder().decode(body as Uint8Array)}`);
      return new Response('{}', { status: 200 });
    });
    vi.stubGlobal('fetch', stub);
    try {
      const plain: WorkerHandler<SentryEnv> = {
        fetch: async (request: Request) => {
          // What the handler sees: no trace headers.
          expect(request.headers.has('baggage')).toBe(false);
          reportError(new Error('boom'), 'telegram');
          return new Response('ok');
        },
      } as unknown as WorkerHandler<SentryEnv>;
      const exported = withOptionalSentry(plain);
      const pending: Promise<unknown>[] = [];
      const ctx = { waitUntil: (p: Promise<unknown>) => pending.push(p), passThroughOnException: () => {}, props: {} } as unknown as ExecutionContext;
      const req = new Request('https://w.test/telegram', {
        method: 'POST',
        body: '{}',
        headers: {
          'sentry-trace': '0123456789abcdef0123456789abcdef-0123456789abcdef-1',
          baggage: `sentry-trace_id=0123456789abcdef0123456789abcdef,sentry-public_key=key,sentry-release=${BAGGAGE_SENTINEL},sentry-environment=${BAGGAGE_SENTINEL},sentry-transaction=${BAGGAGE_SENTINEL}`,
        },
      });
      const res = await exported.fetch(req, { SENTRY_DSN: 'https://key@o1.ingest.sentry.io/42' }, ctx);
      expect(await res.text()).toBe('ok');
      await Promise.allSettled(pending);
      // The SDK keeps one client per isolate, so the DSN host can be an earlier test's: match the envelope path.
      const envelopes = sent.filter((s) => s.includes('/envelope/'));
      expect(envelopes.length).toBeGreaterThan(0);
      for (const envelope of envelopes) {
        expect(envelope).toContain('"type":"event"');
        expect(envelope).not.toContain(BAGGAGE_SENTINEL);
        expect(envelope).not.toContain('0123456789abcdef0123456789abcdef');
        expect(envelope).not.toContain('boom');
      }
    } finally {
      vi.stubGlobal('fetch', realFetch);
      vi.unstubAllGlobals();
    }
  });
});
