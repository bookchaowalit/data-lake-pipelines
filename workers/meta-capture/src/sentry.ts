/// <reference types="@cloudflare/workers-types" />

// Optional Sentry error reporting (spec docs/specs/meta-intake.md, "Error reporting"). Adapted from
// platform-uptime-worker `src/sentry.ts`; this Worker owns its copy.
//
// Off unless the SENTRY_DSN Worker secret is set: without it `withOptionalSentry` hands every call
// straight to the plain handler and the Sentry SDK is never initialised.
//
// With a DSN: errors only (no tracing, no trace headers, no breadcrumbs, `dataCollection` all off,
// the SDK v11 form of `sendDefaultPii: false`). The webhook carries post text, links, images, the chat
// id and the secret header, so `scrubEvent` keeps the same rule as the log lines (meta-intake M8):
// only the exception type, the stack frames (no variables, no source lines) and the platform. Request
// data, user, every free-text field (event message, exception value, logentry, fingerprint) and
// non-platform contexts are dropped; a Telegram bot token is redacted from what is left.

import { captureException, withSentry } from '@sentry/cloudflare';

type Frame = {
  vars?: unknown;
  pre_context?: unknown;
  context_line?: unknown;
  post_context?: unknown;
  filename?: string;
  abs_path?: string;
  function?: string;
  module?: string;
};
type ScrubbableEvent = {
  message?: unknown;
  logentry?: unknown;
  fingerprint?: unknown;
  request?: unknown;
  user?: unknown;
  breadcrumbs?: unknown;
  extra?: unknown;
  transaction?: string;
  tags?: Record<string, unknown>;
  contexts?: Record<string, unknown>;
  exception?: {
    values?: { type?: string; value?: unknown; mechanism?: { data?: unknown }; stacktrace?: { frames?: Frame[] } }[];
  };
  debug_meta?: { images?: { code_file?: string }[] };
  sdkProcessingMetadata?: { dynamicSamplingContext?: unknown };
};

// Contexts that describe the platform only; everything else (`trace`, `response`, cloud details) goes.
const SAFE_CONTEXTS = ['os', 'runtime', 'browser', 'device', 'app'];
// An exception type is an identifier such as `TypeError`; anything else is replaced.
const TYPE_NAME = /^[A-Za-z_$][\w$.]{0,99}$/;

const stripQuery = (value: string) => value.split(/[?#]/)[0];
// Telegram bot tokens look like `/bot123456:AAH...` (also `/file/bot...`) in api.telegram.org URLs.
const redactBotTokens = (text: string) => text.replace(/bot\d+:[A-Za-z0-9_-]+/g, 'bot[redacted]');
const clean = (text: string) => redactBotTokens(stripQuery(text));

export function scrubEvent<T extends ScrubbableEvent>(event: T): T {
  delete event.request;
  delete event.user;
  delete event.breadcrumbs;
  delete event.extra;
  // Free text can hold post text, a chat id, a link or a token: none of it is kept.
  delete event.message;
  delete event.logentry;
  delete event.fingerprint;
  // The envelope `trace` header is built from this; incoming `baggage` could fill it with sentry-* values.
  if (event.sdkProcessingMetadata) delete event.sdkProcessingMetadata.dynamicSamplingContext;
  if (event.contexts) {
    const kept: Record<string, unknown> = {};
    for (const key of SAFE_CONTEXTS) if (key in event.contexts) kept[key] = event.contexts[key];
    event.contexts = kept;
  }
  if (typeof event.transaction === 'string') event.transaction = clean(event.transaction);
  if (event.tags) {
    delete event.tags.url;
    for (const [key, value] of Object.entries(event.tags)) {
      if (typeof value === 'string') event.tags[key] = clean(value);
    }
  }
  for (const value of event.exception?.values ?? []) {
    delete value.value;
    if (value.mechanism) delete value.mechanism.data;
    if (typeof value.type === 'string' && !TYPE_NAME.test(value.type)) value.type = 'Error';
    for (const frame of value.stacktrace?.frames ?? []) {
      delete frame.vars;
      delete frame.pre_context;
      delete frame.context_line;
      delete frame.post_context;
      if (typeof frame.filename === 'string') frame.filename = clean(frame.filename);
      if (typeof frame.abs_path === 'string') frame.abs_path = clean(frame.abs_path);
    }
  }
  for (const image of event.debug_meta?.images ?? []) {
    if (typeof image.code_file === 'string') image.code_file = clean(image.code_file);
  }
  return event;
}

export function sentryOptions(dsn: string | undefined) {
  return {
    dsn,
    enabled: Boolean(dsn),
    // SDK v11 replaced `sendDefaultPii` with `dataCollection`; this is its "send no PII" setting.
    dataCollection: {
      userInfo: false,
      cookies: false,
      httpHeaders: false,
      httpBodies: [],
      urlQueryParams: false,
      graphQL: { document: false, variables: false },
      genAI: { inputs: false, outputs: false },
      databaseQueryData: false,
      queues: false,
      stackFrameVariables: false,
      frameContextLines: 0,
    },
    // 0 rather than undefined: the Cloudflare SDK falls back to a SENTRY_TRACES_SAMPLE_RATE binding
    // when this is undefined, and this Worker must never send traces.
    tracesSampleRate: 0,
    tracePropagationTargets: [] as string[],
    maxBreadcrumbs: 0,
    beforeSend: scrubEvent,
    // `static` so beforeSendTransaction applies; ignoreSpans drops every span in either mode.
    traceLifecycle: 'static' as const,
    ignoreSpans: [/.*/],
    beforeSendTransaction: () => null,
  };
}

/**
 * Reports an error the Worker caught itself (its top-level catch answers Telegram with 500, so nothing
 * is left for the SDK to see). Without SENTRY_DSN there is no Sentry client and this does nothing.
 * Only the error and a fixed `where` tag go in; the scrub above removes the error's message.
 */
export function reportError(error: unknown, where: string, capture: typeof captureException = captureException): void {
  try {
    capture(error, { tags: { where } });
  } catch {
    // Error reporting must never break the capture.
  }
}

export interface SentryEnv {
  SENTRY_DSN?: string;
}

/**
 * The DSN to use, or undefined (Sentry off). Anything but a non-empty, well-formed DSN string, such as
 * a number or an object from a JSON var, means off and never throws.
 */
export function sentryDsn(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined;
  const dsn = value.trim();
  if (!dsn) return undefined;
  try {
    const url = new URL(dsn);
    const ok = (url.protocol === 'https:' || url.protocol === 'http:') && url.username !== '' && !url.search && !url.hash
      && /^\/(?:[^/]+\/)*\d+$/.test(url.pathname);
    return ok ? dsn : undefined;
  } catch {
    return undefined;
  }
}

// Trace headers a caller could send: the Worker never continues an incoming trace.
const TRACE_HEADERS = ['sentry-trace', 'baggage', 'traceparent', 'tracestate'];

/** The same request without trace headers, so the SDK cannot copy incoming baggage into an envelope. */
export function withoutTraceHeaders(request: Request): Request {
  if (!TRACE_HEADERS.some((name) => request.headers.has(name))) return request;
  const headers = new Headers(request.headers);
  for (const name of TRACE_HEADERS) headers.delete(name);
  return new Request(request, { headers });
}

export interface WorkerHandler<E extends SentryEnv> {
  // ctx is optional because the plain handler does not use it; Cloudflare always passes it.
  fetch(request: Request, env: E, ctx?: ExecutionContext): Promise<Response>;
}

/**
 * Wraps the Worker handler with Sentry only when SENTRY_DSN is a valid DSN (see `sentryDsn`). Without it every call goes to
 * `handler` untouched.
 */
export function withOptionalSentry<E extends SentryEnv>(
  handler: WorkerHandler<E>,
  wrap: typeof withSentry = withSentry,
): WorkerHandler<E> {
  let instrumented: WorkerHandler<E> | undefined;
  const sentried = () =>
    (instrumented ??= wrap((env: E) => sentryOptions(sentryDsn(env.SENTRY_DSN)), {
      fetch: (request: Request, env: E, ctx: ExecutionContext) => handler.fetch(request, env, ctx),
    } as ExportedHandler<E>) as unknown as WorkerHandler<E>);
  const enabled = (env: E) => sentryDsn(env?.SENTRY_DSN) !== undefined;

  return {
    fetch: (request, env, ctx) => (enabled(env) ? sentried().fetch(withoutTraceHeaders(request), env, ctx) : handler.fetch(request, env, ctx)),
  };
}
