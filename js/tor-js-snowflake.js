// tor-js-snowflake: a Snowflake dialer for tor-js's `snowflake` option.
//
// Loads the snowflake-wasm package and returns a dialer implementing
// tor-js's SnowflakeDialerLike: `dial()` resolves to a pipe with
// read/write/closeWrite/close.
//
// Snowflake dials are slow (broker match + WebRTC + Turbo/KCP/SMUX, often
// 10-60 s), so the dialer keeps one pipe dialing in the background while
// Arti is busy with other work. Idle Snowflake pipes can go stale (the
// WebRTC data channel errors out while waiting), so prefetched pipes are
// only handed out if they are younger than `maxPipeAgeMs`; older ones are
// closed and redialed.
//
// Usage:
//   import { createSnowflakeDialer } from './tor-js-snowflake.js';
//   const snowflake = await createSnowflakeDialer();
//   const client = new TorClient({ snowflake, bridges: [SNOWFLAKE_BRIDGE_LINE] });

import init, { SnowflakeDialer } from '../pkg/snowflake_wasm.js';

/** Default Tor Project Snowflake bridge fingerprint (bridge identity). */
export const SNOWFLAKE_BRIDGE_FINGERPRINT = '2B280B23E1107BB62ABFC40DDCC8824814F80A72';

/** A bridge line for Arti: dummy address (the transport dials the real bridge). */
export const SNOWFLAKE_BRIDGE_LINE = `Bridge 192.0.2.3:80 ${SNOWFLAKE_BRIDGE_FINGERPRINT}`;

/** Default Snowflake broker URL. */
export const SNOWFLAKE_BROKER_URL = 'https://snowflake-broker.torproject.net/';

/**
 * Create a Snowflake dialer for tor-js.
 *
 * @param {object} [opts]
 * @param {string} [opts.brokerUrl]  Snowflake broker URL
 * @param {string} [opts.fingerprint] Bridge fingerprint sent to the broker
 * @param {number} [opts.timeoutMs]  Per-dial timeout in milliseconds
 * @param {number} [opts.prefetch]   Pipes kept dialing in the background (default 1)
 * @param {number} [opts.maxPipeAgeMs] Max age of a prefetched pipe (default 20000)
 */
export async function createSnowflakeDialer({
  brokerUrl, fingerprint, timeoutMs, prefetch = 1, maxPipeAgeMs = 20000,
} = {}) {
  await init();
  const wasmDialer = new SnowflakeDialer();
  if (brokerUrl) wasmDialer.set_broker_url(brokerUrl);
  if (fingerprint) wasmDialer.set_fingerprint(fingerprint);
  if (timeoutMs) wasmDialer.set_timeout_ms(timeoutMs);

  /** Resolved pipes waiting to be handed to Arti: `{ pipe, at }`. */
  const ready = [];
  /** In-flight dial promises. */
  const pending = new Set();
  let closed = false;
  let totalDials = 0;
  let totalReady = 0;

  const pump = (target = prefetch) => {
    while (!closed && ready.length + pending.size < target) {
      totalDials++;
      const p = wasmDialer.dial().then((pipe) => {
        pending.delete(p);
        if (closed) { pipe.close(); return; }
        totalReady++;
        ready.push({ pipe, at: Date.now() });
        // eslint-disable-next-line no-console
        console.debug(`[snowflake] prefetched pipe ready (${ready.length} ready)`);
      }).catch((e) => {
        pending.delete(p);
        // eslint-disable-next-line no-console
        console.warn('[snowflake] prefetch dial failed:', String(e));
      });
      pending.add(p);
    }
  };

  pump();

  /** Take a fresh prefetched pipe, closing any stale ones. */
  const takeFreshPipe = () => {
    while (ready.length > 0) {
      const { pipe, at } = ready.shift();
      if (Date.now() - at <= maxPipeAgeMs) return pipe;
      pipe.close();
    }
    return null;
  };

  return {
    /** Dial a pipe: use a prefetched one if fresh, else wait for an in-flight dial. */
    async dial() {
      pump(Math.max(prefetch, 1));
      const fresh = takeFreshPipe();
      if (fresh) {
        pump();
        return fresh;
      }
      // Wait for at least one in-flight dial to settle, then retry.
      for (;;) {
        pump(Math.max(prefetch, 1));
        if (pending.size === 0) throw new Error('Snowflake dialer: no dial in flight');
        await Promise.race([...pending].map((p) => p.catch(() => {})));
        const pipe = takeFreshPipe();
        if (pipe) {
          pump();
          return pipe;
        }
      }
    },
    /** Stop prefetching and close any pipes waiting in the pool. */
    close() {
      closed = true;
      for (const { pipe } of ready) pipe.close();
      ready.length = 0;
    },
    /** Debug counters. */
    get stats() {
      return { ready: ready.length, pending: pending.size, totalDials, totalReady };
    },
  };
}
