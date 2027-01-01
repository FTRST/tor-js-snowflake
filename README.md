# tor-js-snowflake

Snowflake transport for [`tor-js`](https://github.com/ethereum/tor-js): lets a
browser reach the Tor network through the Tor Project's Snowflake bridge
(volunteer WebRTC proxies) with no gateway server and nothing to install.

This repository has two parts:

- `src/` — a Rust/WebAssembly crate (`snowflake-wasm`) implementing the
  Snowflake client stack (broker signaling, WebRTC DataChannel, Turbo
  encapsulation framing, KCP, SMUX) and exposing a raw byte pipe to the
  Snowflake bridge.
- `js/tor-js-snowflake.js` — a small JS dialer implementing tor-js's
  `SnowflakeDialerLike` interface (`dial()` resolving to a pipe with
  `read`/`write`/`closeWrite`/`close`), with a small pool of pipes.

Arti (inside tor-js) performs the Tor link TLS handshake and Tor protocol over
the pipe; this package only moves bytes.

## Verified end-to-end

In Chromium (headed, no gateway) over the public Snowflake broker:

- dial resolved in ~11–27 s; TLS + Tor link handshake completed over the pipe;
  bridge guard became usable;
- Tor bootstrap reached 100% (consensus, authority certs, microdescriptors) in
  ~3 minutes over Snowflake;
- `fetch('https://check.torproject.org/api/ip')` returned
  `{"IsTor":true,"IP":"204.8.96.69"}` in 2.7 s.

## Usage

```js
import { TorClient } from 'tor-js';
import { createSnowflakeDialer, SNOWFLAKE_BRIDGE_LINE } from './js/tor-js-snowflake.js';

const snowflake = await createSnowflakeDialer();

const client = new TorClient({
  snowflake,
  bridges: [SNOWFLAKE_BRIDGE_LINE],
});

await client.ready();
const res = await client.fetch('https://check.torproject.org/api/ip');
console.log(await res.text());
```

`bridges` and `snowflake` are tor-js options added in
[ethereum/tor-js#41](https://github.com/ethereum/tor-js/pull/41).
`SNOWFLAKE_BRIDGE_LINE` is a bridge line for the Tor Project's Snowflake
bridge; the transport dials the real bridge through the broker, so the address
in the line is a placeholder.

## Requirements on tor-js / Arti

tor-js pins a `voltrevo/arti` fork; two Arti patches are needed for slow
transports (both open as PRs):

- [voltrevo/arti#6](https://github.com/voltrevo/arti/pull/6) — configurable
  outbound channel connect timeout (Snowflake dials take 10–90 s; Arti's
  hard-coded 5 s direct timeout otherwise fails bootstrap at 8%).
- [voltrevo/arti#7](https://github.com/voltrevo/arti/pull/7) — directory read
  timeout as a per-read idle timeout instead of a 10 s cap on the whole
  download.

## Dialer options

`createSnowflakeDialer({ brokerUrl, fingerprint, timeoutMs, prefetch, maxPipeAgeMs })`

- `brokerUrl`: Snowflake broker (default `https://snowflake-broker.torproject.net/`).
- `fingerprint`: bridge identity sent to the broker (default the Tor Project
  Snowflake bridge `2B280B23E1107BB62ABFC40DDCC8824814F80A72`).
- `timeoutMs`: per-dial timeout (default 60 s).
- `prefetch`: pipes kept dialing in the background (default 1).
- `maxPipeAgeMs`: prefetched pipes older than this are discarded and redialed
  (default 20 s), because idle Snowflake pipes can go stale.

## Protocol notes (why it works)

Snowflake's server is packet-oriented, and matching it exactly matters:

- Each WebRTC DataChannel message carries one encapsulation ("Turbo") chunk
  (`dcxxxxxx` length prefix: data bit, continuation bit, 6+7+7 bits). The
  client first sends the 8-byte Turbo Tunnel token and the 8-byte ClientID,
  then every KCP packet as its own encapsulated chunk / DataChannel message.
  Concatenating several KCP packets into one message makes the server parse
  only the first segment and drop the rest.
- KCP runs in stream mode with `SetNoDelay(0, 0, 0, 1)` (congestion control
  off) and 65535-packet send/receive windows, matching the official Go client.
- SMUX v2 window is 1 MiB (`MaxStreamBuffer`) to match the official client.
- DataChannel sends are chunked to stay under the browser's SCTP
  max-message-size.

Debug builds (`wasm-pack build --dev`) log `PIPE stats` / `KCP stats` to the
browser console every ~2 s; release builds are quiet.

## Notes

- Snowflake dials are slow and variable: the broker has to match you with a
  volunteer proxy, so a dial can take anywhere from a few seconds to a minute.
- Snowflake is a low-bandwidth fallback transport; expect slow bootstrap
  (directory downloads over Snowflake) and slow page loads compared with a
  gateway.

## Building

```sh
wasm-pack build --target web --release --out-dir pkg
```

The release build is a ~236 KB wasm module.

## Attribution

Protocol implementation is derived from [webtor-rs](https://github.com/webtor-rs/webtor)
(MIT). Several upstream bugs in those layers were fixed here: SMUX window
updates from the `poll_read` path, KCP partial transport writes, DataChannel
message-size limits, Turbo frame splitting, and KCP packet-per-message
framing.

## License

MIT.
