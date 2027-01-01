# tor-js-snowflake

Snowflake transport for [`tor-js`](https://github.com/ethereum/tor-js): lets a
browser reach the Tor network through the Tor Project's Snowflake bridge
(volunteer WebRTC proxies) with no gateway server and nothing to install.

This package has two parts:

- `snowflake-wasm`: a Rust/WebAssembly crate implementing the Snowflake client
  stack (broker signaling, WebRTC DataChannel, Turbo framing, KCP reliability,
  SMUX multiplexing) and exposing a raw byte pipe to the Snowflake bridge.
- `tor-js-snowflake`: a small JS dialer that implements tor-js's
  `SnowflakeDialerLike` interface (`dial()` resolving to a pipe with
  `read`/`write`/`closeWrite`/`close`).

Arti (inside tor-js) performs the Tor link TLS handshake and Tor protocol over
the pipe; this package only moves bytes.

## Usage

```js
import { TorClient } from 'tor-js';
import { createSnowflakeDialer, SNOWFLAKE_BRIDGE_LINE } from 'tor-js-snowflake';

const snowflake = await createSnowflakeDialer();

const client = new TorClient({
  snowflake,
  bridges: [SNOWFLAKE_BRIDGE_LINE],
});

await client.ready();
const res = await client.fetch('https://check.torproject.org/api/ip');
console.log(await res.text());
```

`bridges` and `snowflake` are tor-js options added in the Snowflake transport
PR (see `ethereum/tor-js#39`). `SNOWFLAKE_BRIDGE_LINE` is a bridge line for
the Tor Project's Snowflake bridge; the transport dials the real bridge
through the broker, so the address in the line is a placeholder.

## Options

`createSnowflakeDialer({ brokerUrl, fingerprint, timeoutMs, prefetch, maxPipeAgeMs })`

- `brokerUrl`: Snowflake broker (default `https://snowflake-broker.torproject.net/`).
- `fingerprint`: bridge identity sent to the broker (default the Tor Project
  Snowflake bridge `2B280B23E1107BB62ABFC40DDCC8824814F80A72`).
- `timeoutMs`: per-dial timeout (default 60 s).
- `prefetch`: pipes kept dialing in the background (default 1).
- `maxPipeAgeMs`: prefetched pipes older than this are discarded and redialed
  (default 20 s), because idle Snowflake pipes can go stale.

## Notes

- Snowflake dials are slow and variable: the broker has to match you with a
  volunteer proxy, so a dial can take anywhere from a few seconds to a minute.
  `tor-js` needs a longer channel connect timeout for bridges (see
  `voltrevo/arti#6`); the bridge line is treated as a direct connection by
  Arti, whose default timeout is 5 s.
- Snowflake is a low-bandwidth fallback transport; expect slow bootstrap
  (directory downloads over Snowflake) and slow page loads compared with a
  gateway.
- Protocol implementation is ported from [webtor-rs](https://github.com/...)
  (MIT); see `src/` for attribution.

## Building

```sh
wasm-pack build --target web --release --out-dir pkg
```

## License

MIT.
