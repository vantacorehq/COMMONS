# COMMONS TCP protocol

Protocol version: `1`.

## Framing

Every request and response is one frame:

```text
+-----------------------------+-----------------------------+
| payload length (u32 LE)     | UTF-8 JSON payload          |
+-----------------------------+-----------------------------+
```

The length field excludes its own four bytes. Zero-length frames and frames larger than 1 MiB are rejected. A connection carries exactly one request and one response, then closes.

## Request envelope

Every request includes a protocol version and one operation:

```json
{
  "version": 1,
  "request": {
    "op": "put",
    "key": "users/42",
    "value": { "name": "Ada" }
  }
}
```

Supported operations:

| Operation | Fields | Successful result |
|---|---|---|
| `put` | `key`, `value` | Journal sequence number |
| `get` | `key` | `{ "found": true, "value": ... }` or `{ "found": false }` |
| `delete` | `key` | Boolean indicating whether a key existed |
| `scan_prefix` | `prefix` | Ordered array of `[key, value]` pairs |

JSON `null` is a valid stored value. The explicit `found` field distinguishes it from a missing key.

## Response envelope

```json
{
  "version": 1,
  "ok": true,
  "result": { "found": true, "value": { "name": "Ada" } },
  "error": null
}
```

Failures use `ok: false`, omit `result`, and include a human-readable `error`. Clients must reject unknown response versions.

## Limits and security

- Maximum frame size: 1 MiB.
- Client connect/read/write timeout: five seconds by default.
- Server read/write timeout: five seconds.
- The server accepts loopback bind addresses only.
- There is no TLS, authentication, authorization, compression, multiplexing or cross-host security model.
- The protocol is for local process integration and development; do not expose it to untrusted networks.

## Compatibility

Clients send an explicit version. The server rejects unsupported versions rather than interpreting them as version 1. Any incompatible envelope or operation change requires a protocol version increment.
