
# Plugins and the daemon

Schedulers rightsizer does not speak natively can still use it two ways:
**out-of-process plugins** (rightsizer calls your executable) and **shims**
(your code calls the `rsz serve` daemon). Details:
[the plugin spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/plugins.md).

## Out-of-process plugins

An executable `rsz-plugin-<kind>` on PATH (or configured under
`[plugins.<kind>]` with a `sha256` pin) speaking JSON-RPC
`rightsizer-plugin/1` over stdio:

| method | what |
|---|---|
| `initialize` | handshake: protocol version, methods, concurrency |
| `extract` | submission → units (deterministic; identical on repeat) |
| `render` | decision → patch (idempotent: `render(render(x))` is empty) |
| `validate` | reject patches a platform validator would reject |

```bash
rsz plugin list                 # plugins found on PATH / in config
rsz plugin check nomad-demo     # conformance suite
```

`check` runs: handshake, extract determinism, render idempotence, validate
(invalid patches rejected), crash-leaves-unchanged (killed mid-request → the
submission is untouched and the plugin restarts), timeout-leaves-unchanged.
Example: `examples/plugins/rsz-plugin-nomad-demo`.

A crashed or slow plugin yields "platform unavailable" and the prior — never a
failed submission. Plugins cannot add limits, change GPU type/count, or reject
a submission.

## The daemon and shims

```bash
rsz serve --socket /run/rightsizer.sock        # Unix socket (SO_PEERCRED auth)
rsz serve --listen 127.0.0.1:8443              # or HTTP
```

Shims (Lua for Slurm, Go, Python, …) call `initialize`, `decide`, `outcome`
and `status` over the socket. The peer's uid maps to tenants in `[serve]`; an
unmapped uid or an unmapped HTTP caller is an error, not a decision. The
end-to-end suite (`tests/integration/plugin/run.sh`, 17 checks) covers
handshake and N/N-1 rejection, peer-uid mapping, enforce decisions with a
plugin-rendered patch, pin mismatch refusal, group-writable plugin refusal,
and graceful SIGTERM shutdown.