# Slope

Slope is a send-only WhatsApp linked-device engine for Quadratic. It speaks mesh frames over a WebSocket or JSON lines over stdio. Each installation links separately to the same WhatsApp account. Slope keeps each installation’s own link connected so it can send for the mesh.

## Laptop

For the Quadratic integration, run `wa/build-android.sh` from the sibling Quadratic checkout on branch `slope`. This builds the laptop executable at `wa/quadratic-wa` and the arm64 Android executable at `android/app/src/main/jniLibs/arm64-v8a/libquadwa.so`. For standalone use, build with `go build -o slope .`.

Set up a persistent random 32-byte key for the new data directory in the OS keyring. Quadratic uses service `quadratic` and account `storage-key`. Run this once if the key does not already exist. It passes the hex key to Secret Service through stdin.

```sh
printf '%s' "$(openssl rand -hex 32)" |
  secret-tool store --label 'Quadratic Slope storage key' service quadratic username storage-key
```

On macOS, use a generic password item in Keychain with the same service and account. Standalone Slope defaults to service `slope`. Keep the same key across restarts. Startup fails if the key is missing, malformed or wrong.

Quadratic's `wa/quadratic-wa.service` runs:

```sh
quadratic-wa mesh --app quadratic --config "$HOME/.config/quadratic/wa.json" \
  --data "$HOME/.local/share/quadratic-slope"
```

Install the executable in `~/.local/bin/` and the unit in `~/.config/systemd/user/` when ready to run the trial. Use the existing Quadratic mesh configuration and an unlocked keyring. The config accepts `{"hub":"https://hub.example","token":"…","limits":{"per_minute":2,"per_day":15,"first_time_per_day":1}}`. Keep the config file private because it holds a bearer token. Link the laptop and phone separately from Quadratic's Connect screen. Scan each QR code from the same WhatsApp account.

Standalone `./slope link` displays a QR. Add a phone number to request a pairing code. `slope mesh` is also the default command. `--app NAME`, `--data DIR` and `--config FILE` override the app name, private data directory and configuration file. The default paths use the OS user config directory for `NAME/wa.json` and `$XDG_DATA_HOME/NAME` or `~/.local/share/NAME` for data. Stop the service before invoking terminal `link` or `unlink` on the same store. The Android or mesh command for explicit unlink is `wa.unlink`.

## Android host contract

Quadratic starts `libquadwa.so stdio --data DIR --host-key` with `files/slope` as its private directory (mode 0700). It uses a fresh encrypted store. The host keeps `SSL_CERT_DIR` and `TMPDIR` configured. The Go child uses its public DNS fallback when Android lacks `/etc/resolv.conf`. A custom host can supply `--config FILE` to lower send limits.

Before the first command, the host writes and flushes one UTF-8 JSON line to stdin, `{"t":"storage-key","key":"<64 hex characters>"}`. Quadratic generates the random key once and stores an AES-GCM wrapped copy under `files/slope`. The wrapping key stays in Android Keystore. The frame gets no response. The first normal outputs are `caps` and `wa`. A laptop stdio host can also opt into this contract with `--host-key`. Slope accepts `--lazy` for compatibility.

## Mesh protocol

The `wa` event reports this installation’s link, linked-device ID, connection state, and any stop reason or revoked device ID. `wa.status` returns and republishes that state. Slope advertises `wa-host` and adds `wa` when linked. It keeps the legacy `home` and `since` fields for older clients.

- `wa.link` links this installation. `wa.unlink` clears this installation’s session. Each device gets its own link through Connect.
- `wa.nudge` restarts the connection after a network change. Ordinary drops and keepalive failures also trigger reconnects. `wa.warm`, `wa.visit` and `wa.hangup` are compatibility no-ops.
- `wa.send` accepts one `number` and `text`, with an optional `name`. Use `g:<id>` for a joined group. The hub tries the requester's connected sender first and can use a different connected sender after a pre-send refusal. Messages wait for an available sender for up to 24 hours. For a send with an unknown outcome, check WhatsApp before trying again.

The default limits and ceilings are 3 sends per rolling minute, 30 per rolling 24 hours, and 2 per rolling 24 hours to recipients without a saved contact or observed chat. The engine reserves quota on disk before attempting a send, including sends with an unknown outcome. Successful sends and incoming chat metadata count as observed chats. Limits apply per installation and survive unlinking and restart.

## Security and scope

The session, link timestamp, chat timestamps, stop state and send counters use the pure-Go Adiantum SQLite VFS. Slope syncs saved contacts and joined groups, records live chat timestamps and can use timestamps from an inline bootstrap. Older chat times may be missing. It skips remote history and media downloads. Slope writes lifecycle events and send results to stderr with the requesting mesh device ID and character count.

On logout, a temporary ban, a client-outdated response or a replaced stream, Slope disconnects, reports the reason and persists the stop. A logout also reports the dead device ID. Explicit unlink clears the stop so you can link again. WhatsApp retry receipts are handled during the active connection. Slope never resubmits a send with an unknown outcome.

The hub sees recipient numbers, outgoing text, synced names and chat timestamps. The local keyring, Android host and running process are trusted. At-rest encryption provides confidentiality against offline reads. File tampering, backups and process memory are outside that protection. A device owner can affect rolling limits by changing the clock. WhatsApp is accessed through an unofficial client and accounts can be banned.

## License

GPL-3.0, see [LICENSE](LICENSE). Slope uses whatsmeow (MPL-2.0) and libsignal (GPL-3.0).
