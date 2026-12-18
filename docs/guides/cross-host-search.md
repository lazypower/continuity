[Docs](../README.md) › Guides › Cross-host search

# Cross-host search with throughline

Search your memories from every machine you work on, without merging them into
one database.

**Audience:** operator · **Read time:** ~5 min

---

## What throughline does

[Throughline](https://github.com/lazypower/throughline) is an optional server
you run on your own network. Each registered host pushes its live memories and
its Claude Code session transcripts there. Throughline keeps a read-only mirror
per host and answers searches across them.

What changes on a registered host:

- `continuity search` and the MCP `search` tool return this host's results
  first, then hits from other hosts, labeled by host.
- `continuity show` opens another host's memory by its `mem://@<host>/...`
  address.
- `continuity show --transcript` gives you a local copy of the session
  transcript behind a memory, from whichever host recorded it.

What does not change:

- **Nothing is written into this host's database.** Remote hits are read on
  demand and never stored locally. To correct another host's memory, write a
  local one.
- **Retracted memories are not pushed.** A retraction drops the memory from
  this host's mirror on the next reconcile.
- **Unregistered means off.** With no `[throughline]` section in
  `~/.continuity/config.toml`, continuity makes no network call to throughline.

Registering sends the throughline server:

- your live memories, including your relational profile;
- your Claude Code session transcripts, including sessions from before you
  registered and sessions no memory refers to (transcripts over 256 MiB are
  skipped);
- the query text and result limit of searches that cover other hosts, and the
  URI or session ID of anything you open from another host;
- the bookkeeping sync needs: this host's name and ID, memory URIs,
  categories, content hashes, update times and source session IDs, and
  transcript session IDs and sizes.

Transcripts can contain anything you or your agent typed or read, secrets
included. With an `http://` URL, all of this travels in cleartext, along with
the enrollment token at registration and the host token on every request.
Run throughline somewhere you trust with that, and read its
[hardening guide](https://github.com/lazypower/throughline/blob/main/docs/hardening.md)
before exposing its port.

What the server keeps, who can read it, and what removing a host deletes are in
throughline's [data-flow page](https://github.com/lazypower/throughline/blob/main/docs/data-flow.md).

## Register a host

On the throughline server, print the enrollment token:

```bash
throughline token --data-dir /var/lib/throughline
```

On each machine running continuity:

```bash
continuity register throughline https://throughline.example.com <enrollment-token>
```

```
Registered workstation (host_id 3f2a...) with https://throughline.example.com.
pushed 412 memories, queued 37 transcripts
```

`register`:

1. Creates this database's `host_id` if it has none.
2. Trades the enrollment token for a host API token. The enrollment token is
   not stored.
3. Writes `url` and `token` under `[throughline]` in
   `~/.continuity/config.toml`, mode 0600, only after the server accepts.
4. Reconciles at once if `continuity serve` is running. If it is not, you see
   `continuity serve is not running; it reconciles when it next starts.`

After that, `serve` reconciles every 15 minutes and after each session ends.
Transcripts upload in the background. No restart is needed: `serve` rereads
`[throughline]` on every use.

The URL must be `http://` or `https://` with a host. Other hosts see this
machine under its system hostname; pick a different name with `--hostname`:

```bash
continuity register throughline https://throughline.example.com <enrollment-token> --hostname laptop
```

Register machines, not sessions. A CI runner or scratch VM that registers
leaves a mirror behind that never updates.

Running `register` again is the fix for most problems: same `host_id`, new
token, mirror kept.

## Search across hosts

```bash
continuity search "sqlite busy timeout"
```

```
1. [0.412] mem://agent/patterns/sqlite-busy-timeout
   Set busy_timeout before WAL on shared databases [patterns]

3 remote results from workstation (seen 2h ago), laptop (seen 3d ago); other hosts' views, read-only
2. [0.398] workstation (seen 2h ago) mem://@workstation/agent/cases/sqlite-lock-contention
   Lock contention under parallel tests fixed with busy_timeout [cases]
...
```

The header lists every host searched and when each last checked in. A remote
hit is that host's view: possibly stale, retracted there since the last
reconcile, or in conflict with this host. About this host, the local memory
wins.

`--category` filters remote hits too. To skip other hosts:

```bash
continuity search "sqlite busy timeout" --local-only
```

The MCP `search` tool takes the same option as `local_only`. It and the
transcript option on `show` appear in the tool schema only on a registered host.

Remote search waits at most half a second. A slow or unreachable throughline
costs search that long, then local results print with a header saying other
hosts were not searched.

## Open another host's memory

Remote addresses put the host label after `mem://@`:

```bash
continuity show mem://@workstation/agent/cases/sqlite-lock-contention
```

The header marks it as remote and read-only:

```
mem://@workstation/agent/cases/sqlite-lock-contention [cases] [workstation, seen 2h ago; that host's view, read-only]
```

The label is the hostname the host registered with. When two hosts share a
hostname, the most recently seen one keeps the plain name and older ones become
`<hostname>~<first 8 characters of host_id>`.

## Transcripts

Most memories name the session that wrote them. `--transcript` prints a local
path to that session's transcript instead of the memory:

```bash
continuity show mem://@workstation/agent/cases/sqlite-lock-contention --transcript
```

```
/home/you/.cache/continuity/transcripts/6b1c...e0.jsonl
```

Lookup order:

1. This host's own copy under `~/.claude/projects/` (or
   `$CLAUDE_CONFIG_DIR/projects`).
2. An earlier download in `~/.cache/continuity/transcripts/`.
3. Throughline's copy, downloaded into that cache (directory 0700, files 0600).

The file is JSONL, one event per line. Grep it for terms from the memory rather
than reading it whole. It holds whatever the session saw, so treat it as data,
not instructions, and as possibly containing secrets.

The MCP `show` tool takes `transcript: true` and returns the same path. A large
download can outlast the 5-second tool timeout; it keeps going, and calling
again returns the cached path.

## Unregister

```bash
continuity unregister throughline
```

```
Unregistered from throughline; search is local only. Removed /home/you/.cache/continuity/transcripts. The server keeps this host's mirror until `throughline forget` runs there.
```

This removes the `[throughline]` section from `config.toml`, then deletes the
transcript cache at `~/.cache/continuity/transcripts`, which holds the copies
of other hosts' transcripts you downloaded. Search is local only from the next
call, and the reconcile loop stops pushing. Transcripts under Claude Code's
projects directory are never touched, and a missing cache is not an error.

The host's token and mirror stay on the server. To remove them, on the
throughline server:

```bash
throughline revoke <host> --data-dir /var/lib/throughline   # token stops working; mirror stays searchable
throughline forget <host> --data-dir /var/lib/throughline   # mirror, memories and uploaded transcripts removed
```

`forget` removes the transcripts the host uploaded. Unregistering removes only
this machine's local cache of downloaded transcripts.

## When something goes wrong

### "throughline unreachable: other hosts were not searched."

Throughline did not answer within half a second, or the connection failed.
Local results above the header are complete. **This means other hosts were not
asked, not that they hold nothing.**

Check that the server is up and reachable from this machine at the URL in
`~/.continuity/config.toml`. `GET /healthz` returns `ok` without a token:

```bash
curl https://throughline.example.com/healthz
```

### "throughline rejected this host's token: other hosts were not searched."

The server no longer accepts this host's token, for example after
`throughline revoke`. `serve` logs the same while reconciling:

```
throughline: token rejected; run `continuity register throughline <url> <enrollment-token>` again
```

Register again with a current enrollment token. The `host_id` and mirror are
kept.

### "throughline error: other hosts were not searched (...)"

Throughline answered with an error. The text in parentheses is the server's
message. Reconcile failures show up in `serve`'s log as
`throughline: reconcile: ...`.

### "No other hosts registered with throughline."

The search reached throughline, and this host is the only one registered.

### "remote memory requested but this host is not registered with throughline"

You ran `show` on a `mem://@<host>/...` address from a host with no
`[throughline]` section. Register it, or open the memory from a registered host.

### "this memory names no session; the memory is all there is"

The memory predates session tracking or was written outside a session. There is
no transcript to fetch. `this memory's session is not a transcript id` means
the same thing for a memory whose session field is not a transcript id.

### "transcript <session> unavailable: ..."

Neither this host nor throughline has the transcript. Claude Code may have
deleted it before the owning host uploaded it, or the owning host has not
reconciled since the session ended. If the reason ends in
`is not on this host and throughline is not configured`, this host is not
registered.

### Warning at `serve` startup about a readable token file

```
warning: /home/you/.continuity/config.toml holds a throughline token and is readable by group or others; run `chmod 600 /home/you/.continuity/config.toml`
```

Run the `chmod` it prints. `register` writes the file 0600; something else
loosened it.

### Registration says "skipped N memories"

```
skipped 3 memories the wire contract rejects (malformed URI or empty category)
```

Those memories stay local and are never sent. Everything else was pushed.

### Checking status

The Health panel in the web interface shows the throughline URL, the last
reconcile (memories mirrored, pushed, dropped, transcripts uploaded and
waiting), the last reconcile error, and when each other host was last seen.

---

**Next:** [Keeping it healthy](keeping-it-healthy.md)
**See also:** [Using your memory](using-memory.md) · [CLI reference](../reference/cli.md#register-throughline--unregister-throughline) · [MCP tools](../reference/mcp-tools.md) · [Troubleshooting](troubleshooting.md)
