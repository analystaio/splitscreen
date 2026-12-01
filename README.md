# Splitscreen

A self-hostable control plane for running coding agents that teams drive from
chat.

One **gateway** owns the chat surfaces and every credential. Many **runners**
own working trees and execute agents, holding nothing secret at rest.

```
   Slack ─┐                                          ┌── Claude Code
  Discord ├──▶ Surface adapters ──▶  GATEWAY  ──▶ Runner ├── (your harness)
    Web ──┘                          (singleton)        └── …
                                         │
                                    ┌────┴────┐
                                    │ SQLite  │  routing · audit · usage
                                    └─────────┘
```

See [DESIGN.md](DESIGN.md) for the architecture and the reasoning behind it.

## Why

A chat-to-agent bridge usually starts as one process: one chat app, one token,
one channel allowlist, one machine, one working tree. Every axis is welded to
every other, so adding an environment means adding all of them — and two
processes sharing one chat app receive each message nondeterministically,
which presents as "the bot is flaky" rather than as a configuration error.

Splitscreen separates the thing that talks to humans from the thing that runs
agents:

- **One chat app serves many environments**, with distinct visible personas.
- **Adding an environment is a config change**, not an install procedure.
- **No long-lived credentials** on machines that execute agent code.
- **Complete audit trail**: every message, tool call, permission decision, file
  transfer, third-party API call, and token spent.

## Install

```sh
go install github.com/analystaio/splitscreen/cmd/splitscreen@latest
```

Or build a static binary:

```sh
CGO_ENABLED=0 go build -o splitscreen ./cmd/splitscreen
```

One binary, one subcommand per role. Nothing else to install on a runner host.

## Quick start

**1. Write a config.** See [`examples/splitscreen.yaml`](examples/splitscreen.yaml).

```yaml
gateway:
  listen: 127.0.0.1:8443
  secrets_dir: /etc/splitscreen/secrets
  slack:
    bot_token_secret: slack-bot
    app_token_secret: slack-app

runners:
  staging:
    display: { name: "Ada", icon: ":robot_face:" }
    cwd: /var/www/app
    harness: claude-code
    idle: 30m

routes:
  - { channel: C0123456789, runner: staging }
```

Validate it before anything else runs:

```sh
splitscreen config check -c splitscreen.yaml
```

**2. Generate a certificate and an enrollment token.**

```sh
splitscreen cert --host 10.0.0.5 --cert gateway.crt --key gateway.key
splitscreen enroll staging --write
```

`cert` prints a fingerprint for runners to pin. `enroll --write` mints a token,
stores the gateway's half in the configured secrets directory itself, and prints
only the runner's half — so the token is copied once rather than twice.

**3. Run the gateway.**

```sh
splitscreen gateway -c splitscreen.yaml
```

**4. Run a runner**, on any host that can reach the gateway:

```sh
splitscreen runner \
  --name staging \
  --gateway wss://10.0.0.5:8443 \
  --fingerprint sha256:… \
  --token-file /etc/splitscreen/token \
  --cwd /var/www/app
```

Runners dial out. They never listen, so a private subnet, NAT, or a laptop all
work with no inbound rules.

## In chat

Send a message in a routed channel. Unrouted channels are ignored entirely —
this replaces the per-runner allowlists a single-process bridge needs.

A bundle can give the agent tools the gateway runs itself on the chat surface:

```yaml
mcp:
  chat: { kind: surface }
bundles:
  staging: { mcp: [chat] }
```

This adds `create_channel`, which takes a `name`, `private` and an `invite` list.
It uses the gateway's own token, so the runner never sees one and needs no change.
On Slack it needs the `channels:manage`, `groups:write`, `channels:write.invites`
and `groups:write.invites` scopes. Only a verified full member can use it, the
person who asked is always added, and every call is in the audit log. Nothing else
is offered: no renaming, archiving or posting into the new channel.

The same server adds **schedules**: a prompt run on a cron expression. Ask in
plain language ("every weekday at 9am, list PRs open more than three days in
acme/widgets") and the agent calls `schedule_create`. That only proposes it: the
gateway posts a card in the thread with the next three run times, and nothing runs
until the person who asked presses **Confirm**. The card stays as the schedule's
controls (Pause / Resume, Run now, Delete), and `!schedules` lists the ones in a
channel plus your own. `schedule_list`, `schedule_update` and `schedule_delete`
let the agent manage them too; changing what or when sends a schedule back for
confirmation.

A run is a message the gateway sends on the creator's behalf, so it goes through
the same queue, concurrency cap and wake as a typed one. By default each run starts
a new thread in the channel on a fresh session; `post_to: thread` keeps every run in
the thread it was created in, continuing that conversation. Limits: 10 schedules per
person, at most one run every 15 minutes, a run that is still going makes the next
one skip, missed runs (a gateway that was down) fire once rather than catching up,
and three failed runs in a row pause the schedule and say so in its thread. Only a
verified full member can create one; only its creator, or one of the runner's
approvers, can change it. Runs happen with nobody watching, so a runner that asks
for permission prompts will leave them waiting in the run's thread.

Cron is the standard five fields, read in `gateway.timezone` (an IANA name,
default UTC) unless the request names a zone. To offer channel creation but not
schedules, or the reverse, deny tools on the server:

```yaml
mcp:
  chat: { kind: surface, deny: ["schedule_*"] }
```

To make a runner available everywhere, route the wildcard:

```yaml
routes:
  - { channel: "*", runner: staging }   # the quotes are required
```

It matches any channel with no route of its own, so a named route always wins.
The bot still has to be in the channel, and a new thread still needs an
`@`-mention. A wildcard is always members-only: guests, people from other
organizations and shared channels are ignored, silently, for replies as well as
new threads. Anything that cannot be verified counts as a no, and each refusal is
recorded as `route.refused` in the audit log. Add `members_only: true` to any
other route, a DM route included, for the same check. Group DMs need the
`mpim:read` scope to verify, so without it they are refused.

| Command | Effect |
|---|---|
| `!stop` | Stop the running turn (like Esc in a terminal) and drop messages queued behind it |
| `!new` | Start a fresh session in this thread |
| `!rebind` | Move the thread to the channel's current runner |
| `!runner <name>` | Pick a runner when starting a new thread |
| `!status` | Runner roster, connection state, bundle versions, queue depths |
| `!routes` | The routing table |
| `!cost` | Spend and token usage for the last week |

A turn that runs longer than a few seconds also gets a **Stop** button under
it, which does the same as `!stop`. Stopping interrupts the harness and keeps
the session, so the next message carries on the same conversation; the button
is deleted when a turn finishes on its own. It needs interactivity enabled on
the Slack app (the same setting the permission buttons use) and a runner on
protocol 1.2 or later. An older runner gets no button, and `!stop` explains
why instead of sending a request it would silently drop.

Slack also draws its own stop button on a thread while the app shows it as
working. To use that one instead, subscribe the app to the
`agent_session_stopped` bot event and set `gateway.slack.native_stop: true` (a
config reload is enough); the gateway then posts no Stop control of its own.
Until the app is subscribed, Slack shows its button but answers a press with
"stopping not available for this agent", so leave `native_stop` off until then.

By default a turn is written with Slack's streaming methods: prose types in,
but Slack ends a streaming message ten minutes after it starts, so a long turn
continues in further messages, and the Stop button is a message of its own.
Set `gateway.slack.single_message: true` (a config reload is enough) to keep a
whole turn in one message instead. It is posted as soon as the turn is handed
to its runner and edited as the turn runs: the steps in one collapsible block,
what the model is saying under them, and the Stop button at the bottom until
the turn ends. Text then arrives about a second at a time rather than letter
by letter, and only an answer longer than about 10,000 characters spills into
a second message.

`!status` and `!routes` also flag any routed channel the bot has not been
invited into. That case is worth calling out because the platform simply never
delivers those messages, making it indistinguishable from having no route at
all — silence with nothing to read. Checking it requires the `channels:read`
scope; without it the gateway reports "unverified" rather than guessing.

A read-only web view is served on loopback (`127.0.0.1:8480` by default). Reach
it with a port-forward — `aws ssm start-session`, `ssh -L`, or equivalent — so
authorization stays the platform's problem rather than something this process
has to invent. Pass `--web ""` to disable it.

Threads are sticky: a thread keeps its runner even after a route changes,
because its session lives on that runner's disk.

## Credentials

Everything credential-bearing lives on the gateway. The one exception is the
harness credential, which must exist where the agent process runs.

| Credential | Where it lives |
|---|---|
| Chat platform tokens | Gateway only — runners never call a chat API |
| Git / forge | Gateway mints per operation, scoped to one repository |
| Credentialed MCP (Jira, Linear, …) | Gateway — proxied, so the runner never sees the token |
| Harness (Claude) | Gateway-held, materialized to the runner's tmpfs, never persisted |

### Git

Runners hold no forge credentials. Wire up the helper and the gateway answers
per operation, after checking policy:

```sh
git config --global credential.helper '!splitscreen credential-helper'
git config --global credential.useHttpPath true
```

`useHttpPath` matters: without it git does not tell the helper which repository
is being accessed, and per-repository scoping becomes impossible.

### Secret backends

Layered, in order: a local directory wins over a cloud parameter, which wins over
the environment. A local override for debugging is therefore obvious and
temporary rather than something that silently shadows the real source.

```yaml
gateway:
  secrets_dir: /etc/splitscreen/secrets     # one file per secret, 0600
  secrets_ssm:
    prefix: /splitscreen                    # AWS Parameter Store
    region: us-east-2
    cache_ttl: 5m
```

For automation, the cleanest enrollment is to skip `enroll` entirely: generate the
token wherever the runner will get it from, and write the gateway's copy to
`<prefix>/runner-<name>` in Parameter Store. The gateway reads it on the runner's next
connection; a reload that adds the runner drops any cached value, so there is no TTL to
wait out — and a failed authentication drops the cached value too, so a runner that
dialled before its parameter existed gets in on its next retry. Keep in mind that a file of the same name in `secrets_dir` wins —
`runner add` refuses to proceed while one exists. Where a script does want the local
store, `enroll <name> --write --token-stdin` stores a token it supplies, and
`--print-token` prints nothing but the token.

The Parameter Store backend reads with the host's own IAM identity, so there is
no bootstrap secret on the gateway and every read is attributable in CloudTrail.
Values are cached briefly because authentication resolves a secret on every
runner connection — without it, a flapping runner would become an API storm.

### MCP servers

Servers split by one question: *does it need the runner's filesystem, or does
it need a credential?*

```yaml
mcp:
  fs:                       # needs the filesystem → runs on the runner
    kind: local
    command: /usr/bin/mcp-filesystem
  jira:                     # needs a credential → runs through the gateway
    kind: proxied
    url: https://mcp.atlassian.com/v1/sse
    auth: basic
    user: bot@example.com
    secret: jira-token
    deny: ["deleteIssue"]
```

A proxied server's `deny` list is enforced at the gateway, before the call
leaves it.

### API keys for the agent

People often need to hand the agent an API key. Pasting it in chat leaves it in
the channel's history, and a key the agent can read is a key a prompt injection
can send elsewhere. The secrets broker avoids both: the agent asks, the person
pastes the key into a one-time page, and the agent then **uses** it through its
runner without ever **seeing** it. Design and threat model:
[`docs/secrets-broker.md`](docs/secrets-broker.md).

```yaml
gateway:
  vault:
    key_secret: vault-key        # 32 random bytes, base64: head -c32 /dev/urandom | base64
  intake:
    listen: 127.0.0.1:8444       # the paste page, on its own listener
    public_url: https://gateway.example.ts.net:8444
    mode: tailnet                # or link-only
people:                          # tailnet mode: chat user -> Tailscale login
  U0123ABCD: { tailnet: alice@example.com }
runners:
  review:
    egress: true                 # this runner's agent may use secrets
    hardened: true               # see "Hardened runners"
```

The runner's bundle needs a `kind: surface` MCP server, which carries three
tools:

- `request_secret` sends the person who asked a private, single-use link
  (15 minutes). The agent never sees the link or the value. When the key is
  added, the thread says so.
- `list_secrets` shows what the agent can use and how.
- `revoke_secret` destroys a secret. Only its owner can.

The agent calls `$SPLITSCREEN_EGRESS/s/<name>/<path>`. The runner forwards the
request to the gateway, which checks the secret's policy, attaches the key, and
calls `https://<host>/<path>`. The upstream response comes back with any echo of
the key redacted. Bodies are limited to 32 MiB each way (512 KiB when the
gateway or runner is older than protocol 1.8). Redirects are not
followed. Cloud metadata addresses are never reachable.

When adding a key, the person chooses who may use it:

| Choice | Works on |
|---|---|
| Anyone who talks to the runner | Any runner with `egress: true`, while a turn is running |
| Only when I ask | A **hardened** runner, and only in turns that person started |

In `tailnet` mode the page sits behind `tailscale serve`
(`tailscale serve --bg --https=8444 http://127.0.0.1:8444`), and the browser's
Tailscale login must be the person the link was sent to. `link-only` trusts the
link alone. It is single use, short-lived and sent privately, but anyone who
sees it in that window can use it.

### Plugins

Skills (and agents, commands, helper scripts) can come from a Claude Code
plugin marketplace kept in a git repository on the forge, pinned to a ref:

```yaml
marketplaces:
  acme:
    repo: acme/claude-plugins
    ref: v2026.10.01          # a tag or commit; moving it is a reviewable edit

bundles:
  web:
    plugins: [react-patterns@acme, browser-testing@acme]
```

The runner fetches exactly that ref with a **read-only** credential the gateway
mints for the repository (any runner whose bundle uses the marketplace may read
it; its forge policy is otherwise unchanged, so it can never push there), and
each session loads the enabled plugins with `--plugin-dir`. Nothing is
installed into the harness's config: there is no plugin cache to drift and no
background update to move a pinned version. The ref is part of the bundle, so
bumping it marks live sessions stale like any other bundle change.

- Only relative-path plugin sources inside the marketplace load; a plugin that
  points at another repository would run code nobody pinned.
- By default plugins do not bring MCP servers: sessions run with
  `--strict-mcp-config`, so only the bundle's `mcp:` servers load. A bundle can
  set `strict_mcp: false` (inherited through `extends`) to let plugins bring
  their own. The cost: a headless session then also loads the working tree's
  `.mcp.json` without asking, so any branch the agent checks out can start a
  server, outside the permission check.
- The checkout lives in the runner's state dir when it has one, so a restart
  with the forge unreachable still loads the same ref. A different ref is never
  substituted; if a fetch fails, the session starts without the affected
  plugins and the failure is logged on the gateway.

## Policy

Deny rules are evaluated **before** a permission prompt is posted, so a denied
tool is never offered to a human and no click can approve it:

```yaml
runners:
  staging:
    policy:
      approvers: [U01ABC, U02DEF]     # who may resolve prompts
      deny:
        - "Bash(git push --force*)"
        - "Bash(terraform apply*)"
      forge:
        repos: ["acme/app"]           # empty means no git credentials at all
```

That inversion is the core security property: file contents and third-party API
responses are untrusted input the agent reads as instructions, so the agent's
judgment cannot be the control.

## Routing

Add and remove routes with the CLI rather than by hand; it validates before
writing and edits the YAML node tree, so comments survive:

```sh
splitscreen route list
splitscreen route add C0123456789 staging
splitscreen route remove C0123456789
systemctl reload splitscreen-gateway
```

Messages from other bots are ignored unless the channel's route names the bot.
That is how an alert relay or a CI bot hands work to a runner:

```sh
splitscreen route add C0123456789 ops --allow-bot B0123456789
```

```yaml
routes:
  - { channel: C0123456789, runner: ops, allow_bots: [B0123456789] }
```

On Slack an entry is the bot id (`B…`) or the bot's user id (`U…`). An allowed
bot follows the same rules as a person: it must mention the bot to start a
conversation, its message queues for an offline runner and wakes a wakeable
one, and the agent's context header marks it as coming from a bot. Bots never
reach a DM route, and an unlisted bot cannot continue a thread either, so two
bots cannot keep each other going.

Runners themselves are managed the same way. A control plane that creates a runner
per task machine copies a template rather than writing YAML:

```sh
splitscreen runner list [--json]
splitscreen runner add box-foo --template box-template \
    --set display.name="Box foo" --set host=i-0123456789abcdef0
splitscreen route add C0BOXFOO01 box-foo
systemctl reload splitscreen-gateway

splitscreen runner set box-foo --set harness_secret=claude-token-b   # change a live runner
systemctl reload splitscreen-gateway

splitscreen runner remove box-foo [--missing-ok]   # also drops its routes
systemctl reload splitscreen-gateway
```

`--set` takes a dotted path to a scalar field and creates missing sections; values are
typed as YAML would read them. `token_secret` is never copied from the template. A
template's `wake` block is copied without its `ec2_instance`; the copy wakes its own
`host` when that is an instance id (or whatever `--set wake.ec2_instance` says), so
`--set host=i-…` alone makes a wakeable runner. `runner set` applies the same `--set`
overrides to an existing runner in place (its routes and comments stay); it does not
re-derive the wake target from a new `host`. `runner remove` removes every route to the runner in the same edit and deletes
its file in `secrets_dir`; on reload the gateway disconnects it and refuses its token
from then on. Every edit takes a lock beside the config file, so concurrent invocations
cannot lose each other's changes, and keeps the file's owner when run as root.

There is deliberately no chat command that mutates routing. Which humans can
drive which machines and working trees is not a decision that should be typed by
whoever happens to be in the channel; `!rebind` exists for the thread-level case
because that has no blast radius.

## Working indicator

While a runner has a turn in flight, Slack shows "<app> is working…" in the
thread (`assistant.threads.setStatus`, which needs only `chat:write`). A message
waiting on a sleeping machine shows "is starting up…", one waiting on the
concurrency cap "is waiting for a free slot…". The gateway re-sets it through
Slack's two-minute expiry and clears it when the turn ends, or as soon as the
streamed plan card appears, since the card shows the same thing. Set the text with
`working_status: "is thinking…"` on a runner; `working_status: ""` turns it off.
A channel where Slack refuses it is logged once and then left alone.

## Who is asking

Several people, and several channels, can share one runner. Every message
therefore reaches the agent with a one-line header in front of it:

```
[Slack #box-foo (C0123ABCD) · from Jane Doe <jane@example.com> (U0456EFGH)]
```

It is on every turn, not just the first, because people take turns in a thread.
Names are resolved by the gateway and cached for an hour; the ids are always
there, so a missing scope shortens the header rather than dropping it. The
header is input to the agent only and is never posted back. Turn it off per
runner with `context_header: false`.

On Slack, names need `users:read`, emails `users:read.email`, and channel names
`channels:read` (public) or `groups:read` (private). Each one missing degrades
its part to the bare id; a failed lookup is retried after ten minutes.

## Sleeping runners

A runner whose host stops itself when idle can name the machine to start:

```yaml
runners:
  box-foo:
    wake:
      ec2_instance: i-0123456789abcdef0
      region: us-east-2            # default: gateway.secrets_ssm.region, then ambient
```

When a message queues for it while it is offline, the gateway calls
`ec2:StartInstances` — at most once per runner per two minutes — and posts a visible
in-thread notice as the runner ("asleep — starting it now"), edited to "awake" when the
runner connects. A host still shutting down is retried for five minutes; a start that
fails says why in the thread and leaves the message queued. The gateway's IAM role needs
`ec2:StartInstances` on those instances; scope it with a tag condition.

Attachments sent to any offline runner are held and delivered when it reconnects,
unless the gateway restarts first.

## Persistent runtime state

By default a runner's harness config lives on tmpfs and is rebuilt on every bundle push,
so the agent's own memory, transcripts, and runtime-created skills do not survive a push
or a reboot. Give the runner a state directory to keep them:

```sh
splitscreen runner --name box-foo ... --state-dir /home/ubuntu/.local/state/splitscreen/box-foo
# or SPLITSCREEN_STATE_DIR in the unit's environment file
```

`projects/` (memory and transcripts) and `skills/` are then symlinked into it,
`sessions.json` keeps each thread's resume point across restarts, and `CLAUDE.local.md`
there is appended to the bundle's `CLAUDE.md` at every session start — the one durable
place for notes. Bundle skills still win on a name clash; bundle memory stays
bundle-owned.

## Turn records (OTLP)

The gateway can send one OpenTelemetry log record per finished turn to a
collector, for dashboards, search, and agents that cannot read SQLite on the
gateway host. It is off unless `gateway.telemetry.logs_endpoint` is set:

```yaml
gateway:
  telemetry:
    logs_endpoint: http://127.0.0.1:4318/v1/logs   # OTLP/HTTP, sent as JSON
    headers: { Authorization: otlp-token }         # header -> secret name, optional
    include_text: false                            # the prompt and the answer
    max_text_bytes: 32768                          # per text attribute
```

Every record says where the turn happened (`splitscreen.surface`, `.channel.id`,
`.channel.name`, `.channel.private`, `.channel.dm`, `.thread`), who asked
(`splitscreen.user.id`, `.user.name`), which runner answered and how it ended
(`splitscreen.runner`, `.turn.id`, `.turn.status`, `.turn.error`,
`.turn.started_at`, `.turn.duration_ms`, `.turn.tool_calls`, `.session.id`,
`.schedule.id`), and what it used (`gen_ai.request.model`,
`gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`,
`splitscreen.usage.cache_read_tokens`, `.usage.cache_write_tokens`,
`.usage.known`, `.cost.computed_usd`, `.cost.reported_usd`). A turn that
reported a subscription-window reading also carries it, so its history outlives
the store's latest-only copy: `splitscreen.ratelimit.account` and, per window
(`five_hour`, `seven_day`, …), `.ratelimit.<window>.utilization`, `.status` and
`.resets_at`. The body is one human-readable line. Tool calls themselves stay in the audit log.

`include_text: true` adds `splitscreen.prompt` (the message sent to the runner)
and `splitscreen.answer` (the reply it posted), each cut at `max_text_bytes` and
flagged `….truncated` when cut. With it on, everything said to every runner
leaves the gateway, so give the destination the same access control as the chat
workspace. `splitscreen.channel.private` is true for private channels, DMs, and
any channel the surface could not look up, so a collector can route those
records somewhere narrower; when in doubt the flag errs toward private.

Export never blocks or fails a turn. Records are batched in memory and dropped,
with a warning in the gateway log, when the queue is full or the collector keeps
refusing them; the audit log remains the system of record. The settings are read
on every turn, so a reload switches them.

## Configuration reference

`splitscreen config check` validates everything and reports every problem at
once. With `--resolve`, run as the gateway's user on the gateway host, it also
resolves every referenced secret through the configured backends, exactly as
startup does — use it to pre-flight a restart.

At startup a missing surface, forge, harness, or proxied-MCP secret is fatal. A
missing runner enrollment secret is not: that runner is logged as unenrolled and
refused until the secret exists, and everything else runs. One box's token — or
a template runner that is never enrolled at all — must not take every runner
down. A config either loads wholly or not at all — a bad edit never partially
applies, including on `SIGHUP` reload.

Validation distinguishes errors from warnings. An error means the config cannot
work and blocks loading. A warning — a runner with no routes, say — means it
probably is not what you meant, but it runs; blocking on those would make
legitimate intermediate states unreachable, such as removing a runner's last
route before removing the runner.

Runner fields: `display` (`name`, `icon`, `show_activity`), `host`, `cwd`, `harness`,
`bundle`, `model`, `idle`, `max_concurrent`, `policy`, `token_secret`, `harness_secret`,
`harness_env`, `billing`, `context_header`, `working_status`, `wake`
(`ec2_instance`, `region`), `egress` and `hardened`.
Secrets broker: `gateway.vault` (`key_secret`), `gateway.intake` (`listen`,
`public_url`, `mode`, `link_ttl`), `gateway.egress` (`timeout`: default 60s, at most 10m; `deny_hosts`),
and the top-level `people` map (see [API keys for the agent](#api-keys-for-the-agent)).
Bundle fields: `extends`, `memory`, `skills`, `plugins` (`name@marketplace`),
`mcp`, `strict_mcp` (default `true`). Marketplace fields: `repo`, `ref` (see [Plugins](#plugins)).
See [`examples/splitscreen.yaml`](examples/splitscreen.yaml) and the field comments in `config/config.go`.

Enforced invariants include: one channel maps to exactly one runner, at most one
DM route, bundle `extends` chains are acyclic, proxied MCP servers declare no
command, local ones declare no credential, and unknown keys are errors rather
than silently-ignored typos.

## Operations

```sh
systemctl reload splitscreen-gateway     # SIGHUP: re-read the config
journalctl -u splitscreen-gateway -f     # structured JSON logs
```

Runners run as an unprivileged user (harnesses refuse dangerous permission modes
as root) with the runtime root on tmpfs, and optionally a persistent state directory
(see above).

While any turn is in flight a runner keeps `<runtime-root>/<name>/active` (by default
`$XDG_RUNTIME_DIR/splitscreen/<name>/active`) with an mtime at most 30 s old, and
removes it when the last turn ends. A host that stops itself when idle can use it to
tell a long, quiet turn from no turn; treat an mtime older than about a minute as stale,
since a runner killed mid-turn cannot remove it. One host can serve several runners:
each gets its own config directory, its own unix socket, and its own persona.

```sh
systemctl --user enable --now splitscreen-runner@staging
systemctl --user enable --now splitscreen-runner@review   # same host, second tree
```

### Hardened runners

All sessions on a runner run as one Unix user. A thread id the agent reports
can therefore be forged, and so can anything in its environment. A hardened
runner learns which thread made a local request from the kernel instead: it
finds the process that holds the client socket and walks up to a harness the
runner started. That answer is only trustworthy if the agent cannot change the
runner itself. At start, the runner checks:

- it runs as a **system** unit with `User=` set to the agent's user, not as a
  user unit the agent could override
- its own binary and the harness binary are root-owned, and so are the
  directories above them
- `kernel.yama.ptrace_scope` is at least 1
- the enrollment token reaches it on stdin from a root-only file, never in
  argv, the environment, or a file the agent can read

[`examples/systemd/splitscreen-runner-hardened@.service`](examples/systemd/splitscreen-runner-hardened@.service)
sets this up. The runner logs any check that fails and reports the result to the
gateway. A secret limited to its owner works only when the runner passes and the
gateway config also says `hardened: true`. Both are needed, because neither
alone can be trusted.

Hardened is not isolation. Sessions still share one Unix user, so a session can
plant code (a hook, a config file) that another person's later session runs,
and that code is credited to that person. Hardening stops a forged request, not
a planted one ([design §13.2](docs/secrets-broker.md#132-what-it-does-not-achieve)).

## Status

The protocol, configuration, gateway, runner, Claude Code adapter, Slack
surface, and read-only web view are implemented and tested.

Not yet built: per-user OAuth for third-party credentials (static API keys
work today through the secrets broker), signed cloud instance-identity authentication as an
alternative to enrollment tokens, and additional surface and harness adapters —
both plug points exist, but only one implementation of each ships.

## License

ISC
