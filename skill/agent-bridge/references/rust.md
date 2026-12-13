# Native Rust runtime

Build from a checkout of AgentBridge on Unix using a current stable Rust toolchain. The Linux build was tested with Rust 1.100.1. The Apple Silicon macOS target was cross-checked for compilation. The desktop integration tests use simulated local providers. Cargo installs the CLI, MCP server, deployment tool and two provider hooks in the user's Cargo bin directory. A C compiler is needed for the bundled SQLite and zstd libraries. The installed binaries run without a Python interpreter. The interoperability tests use the Python reference implementation.

```sh
cargo install --locked --path .
agent-bridge --help
agent-bridge-mcp --help
```

## Try two local participants

Start the broker in one terminal. This example uses a separate socket and private state directory so it can run alongside an existing install.

```sh
sock="$HOME/.local/share/agent-bridge-demo/bridge.sock"
agent-bridge --socket "$sock" serve --usage-interval 0
```

In a second terminal, register the two participants, send a UTF-8 message, and inspect the recipient's inbox.

```sh
sock="$HOME/.local/share/agent-bridge-demo/bridge.sock"
agent-bridge --socket "$sock" register writer --project demo --cwd "$PWD"
agent-bridge --socket "$sock" register reviewer --project demo --cwd "$PWD"
printf '%s\n' 'Please review the API changes.' |
  agent-bridge --socket "$sock" send --project demo \
    --from writer --to reviewer --key review-1 --file -
agent-bridge --socket "$sock" inbox reviewer --project demo
```

Copy the message `id` from the result and use it with `reply`, `wait` or `show`. Each command prints JSON. `watch` streams one JSON object per line. Stop the example broker with `agent-bridge --socket "$sock" stop`.

The default socket for both implementations is `~/.local/share/agent-bridge/bridge.sock`. A single broker holds the socket and state locks. The Rust client and Python client use the same JSONL wire format for routing and correspondence. The interoperability test restarts a Python broker as Rust, then as Python, using the same private route and correspondence checkpoints.

## Desktop adapters

| Participant | Native delivery |
| --- | --- |
| Claude Code / Desktop | `claude-peer` writes an external peer frame to the registered session's local inbox. The dedicated `claude` transport runs the explicitly registered CLI session in plan mode. |
| Codex / ChatGPT Desktop | The adapter negotiates support for untrusted tool output with the owner of the exact thread. The macOS queue fallback checks the signed CLI and queue owner and uses an ID-only notification. New native Codex sessions inherit the host's permission settings. Archiving supports a guarded self-archive queue, a direct operation or an operator handoff. |
| Antigravity App / IDE | The official `PreInvocation` hook delivers at the next invocation. An opt-in App sidecar can notify an enrolled conversation immediately. |

### Create and archive Antigravity App conversations

Antigravity App introduced the [Conversation Management API](https://antigravity.google/docs/changelog/) in v2.35. The contract used here comes from the App v2.40 bundled `conversations` skill. Run these commands in a shell launched by the App for the selected local project. The App supplies `ANTIGRAVITY_LS_ADDRESS`, `ANTIGRAVITY_CSRF_TOKEN` and, within a project, `ANTIGRAVITY_PROJECT_ID`. Leave authorization in that shell. The client accepts only a local loopback address and disables proxies, redirects and retries.

The App identifies a project and environment by ID. Set `AGENT_BRIDGE_AGY_PROJECT_CWD` to the absolute workspace path for this pair. The example assumes the current directory is the project workspace and uses the default environment. For a different environment, also set `AGENT_BRIDGE_AGY_ENVIRONMENT_ID` to its App ID. Choose one of the following creation commands. Each creates a separate empty conversation.

```sh
export AGENT_BRIDGE_AGY_PROJECT_CWD="$PWD"

# Create a conversation and print its UUID.
agent-bridge open --provider agy --cwd "$PWD" --title "Review" --model pro

# Create a conversation and register it with the running broker.
agent-bridge register editor --project demo --transport agy --new --cwd "$PWD" --title "Review"
```

The client omits the initial prompt and reads the returned UUID back with `GetConversation`. It checks the project, any explicitly selected environment and the idle state before registering. Model selection uses `--model`, then the owner's `defaults.agy`, then the API default `flash`. With an Antigravity denylist, use an allowed exact model ID from the CLI catalog. An uncertain result calls for inspecting the App before making another request.

Archive an idle conversation by its registered name, or use an exact UUID for an unregistered conversation.

```sh
agent-bridge close editor --project demo --archive --no-retro "No findings"
agent-bridge close --archive --provider agy --session SESSION_UUID
```

Both forms require a running Rust broker. The broker verifies the routing snapshot and rejects conflicting registrations, active channels and in-flight deliveries. If supplied, `--state-dir` must identify the broker's state directory. The App receives a partial update of `annotations.archived`. The CLI reads it back before removing a route or cleaning up correspondence. A lost write response leaves cleanup pending. Inspect the exact conversation in the App before taking further action.

### Configure Antigravity hooks

Register the exact Antigravity conversation and workspace. Use the value returned by the host for `SESSION_UUID`.

```sh
agent-bridge register editor --project demo --transport agy --session SESSION_UUID --cwd "$PWD"
```

Add the following named entry to the workspace's `.agents/hooks.json`. Use the installed absolute paths in the hook command if the app's PATH does not include Cargo's bin directory. If the broker uses a custom socket, add `--socket /absolute/path/to/bridge.sock` to the command.

```json
{
  "agent-bridge-peer-mail": {
    "PreInvocation": [
      {
        "type": "command",
        "command": "agent-bridge-agy-hook --project demo --name editor",
        "timeout": 10
      }
    ]
  }
}
```

After registration, the first matching invocation enrolls the receiver with the running Rust broker. The hook verifies the provider's conversation ID and workspace, claims at most one pending message and emits a fixed retrieval notice. `agent-bridge receive-agy ID --session SESSION_UUID` returns the peer text as tool output. The result identifies its provenance and authorization. The broker checks the session UUID against the pinned route at retrieval. [Antigravity hook contract](https://antigravity.google/docs/hooks/#preinvocation)

The hook skips requests that have passed their reply deadline. Other pending mail stays eligible. The broker checks the deadline again when the hook claims the message.

#### Observe failed turns and allow one continuation

Start the broker with `serve --agy-failure-interval 10` to enable observation. Zero disables it by default. Use the following workspace hook entry in place of the single hook above. `--by-session` resolves a unique registered conversation in the specified project and verifies the workspace. It works with MCP-generated route names. To limit the hooks to one named route, replace `--by-session` with `--name editor` on both commands.

```json
{
  "agent-bridge-peer-mail": {
    "PreInvocation": [
      {
        "type": "command",
        "command": "agent-bridge-agy-hook --project demo --by-session",
        "timeout": 10
      }
    ],
    "Stop": [
      {
        "type": "command",
        "command": "agent-bridge-agy-hook --project demo --by-session --continue-on-timeout",
        "timeout": 30
      }
    ]
  }
}
```

Remove `--continue-on-timeout` for notifications alone. The [Stop hook](https://antigravity.google/docs/hooks/#stop) reports fully idle errors to the broker. Only the HTTP/2 response-header timeout on an initial execution can request a continuation. It requires matching invocation metadata, unchanged input and a durable reservation. The delay is the greater of the observation interval and the first provider backoff (15 seconds by default). A delay above 20 seconds permits only notifications. New input cancels a pending continuation. The hook never resubmits the original message. Only a later matching Stop event confirms the outcome.

#### Switch models in an ACP editor

Start the broker in a private socket directory. Configure the editor's [Antigravity ACP](https://antigravity.google/docs/ide/extensions/acp/) server to launch the following command, using the installed absolute binary path if needed.

```sh
agent-bridge agy-acp --project demo --name editor -- --process-per-session
```

The editor opens or loads its own session through this command. Register that exact ACP session UUID and workspace using the registration example above. While the session is idle, read or set its model.

```sh
agent-bridge model editor --project demo
agent-bridge model editor --project demo --set MODEL_ID
```

The relay uses the editor's live model selector, checks the selected ID and label against the owner denylist and verifies the returned selection. A lost response never triggers another change. Native App and Antigravity IDE conversations cannot be loaded through ACP. Use the model picker in those hosts. The next `PreInvocation` records the observed model.

#### Immediate delivery from an App sidecar

Inside a configured [Antigravity App sidecar](https://antigravity.google/docs/sidecars/#agentapi), set `AGENT_BRIDGE_AGY_AGENTAPI` to the absolute path of the host-provided `agentapi` executable for the sending process. Keep the default hook configuration on the receiving side. A sidecar can deliver a pending message to a directly registered, enrolled UUID with the following commands.

```sh
export AGENT_BRIDGE_AGY_AGENTAPI="$(command -v agentapi)"
agent-bridge deliver MESSAGE_ID --dry-run
agent-bridge deliver MESSAGE_ID
```

The adapter checks the route and claim, then calls `agentapi send-message` with a fixed retrieval notice. Peer text stays in the broker. The sidecar path does not accept channel destinations. A possible write with an unconfirmed outcome requires inspection with `agent-bridge show MESSAGE_ID`. There is no automatic resend.

For background delivery, set the same variable **when starting the broker** inside the configured sidecar. Setting it only on the CLI enables manual delivery. Every 30 seconds the broker checks for eligible mail. It can make one automatic attempt on a direct message aged at least 60 seconds and less than one hour if both original routes are still open, the hook enrollment is current and no previous attempt could have written to the peer. Without a configured sidecar, the hook continues to collect pending mail at the next invocation.

Plain `close NAME --project PROJECT --no-retro REASON` can detach a registered session when [the read-only conversation inventory](https://antigravity.google/docs/cli/conversations/#listing-saved-conversations) reports its exact UUID as `idle`. An open database can be `active` between turns. The bridge keeps the route if it cannot prove idleness. Detaching leaves the conversation available in Antigravity.

### Claude Code usage reports

To feed subscription limits to the local history, configure [Claude Code statusLine](https://code.claude.com/docs/en/statusline#rate-limit-usage) to run `agent-bridge usage --report-claude-statusline`. An existing status line script can pass a copy of its JSON input to this command and discard stdout. The command emits a short line with the available five-hour and seven-day percentages. Events without quota windows leave history unchanged.

Recording requires the event session ID to match `CLAUDE_CODE_SESSION_ID` and the environment to provide `CLAUDE_CODE_ACCOUNT_UUID` or `CLAUDE_CODE_ORGANIZATION_UUID`. Only normalized quota samples and a hashed account identifier go into history. Run `agent-bridge usage --provider claude --json` to inspect the report. The adapter also supports cached readings and explicit operator reports. It does not poll a signed-in account.

### Codex self-archive

With no close operator and no `--keep-route`, `close NAME --project PROJECT --archive --retro-file FILE` uses the self-archive queue by default when the root still needs archiving. Owner policy can disable it with `codex_self_archive`. The broker reserves the exact route and checks the reviewed thread tree and queue owner before submitting a fixed instruction. Only verified native archive state permits retirement of the route.

If the result is `pending_self_archive`, inspect the returned `finish_command`. An ordinary `--finish` checks the existing reservation without submitting the instruction again. Only after verifying that an unconfirmed instruction needs resubmission may an operator explicitly add `--requeue-self-archive` to that command once. The broker refuses a requeue following confirmed acceptance.

### Codex cooperative stop

`agent-bridge codex-hook install` prints the proposed edit to `hooks.json`. Add `--apply` to install it. The companion binary handles the `PreToolUse` event. `codex-hook status` inspects the installation and `codex-hook uninstall --apply` removes its managed entry.

## MCP

Configure a stdio client to launch `agent-bridge-mcp`. Pass `--socket PATH` for a custom socket. The default profile exposes `bridge_status`. `--phase1-config FILE` selects the private, single-owner stdio profile and its scoped tools. The server supports MCP 2025-11-25, 2025-06-18 and 2025-03-26. The private stdio profile also supports opt-in 2026-07-28 metadata, cancellation and Events. Event subscriptions use macOS Keychain. The private owner configuration, ledger and workspace aliases are described in the MCP reference. [MCP reference](remote-mcp.md)

For `bridge_session_create` with `agent_type` set to `agy`, launch the private MCP server in the same App project environment described above. The approved workspace must match `AGENT_BRIDGE_AGY_PROJECT_CWD` and use the desktop host. Select an optional exact model ID from `bridge_models_list`. Use the same idempotency key when checking an earlier request. Creation returns an opaque session handle. Configure the workspace hook with `--by-session` and let the first invocation enroll before sending mail.

In the private profile, `bridge_sessions_list` can discover multiple Antigravity conversations in an authorized workspace. Discovery skips a conversation if more than one eligible name refers to its UUID. Use its opaque `agent_session_id` with `bridge_message_send` after the hook enrolls. The bridge verifies the project, workspace and existing recipient route, and registers only a return address. Hook enrollment does not reveal whether the app is idle, so the list can still show `unavailable`. Check `bridge_operation_get` for the matching reply. Delivery alone does not complete the operation.

For a local status endpoint, run `agent-bridge-mcp --http 3000`. The listener binds to `127.0.0.1` and reports the URL ending in `/mcp`.

## Supervised native releases on macOS

For an existing native launchd installation, preview the changes for a commit already on `origin/main` from a clean checkout.

```sh
agent-bridge-deploy --repo . --commit HEAD --dry-run
agent-bridge-deploy --help
```

The deployment tool builds the locked Rust binaries, moves the selected components and records a rollback snapshot. Use `--components cli,broker` to select those two components and `--rollback PATH` to restore a snapshot. Python-based launchd installations use their existing deployment workflow. [Supervised deployment](../../../docs/DEPLOY.md)

## Provider coverage

The Antigravity hook records the workspace and last observed model. Its public CLI supplies session and usage inventory. Private MCP also lists the signed-in CLI account’s model IDs using `agy --output-format json models`. The App API handles creation and archival. Live model selection requires a connected ACP editor. Failed-turn observation and continuation require the documented hook events. The tests use simulated desktop providers and an isolated model catalog.

## Verification

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
cargo build --locked --bins
python3 tests/native_broker_suite.py target/debug/agent-bridge
python3 -m unittest discover -s tests -v
```

The Rust tests exercise the native implementation. The interoperability tests exercise both clients against both brokers, private MCP records across restarts, local provider hooks, and guarded Codex continuation with a simulated provider. The Python suite exercises the reference implementation. Simulated providers use local sockets and disposable identities.
