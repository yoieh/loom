# Loom: design

Loom runs agent sessions, called **threads**, and schedules work for them. Thread Voice, the
software factory, a terminal and the agents themselves are its clients.

Status: **proposed** 2026-10-23. It began as Thread Voice's §78 and moved here the same day,
when Loom became its own project, with the software factory and Thread Voice as its clients.
Sections cited as §73.x are Thread Voice's, copied into `docs/thread-voice-73.md`. Other §
numbers below 73 are Thread Voice's and matter only to that client.

## §1 Why Loom

- **One owner of every thread's life.** Start, queue, sleep, wake, crash, restart, stop and
  settle live in one place, for every kind of agent, instead of in each caller.
- **Any agent can start sessions as easily as the user.** That is the heart of Loom (the user,
  2026-10-23). Every agent gets tools to launch, delegate, message and schedule (§9).
- **Its own scheduler**, so reminders and recurring work don't need T3 (§7).
- **One API** clean enough that the factory, Thread Voice and the CLI are just clients (§8).
- **Modular.** Small packages around one contracts package; nothing depends on one big package
  (§3).
- **One environment.** Agents run on the one machine that runs Loom: the user's computer now,
  a home server later. Running threads on several machines is not covered.

T3 Code (`github.com/pingdotgg/t3code`) does much of this inside its app. Loom copies what it
does well and avoids what hurts it (§12). T3 stays usable: a T3 runner (§6) drives T3 threads
through T3's own tools.

## §2 Words

- **Thread**: one agent session. It has an id (a uuid; for Claude it is the agent's session
  uuid, §73.4), a runner (`claude`, `codex` or `t3`), a project, a workspace (§5), a title, an
  optional parent thread and an optional `origin` (the client or schedule that started it), an
  audience (`person` or `agent`, §15), and a state (§4). Codex picks its own thread id
  (`thread.started`), so its runner keeps that id in `<data_dir>/codex/<loom thread id>`, a file
  named by Loom's thread id that holds Codex's. T3 picks its own too, kept the same way in `<data_dir>/t3/`
  (§6.1).
- **Turn**: one message, or several that steer it, up to the agent's `result`.
- **Task**: a thread another thread started with `delegate`, whose result goes back to its
  parent.
- **Schedule**: a stored trigger that posts into a thread, launches a new one, or only notifies
  clients (§7). A launch can first run a check, a command that says whether to launch (§7).
- **Request**: something an agent waits on a person for, such as a permission prompt (§8).
- **Client**: anything that calls the API: Thread Voice, the factory, the CLI, `loom-mcp`.

## §3 Packages

One uv workspace, `packages/<name>/`, with a package per part. Each depends only on what its
row lists. Python 3.12, stdlib only unless an issue names a dependency.

| Package | Holds | Depends on |
|---|---|---|
| `loom-contracts` | the `v1` calls, events, thread and run states, workspace strategies, schedule triggers (dataclasses and `TypedDict`s), and the `Runner` and `RunnerHost` protocols. No logic, no I/O | stdlib |
| `loom-core` | the orchestrator: states, slots, queue, sleep, crashes, restart, delegation, projects, workspaces, the store and the API service layer (§4, §5, §8) | contracts |
| `loom-scheduler` | a generic tick that sources register on, schedule math (next run, missed runs, overlap), the `schedules` table. It acts only through the service layer's calls and its host's `run_check` (§7), never by importing `loom-core` internals | contracts |
| `loom-runner-claude`, `loom-runner-codex`, `loom-runner-t3` | one runner each (§6) | contracts |
| `loom-client` | the socket client, a stdlib-only Python API and the `loom` CLI (§8) | contracts |
| `loom-mcp` | the stdio MCP server that gives agents Loom's tools (§9) | client |
| `loom-service` | `loom serve`: wires core, scheduler and runners together and serves the API, as T3's `apps/server` does | core, scheduler, runners |

Rules, each checked by a packaging test:

- A package imports only the packages its row lists. A runner never imports `loom-core`; it
  gets paths, settings, the environment and secrets from the `RunnerHost` the core hands it
  (T3's `ProviderHost`).
- Behaviour is picked by a runner's capabilities (`steer`, `interrupt`, `resume`,
  `permission_requests`, …), never by its name.
- Every client goes through the same service layer. A handler decodes the input, calls one
  service method and maps its errors (T3's `ThreadManagementService`).
- No module over about 1,500 lines.
- Each runner has replay tests: a recorded stream (the spike's lines in §73.13 are the start)
  is played into it, and the events it emits are checked. No real agent in unit tests.

## §4 The orchestrator

`loom-core` is the only code that starts, wakes, stops or settles a thread.

- **States.** `queued` (waiting for a slot) → `starting` → `running` (a turn is on) → `idle`
  (process alive, no turn) → `sleeping` (process ended, resumable) → `settled`. Any state can
  go to `failed`, with the reason. A `failed` thread can be settled (`threads.settle`), which
  keeps the reason; Loom itself never resumes or restarts it. `waiting` (a request is open, §8)
  is a sub-state of `running`. A turn the agent starts by itself while `idle`, with no message
  from Loom (Claude does when a task it left in the background ends), makes the thread `running`
  too, and its `result` makes it `idle` again. A T3 thread maps T3's states onto the same names.
- **Woken by a person.** A person's `threads.send` (from outside Loom, not a thread nor a
  schedule, §8 Requests) to a `settled` or `failed` thread wakes it: it goes back to
  `sleeping`, its reason and count of continuations are cleared, and the message resumes its
  session as any sleeping thread's does. It does not take a concurrency key back. An agent's or a schedule's
  send to such a thread is still `conflict`, so nothing wakes a finished thread on its own.
- **No limit on threads.** Any number of threads and tasks can exist, at any depth. The only
  thing rationed is memory: each live local process takes about 275 MiB (§73.13 item 7).
  `agents_max` defaults to the machine's available memory at start, less 2 GiB, divided by
  350 MiB (about 60 on a 24 GB machine, about 15 on an 8 GB one); the config
  key overrides it.
- **When memory is short**, the longest-idle `idle` thread with no background work is put to
  sleep first (stdin closed, §73.13 row 8); a sleeping thread costs nothing and resumes in about
  0.6 s. A thread has background work while its agent still runs a task it left in the
  background, as its runner reports it (§6); closing its process would end that task. Only when
  every live process is in a turn or has background work does a start wait, `queued`, in order:
  a person's own words first, then agents' starts, then schedules; within a source, oldest
  first. Nothing is refused.
- **Idle.** An `idle` thread with no turn for `idle_after` seconds (default 1200) goes to
  `sleeping`; the next message resumes it. A thread with background work stays `idle` until its
  last background task ends; then it goes at the next check once `idle_after` seconds have
  passed since its last turn.
- **Crashes.** A process that exits during a turn without a `result` makes the turn `failed`
  and the thread `sleeping`. Loom resumes it and posts "Your last turn was cut off; continue
  where you were." At most 3 such continuations in 5 minutes (as T3's
  `RestartContinuation.ts`); then the thread is `failed` and a `thread.failed` event tells the
  clients. No restart loops. An exit after the turn's `result` (the thread is `idle`), or after
  Loom closed the process itself, is not a crash; the thread only goes to `sleeping`.
- **Restart.** On shutdown every local process is ended (close stdin, SIGTERM after 5 s). On
  start, every thread that was `running` or `idle` is `sleeping`; a turn that was cut off is
  resumed as under Crashes. Queued starts stay queued. Restarting a client touches no agent.
- **Command ids.** Every call that changes something carries an id; a retry with the same id is
  a no-op that returns the first answer. A launch's steps derive their ids from the launch's
  (`<id>:message`), so a launch half done before a crash finishes once.
- **One transaction per change.** New state rows, events and the command receipt are written in
  one SQLite transaction; a side effect (start a process, send a turn) runs after it, from that
  record.
- **One lane per thread.** Effects on a thread run one at a time, in order, under a per-thread
  lock; different threads run in parallel, on one asyncio loop.
- **Dispatch modes** on `threads.send`: `steer` (into the running turn, §73.13 row 2; the
  default), `queue` (after it), `interrupt` (stop it, then send). A task's result back to its
  parent jumps ahead of the parent's other queued messages. A client shows a post as waiting
  to go in ("queued", which is not the thread state `queued`) until its `message.entered` event,
  and as entered after it; a steered post enters mid-turn and shares the running turn's
  `result` (§73.13 row 2). `threads.steer` moves a message that a `queue` send left waiting
  behind the running turn into that turn, as T3's own Steer button promotes a queued message
  (Thread Voice's Steer now, TV §81): it then goes as a `steer` send would have gone, once.
- **Stop is intent first.** Stop is recorded and shown at once; the runner's interrupt and the
  final `stopped` state follow as events. Stop on a thread stops everything it started, all the
  way down. An interrupted turn leaves its thread `idle`; when the turn has not ended 5 s after
  the interrupt (`stop_grace`), or the runner can't interrupt, the process is closed and the
  thread is `sleeping`, as is a thread stopped before it started. A stop on an `idle` thread
  closes its process, which may still run work it left in the background, and the thread is
  `sleeping`. A stopped thread takes messages again afterwards. A stopped child's result is
  not posted to its parent. A thread that is being stopped can't delegate or launch (`conflict`),
  so nothing it starts escapes the stop.
- **Events.** Each change of state, each turn's text and tool lines, each message that entered
  the conversation (`message.entered`), each request and each `result` is an event with a
  growing id, kept 30 days. The state tables are the truth; events are a log for clients to
  follow, not something state is rebuilt from.

## §5 Projects and workspaces

- **Projects** (from §73.5): `id`, `title`, `workspace_root`, `permission_mode`, `created_at`.
  `loom project add <title> <path> [--mode <m>]`, `set-mode`, `remove` and `list` manage them.
  Modes are T3's four (`approval-required`, `auto-accept-edits`, `auto`, `full-access`),
  mapped to each agent's own flags as §73.13 rows 9 and 15 say. A project with no mode uses
  the config's `permission_mode`, default `auto`; the unset case never becomes `full-access`.
  A project's id is the slug of its title: NFKD-normalised, cut to ASCII and lowercased, each
  run of other characters than `a-z0-9` turned into `-`, `-` stripped from both ends, at most 40
  characters, and `-2`, `-3`, … added (within the 40) when the id is taken.
- **Workspaces**, the way T3's `workspaceStrategy` names them:
  - `root`: the project's main checkout;
  - `worktree`: a new worktree on a new branch (`loom/<thread-id>` by default) under
    `<data_dir>/worktrees/<project-id>/<thread-id>`, from a `base` branch (default the
    project's current branch);
  - `existing_worktree`: a path and branch already made, for example a parent's. The path and
    branch must be the `workspace_path` and `branch` of a single thread of the same project, in
    any state; any other pair, a recorded path with another branch included, is refused as
    `invalid`. A `root` thread records the branch the root is on each time it starts, and none
    before its first start.
- A launch defaults to `worktree`. A delegated task defaults to its parent's workspace, since
  most delegations read or review the parent's work; it asks for `worktree` when it will write
  in parallel.

## §6 Runners

```python
class Runner(Protocol):
    name: str                                         # 'claude', 'codex', 't3'
    capabilities: frozenset[str]                      # 'steer', 'interrupt', 'resume', ...
    async def start(self, thread: ThreadSpec, host: RunnerHost) -> RunnerSession: ...

class RunnerSession(Protocol):
    events: AsyncIterator[RunnerEvent]                # turn.started, entered, text, tool, request, result, exited
    async def send(self, message: str, mode: DispatchMode, command_id: str) -> None: ...
    async def respond(self, request_id: str, answer: RequestAnswer) -> None: ...
    async def interrupt(self, command_id: str) -> None: ...
    async def close(self) -> None: ...                # stdin closed, SIGTERM after 5 s
```

- **Background work.** A session may have a `background_tasks` attribute: the number of tasks
  its agent left running in the background. `loom-runner-claude` counts a
  `system`/`task_started` with `is_backgrounded: true` until the `task_notification` with the
  same `task_id`. The orchestrator reads it before it puts an `idle` thread to sleep (§4). A
  session without it, as Codex's and T3's are, has none. It is not a member of the
  `RunnerSession` protocol, so a runner without it still meets the protocol.
- **The command id.** The orchestrator passes `send` and `interrupt` the id of the Loom
  command they carry out (§4). For a message, it is `<command id>:<seq>`: the message's
  command id and its row's `seq` in `messages`. A task's result (`<child id>:result`) and a
  continuation (`<thread id>:continuation:<n>`) can repeat their command id, but a seq is
  never reused. For a stop or a settle, it is that call's `id`. A message sent again after
  Loom's own crash keeps its id. `loom-runner-claude` and `loom-runner-codex` accept it and
  ignore it; `loom-runner-t3` makes T3's retry key from it (§6.1).
- **`loom-runner-claude`**: one `claude -p --input-format stream-json --output-format
  stream-json --verbose --replay-user-messages --permission-prompt-tool stdio` process per
  live thread, `--session-id <uuid>` on the first start and `--resume <uuid>` (in its place)
  after, as §73.4 with every correction in §73.13's table (rows 1–12, 18). The thread id is the
  session uuid.
- **`loom-runner-codex`**: `codex exec --json` per turn and `codex -C <worktree> -s <sandbox>
  exec resume <codex thread id> --json -` after, as §73.4.1 with §73.13 rows 13–17. Its capabilities
  are `interrupt` and `resume`: Codex never asks, so it has no `permission_requests`, and `exec`
  takes no message mid-turn, so it has no `steer`. It reports a message as entered when its
  turn starts, so the message's `message.entered` comes right after `turn.started`. It keeps
  Codex's thread id (from `thread.started`) in `<data_dir>/codex/<loom thread id>`, a file
  named by Loom's thread id that holds Codex's (directory 0700, file 0600), to resume after a
  sleep or a restart.
- **`loom-runner-t3`**: drives a T3 thread through T3's own API when T3 is installed and
  paired, so a project can keep its threads in T3. Built last; its contract is §6.1.
- **Environment.** Each agent gets an allowlisted environment (§73.13 row 12) plus
  `LOOM_THREAD=<thread id>`, `LOOM_SOCKET`, the provider settings and the agent token from a
  0600 file in Loom's data dir (§73.13 row 11). For Claude, the host keys are the settings
  `claude_bin` (default `claude`), `claude_config_dir` (→ `CLAUDE_CONFIG_DIR`) and
  `agent_base_url` (→ `ANTHROPIC_BASE_URL`), and the secret `agent-token` (→
  `ANTHROPIC_AUTH_TOKEN`, with `ANTHROPIC_API_KEY` set empty). For Codex, the host keys are
  the settings `codex_bin` (default `codex`; the directory holding the `node` its shebang needs
  is appended to `PATH`) and `codex_home` (→ `CODEX_HOME`), and the secret `agent-token` (→
  the variable `codex_token_env` names, default `CLIPROXY_API_KEY`, for Codex only). Arguments are lists, never a shell string; a message
  never goes in argv.

### §6.1 The T3 runner

Written 2026-10-25 so that LM-10 has a contract to build
against. It rests on Thread Voice, which already drives T3 as an outside client: its
`docs/design-stage5.md` §53 (cited here as TV §53) holds the spike that paired with T3 0.1.0
and the client built from it. What TV §53 observed is marked *seen*. What LM-10 checked
with scratch threads on 2026-10-25, against the T3 0.1.2 running on this machine, is marked
*seen*, T3 0.1.2; its recordings are the replay fixtures (see Tests). What LM-92 recorded on
2026-11-18 against T3 0.1.7 is marked *seen*, T3 0.1.7. A fact that comes only from a T3
tool description says so in its bullet.

The user decided two things by voice that day: Loom pairs with full access, as Thread Voice
does; and, since T3's API can't answer a permission prompt, a T3 thread's prompts are
answered in T3's own app. That makes the T3 runner the way for a project to stay in T3, not
the main path: "då känns det också som att vi kanske inte kommer använda så mycket av T3.
Utan vi kommer använda mer av vår egna lösning". Loom's own runners are the main path.

- **Transport.** T3's MCP endpoint over HTTP: `POST {origin}/mcp`, JSON-RPC 2.0, MCP protocol
  `2025-06-18`, every answer `application/json` (*seen*; an SSE body is accepted too, in case
  T3 changes). The origin is loopback, `http://127.0.0.1:<port>`, and T3 picks the port; the
  runner reads it from `<t3_home>/userdata/server-runtime.json` (`origin`). One `initialize`
  and `notifications/initialized` per session (each start makes its own MCP client), whose
  `Mcp-Session-Id` goes on every later call; T3 answers 400 (`-32600`) without it and 404
  with an empty body for an unknown one, and then the runner initializes again and retries
  once (*seen*; *seen*, T3 0.1.2). A tool's
  result is its JSON as `content[0].text`, and also as `structuredContent` unless it is
  `isError` (*seen*, T3 0.1.2). The client is stdlib `http.client`, run with
  `asyncio.to_thread`, with a 10 s timeout per call. Loom only connects out to loopback and
  still binds nothing (§11).
- **The origin check.** Before every call the runner reads `server-runtime.json` and sends
  nothing unless it names the origin the credential was paired with, so the token never goes
  to another address (TV §53 Security). The check is made again on the next call.
- **Logging in.** Each call carries `Authorization: Bearer <access_token>`. The token is an
  MCP client session: 30 days, no refresh (*seen*). A 401 (`invalid_mcp_credential`) means not
  paired (*seen*, T3 0.1.2); the user pairs again.
- **Pairing**, once, with `loom t3 pair`, which runs `python -m loom_runner_t3 pair` as
  `loom serve` runs `loom-service` (§8). It is T3's MCP OAuth, approved headlessly with no
  browser, as Thread Voice's `pair-t3` does (TV §53, item 1):
  1. register `client_name` "Loom" at `/oauth/mcp/register`, with one loopback redirect URI
     (`token_endpoint_auth_method: none`). Nothing ever listens on it: Loom reads the redirect
     from T3's answer and never follows it, so it binds no port to pick one. The URI is
     `http://127.0.0.1/loom/callback`, with no port, which T3 accepts: it answers 201 with
     the `client_id` (*seen*, T3 0.1.2);
  2. PKCE `S256`: `GET /oauth/mcp/authorize`, which answers 302 to `/connect-agent`, then
     `POST /oauth/mcp/approval` with the same fields, which answers 200 `{clientName,
     redirectHost, environmentHost}` (*seen*, T3 0.1.2);
  3. run `t3 auth pairing create --scope orchestration:read --scope orchestration:operate
     --scope settings:write --scope source-control:write --ttl 5m --label "Loom pairing"
     --json --base-dir <t3_home>`. `--scope` is repeated, once per scope, and the four
     full-access scopes replace T3's default set of 16. `--base-dir` points `t3` at T3's
     home; the environment variable `T3CODE_HOME` does the same, and with neither it uses
     `~/.t3` (*seen*, T3 0.1.2). The `t3` CLI is the setting `t3_bin`, by default
     `<t3_home>/runtime/versions/<serverVersion>/t3`. Its output is one JSON object, `{id,
     credential, label, scopes, expiresAt}`, and the code is `credential` (*seen*, T3
     0.1.2). The output is never shown;
  4. `POST /oauth/mcp/decision` with `{authorization, decision: {_tag: "pairing-code",
     access: "full-access", code}}`, where `authorization` holds step 2's fields. Check that
     the `redirectTo` it answers, the redirect URI with `code`, `state` and `iss` in its query,
     has the same `state`, `iss` and redirect URI (*seen*, T3 0.1.2);
  5. exchange the code at `/oauth/mcp/token` within 60 s (form-encoded, with the
     `code_verifier`). It answers `{access_token, token_type: "Bearer", expires_in: 2592000,
     scope}`. Then find the new session's id in `t3 auth session list --json`, a JSON array of
     `{sessionId, method, scopes, subject, client: {label, ipAddress, deviceType}, connected,
     issuedAt, expiresAt, lastConnectedAt}`. Loom's session has `client.label` "Loom",
     `subject` `mcp-client` and `method` `bearer-access-token` (*seen*, T3 0.1.2). The label is
     the registered `client_name`, not the pairing label: Thread Voice's session is labelled
     "Thread Voice", and its pairing label is "Thread Voice pairing". A label can repeat, so
     the session is the one with Loom's label whose `sessionId` was not in the list before
     step 1, as Thread Voice's `pair-t3` finds it.

  It prints "Paired as 'Loom' (full access, 30 days). Remove it with `loom t3 unpair` or in T3
  Settings → Connections." Pairing again revokes the old session. `loom t3 unpair` revokes
  the stored session and deletes the file. The revoke is `t3 auth session revoke --base-dir
  <t3_home> <session-id>`, with the id as its one positional argument; it prints "Revoked
  session <id>." and exits 0, and the token then gets 401 (*seen*, T3 0.1.2). `loom t3 status`
  says whether Loom is paired and how many days are left, and warns under 7.
- **The secret** is `<data_dir>/t3-client.json`, mode 0600: `{origin, access_token,
  expires_at, session_id, client_id, scope}`. The runner gets it as `RunnerHost.secret
  ('t3-client')`, which the host reads with the same checks as `agent-token`. It never goes
  into a log, argv, an event or an error text; the runner replaces the token with
  `[redacted]` in every reason, as §11 says for `loom-runner-claude`.
- **Settings.** `t3_home` (default `~/.t3`) and `t3_bin` (above), through `RunnerHost.setting`.
- **Access.** The pairing asks for full access, T3's ceiling, so Loom can start a T3 thread in
  a project of any mode. Every launch passes `runtimeMode` as the thread's `permission_mode`,
  so the ceiling never widens a thread (§11); T3 honours a lower mode (*seen*; *seen*, T3
  0.1.2, with `approval-required`).
- **Thread ids.** T3 picks its own (`mcp:<uuid>`, *seen*). As for Codex, the runner keeps it in
  `<data_dir>/t3/<loom thread id>` (directory 0700, file 0600).
- **Projects and workspaces.** A Loom project uses the T3 project whose `workspaceRoot` is the
  same path, found with `t3_project_list`, whose `projects` each have an `id` (`mcp:<uuid>`)
  and a `workspaceRoot` (*seen*, T3 0.1.2). If there is none, the start fails with "no T3
  project at <path>"; Loom never creates T3 projects. Loom makes the workspace itself (§5) and
  passes `{type: "root"}` for a project's root or `{type: "existing_worktree", worktreePath,
  branch}` for a worktree it made, which is a git worktree of the same repo, as T3 requires.
  Since `ThreadSpec` carries neither the main checkout nor the branch, the runner asks git,
  with an argument list and an allowlisted environment: `git -C <workspace_path> rev-parse
  --path-format=absolute --show-toplevel --git-common-dir` gives the checkout and the shared
  `.git`, whose parent is the main checkout, matched against `workspaceRoot`. When the two
  are the same, the workspace is the root; else `git -C <workspace_path> symbolic-ref --short
  HEAD` gives the worktree's branch, and a detached worktree fails the start.
  T3 accepts a worktree made the way Loom makes one (`git worktree add -b <branch> <path>
  <base>`), and the thread's `worktreePath` and `branch` then name it (*seen*, T3 0.1.2).
- **Model.** With no `model`, the runner passes T3's `defaultModelSelection` from
  `<t3_home>/userdata/settings.json`, read-only, since a launch with none fails in a project
  with no default (*seen*). A `model` of the form `<instance>/<model>` sets both; a bare model
  keeps the default's instance.
- **Start.** A new thread is `t3_thread_launch {projectId, title, workspaceStrategy,
  runtimeMode, modelSelection}` with no message, so it starts idle: the launch answers
  `{threadId, projectId, modelSelection, runId: null, status: null}`, and the thread is `idle`
  with `runCount` 0 and no items (*seen*, T3 0.1.2). Its id is stored at once; the first
  message then goes through `send`. A launch has no retry key, so it is never retried by
  itself: a crash between the launch and storing the id leaves at most one empty, idle T3
  thread. The MCP client's one retry after T3 dropped the MCP session (400 `-32600`, or 404;
  the Transport bullet) covers the launch too: the client initializes again and sends the same
  `t3_thread_launch` once more, and the launch still runs at most once, since T3 refuses such a
  request before any tool runs. A launch is never retried after a timeout or a connection
  error, since T3 may already have acted. `resume` reads the stored id and checks it with
  `t3_thread_read`; a thread that is gone or archived in T3, or whose `runtimeMode` is
  wider than the thread's `permission_mode`, or none of the four modes (§11), fails the start.
  A thread T3 doesn't know is an `isError` result with code `thread_not_found` ("Thread <id>
  is no longer available."). An archived thread reads as before, with `thread.archived`
  `true`, so the runner checks that field (*seen*, T3 0.1.2).
- **Send and interrupt.** `t3_thread_send {threadId, message, mode, clientRequestId}`, with
  `steer` → `steer`, `queue` → `queue` and `interrupt` → `restart`. The `clientRequestId`
  comes from the command id that `send` or `interrupt` takes (§6):
  `uuid5(NAMESPACE_URL, 'loom:runner.send:<T3 thread id>:<command id>')`, with
  `runner.interrupt` for an interrupt, so a send and an interrupt never share one. The MCP
  client's one retry after T3 dropped the MCP session (400 `-32600`, or 404) sends the same
  one. It never retries after a timeout or a connection error, since T3 may already have
  acted. So a message Loom sends again after its own crash, between the send and deleting
  the message row, enters once; in Claude and Codex threads it may still enter twice. The
  answer to a send may name a run that has ended (`status` `completed`, `failed` or
  `interrupted`) and that the session has not reported. Then the send was a repeat whose run
  is already behind the session's position, so the runner reports that turn at once:
  `turn.started`, `entered` and a `result` with no text (T3's answer to a repeat after its
  run ended is not *seen*). A second send with the same `clientRequestId` answers the same
  `messageId` and `runId` and enters no second message (*seen*, T3 0.1.2; TV §53 found no
  retry key on 0.1.0). A send answers `{threadId, messageId, runId, status, delivery}`, and
  its user message's `messageId` ends in `thread-send:<clientRequestId>`. A `steer` during a
  run answers `delivery` `steered` with that run's `runId`, and its message joins the run
  (*seen*, T3 0.1.2). `interrupt` is `t3_thread_interrupt {threadId, clientRequestId}`,
  which answers `{threadId, runId, status: "interrupt_requested"}`. A second call with the
  same `clientRequestId` gave the same answer and no second interrupt item (*seen*, T3
  0.1.2).
- **Events.** T3's MCP sends no stream, so a session polls `t3_thread_read {view: "activity",
  afterPosition}`: every second while the thread is `running` or `waiting` or has a queued
  run, and for up to 30 reads after a `send` until its run shows (none when the send's
  answer names an ended run the session has not reported: that run is reported at once, see
  Send and interrupt), and every 15 s otherwise, so a turn the user starts in T3's own app
  is seen too. The answer is `{thread, recentRuns, items, nextPosition, hasMore}` (*seen*,
  T3 0.1.2):
  - **Position.** `afterPosition` is exclusive. `nextPosition` is the last item's
    `position`, and `null` when no item is new, so the session keeps its last position.
  - **The thread.** `thread` holds `status`, `activeRunId`, `latestRunId`, `runCount`,
    `itemCount`, `pendingRequestCount` and `archived`. Its `status` is `idle` before the
    first run, and after that the latest run's state.
  - **Runs.** `recentRuns` lists the runs newest first, each `{runId, ordinal, status,
    providerInstanceId, model, requestedAt, startedAt, completedAt}`. A run id is
    `run:thread:<thread id, with : as %3A>:ordinal:<n>`. The run states are `running`,
    `waiting` (seen in one read, after the run's assistant message and before `completed`),
    `completed`, `interrupted` and `failed`. A send's answer can also say `starting`, and
    TV §53 saw `queued` for a send behind a running turn.
  - **Items.** Each item has `position`, `itemId`, `runId`, `messageId`, `type`, `status`,
    `title` and `text`, with `textTruncated` and `nextTextOffset` for a text cut short. The
    types are `user_message`, `assistant_message`, `reasoning`, `dynamic_tool` (a tool call,
    whose `text` is a JSON object with `toolName`, `input` and `output`; for `Read` its
    `title` is "Read <path>"), `checkpoint`, `run_interrupt_request`,
    `run_interrupt_result`, `error`, `file_change` (a file the agent writes, whose `text` is
    the file's path) and `approval_request` (a permission request, `waiting`, whose `text`
    names the file; both *seen*, T3 0.1.7).

  A run that starts (a new `activeRunId`) is `turn.started`; a `user_message` item is
  `entered`; a completed `assistant_message` is `text` (T3 shows it only when complete,
  *seen*; *seen*, T3 0.1.2); a `dynamic_tool` item is `tool`; a run that ends `completed`,
  `failed` or `interrupted` is `result`, completed, failed or stopped. A failed run's
  provider error comes twice, first as an `assistant_message` and then as an `error` item
  with `status` `failed` and `title` "Provider error" (*seen*, T3 0.1.2). The runner reports
  the first as `text`, as T3 shows it, and gives the `error` item's text as the failed
  result's reason. The streams are the replay tests (§3; see Tests).
- **Capabilities:** `steer`, `interrupt` and `resume`, not `permission_requests`.
  `t3_pending_request_respond` is described as "Answer a pending user-input request using
  the existing runtime response command. This cannot approve a permission request."
  (*schema*: only T3 0.1.2's `tools/list` says so), so a T3 thread's permission prompts and
  questions are answered in T3, by the user, as today. LM-10's `Read` in an
  `approval-required` thread opened none (T3 0.1.2). Asked to write a file with its Write
  tool ("Create the file loom-permission-probe.txt in the current directory with your Write
  tool. It holds the single word ok."), the agent opened a permission request. While it was
  open, `pendingRequestCount` was 1, the thread's `status` and its run's `status` stayed
  `running`, and `activeRunId` stayed set. The request added a `file_change` item
  (`running`, whose `text` is the file's path) and an `approval_request` item (`waiting`,
  whose `text` is the file name). `t3_thread_interrupt` closed it: the next read showed
  `pendingRequestCount` 0, no `activeRunId`, the run `interrupted`, and
  `run_interrupt_request`, `run_interrupt_result` and `checkpoint` items (*seen*, T3 0.1.7).
  The runner gives no `result` while `pendingRequestCount` > 0, as the `permission-request`
  replay test shows.
- **Sleep and close.** T3 owns the agent's process. `close` only stops polling and emits
  `exited`; it never stops, settles or archives the T3 thread. Stop (§4) uses `interrupt`.
  T3 has a tool that archives a thread, `t3_thread_organize {action: "archive"}`, and none
  that deletes one (*seen*, T3 0.1.2); Loom doesn't call it.
- **Other T3 threads.** `loom-service` serves `t3_threads.list`, `.search`, `.read`, `.send` and
  `.interrupt` (§8) in `serve_t3_threads`, with the runner's `T3Threads`
  (`loom_runner_t3/threads.py`). It uses the same `t3-client` secret, origin check and MCP
  client as a T3 thread, and reaches any T3 thread, not only those Loom started. Thread ids are
  T3's own; Loom checks only that one is a string of 1 to 200 characters. A Loom `project_id`
  becomes the T3 project with the same root, as at a start. A send or interrupt has no Loom
  receipt: its `clientRequestId` comes from the command id, `uuid5(NAMESPACE_URL,
  'loom:<call>:<thread_id>:<id>')`, so a retry with the same id enters once and T3 answers it
  again. Answers pass through unchanged, with T3's camelCase fields, which `v1`'s stability (§8)
  doesn't cover. T3's `thread_not_found`, and no T3 project at the root, are `not_found`; any
  other T3 failure is `failed` with the one-line `t3: ...` reason. Each call ends within 25 s,
  below the client's 30 s. A send from an agent's thread is refused into a T3 thread whose
  `runtimeMode` is wider than its own (§11).
- **Errors** are one line, `t3: <code>: <message>`, cut to 200 characters, from T3's `isError`
  results (*seen*), such as `{_tag: "OrchestratorMcpFailure", code: "thread_not_found",
  message}` (*seen*, T3 0.1.2). A 401 is "t3: not paired (run loom t3 pair)"; a failed origin
  check is "t3: T3 is not running at the paired address". At start they are start errors;
  during a turn they end it `failed`. A missing or expired `t3-client` secret fails the start
  with the same not-paired text, and Loom without T3 works as before.
- **Tests** never reach a real T3: the MCP client takes its HTTP call as an argument, so tests
  pass a fake, and pairing runs against a fake `t3` CLI. LM-10's recordings of T3 0.1.2 are
  checked in with tokens and ids replaced. `packages/loom-runner-t3/tests/streams/` holds one
  `t3_thread_read` stream per case (`idle-launch`, `turn`, `tool`, `interrupt`, `steer`,
  `failed`, and `permission-request`, recorded by LM-92 from T3 0.1.7), and
  `packages/loom-runner-t3/tests/answers/` holds one HTTP exchange or `t3` CLI output each.
  `streams/README.md` gives each case's steps and every placeholder. The streams are played
  into a session as the other runners' replay tests are.

## §7 The scheduler

- **Triggers**, in the shape of T3's `schedule_task`:
  - `{"type":"at","at":"2026-10-24T09:00"}`: once;
  - `{"type":"interval","everyMs":3600000}`: at least 60 s. The first run is due `everyMs`
    after the schedule is added, and each next one `everyMs` after the last run or skip, as
    T3's `Schedule.ts`;
  - `{"type":"fixed_time","timeOfDay":"09:07","weekdays":[1,2,3,4,5]}`: wall-clock, in the
    machine's local time zone. `weekdays` are 0 to 6 with 0 Sunday, as T3's, and missing or
    empty means every day;
  - `{"type":"webhook"}`: later, once Loom can be reached from outside (with Thread Voice's
    relay, its §74). It then needs a per-schedule secret;
  - `{"type":"event","topic":...}`: once for each matching event, with its loop guards (§15
    Event triggers). The first three are clock triggers.
- **Actions**: `post` (into a thread, which wakes it), `launch` (a new thread with the prompt,
  T3's `bindToCurrentThread: false`; it can carry a concurrency key with `on_busy`,
  `settle: "on_result"`, a runner, a model and a workspace (`root`, or `worktree` with an
  optional base), which it passes on to `threads.launch`, §15), or `notify` (only a
  `schedule.fired` event with the text and who set it; Thread Voice speaks it as that
  persona). The default is `post` into the thread that made it. A reminder is `notify`.
- **Checks**: a `launch` can carry `check`, an argument list Loom runs before each run, so a
  schedule pays for a model turn only when there is work. Only a person adds one (§11). It runs
  in the project's root as it was when the schedule was added, with the agent environment's
  allowlist plus `LOOM_SOCKET` and no `LOOM_THREAD`, stdin `/dev/null`, stderr dropped, a 60 s
  timeout and at most 64 KiB of stdout; the timeout and the cap kill its process group. Exit 0
  launches, with the `text` of a JSON object it printed as the first message, or else the
  schedule's text; any exit above 0 is a `skipped_check` run; anything else fails the run. The
  overlap rule and an event trigger's skips come first. An event trigger counts every run of a
  schedule with a check toward `rate_max`, also a `skipped_check` or failed one (§15). Checks run
  one at a time. The process runner is `loom-service`'s, behind the scheduler host's `run_check`.
- **The loop.** A generic tick (T3's `Scheduler.ts`) that sources register on; the schedules
  source keeps a heap by next run and wakes at the first one due, but at least every 30 s, so
  a clock jump (WSL after sleep, a laptop lid) is noticed. The schedules are rows in a
  `schedules` table, and each run is a row in `schedule_runs` with its time and outcome.
- **Missed runs**, as T3's `Schedule.ts`, except for reminders: a missed `at` runs once on start
  however late, and says it is late; a missed `interval` runs once; a `fixed_time` run more
  than 10 minutes late is skipped and logged. Never a burst of catch-up runs. A run is late
  when it starts more than 60 s after it was due: a late `post` or `launch` begins with
  `This run is late: it was due at <due>.`, and `schedule.fired` carries `late`.
- **Overlap.** For a clock trigger, a `post` or `launch` run whose previous run's turn is still
  going is skipped and logged, not queued. "Still going" means the thread the schedule's last
  fired run posted into or launched is `queued`, `starting` or `running`, so a turn someone else
  started in a posted thread counts too. Posts use dispatch mode `queue`.

## §8 The API

- **Calls** (`v1`): `threads.launch`, `threads.delegate`, `threads.send`, `threads.steer`
  (a queued message into the running turn, §4 Dispatch modes), `threads.list`,
  `threads.get`, `threads.stop`, `threads.settle`, `threads.update` (a thread's audience, §15),
  `threads.events` (a stream from a given event id, so a client that reconnects misses nothing),
  `requests.respond`, `signals.emit` (§15), `schedules.add`, `schedules.list`, `schedules.pause`,
  `schedules.remove`, `projects.*`, `t3_threads.*` (list, search, read, send to and interrupt any
  T3 thread, §6.1). Each call and event is documented, with examples, in `docs/api.md`.
- **Transport.** `loom serve` listens on `$XDG_RUNTIME_DIR/loom/api.sock` (user-only, mode
  0600), JSON lines. A local client needs no token and nothing listens on a port. A remote
  client waits for a relay and is not covered.
- **Requests.** A permission prompt is a `request.opened` event, answered with
  `requests.respond`; the first answer wins and the rest see `request.closed`. By default
  (`requests: "any"`) any caller may answer. A launch can say `requests: "caller"`, so only the
  launcher of the thread's top-level thread answers: that Loom thread, or, for a launch from
  outside Loom, the user's outside clients, which Loom does not tell apart (the factory and
  Thread Voice both count as the user); a schedule's launch has no launcher, so nobody does. A
  delegating agent never answers its child's requests under `caller`, and a thread never
  answers its own, under either. These rules guard against an agent's own calls; they are not a
  sandbox (`docs/api.md`, Who may answer a request). With no answer in
  `request_timeout` (default 600 s), Loom denies, since the agent would otherwise wait forever
  (§73.13 row 5); a request still open when its turn ends is closed as denied. Telling one
  outside client from another (so the factory alone answers its workers) is later work, and can
  be added to `v1`.
- **`loom-client`**: a stdlib-only Python API for every call, and the `loom` CLI with one
  command per call and `--json` output; `loom threads events --follow` prints the stream as
  JSON lines, so a client in any language can use Loom by running the CLI.
- **Stability.** A `v1` call or event field is only ever added to, never changed or removed. A
  breaking change is `v2`, served next to `v1`.

## §9 Tools for agents: `loom-mcp`

Starting a session is one tool call for any agent. `loom-mcp` is a stdio MCP server that
`loom install` registers with Claude Code (user scope) and Codex (`codex mcp add`, with
`env_vars = ["LOOM_THREAD", "LOOM_SOCKET", "XDG_RUNTIME_DIR"]`, §73.13 row 13, because Codex
passes an MCP server only its table's `env` and `env_vars`, §73.13 item 9). It knows its thread
from `LOOM_THREAD` when that is set and not empty, else from `CLAUDE_CODE_SESSION_ID` when
`threads.get` finds that id. An agent Loom didn't start (a terminal, T3) still gets the tools
and is recorded as an outside thread: v1 has no call that registers it, so each `launch_thread`
records it in the new thread's `origin`, `outside:<CLAUDE_CODE_SESSION_ID>` or else `outside` (a
Loom thread's is `thread:<id>`). An outside thread has no tasks, so it can't `delegate` or use
`task_status` and `task_cancel`.

| Tool | Does | Like T3's |
|---|---|---|
| `launch_thread {title, message, project_id?, workspace?, runner?, model?, audience?, concurrency_key?, on_busy?, settle?}` | a new top-level thread | `t3_thread_launch` |
| `delegate {task, workspace?, runner?, model?, concurrency_key?, on_busy?}` → `task_id` | a child thread; its last `result` is posted back to the parent | `delegate_task` |
| `task_status {task_id}`, `task_cancel {task_id}` | read or stop a child | same |
| `thread_send {thread_id, message, mode?}` | a message into a thread | `t3_thread_send` |
| `threads {project_id?}` | threads and their states | `t3_thread_list` |
| `emit {topic, payload, project_id?, key?, cause?}` | a signal (§15) | none |
| `schedule {trigger, text, action?, thread_id?, project_id?, title?, concurrency_key?, on_busy?, settle?, runner?, model?, workspace?}`, `schedules {}`, `unschedule {id}` | §7: a clock or an event trigger (§7, §15); `concurrency_key`, `on_busy`, `settle`, `runner`, `model` and `workspace` go with a launch | `schedule_task` and friends |
| `t3_thread_list {project_id?, statuses?, title_contains?, limit?, cursor?}` | the threads of a project in the T3 app, by default the caller's thread's project (`t3_threads.list`, §6.1) | `t3_thread_list` |
| `t3_thread_search {query, project_id?, limit?}` | T3 threads that hold a text, in every T3 project by default | `t3_thread_search` |
| `t3_thread_read {thread_id, view?, after_position?, limit?, item_id?, text_offset?}` | a T3 thread's messages or activity | `t3_thread_read` |
| `t3_thread_send {thread_id, message, mode?}` | a message into a T3 thread; refused into one with a wider mode (§11) | `t3_thread_send` |
| `t3_thread_interrupt {thread_id, reason?}` | interrupt a T3 thread's running turn | `t3_thread_interrupt` |

- No depth or count limits: a task can delegate, and a thread can have any number of tasks.
  Every thread records where it came from, and Stop reaches all the way down (§4).
- The tools act in registered projects only, the T3 tools' `project_id` too; a T3 `thread_id`
  may name any thread in the T3 app.
- No tool adds a project, changes a project's mode or takes a permission mode, and no tool adds a
  schedule with a check (§11); the T3 tools reach no T3 launch, archive or project tool. A thread
  a tool starts gets its project's mode (§11).

## §10 Clients

- **Thread Voice** keeps everything about people: voice, calls, asks, push, its pages,
  personas and household members. Everything about agents goes through `loom-client`: it
  launches its threads with `audience: "person"`, sends through the API and follows
  `threads.events` with `audience: "person"` (§15) for reply progress, the agent log and settled
  state; it answers `request.opened` by voice and speaks `schedule.fired`.
  Agents keep `thread-voice-mcp` for `speak` and `ask`, beside `loom-mcp`. Its pages can show a
  threads board and a schedules list from the same events. That work is Thread Voice's, once
  Loom's `v1` API exists.
- **The factory** launches its workers with `threads.launch` (a `worktree` workspace, a runner,
  a model, a prompt, `requests: "caller"`), follows `threads.events` until the `result`, or
  stops them. Slots, sleep and crash recovery come with it. Moving the factory onto Loom is the
  factory's own work.
- **The CLI** (§8) is a client too, so everything works from a terminal.

## §11 Security

- Loom starts a thread only from a client's call or a stored schedule; always in a registered
  project's root or a worktree Loom made for it.
- The socket and every store and secret file are mode 0600, under the user's runtime and data
  dirs. Nothing binds to a network port. `loom serve` refuses a socket directory that is not the
  user's own or that group or others can write, and serves at most 256 connections at once.
- A thread an agent starts, and a schedule it makes, gets the target project's permission mode,
  never the caller's if that is wider (T3's `DispatchModeLimit.ts`). So an agent can't start a
  `full-access` thread from an `approval-required` one.
- Only a client answers a request, never the thread that asked; Loom never allows anything on
  its own, and denies on timeout.
- Agent-written text in events is data: clients show it as text, capped at 2,000 characters per
  entry.
- An event trigger's filled text (§15) is capped: each event value filled into it at 2,000
  characters, and all of one text's filled values together at 8,000, so one event adds at most
  8,000 characters to a run's text. The schedule's own text is never cut.
- A runner's error texts and turn failure reasons never hold the environment or the agent token.
  `loom-runner-claude` sends `claude`'s stderr to `/dev/null`, builds a start error from the
  binary and the OS error only, replaces the token with `[redacted]`, and cuts each such text to
  500 characters.
- `interval` is at least 60 s, so a mistake can't start a thread every second.
- A schedule's check (§7) runs only from a schedule a person added: `schedules.add` refuses one
  from an agent or a caller Loom can't tell. It runs as an argument list, never a shell string,
  in the project's root fixed when the schedule was added (a changed root fails the run), with
  the allowlisted environment, a 60 s timeout and stdout capped at 64 KiB, and its stderr never
  reaches a reason. It runs with no `LOOM_THREAD`, so its calls to Loom count as the person's;
  so a check should run a program agents can't change.
- Pairing with T3 (§6.1) makes Loom a full-access T3 client. Its token is the `t3-client`
  secret, sent only to the loopback origin it was paired with; a thread Loom starts in T3 gets
  its project's mode, never the ceiling, and a resume refuses a T3 thread whose `runtimeMode`
  is now wider than the thread's mode, as someone may have widened it in T3's app; and the
  user can revoke it with `loom t3 unpair` or in T3 Settings → Connections.
- The `t3_threads.*` calls (§6.1) give agents a path to that full-access pairing. Without a
  guard, any Loom agent could message a T3 thread wider than its own mode, which T3's own
  `t3_thread_send` refuses. So `t3_threads.send` from an agent's thread is `forbidden` when the
  T3 thread's `runtimeMode` is wider than the thread's `permission_mode`, and when Loom can't
  tell either: an unknown or unchecked caller, a schedule, or a `runtimeMode` that is none of
  the four. A person's calls, the reads and `interrupt` are not checked, as in T3, since they
  widen nothing. As in `docs/api.md`, it guards an agent's own calls and is not a sandbox
  (`LOOM_THREAD` is what the process says).
- An agent acts as its own thread: a `threads.delegate` from an agent's thread must name that
  thread as `parent_id`, and a `threads.launch` from one may give only `thread:<its id>` as
  `origin`; anything else is `invalid`. A person's, a schedule's and an unchecked caller's calls
  are not checked. As in `docs/api.md`, it guards an agent's own calls and is not a sandbox
  (`LOOM_THREAD` is what the process says).
- Webhooks (later) get T3's checks: a per-schedule random secret compared in constant time,
  optional HMAC-SHA256 signatures, a rate limit and a cap on queued deliveries.

## §12 What T3's source teaches

Read 2026-10-23, commit `9a391eb3`.

**Copied:** a contracts package everything depends on; a host interface so plug-ins never import
the app; capabilities instead of names; one service layer for every transport; idempotent
command ids; one transaction per change; one effect lane per thread; dispatch modes; stop as
intent; delegated results ahead of the queue; a generic scheduler tick; replay tests per
provider.

**Avoided:**

- **Full event sourcing.** T3 rebuilds state from an event log that must stay decodable forever,
  which piles up compatibility code. Here state tables are the truth and events are a pruned log.
- **God files.** T3's `Orchestrator.ts` is 12.4k lines and its Claude adapter 10.6k; here no
  module goes over about 1,500 lines.
- **Drivers inside the app.** T3's Claude and Codex drivers still live in its server; here every
  runner is its own package from the start.
- **Leaky helpers.** A helper two packages need goes into the lower package they share, never a
  sideways import.
- **Race code.** Much of T3's size is recovery from races between its many workers. One lane per
  thread on one asyncio loop keeps most of those races from existing.

## §13 Build order

Each row is one issue (`LM-<n>`) in the factory's tracker.

| # | What | After |
|---|---|---|
| 1 | The uv workspace, `loom-contracts` and the packaging test for §3's rules | – |
| 2 | `loom-core`: store, states, command ids, lanes, events, projects, workspaces (§4, §5), with a fake runner | 1 |
| 3 | `loom-runner-claude` with replay tests from §73.13 (§6) | 1 |
| 4 | `loom-service` and `loom-client`: `loom serve`, the socket, the CLI, `docs/api.md` (§8). After this, Loom runs Claude threads from a terminal | 2, 3 |
| 5 | Slots, sleep, crashes and restart (§4) | 4 |
| 6 | `loom-scheduler` (§7) | 4 |
| 7 | `loom-mcp` and `loom install` (§9) | 4, 6 |
| 8 | `loom-runner-codex` (§6) | 4 |
| 9 | Requests: permission prompts, `requests.respond`, timeouts (§8) | 4 |
| 10 | `loom-runner-t3` (§6) | 4 |
| LM-39 | Signals, event triggers and cause chains (§15) | 6 |
| LM-40 | Concurrency keys and settle on result (§15) | 5 |
| LM-41 | Threads carry an audience, person or agent (§15) | 4 |

From LM-39 on, a row's number is its issue key.

Thread Voice becoming a client is Thread Voice's issue, after 4, 6 and 9.

## §14 Defaults taken (change any of them)

1. Own repo, local only, never pushed until the user says so.
2. No limit on threads or tasks; only memory decides how many processes are live at once.
3. Missed runs: reminders and intervals once, wall-clock runs skipped after 10 minutes.
4. Tools and trigger shapes copy T3's, so skills and habits carry over.
5. The API is JSON lines on a Unix socket, with a CLI and a Python client.
6. State tables are the truth; events are a 30-day log.
7. "Loom" and the `loom-*` names are working names, cheap to change before issue 1.

## §15 Event-driven agents

Proposed 2026-10-24. The user wants to step in as rarely as possible: every agent thread gets one
clear goal, does it and is gone, and events start threads, not clocks. A factory manager agent
and one project manager per project are how the software factory uses this. Those roles are the
factory's prompts and rules, not Loom's; Loom gives only the parts below.

- **Signals.** `signals.emit {topic, project_id?, key?, payload, cause?}` puts an outside event
  into Loom as a `signal` event, so the factory can say "run done" or "PR opened". A signal is an
  event with no thread; one an agent thread emits records that thread as its `by`. The command id
  rule (§4) holds, so a retry emits once. Agents get it as the `loom-mcp` tool `emit`.
- **Event triggers.** A schedule trigger `{"type":"event","topic":"factory.run.status",
  "project_id":"my-app","match":{"to":"done"}}` fires its action (§7) for each matching
  `signal`, `thread.settled`, `thread.failed`, `request.opened` or `schedule.fired`. A prompt
  can use `{{payload.<field>}}` and `{{event.id}}`. Clock triggers stay for what really is about
  time, such as one daily check that no event was missed. `hops_max` and `rate_max` (below) are
  optional trigger fields that may only lower the defaults, so an agent's schedule can't loosen
  them. Each matching event runs: the overlap rule (§7) is for clock triggers, and an event run is
  never late.
- **Cause chains.** Every launch, send and signal records `cause` (the event behind it) and
  `hops` (its cause's hops + 1). A trigger skips an event at `hops_max` (default 8) and an event
  from a thread it launched itself, or its own `schedule.fired`, and fires at most `rate_max`
  times an hour (default 30), so agents that start agents can't loop. For a schedule with a check,
  its `skipped_check` and failed runs count toward `rate_max` too, so signals can't run a person's
  check without limit. Each skip is a `trigger.skipped` event, and the first rate skip in an hour
  also sends one `notify`. The rules:
  - An event's hops are its `data.hops` when that is an integer (a `signal`, a `schedule.fired`
    of an event run), else its thread's hops at the time they are read, else 0.
  - A call with `cause: E` gets `hops(E) + 1`; from an agent thread, at least that thread's hops,
    so an agent can't lower its count by naming an old event.
  - An agent's call without `cause` records its thread's `cause` and `hops`; a person's, an
    unchecked caller's or a clock's has none and 0.
  - A schedule's call ignores the thread that made the schedule.
  - A delegated child gets its parent's `cause` and `hops`, or the calling thread's when those are
    more.
  - A send stores them on its message, and one with more hops than its thread raises the
    thread's `cause` and `hops` to its own; a coalescing launch that joins a waiting thread does
    the same to it.
- **Concurrency keys.** A launch with `concurrency_key` (such as `pm:my-app`) waits while
  another thread holds the key (`on_busy: "queue"`), or joins the one waiting launch for it
  (`"coalesce"`), so one project manager works on a project at a time and a burst of events
  becomes one thread. A thread holds its key until it settles, fails or is stopped, so a
  stopped or failed thread does not hold it; then the next waiting launch starts, oldest first.
  `coalesce` joins only a waiting launch of the same project and parent. A joining launch's
  `title`, `workspace`, `runner`, `model`, `requests`, `origin`, `audience` and `settle` are
  checked but not used: the waiting thread keeps its own.
- **One goal, then settled.** A launch or a delegate with `settle: "on_result"` settles on its
  first `completed` or `failed` result instead of going idle; a delegated child's result is
  still posted to its parent. A `stopped` result, or any result while a stop is in progress,
  does not settle it: the thread goes idle, and the `completed` or `failed` result of a later
  message settles it. Its `thread.settled` event carries the result, so the next step can
  trigger on it.
- **Audience.** A thread is `person` (a person talks with it) or `agent` (the default). Thread
  Voice lists only `person` threads; the CLI sees all. An agent thread that needs a person asks
  through `thread-voice-mcp` as now, or is changed to `person` with `threads.update`. An event
  with no thread reaches a `person` follower of `threads.events` only when it is a
  `schedule.fired`, so a `person` follower gets no `signal` or `trigger.skipped`; an `agent`
  follower gets every event with no thread.
- **Missed events.** Events are stored (§4), and the scheduler keeps a cursor per schedule, in
  the `schedules` table, so after a restart each matching event since the cursor fires once. The
  cursor starts at the newest event when the schedule is added.
