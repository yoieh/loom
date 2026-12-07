# Loom API, `v1`

This page is for anyone who writes a Loom client: Thread Voice, the factory, `loom-mcp`, or a
script in any language. It documents the socket protocol `loom serve` speaks, every `v1` call and
event, `loom serve` itself, the `loom` CLI and the Python API. The design behind it is
`docs/design.md` §8; this page says what the code does today.

Served now: all twenty-five `v1` calls, the `threads.*`, `projects.*`, `schedules.*` and
`t3_threads.*` ones, `requests.respond` and `signals.emit`.

## Start here

Start a server, then send it one JSON line and read one JSON line back:

```sh
uv sync --all-packages
uv run loom serve
```

In another terminal:

```sh
printf '%s\n' '{"call": "projects.list"}' | socat - UNIX-CONNECT:$XDG_RUNTIME_DIR/loom/api.sock
```

```json
{"ok":true,"result":[]}
```

The same from the CLI is `uv run loom projects list`, and from Python
`loom_client.Client().projects_list()`.

In the examples below, the first JSON line is the request and the next one the answer, as they
pass on the socket. Thread, schedule and request ids such as `"3f2a…"` and the paths are
shortened; everything else comes from a real run. The command ids `c1`, `c2`, … give the order
the changes ran in; each read shows the state at its point in that run, and `projects.remove`
succeeded once both threads were settled. The `schedules.*` examples, those of `threads.update`
and the `audience` filters, those of concurrency keys and `thread.settled`, those of
permission requests, those of signals and cause chains, and those of event triggers, come from
later runs of their own. The `threads.steer` examples were written from its tests. The
`t3_threads.*` and T3 tool examples come from runs against a server that was not paired with T3
or could not reach it; the successful T3 answers and the wider-mode refusal were written from
their tests, whose T3 answers were recorded from T3 0.1.2.

## Transport

### The socket

- `loom serve` listens on `$XDG_RUNTIME_DIR/loom/api.sock`, or on the path its `--socket`
  option gives. The server never reads `LOOM_SOCKET`.
- A client finds the socket in `LOOM_SOCKET` when it is set and not empty, else at
  `$XDG_RUNTIME_DIR/loom/api.sock`. Every agent Loom starts has `LOOM_SOCKET` set.
- The socket file has mode 0600. Loom makes a missing socket directory with mode 0700.
  `loom serve` refuses to start (exit 2) when the socket's directory is not a directory, is not
  the user's own, or group or others can write it, so a socket directly in `/tmp` is refused. The
  messages are `cannot check <dir>: <reason>`, `<dir> is not a directory`, `the socket directory
  <dir> is not owned by you` and `the socket directory <dir> can be written by group or others`.
- A local client needs no token. Nothing listens on a network port.
- Only processes of the user who runs Loom may talk to it (see [Callers](#callers)).

### Framing

UTF-8 JSON, one object per line, each line ending in `\n`. A connection carries any number of
requests. The server answers each with exactly one line, in order, before it reads the next.
Answers are compact and ASCII-only (other characters come as `\uXXXX` escapes), so parse them as
JSON instead of comparing bytes.

### Request

```json
{"v": "v1", "call": "projects.list", "params": {}}
```

- `v`: the API version. Leaving it out means `"v1"`.
- `call`: the call name, such as `"threads.launch"`.
- `params`: the call's parameters. Leaving it out means `{}`. The server ignores keys it does not
  know.

### Answer

```json
{"ok":true,"result":[]}
```

```json
{"ok":false,"error":{"code":"not_found","message":"no thread with id 'nope'"}}
```

`ok` is `true` with a `result`, or `false` with an `error` that has a `code` and a `message`.
Let your client act on `code`; `message` is for people and may change.

### Versions

`v1` is only ever added to: a new call, a new optional parameter or a new field in a result or
event. No `v1` field is changed or removed (§8 Stability). So ignore fields you don't know. A
breaking change will be `v2`, served next to `v1`.

### Error codes

| Code | When |
|---|---|
| `invalid` | The request is malformed, a parameter is missing or wrong, the call is unknown or not served, or the line is over the cap. |
| `not_found` | The thread, project, schedule or request the request names does not exist, or, for a `t3_threads.*` call, the T3 thread or the T3 project. |
| `conflict` | The request clashes with the current state: the thread has ended or is being stopped, the request is closed, the project still has a live thread, the path is already a project's root, or the command id was used for another call. |
| `forbidden` | The caller may not make this call (see [Callers](#callers)), or the T3 send guard refuses it (see [Agents may not send to a wider T3 thread](#agents-may-not-send-to-a-wider-t3-thread)). |
| `failed` | Something broke inside Loom. The message is `internal error`; the traceback goes only to the server's stderr. For a `t3_threads.*` call it also means T3 could not be reached or refused the call, and the message is the one-line `t3: ...` reason instead (see [T3 threads](#t3-threads)). Before any request is read, a connection over the cap gets `failed` with the message `too many connections` (see [Connection cap](#connection-cap)). |

### Bad requests

A bad request gets an `invalid` answer and the connection stays open, so the next line is read
as usual. The server checks in this order, and the messages are:

| Problem | Message |
|---|---|
| The line is not UTF-8 | `request is not UTF-8` |
| The line is not JSON (nesting too deep included) | `request is not JSON` |
| The JSON value is not an object | `request must be an object` |
| `v` is null, not a string or not `"v1"` | `v must be "v1"` |
| `call` is missing, null or not a string | `call must be a string` |
| `call` is not a `v1` call | `unknown call: <call>` |
| `call` is a `v1` call that is not served yet | `<call> is not served yet` |
| `params` is null or not an object | `params must be an object` |

```json
{"v": "v2", "call": "projects.list"}
{"ok":false,"error":{"code":"invalid","message":"v must be \"v1\""}}
```

```json
{"call": "threads.lanch", "params": {}}
{"ok":false,"error":{"code":"invalid","message":"unknown call: threads.lanch"}}
```

`loom serve` serves every `v1` call, so it gives `<call> is not served yet` only for a call that
is added to `v1` before it is served.

### Line cap

A request line may hold at most 1,048,576 bytes before its `\n`. A line of exactly 1,048,576
bytes is read and answered. Once 1,048,577 bytes have arrived without a `\n`, the server answers
this line and closes the connection without reading further:

```json
{"ok":false,"error":{"code":"invalid","message":"request line is over 1048576 bytes"}}
```

### Connection cap

The server holds at most 256 connections at once, follow streams included. A connection over
that gets one line and is closed without its request being read, so the client sees this line as
the answer to its first request:

```json
{"ok":false,"error":{"code":"failed","message":"too many connections"}}
```

A refused client can try again once another connection closes.

### Command ids and safe retries

Every call that changes something takes an `id`: a string of 1 to 200 characters that you make
up, for example a uuid4. It is required; without it the answer is `invalid`, `id must be a
string of 1 to 200 characters`. The CLI and the Python API make one for you.

- Sending the same call again with the same `id` changes nothing and returns the first answer
  word for word, even if the thread has moved on since (§4 Command ids). So when a connection
  drops before the answer arrives, send the request again with the same `id`. The Python API and
  the CLI give that id back: `LoomConnectionError.command_id` (see [Errors](#errors)) and the
  CLI's `retry with --id <id>`.
- Using an `id` again for a different call is a `conflict`, `id was already used for <call>`.
- The calls that take an `id` are `threads.launch`, `threads.delegate`, `threads.send`,
  `threads.steer`, `threads.stop`, `threads.settle`, `threads.update`, `projects.add`,
  `projects.set_mode`, `projects.remove`, `requests.respond`, `signals.emit`, `schedules.add`,
  `schedules.pause`, `schedules.remove`, `t3_threads.send` and `t3_threads.interrupt`.
- `t3_threads.send` and `t3_threads.interrupt` are retried by T3, not by Loom. Loom stores no
  receipt for them. It makes T3's `clientRequestId` from the call, the `thread_id` and the `id`,
  so the same `id` for the same thread becomes the same `clientRequestId`. T3 then enters the
  message or the interrupt once, and answers the retry with the same `runId` (and, for a send,
  the same `messageId`). The answer is T3's answer to the retry, not a stored first answer. An
  `id` used before for another call is not refused, and these two calls make no other call refuse
  theirs.
- Loom's scheduler uses ids of the form `schedule:<schedule id>:<due>` for the calls its clock
  runs make, and `schedule:<schedule id>:event:<event id>` for an event trigger's (see [How
  schedules run](#how-schedules-run)). Ids that begin with `schedule:` are reserved: a client's
  call with one answers `invalid`,
  `ids that begin with schedule: are reserved for Loom's scheduler`, and changes nothing.

```json
{"v": "v1", "call": "threads.stop", "params": {"id": "c3", "thread_id": "3f2a…"}}
{"ok":false,"error":{"code":"conflict","message":"id was already used for threads.launch"}}
```

## Callers

### Only the same user

When a client connects, the server reads the peer's process id and user id from the socket
(`SO_PEERCRED`), and where the kernel has `SO_PEERPIDFD` it takes a pidfd of the peer as well.
A peer that runs as another user gets one `forbidden` line, `the peer runs as another user`, and
the connection is closed. When the server cannot read the peer's credentials at all, it answers
`forbidden`, `cannot tell who the peer is`, and closes the connection the same way. The client
sees either one as the answer to its first request.

### Agents may not change a project's mode

`projects.set_mode` answers `forbidden` when the request comes from a thread Loom started, from
a schedule (see [Calls a schedule makes](#calls-a-schedule-makes)), or when the server cannot
tell who sent it:

```json
{"v": "v1", "call": "projects.set_mode", "params": {"id": "c14", "project_id": "demo-repo", "permission_mode": "full-access"}}
{"ok":false,"error":{"code":"forbidden","message":"agent threads may not change a project's mode"}}
```

**Why.** A thread runs with its project's permission mode (§11). If an agent could change that
mode, it could widen its own project to `full-access` and then launch a thread with it (§9, §11).
The other calls stay open to agents, `projects.add` too: the user asked on 2026-11-01 that their
voice assistant may add projects itself, with any mode. A thread an agent launches or delegates
gets the project's mode, never a wider one.

**How the server tells.** Every agent Loom starts has `LOOM_THREAD=<thread id>` in its
environment, and so does every process the agent starts unless it unsets it. The server takes
the peer's process id and walks up its parent chain in `/proc`, at most 64 processes.

- When the server itself is on that chain, the peer runs under Loom. Each process between the
  peer and the server is checked, so a child that unset `LOOM_THREAD` is still caught by its
  parent.
- When the server is not on the chain, only the peer itself is checked.
- A process counts as an agent when its starting environment (`/proc/<pid>/environ`) holds a
  non-empty `LOOM_THREAD`. A `loom` CLI run with `LOOM_THREAD` set counts too.
- When the peer's `/proc` entries can't be read, the server can't tell, and refuses these two
  calls.
- Where the kernel has `SO_PEERPIDFD` (Linux 6.5 and later), the server takes a pidfd of the
  peer when it connects, and once it has read `/proc` it checks through the pidfd that the peer
  still runs. When the peer has exited, its process id may already name another process, so the
  server can't tell, as above. The processes above the peer on the chain are not checked this
  way. Without `SO_PEERPIDFD` the server reads `/proc` by the process id alone.

**Limits.** This guards against an agent's own requests. It is not a sandbox.

- A process running as the same user can get round it: for example one that leaves Loom's process
  tree and unsets `LOOM_THREAD`, or one that writes Loom's store directly.
- Agents Loom did not start, such as Claude Code in a terminal, are not seen as agents, and
  neither is the agent of a T3 thread, which T3 runs (see [T3 threads](#t3-threads)). They
  count as the user.
- `projects.remove` is not refused: it only removes the project's entry, and Loom refuses it
  while the project has a live thread.

### Agents may not send to a wider T3 thread

[`t3_threads.send`](#t3_threadssend) checks who sends, told apart as above, before it sends
anything to T3:

- A person's send, from a process the server counts as the user, is not checked.
- An agent's send is checked. Loom reads its thread's `permission_mode` and the T3 thread's
  `runtimeMode` (one `t3_thread_read` with `view: "activity"` and `limit: 1`), and ranks both as
  under [Permission modes](#permission-modes). When the T3 thread's mode is wider, the answer is
  `forbidden`, `a thread may not send to a T3 thread whose permission mode is wider than its
  own`. The same or a narrower mode sends.
- When Loom can't tell either mode, the answer is `forbidden`,
  `cannot tell the permission mode of this thread or the T3 thread`: the caller's `LOOM_THREAD`
  names no Loom thread, the server cannot check the caller (its `/proc` entries can't be read),
  the call comes from a schedule, or T3's `runtimeMode` is missing or none of the four modes.
  In the first three cases Loom makes no call to T3.

The reads (`t3_threads.list`, `.search` and `.read`) and `t3_threads.interrupt` are not
guarded, as T3 does not guard them, since they widen nothing.

An agent thread with `approval-required` sends to a T3 thread with `full-access`:

```json
{"v": "v1", "call": "t3_threads.send", "params": {"id": "c2", "thread_id": "mcp:0c1e…", "message": "hi"}}
{"ok":false,"error":{"code":"forbidden","message":"a thread may not send to a T3 thread whose permission mode is wider than its own"}}
```

A process with `LOOM_THREAD=not-a-thread` sends:

```json
{"v": "v1", "call": "t3_threads.send", "params": {"id": "c3", "thread_id": "mcp:x", "message": "hi"}}
{"ok":false,"error":{"code":"forbidden","message":"cannot tell the permission mode of this thread or the T3 thread"}}
```

**Why.** Loom pairs with T3 with full access (see [`loom t3`](#loom-t3)). T3's own
`t3_thread_send` refuses a caller whose mode is narrower than the thread it sends to. Without this
guard, Loom's pairing would lift that limit for every Loom agent: an `approval-required` agent
could have a `full-access` T3 thread do what it may not do itself.

**Limits.** As for projects and requests, this guards against an agent's own calls. It is not a
sandbox.

- `LOOM_THREAD` is what the process says. An agent that names another thread's id is checked
  with that thread's mode, and a process that leaves Loom's process tree and unsets
  `LOOM_THREAD` counts as the user and is not checked.
- The agent of a T3 thread runs under T3, not Loom, so it counts as the user here too.
- The T3 thread's mode is read just before the send, in a second call to T3. A mode changed in
  T3 between the two is not seen.

### Agents act as their own thread

An agent's [`threads.delegate`](#threadsdelegate) and [`threads.launch`](#threadslaunch) are
checked against the caller's own thread, told apart as under
[Agents may not change a project's mode](#agents-may-not-change-a-projects-mode):

- An agent's `threads.delegate` must name the caller's thread as `parent_id`. Any other thread
  answers `invalid`, `parent_id must be the calling thread <id>`, and starts nothing.
- An agent's `threads.launch` that gives `origin` must give `thread:<the caller's thread id>`.
  Any other `origin` answers `invalid`, `origin must be thread:<id>, the calling thread`, and
  starts nothing. A launch without `origin` is not refused, and its `origin` stays null.
- A person's calls, a schedule's and those of a caller the server can't check are not checked.

A refused call stores no answer for its command id, so a retry is refused the same way. So an
agent that talks to the socket directly keeps the boundary that `loom-mcp` gives it (see
[Who it serves](#who-it-serves)): its tasks are its own thread's children, and the threads it
launches name it as their origin.

**Limits.** As for projects and T3 threads, this guards against an agent's own calls. It is
not a sandbox: `LOOM_THREAD` is what the process says, so an agent that names another thread's
id acts as that thread, and a process that leaves Loom's process tree and unsets `LOOM_THREAD`
counts as the user and is not checked.

### Calls a schedule makes

A schedule's maker is the caller of `schedules.add`, told apart as above: an agent thread, whose
id becomes the schedule's `by`, or a person (`by` null). When the schedule runs, the scheduler
makes its calls (`threads.send` or `threads.launch`, and the `threads.get` that checks for
[overlap](#how-schedules-run)) through the same service layer as a client's. Each call carries
the schedule's maker and the schedule's id:

- A schedule an agent made runs as that agent, so it can do no more than the agent could.
- A call that carries a schedule id never counts as a person, even for a schedule a person made.
  So `projects.add` and `projects.set_mode` refuse it (§11), and a schedule can't widen a
  project's mode.
- The checks `schedules.add` makes on its `thread_id` and `project_id` run as the caller itself.
- An [event trigger](#how-schedules-run) also reads events with `threads.events` and looks up
  their threads with `threads.get`. These reads carry neither the maker nor the schedule id, and
  answer the same to any caller.
- A launch's [check](#how-schedules-run) is a program, not a call. It runs with no
  `LOOM_THREAD`, so a call it makes counts as the person's, and only a person can add one.

Any caller may list, pause or remove any schedule.

### Who may answer a request

An agent's permission prompt is a [`request.opened`](#requestopened) event, and a client answers
it with [`requests.respond`](#requestsrespond) (§8 Requests). Who may answer depends on the
thread's `requests`, which [`threads.launch`](#threadslaunch) sets and
[`threads.delegate`](#threadsdelegate) passes on to the child. The server knows each caller, told
apart as above, as one of these:

| Caller | Known as |
|---|---|
| A process Loom counts as an agent | Its Loom thread, by the thread's id. |
| Any other process of the user that the server can check | The user. A person at the CLI, a script, the factory, Thread Voice and a T3 thread all count as the user, and Loom does not tell them apart. |
| A call a schedule makes, or a peer whose `/proc` entries can't be read | Nobody. |

`threads.launch` stores who called it on the new thread as the thread's launcher. A delegated
child, at any depth, keeps its top-level thread's launcher; no call result shows it.

- `requests: "any"` (the default): any caller may answer, other Loom threads included, except
  the thread that asked.
- `requests: "caller"`: only the launcher may answer. A thread that Loom thread `A` launched, and
  every thread delegated under it, takes answers only from `A`. A thread that the user launched
  takes answers from any of the user's outside processes. Every other caller gets `forbidden`,
  `only the caller that launched this thread may answer its requests`. So a delegating thread
  never answers its child's requests: the child's launcher is its top-level thread's, never its
  parent.
- A launcher of nobody matches no caller, not even another nobody. A `caller` thread that a
  schedule or an unchecked caller launched, or one launched before Loom stored launchers, takes
  no answer, and each of its requests is denied when `request_timeout` runs out.
- A thread never answers its own requests, whatever its `requests`: it gets `forbidden`,
  `a thread may not answer its own requests`.

A process with `LOOM_THREAD` set to another thread's id answers a `caller` thread that the user
launched:

```json
{"v": "v1", "call": "requests.respond", "params": {"id": "c4", "request_id": "7ac9…", "decision": "allow"}}
{"ok":false,"error":{"code":"forbidden","message":"only the caller that launched this thread may answer its requests"}}
```

The thread `2cc7…`, launched with the default `requests`, answers its own request:

```json
{"v": "v1", "call": "requests.respond", "params": {"id": "d2", "request_id": "ea4e…", "decision": "allow"}}
{"ok":false,"error":{"code":"forbidden","message":"a thread may not answer its own requests"}}
```

**Limits.** As for projects, this guards against an agent's own calls. It is not a sandbox.

- `LOOM_THREAD` is whatever the calling process says. An agent that runs a command such as
  `LOOM_THREAD=<another thread id> loom ...` is taken for that thread. So under `caller` an agent
  that knows the launching thread's id (`threads.list` shows it) can answer as that thread, and
  under `any` an agent can answer its own requests this way. To answer for a thread the user
  launched, an agent must leave Loom's process tree and unset `LOOM_THREAD`, as above.
- A process of the same user that leaves Loom's process tree and unsets `LOOM_THREAD` counts as
  the user.
- Under `any`, a thread can still have another thread answer for it, such as a child it
  delegates or a thread it launches.

### Cause chains

Every launch, delegate, send and signal records `cause`, the id of the event behind it, and
`hops`, how many steps led to it (§15 Cause chains). A thread shows its own in `threads.get`; a
send keeps them on its message; a [`signal`](#signal) event holds them in its `data`. The
scheduler's event triggers (§15) read them to stop agents that start agents from looping.

`threads.launch`, `threads.send` and `signals.emit` take an optional `cause`: an event id, an
integer of 1 or more, that names an event Loom still stores. Its hops, `hops(E)`, are:

- the event's `data.hops`, when that is an integer (as on a `signal`);
- else, when the event has a thread, that thread's `hops` now;
- else 0.

The caller's thread is the Loom thread a call comes from (told apart as under
[Agents may not change a project's mode](#agents-may-not-change-a-projects-mode)), when that
thread exists. A call a schedule makes has none, whoever made the schedule (see
[Calls a schedule makes](#calls-a-schedule-makes)). A call records:

| `cause` given | Caller's thread `T` | Recorded `cause` | Recorded `hops` |
|---|---|---|---|
| `E` | none | `E` | `hops(E) + 1` |
| `E` | `T` | `E` | `hops(E) + 1`, or `T`'s `hops` when that is more |
| none | `T` | `T`'s `cause` | `T`'s `hops` |
| none | none (a person, an unchecked caller, a schedule's clock run) | null | 0 |

- A launch stores them on the new thread.
- A delegated child gets its parent's `cause` and `hops`, or its caller's thread's when those
  hops are more.
- A send stores them on its message. When its `hops` are more than its thread's, the thread's
  `cause` and `hops` become the send's; fewer or equal hops change nothing. A coalescing launch or
  delegate that joins a waiting thread raises that thread's the same way.
- So an agent never lowers its own count: a `cause` that names an old event, a send, a delegate
  or a launch all record at least its thread's hops.
- A thread from before Loom recorded causes has `cause` null and `hops` 0.

A bad `cause` answers `invalid` and changes nothing: null (`cause must not be null`), anything but
an integer of 1 or more, `true` included (`cause must be an event id`), or an id with no stored
event (`cause names no stored event`).

**Limits.** As for requests, the caller's thread is what the calling process says
(`LOOM_THREAD`). An agent that unsets it counts as a person and gets `hops` 0 for calls without a
`cause`. This guards an agent's own calls; it is not a sandbox.

## Results

Most calls answer with a thread, a project or a schedule.

### Thread

| Field | Type | |
|---|---|---|
| `id` | string | The thread id, a uuid. For a Claude thread it is also the agent's session id; a Codex thread's is not (see [Codex threads](#codex-threads)). |
| `title` | string | |
| `runner` | string | `claude`, `codex` or `t3`. |
| `project_id` | string | |
| `workspace_path` | string | Where the agent works. |
| `branch` | string or null | The git branch. For a `root` workspace it is filled in when the thread starts. |
| `model` | string or null | null means the agent's default. |
| `permission_mode` | string | The mode the thread runs with (see [Permission modes](#permission-modes)). |
| `state` | string | `queued`, `starting`, `running`, `idle`, `sleeping`, `settled` or `failed` (§4 States). |
| `waiting` | bool | `true` while a running turn waits for an answer to a request. |
| `reason` | string or null | `stopping` while a stop is in progress, or why the thread failed. |
| `parent_id` | string or null | The thread that delegated this one. |
| `origin` | string or null | Who started it, as `threads.launch` was told. A thread a schedule launched has `schedule:<schedule id>`. |
| `audience` | string | `person` when a person talks with it, else `agent`, the default (§15 Audience). See [`threads.update`](#threadsupdate). |
| `concurrency_key` | string or null | The key it was launched or delegated with, or null (see Concurrency keys under [`threads.launch`](#threadslaunch)). |
| `settle` | string or null | `on_result` when it settles after its first result, or null (see Settle on result under [`threads.launch`](#threadslaunch)). |
| `cause` | int or null | The id of the event behind the thread's work so far, or null (see [Cause chains](#cause-chains)). |
| `hops` | int | How many steps of agents and triggers led to the thread, 0 for a person's or a clock's (see [Cause chains](#cause-chains)). |
| `created_at` | string | ISO 8601, UTC. |

### Project

| Field | Type | |
|---|---|---|
| `id` | string | The slug of the title, at most 40 characters, with `-2`, `-3`, … when taken (§5). |
| `title` | string | |
| `workspace_root` | string | The project's main checkout, an absolute path. |
| `permission_mode` | string or null | null means the server's default. |
| `created_at` | string | ISO 8601, UTC. |

### Schedule

| Field | Type | |
|---|---|---|
| `id` | string | The schedule id, a uuid. |
| `trigger` | object | The trigger as `schedules.add` was given it, with only its own keys (see [Triggers](#how-schedules-run)). |
| `action` | string | `post`, `launch` or `notify`. |
| `text` | string | What it posts, launches with or notifies. |
| `thread_id` | string or null | The thread a `post` goes into, or the thread a `notify` is about. null for a `launch`, and for a `notify` with no thread. |
| `project_id` | string or null | The project a `launch` starts its threads in; for a schedule with a thread, the thread's project. null for a `notify` with neither. |
| `title` | string or null | null means none was given; a `launch` then takes its thread's title from the text. |
| `concurrency_key` | string or null | The key a `launch` passes to `threads.launch` (see Concurrency keys under [`threads.launch`](#threadslaunch)), or null for none. |
| `on_busy` | string or null | `queue` or `coalesce` for a schedule with a key (`queue` when none was given); null when it has no key. |
| `settle` | string or null | `on_result` when each thread it launches settles after its first result, or null. |
| `runner` | string or null | `claude`, `codex` or `t3`, the runner a `launch` passes to `threads.launch`; null when none was given. |
| `model` | string or null | The model a `launch` passes to `threads.launch`; null when none was given. |
| `workspace` | object or null | `{"strategy": "root"}` or `{"strategy": "worktree"}`, with `base` when one was given, the workspace a `launch` passes to `threads.launch`; null when none was given. |
| `check` | array of strings or null | The program and arguments a `launch` runs before each run, or null; see Checks under [How schedules run](#how-schedules-run). `schedules.list` shows it to any caller, so it must not hold a secret. |
| `by` | string or null | The agent thread that made it; null when a person did (see [Calls a schedule makes](#calls-a-schedule-makes)). |
| `paused` | bool | `true` once `schedules.pause` stopped it. |
| `next_run` | string or null | When it is next due, ISO 8601, UTC. null when it is paused, once an `at` has had its one run, and always for an `event` trigger. |
| `created_at` | string | ISO 8601, UTC. |

### Permission modes

`approval-required`, `auto-accept-edits`, `auto` and `full-access`, from narrowest to widest
(§5). A thread gets its project's mode when it is made. A project with no mode uses the
`permission_mode` key of `loom serve`'s config (default `auto`); a default of `full-access` is
used as `auto`, so only a project that names `full-access` gets it. Each time a thread's agent
starts or resumes, it takes the narrower of its own mode and its project's current one. So
narrowing a project narrows its threads the next time they start, while widening it never widens
threads that exist.

### Workspaces

The `workspace` parameter of `threads.launch` and `threads.delegate` is one of (§5):

- `{"strategy": "root"}`: the project's main checkout.
- `{"strategy": "worktree", "branch": "...", "base": "..."}`: a new git worktree at
  `<data_dir>/worktrees/<project id>/<thread id>`, on a new branch. `branch` defaults to
  `loom/<thread id>` and `base` to the project's current branch. The project's root must be the
  top of a git repo.
- `{"strategy": "existing_worktree", "path": "...", "branch": "..."}`: a checkout that already
  exists, either the project's root or a worktree Loom made for this project, on `branch`. Both
  keys are required.

A bad shape answers `invalid`. A problem found while making the worktree, after the answer (the
root is not a git repo, the branch exists already, the base is not a commit), makes the thread
`failed`, with a `thread.failed` event that gives the reason.

## Calls

| Call | Served | Changes something |
|---|---|---|
| [`threads.launch`](#threadslaunch) | yes | yes |
| [`threads.delegate`](#threadsdelegate) | yes | yes |
| [`threads.send`](#threadssend) | yes | yes |
| [`threads.steer`](#threadssteer) | yes | yes |
| [`threads.list`](#threadslist) | yes | no |
| [`threads.get`](#threadsget) | yes | no |
| [`threads.stop`](#threadsstop) | yes | yes |
| [`threads.settle`](#threadssettle) | yes | yes |
| [`threads.update`](#threadsupdate) | yes | yes |
| [`threads.events`](#threadsevents) | yes | no |
| [`projects.add`](#projectsadd) | yes | yes |
| [`projects.set_mode`](#projectsset_mode) | yes | yes |
| [`projects.remove`](#projectsremove) | yes | yes |
| [`projects.list`](#projectslist) | yes | no |
| [`requests.respond`](#requestsrespond) | yes | yes |
| [`signals.emit`](#signalsemit) | yes | yes |
| [`schedules.add`](#schedulesadd) | yes | yes |
| [`schedules.list`](#scheduleslist) | yes | no |
| [`schedules.pause`](#schedulespause) | yes | yes |
| [`schedules.remove`](#schedulesremove) | yes | yes |
| [`t3_threads.list`](#t3_threadslist) | yes | no |
| [`t3_threads.search`](#t3_threadssearch) | yes | no |
| [`t3_threads.read`](#t3_threadsread) | yes | no |
| [`t3_threads.send`](#t3_threadssend) | yes | yes |
| [`t3_threads.interrupt`](#t3_threadsinterrupt) | yes | yes |

Any call can also answer `invalid` for a malformed request and `failed` for an internal error;
the lists below give only the errors particular to each call.

### `threads.launch`

Starts a new top-level thread in a project with a first message.

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. |
| `project_id` | string, required | |
| `title` | string, required | Not empty. |
| `message` | string, required | The first message. Not empty. |
| `workspace` | object | Default `{"strategy": "worktree"}`. See [Workspaces](#workspaces). |
| `runner` | string | Default `"claude"`. `claude`, `codex` and `t3` are served. A `t3` thread needs `loom t3 pair` first (see [T3 threads](#t3-threads)). |
| `model` | string | Not empty. Default: the agent's own. |
| `requests` | string | Who may answer the thread's permission prompts (§8 Requests): `"any"` (default), any caller but the thread itself, or `"caller"`, only the caller that launched it. A delegated child keeps both. See [Who may answer a request](#who-may-answer-a-request). A null answers `invalid`, `requests must not be null`; any other value `requests must be one of caller, any`. |
| `origin` | string | Who started the thread, for clients to show. From an agent's thread, only `thread:<its id>` (see [Agents act as their own thread](#agents-act-as-their-own-thread)). |
| `audience` | string | `"agent"` (default) or `"person"`: who talks with the thread (§15 Audience). |
| `concurrency_key` | string | 1 to 200 characters, such as `pm:demo-repo`. At most one thread holds a key (see Concurrency keys below). Default: no key. A null answers `invalid`, `concurrency_key must not be null`; another type, an empty string or a longer one answers `invalid`, `concurrency_key must be a string of 1 to 200 characters`. |
| `on_busy` | string | What a launch does while another thread holds its key: `"queue"` (default) or `"coalesce"`. Only with `concurrency_key`, else `invalid`, `on_busy needs concurrency_key`. A null answers `invalid`, `on_busy must not be null`; any other value `on_busy must be one of queue, coalesce`. |
| `settle` | string | `"on_result"`: the thread settles after its first result instead of going `idle` (see Settle on result below). Default: it goes `idle`. A null answers `invalid`, `settle must not be null`; any other value `settle must be one of on_result`. |
| `cause` | int | The id of the event behind this launch, such as a [`signal`](#signal). The thread records it and its hops (see [Cause chains](#cause-chains)). Default: none. |

**Result:** the new thread, in state `queued`, or the waiting thread a coalescing launch joined
(see Concurrency keys below). Loom starts it after it answers, unless it waits for
its key; follow `threads.events` to see the turn.

**Audience.** A launch without `audience` is `agent`, whoever calls: a person, an agent or a
schedule. Loom never guesses `person` from the caller, so a client whose threads a person talks
with, such as Thread Voice, sends `"audience": "person"`. A schedule's `launch` and a delegated
child are always `agent`. The audience only tells clients who the thread is for; it changes no
permission, and any caller may launch a `person` thread.

A start is never refused for lack of room. At most `agents_max` agent processes are live at once
(see [`config.toml`](#configtoml)). A start that finds no free slot first puts the thread that
has been `idle` longest, among those whose agent runs no work it left in the background, to
sleep (its process is closed and it goes to `sleeping`), then starts. Only when every live
process is in a turn or still runs background work does the start wait, `queued`, in §4's order:
a person's own words first, then agents' starts, then schedules, and the oldest first within
each. A launch ranks by its caller, as `threads.send` does: a person's as a person's words, an
agent's or an unverified caller's as an agent's start, a schedule's last; its first message
keeps that rank after a restart. A thread `idle` for `idle_after` seconds goes to `sleeping`
too, unless its agent still runs work it left in the background; the next message resumes it.

**Concurrency keys.** A key lets one thread at a time work on something, such as one project
manager per project (§15). Keys are global, not per project, so a key names its project. A launch
whose key no thread holds takes the key and starts as above. A thread holds its key until it is
settled (by [`threads.settle`](#threadssettle) or on its result), fails, or a stop is requested
on it or on a thread above it. Going `idle` or `sleeping` keeps the key, and so does a crash
continuation (see [`threads.send`](#threadssend)). A stop lets the key go when it is asked for,
so the next thread can start while the stopped one's turn is still being interrupted.

While another thread holds the key:

- With `on_busy: "queue"`, the launch answers a new thread in state `queued` that does not
  start, even when a slot is free. When the holder lets the key go, the oldest thread waiting for
  it (by `created_at`, then id) takes it and starts as any start does; the others keep waiting.
- With `on_busy: "coalesce"`, the launch joins the newest thread waiting for the key: Loom makes
  no thread, adds the launch's `message` to the end of that thread's first message after a blank
  line, and answers that thread. With no thread waiting, the launch waits as under `queue`, so
  with only coalescing launches at most one thread waits for a key. A launch joins only a
  waiting thread of the same project that has no parent; when the newest waiting thread is in
  another project or was delegated, it answers `conflict`,
  `concurrency key <key> is waiting in another project or under another parent`, and changes
  nothing. A joining launch's `title`, `workspace`, `runner`, `model`, `requests`, `origin`,
  `audience` and `settle` are checked but not used, and its `cause` and `hops` raise the waiting
  thread's only when they are more (see [Cause chains](#cause-chains)): the waiting thread keeps its own, and its
  launcher (see [Who may answer a request](#who-may-answer-a-request)). A retry with the same
  command id answers the same thread and adds the message once.

A waiting thread that is settled or stopped leaves the wait. A thread that let its key go, or
left the wait, never takes the key again: a later message to it runs it beside the new holder.
After a restart a waiting thread still waits, and a thread that had taken the key but not yet
started starts.

**Settle on result.** A thread launched with `settle: "on_result"` settles on its first turn
result that is `completed` or `failed`, instead of going `idle`. As under
[`threads.settle`](#threadssettle), its agent process is closed, its slot is freed, its key is
let go, and its queued messages and continuations are dropped, so a message sent with
`mode: "queue"` during that turn is never sent. A [`thread.settled`](#threadsettled) event
carries the result's text. A `stopped` result, or any result while a stop is in progress, does
not settle it: it ends as any stopped thread does. A crash mid-turn is no result: the thread
resumes with its continuation and keeps its key, and after the fourth crash in 5 minutes it
fails, which lets the key go.

**Errors:** `not_found` when the project does not exist; `invalid` for a missing or wrong
parameter, such as an `audience` that is null (`audience must not be null`) or not `person` or
`agent` (`audience must be one of person, agent`), or a bad `cause` (`cause must not be null`,
`cause must be an event id`, `cause names no stored event`), or an agent's `origin` that is not
its own thread (`origin must be thread:<id>, the calling thread`, see
[Agents act as their own thread](#agents-act-as-their-own-thread)); `conflict` when the call
comes from an agent thread that is being stopped (`thread <id> is stopping`), as
[`threads.delegate`](#threadsdelegate) refuses a stopping parent. A schedule's launch is not
refused this way, and a retry of a launch that already succeeded still returns its first answer.

```json
{"v": "v1", "call": "threads.launch", "params": {"id": "c3", "project_id": "demo-repo", "title": "Fix the login test", "message": "Make the login test pass.", "workspace": {"strategy": "root"}}}
{"ok":true,"result":{"id":"3f2a…","title":"Fix the login test","runner":"claude","project_id":"demo-repo","workspace_path":"/home/me/src/demo","branch":null,"model":null,"permission_mode":"auto-accept-edits","state":"queued","waiting":false,"reason":null,"parent_id":null,"origin":null,"audience":"agent","concurrency_key":null,"settle":null,"cause":null,"hops":0,"created_at":"2026-10-24T18:47:12.958+00:00"}}
```

A thread a person talks with, from a later run:

```json
{"v": "v1", "call": "threads.launch", "params": {"id": "c3", "project_id": "demo-repo", "title": "Plan the week", "message": "What is on this week?", "workspace": {"strategy": "root"}, "audience": "person"}}
{"ok":true,"result":{"id":"31d4…","title":"Plan the week","runner":"claude","project_id":"demo-repo","workspace_path":"/home/me/src/demo","branch":null,"model":null,"permission_mode":"auto","state":"queued","waiting":false,"reason":null,"parent_id":null,"origin":null,"audience":"person","concurrency_key":null,"settle":null,"cause":null,"hops":0,"created_at":"2026-10-24T23:48:37.421+00:00"}}
```

A launch on a key that `008a…` holds, from a later run, waits `queued` until `008a…` is settled:

```json
{"v": "v1", "call": "threads.launch", "params": {"id": "c3", "project_id": "demo-repo", "title": "Plan the next step", "message": "Run LM-12 is done.", "workspace": {"strategy": "root"}, "concurrency_key": "pm:demo-repo"}}
{"ok":true,"result":{"id":"4e3a…","title":"Plan the next step","runner":"claude","project_id":"demo-repo","workspace_path":"/home/me/src/demo","branch":null,"model":null,"permission_mode":"auto","state":"queued","waiting":false,"reason":null,"parent_id":null,"origin":null,"audience":"agent","concurrency_key":"pm:demo-repo","settle":null,"cause":null,"hops":0,"created_at":"2026-10-25T01:28:09.040+00:00"}}
```

In the same run, with `9a7d…` holding `inbox:demo-repo` and `4bb0…` waiting for it with the
message `PR 14 was opened.`, a coalescing launch makes no thread and answers `4bb0…`, whose first
message is now `PR 14 was opened.`, a blank line and `PR 15 was opened.`:

```json
{"v": "v1", "call": "threads.launch", "params": {"id": "c6", "project_id": "demo-repo", "title": "Read the inbox", "message": "PR 15 was opened.", "workspace": {"strategy": "root"}, "concurrency_key": "inbox:demo-repo", "on_busy": "coalesce"}}
{"ok":true,"result":{"id":"4bb0…","title":"Read the inbox","runner":"claude","project_id":"demo-repo","workspace_path":"/home/me/src/demo","branch":null,"model":null,"permission_mode":"auto","state":"queued","waiting":false,"reason":null,"parent_id":null,"origin":null,"audience":"agent","concurrency_key":"inbox:demo-repo","settle":null,"cause":null,"hops":0,"created_at":"2026-10-25T01:28:10.149+00:00"}}
```

A launch caused by the person's signal `1` (see [`signals.emit`](#signalsemit)), from a later run,
has one more hop than the signal:

```json
{"v": "v1", "call": "threads.launch", "params": {"id": "c4", "project_id": "demo-repo", "title": "Plan the next step", "message": "Run LM-12 is done.", "workspace": {"strategy": "root"}, "cause": 1}}
{"ok":true,"result":{"id":"92fa…","title":"Plan the next step","runner":"claude","project_id":"demo-repo","workspace_path":"/home/me/src/demo","branch":null,"model":null,"permission_mode":"auto","state":"queued","waiting":false,"reason":null,"parent_id":null,"origin":null,"audience":"agent","concurrency_key":null,"settle":null,"cause":1,"hops":1,"created_at":"2026-10-25T04:31:06.869+00:00"}}
```

### `threads.delegate`

Starts a child thread for a task. When one of the child's turns completes or fails, Loom posts
its result to the parent as a message, ahead of the parent's other queued messages:
`Task <id> (<title>) completed.` (or `failed: <reason>.`), then a blank line and the child's text.
Nothing is posted while the child or the parent is being stopped, or once the parent has ended.

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. |
| `parent_id` | string, required | From an agent's thread, its own id (see [Agents act as their own thread](#agents-act-as-their-own-thread)). |
| `task` | string, required | The child's first message. Not empty. |
| `workspace` | object | Default: the parent's workspace (its root, or its worktree as `existing_worktree`). |
| `runner` | string | Default: the parent's runner. |
| `model` | string | Default: the parent's model. |
| `concurrency_key` | string | As under [`threads.launch`](#threadslaunch). Default: no key. |
| `on_busy` | string | `"queue"` (default) or `"coalesce"`, as under [`threads.launch`](#threadslaunch). |
| `settle` | string | `"on_result"`: the child settles after its first `completed` or `failed` result instead of going `idle`, as under Settle on result in [`threads.launch`](#threadslaunch), and that result is posted to the parent as above. Default: it goes `idle`. A null answers `invalid`, `settle must not be null`; any other value `settle must be one of on_result`. |

The child's title is the first line of `task`, cut at 80 characters. It runs in the parent's
project with the project's mode, and it inherits the parent's `requests` and keeps the top-level
thread's launcher, so under `caller` that launcher answers its requests, never the parent (see
[Who may answer a request](#who-may-answer-a-request)). Its audience is always `agent`, whatever
the parent's is. It gets the parent's `cause` and `hops`, or its caller's thread's when those
hops are more (see [Cause chains](#cause-chains)); a delegate takes no `cause`.

A key works as under Concurrency keys in [`threads.launch`](#threadslaunch): a child holds it,
or waits for it.
A coalescing delegate joins only a waiting child of the same parent, and its `task` is added to
that child's first message; its `workspace`, `runner`, `model` and `settle` are not used.

**Result:** the child thread, in state `queued`, or the waiting child a coalescing delegate
joined. It starts as under [`threads.launch`](#threadslaunch), as an agent's start: it may sleep
the longest-idle thread or wait `queued`, and is never refused.

**Errors:** `not_found` when the parent does not exist; `conflict` when the parent is settled,
failed or being stopped, or when the newest thread waiting for a coalescing delegate's key is
under another parent (`concurrency key <key> is waiting in another project or under another
parent`); `invalid` for a bad `concurrency_key`, `on_busy` or `settle`, with the messages under
[`threads.launch`](#threadslaunch), and when an agent's thread names another thread as
`parent_id` (`parent_id must be the calling thread <id>`, see
[Agents act as their own thread](#agents-act-as-their-own-thread)).

```json
{"v": "v1", "call": "threads.delegate", "params": {"id": "c5", "parent_id": "3f2a…", "task": "Review the login test fix."}}
{"ok":true,"result":{"id":"b836…","title":"Review the login test fix.","runner":"claude","project_id":"demo-repo","workspace_path":"/home/me/src/demo","branch":null,"model":null,"permission_mode":"auto-accept-edits","state":"queued","waiting":false,"reason":null,"parent_id":"3f2a…","origin":null,"audience":"agent","concurrency_key":null,"settle":null,"cause":null,"hops":0,"created_at":"2026-10-24T18:47:29.240+00:00"}}
```

### `threads.send`

Sends a message to a thread. An `idle` thread starts a turn with it, and a `sleeping` one is
resumed first. Resuming takes a slot as a start does under [`threads.launch`](#threadslaunch):
with none free, the longest-idle thread is put to sleep, or the thread waits `queued` until a
slot is free. The send is never refused for that. A message from an agent's thread ranks as an
agent's start, and a second message to a `queued` thread keeps its place in the queue and takes
the better rank. A message sent while its thread is being stopped is kept until the stop is
done; then, and after a restart, it ranks by its sender.

Loom keeps a message until it has handed it to the agent. When the agent process exits during a
turn, without the turn's result, the turn fails (`turn.result` with reason `exited`) and Loom
resumes the thread with the message `Your last turn was cut off; continue where you were.`,
ahead of its other messages, which follow in their usual order. That happens at most 3 times in
5 minutes; the next such exit makes the thread `failed` with the reason
`exited mid-turn after 3 continuations in 5 minutes`, and a delegated thread's parent gets that
failed result. An exit after the turn's result is not a crash: the thread only goes to
`sleeping`.

A person's message, one sent from outside Loom and not by a schedule, wakes a `settled` or
`failed` thread: it goes back to `sleeping` with no reason and a fresh count of continuations,
and the message resumes it as above (§4 Woken by a person). It does not take back the thread's
concurrency key. The result shows the thread `sleeping`.

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. |
| `thread_id` | string, required | |
| `message` | string, required | Not empty. |
| `mode` | string | What happens when a turn is running (§4 Dispatch modes): `steer` (default) adds it to the running turn, `queue` sends it after the turn, `interrupt` stops the turn and then sends it. |
| `cause` | int | The id of the event behind this message. The message records it and its hops, and raises the thread's when they are more (see [Cause chains](#cause-chains)). Default: none. |

**Result:** the thread as it was when the message was stored, with the send's `cause` and `hops`
when they raised the thread's. The delivery happens after the answer. The thread's
[`message.entered`](#messageentered) event with this call's `id` as `command_id` says when the
message entered the agent's conversation.

**Errors:** `not_found`; `conflict` when an agent's thread or a schedule sends to a thread that
is settled or failed; `invalid` for a bad `cause`, as under [`threads.launch`](#threadslaunch).

```json
{"v": "v1", "call": "threads.send", "params": {"id": "c4", "thread_id": "3f2a…", "message": "Also run the linter.", "mode": "queue"}}
{"ok":true,"result":{"id":"3f2a…","title":"Fix the login test","runner":"claude","project_id":"demo-repo","workspace_path":"/home/me/src/demo","branch":"main","model":null,"permission_mode":"auto-accept-edits","state":"idle","waiting":false,"reason":null,"parent_id":null,"origin":null,"audience":"agent","concurrency_key":null,"settle":null,"cause":null,"hops":0,"created_at":"2026-10-24T18:47:12.958+00:00"}}
```

### `threads.steer`

Moves a message that waits behind the running turn into that turn (§4 Dispatch modes), as T3's
Steer button does with a queued message. The message is one a [`threads.send`](#threadssend)
stored, usually with `mode: "queue"`, that has not entered the agent's conversation yet. It then
goes as if it had been sent with `mode: "steer"`: it enters mid-turn, its
[`message.entered`](#messageentered) event carries its send's `id` as `command_id`, it shares the
running turn's `turn.result`, and it is not sent again when the turn ends. Messages queued
before it keep their place.

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. |
| `thread_id` | string, required | |
| `message_id` | string, required | The `id` of the `threads.send` that queued the message. |

**Result:** the thread as it was when the steer was stored. The message goes into the turn after
the answer. When the turn ends before that, the message goes as the next turn's instead, as it
would have without the steer.

**Errors:** `not_found` for an unknown thread; `conflict` when the message is not waiting in the
thread, because it has entered already or no send with that id queued one there (`message
<message_id> is not waiting in thread <thread_id>`), when the thread has no running turn or is
stopping (`thread <thread_id> has no running turn`), or when its runner can't steer, as Codex
can't (`codex threads cannot steer`); the message then stays queued. `invalid` when `thread_id`
or `message_id` is missing, null or not a string.

```json
{"v": "v1", "call": "threads.send", "params": {"id": "tv-reply:41", "thread_id": "3f2a…", "message": "Use the staging database.", "mode": "queue"}}
{"v": "v1", "call": "threads.steer", "params": {"id": "c5", "thread_id": "3f2a…", "message_id": "tv-reply:41"}}
{"ok":true,"result":{"id":"3f2a…","title":"Fix the login test","runner":"claude","project_id":"demo-repo","workspace_path":"/home/me/src/demo","branch":"main","model":null,"permission_mode":"auto-accept-edits","state":"running","waiting":false,"reason":null,"parent_id":null,"origin":null,"audience":"agent","concurrency_key":null,"settle":null,"cause":null,"hops":0,"created_at":"2026-10-24T18:47:12.958+00:00"}}
```

```json
{"v": "v1", "call": "threads.steer", "params": {"id": "c6", "thread_id": "3f2a…", "message_id": "tv-reply:41"}}
{"ok":false,"error":{"code":"conflict","message":"message tv-reply:41 is not waiting in thread 3f2a…"}}
```

### `threads.list`

Lists threads, oldest first. Settled and failed threads are listed too.

| Param | Type | |
|---|---|---|
| `project_id` | string | Only this project's threads. An unknown project gives `[]`. |
| `audience` | string | `"person"` or `"agent"`: only threads with this audience now. |

A thread is listed when it matches every filter given. With no filter, every thread is listed.

**Result:** a list of threads.

**Errors:** `invalid` when `audience` is null (`audience must not be null`) or not `person` or
`agent` (`audience must be one of person, agent`).

```json
{"v": "v1", "call": "threads.list", "params": {"project_id": "demo-repo"}}
{"ok":true,"result":[{"id":"3f2a…","title":"Fix the login test","runner":"claude","project_id":"demo-repo","workspace_path":"/home/me/src/demo","branch":"main","model":null,"permission_mode":"auto-accept-edits","state":"idle","waiting":false,"reason":null,"parent_id":null,"origin":null,"audience":"agent","concurrency_key":null,"settle":null,"cause":null,"hops":0,"created_at":"2026-10-24T18:47:12.958+00:00"}]}
```

```json
{"v": "v1", "call": "threads.list", "params": {"audience": "person"}}
{"ok":true,"result":[{"id":"31d4…","title":"Plan the week","runner":"claude","project_id":"demo-repo","workspace_path":"/home/me/src/demo","branch":"master","model":null,"permission_mode":"auto","state":"idle","waiting":false,"reason":null,"parent_id":null,"origin":null,"audience":"person","concurrency_key":null,"settle":null,"cause":null,"hops":0,"created_at":"2026-10-24T23:48:37.421+00:00"}]}
```

### `threads.get`

| Param | Type | |
|---|---|---|
| `thread_id` | string, required | |

**Result:** the thread. **Errors:** `not_found`.

```json
{"v": "v1", "call": "threads.get", "params": {"thread_id": "3f2a…"}}
{"ok":true,"result":{"id":"3f2a…","title":"Fix the login test","runner":"claude","project_id":"demo-repo","workspace_path":"/home/me/src/demo","branch":"main","model":null,"permission_mode":"auto-accept-edits","state":"idle","waiting":false,"reason":null,"parent_id":null,"origin":null,"audience":"agent","concurrency_key":null,"settle":null,"cause":null,"hops":0,"created_at":"2026-10-24T18:47:12.958+00:00"}}
```

```json
{"v": "v1", "call": "threads.get", "params": {"thread_id": "nope"}}
{"ok":false,"error":{"code":"not_found","message":"no thread with id 'nope'"}}
```

### `threads.stop`

Stops a thread and every live thread it started, all the way down (§4 Stop). Their queued
messages are dropped. A running turn is interrupted; when it has not ended 5 seconds later, the
agent process is closed, the turn ends `stopped` and the thread goes to `sleeping`. An interrupted
turn leaves the thread `idle`. An `idle` thread's agent process is closed, ending any work it
left running in the background, and the thread goes to `sleeping`. A stopped thread can take
messages again afterwards.

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. |
| `thread_id` | string, required | |

**Result:** the thread. While the stop is in progress its `reason` is `stopping`; a
`thread.state` event without the reason follows when it is done. A settled or failed thread is
returned as it is.

**Errors:** `not_found`.

```json
{"v": "v1", "call": "threads.stop", "params": {"id": "c6", "thread_id": "3f2a…"}}
{"ok":true,"result":{"id":"3f2a…","title":"Fix the login test","runner":"claude","project_id":"demo-repo","workspace_path":"/home/me/src/demo","branch":"main","model":null,"permission_mode":"auto-accept-edits","state":"idle","waiting":false,"reason":"stopping","parent_id":null,"origin":null,"audience":"agent","concurrency_key":null,"settle":null,"cause":null,"hops":0,"created_at":"2026-10-24T18:47:12.958+00:00"}}
```

### `threads.settle`

Marks a thread done: it goes to `settled`, its queued messages are dropped and its agent process
is closed. It lets go of the thread's concurrency key, so the oldest thread waiting for the key
starts (see Concurrency keys under [`threads.launch`](#threadslaunch)), and it sends a
[`thread.settled`](#threadsettled) event without `result`. A settled thread takes no more
messages. Settling a settled thread again returns it unchanged.

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. |
| `thread_id` | string, required | |

**Result:** the thread, in state `settled`.

**Errors:** `not_found`; `conflict` for a failed thread (`thread <id> cannot go from failed to
settled`).

```json
{"v": "v1", "call": "threads.settle", "params": {"id": "c7", "thread_id": "b836…"}}
{"ok":true,"result":{"id":"b836…","title":"Review the login test fix.","runner":"claude","project_id":"demo-repo","workspace_path":"/home/me/src/demo","branch":"main","model":null,"permission_mode":"auto-accept-edits","state":"settled","waiting":false,"reason":null,"parent_id":"3f2a…","origin":null,"audience":"agent","concurrency_key":null,"settle":null,"cause":null,"hops":0,"created_at":"2026-10-24T18:47:29.240+00:00"}}
```

### `threads.update`

Changes a thread's audience (§15 Audience), for example to `person` when an agent thread needs a
person to talk with it. A change writes one [`thread.updated`](#threadupdated) event. Updating a
thread to the audience it already has changes nothing and writes no event; the answer is the
thread as it is. It works in any state, `settled` and `failed` included, and touches no turn,
process or permission mode. Any caller may update any thread.

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. |
| `thread_id` | string, required | |
| `audience` | string, required | `"person"` or `"agent"`. |

**Result:** the thread after the update.

**Errors:** `not_found` (`no thread with id '<thread_id>'`); `invalid` when `thread_id` is
missing or null (`thread_id is required`) or not a string (`thread_id must be a string`), or when
`audience` is missing or null (`audience is required`) or not `person` or `agent` (`audience must
be one of person, agent`).

```json
{"v": "v1", "call": "threads.update", "params": {"id": "c4", "thread_id": "0844…", "audience": "person"}}
{"ok":true,"result":{"id":"0844…","title":"Fix the login test","runner":"claude","project_id":"demo-repo","workspace_path":"/home/me/src/demo","branch":"master","model":null,"permission_mode":"auto","state":"idle","waiting":false,"reason":null,"parent_id":null,"origin":null,"audience":"person","concurrency_key":null,"settle":null,"cause":null,"hops":0,"created_at":"2026-10-24T23:48:37.309+00:00"}}
```

```json
{"v": "v1", "call": "threads.update", "params": {"id": "e5", "thread_id": "0844…"}}
{"ok":false,"error":{"code":"invalid","message":"audience is required"}}
```

### `threads.events`

Reads the event log: a page of stored events, or a stream that goes on with new ones. See
[Events](#events) for each event's fields.

| Param | Type | |
|---|---|---|
| `after` | int | Only events with a larger id. Default `0`, the start. |
| `thread_id` | string | Only this thread's events. |
| `audience` | string | `"person"` or `"agent"`: only events of threads with this audience, as below. |
| `follow` | bool | Default `false`. `true` opens a stream. |

An event is kept when it matches every filter given. With no filter, every event is kept.

**Without `follow`**, the result is a list of at most 1,000 events after `after`, oldest first.
To read everything, ask again with `after` set to the last id you got, until a page holds fewer
than 1,000 events.

```json
{"v": "v1", "call": "threads.events", "params": {"after": 6, "thread_id": "3f2a…"}}
{"ok":true,"result":[{"id":7,"type":"turn.result","at":"2026-10-24T18:47:13.017+00:00","thread_id":"3f2a…","data":{"state":"completed","text":"Make the login test pass."}},{"id":8,"type":"thread.state","at":"2026-10-24T18:47:13.017+00:00","thread_id":"3f2a…","data":{"state":"idle","waiting":false}}]}
```

**With `follow: true`**, the answer is the ack `{"follow": true}`. The server then writes each
event as its own line `{"event": <event>}`, in id order: first every stored event after `after`,
then each new one as Loom records it. The stream ends when the client closes the connection or
the server stops. The server reads no more requests on that connection, so use another
connection for other calls.

```json
{"v": "v1", "call": "threads.events", "params": {"after": 6, "thread_id": "3f2a…", "follow": true}}
{"ok":true,"result":{"follow":true}}
{"event":{"id":7,"type":"turn.result","at":"2026-10-24T18:47:13.017+00:00","thread_id":"3f2a…","data":{"state":"completed","text":"Make the login test pass."}}}
{"event":{"id":8,"type":"thread.state","at":"2026-10-24T18:47:13.017+00:00","thread_id":"3f2a…","data":{"state":"idle","waiting":false}}}
{"event":{"id":9,"type":"thread.state","at":"2026-10-24T18:47:22.559+00:00","thread_id":"3f2a…","data":{"state":"running","waiting":false}}}
```

**Resuming.** Remember the id of the last event you handled. When the connection drops, follow
again with `after` set to that id: you get every event after it, with nothing missed or repeated.
Events are kept 30 days.

**The `audience` filter.** With `audience: A`, an event is kept when any of these holds:

- its thread has audience `A` now;
- it is a [`thread.updated`](#threadupdated) event whose `previous_audience` is `A`, so a
  follower sees a thread leave its audience;
- its `thread_id` is null and its type passes `A`:

  | Type of an event with no thread | `audience: "person"` | `audience: "agent"` |
  |---|---|---|
  | `schedule.fired`, such as a `notify` with no thread | kept | kept |
  | `signal`, `trigger.skipped` and any other | dropped | kept |

So a person's follower gets reminders but not the factory's signals, and an agent's follower, or
one with no filter, gets every event with no thread.

The filter reads each thread's audience at the time of the read, not the one it had when the
event was written. So once a thread becomes `person`, a reader with `audience: "person"` that
reads from `after: 0` gets the thread's whole history, and a follower gets its events from then
on. When it goes back to `agent`, a follower gets that `thread.updated` event and none of the
thread's after it, and a reader from 0 then gets, of its history, only the `thread.updated`
events that took it out of `person`.

A follower of `person` threads: the thread `0844…`, already `person`, takes a turn, is changed
back to `agent` and takes another turn (events 25 to 30, not sent), and then a `notify` schedule
with no thread fires:

```json
{"v": "v1", "call": "threads.events", "params": {"after": 17, "audience": "person", "follow": true}}
{"ok":true,"result":{"follow":true}}
{"event":{"id":18,"type":"thread.state","at":"2026-10-24T23:49:04.196+00:00","thread_id":"0844…","data":{"state":"running","waiting":false}}}
{"event":{"id":19,"type":"turn.started","at":"2026-10-24T23:49:04.215+00:00","thread_id":"0844…","data":{}}}
{"event":{"id":20,"type":"turn.tool","at":"2026-10-24T23:49:04.239+00:00","thread_id":"0844…","data":{"tool_use_id":"toolu_fake_2","name":"Bash","input":{"command":"true","description":"Fake tool call 2"}}}}
{"event":{"id":21,"type":"turn.text","at":"2026-10-24T23:49:04.258+00:00","thread_id":"0844…","data":{"text":"Also run the linter."}}}
{"event":{"id":22,"type":"turn.result","at":"2026-10-24T23:49:04.279+00:00","thread_id":"0844…","data":{"state":"completed","text":"Also run the linter."}}}
{"event":{"id":23,"type":"thread.state","at":"2026-10-24T23:49:04.279+00:00","thread_id":"0844…","data":{"state":"idle","waiting":false}}}
{"event":{"id":24,"type":"thread.updated","at":"2026-10-24T23:49:05.220+00:00","thread_id":"0844…","data":{"audience":"agent","previous_audience":"person"}}}
{"event":{"id":31,"type":"schedule.fired","at":"2026-10-24T23:49:06.312+00:00","thread_id":null,"data":{"schedule_id":"cba9…","action":"notify","text":"Stand-up in five minutes.","late":true}}}
```

In a later run, events 11 to 27 are three signals and two agent threads' turns; a `person`
reader gets only the `notify` with no thread:

```json
{"v": "v1", "call": "threads.events", "params": {"after": 10, "audience": "person"}}
{"ok":true,"result":[{"id":28,"type":"schedule.fired","at":"2026-10-25T04:31:25.925+00:00","thread_id":null,"data":{"schedule_id":"171d…","action":"notify","text":"Stand-up in five minutes.","late":true}}]}
```

**Errors:** `invalid` when `after` is not an integer of 0 or more (`after must be an integer of 0
or more`), `follow` is not a bool (`follow must be true or false`), or `audience` is null
(`audience must not be null`) or not `person` or `agent` (`audience must be one of person,
agent`). An error answers the follow request with one error line, and no stream starts.

### `projects.add`

Registers a directory as a project, so threads can run in it.

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. |
| `title` | string, required | Must hold a letter or digit; the project's id is its slug. |
| `path` | string, required | An absolute path to an existing directory, usually a git checkout. Loom stores it resolved. |
| `permission_mode` | string | One of the [permission modes](#permission-modes). Default: none, so the server's default applies. |

**Result:** the new project.

**Errors:** `invalid` (`path must be absolute`, `path must name an existing directory`, `title
must have a letter or digit`, a bad mode); `conflict` when another project already has this path
as its root; `forbidden` for an agent (see [Callers](#callers)).

```json
{"v": "v1", "call": "projects.add", "params": {"id": "c1", "title": "Demo repo", "path": "/home/me/src/demo"}}
{"ok":true,"result":{"id":"demo-repo","title":"Demo repo","workspace_root":"/home/me/src/demo","permission_mode":null,"created_at":"2026-10-24T18:47:12.927+00:00"}}
```

### `projects.set_mode`

Changes a project's permission mode. See [Permission modes](#permission-modes) for how it reaches
threads that already exist.

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. |
| `project_id` | string, required | |
| `permission_mode` | string, required | One of the [permission modes](#permission-modes). |

**Result:** the project.

**Errors:** `not_found`; `invalid` for a bad mode; `forbidden` for an agent (see
[Callers](#callers)).

```json
{"v": "v1", "call": "projects.set_mode", "params": {"id": "c2", "project_id": "demo-repo", "permission_mode": "auto-accept-edits"}}
{"ok":true,"result":{"id":"demo-repo","title":"Demo repo","workspace_root":"/home/me/src/demo","permission_mode":"auto-accept-edits","created_at":"2026-10-24T18:47:12.927+00:00"}}
```

### `projects.remove`

Removes a project's entry. It deletes no files, worktrees or threads.

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. |
| `project_id` | string, required | |

**Result:** the removed project.

**Errors:** `not_found`; `conflict` while the project has a live thread (any state but `settled`
or `failed`): settle its threads first.

```json
{"v": "v1", "call": "projects.remove", "params": {"id": "c8", "project_id": "demo-repo"}}
{"ok":false,"error":{"code":"conflict","message":"the project still has a live thread"}}
```

```json
{"v": "v1", "call": "projects.remove", "params": {"id": "c10", "project_id": "demo-repo"}}
{"ok":true,"result":{"id":"demo-repo","title":"Demo repo","workspace_root":"/home/me/src/demo","permission_mode":"auto-accept-edits","created_at":"2026-10-24T18:47:12.927+00:00"}}
```

### `projects.list`

Lists projects, oldest first. It takes no params.

**Result:** a list of projects.

```json
{"v": "v1", "call": "projects.list"}
{"ok":true,"result":[{"id":"demo-repo","title":"Demo repo","workspace_root":"/home/me/src/demo","permission_mode":null,"created_at":"2026-10-24T18:47:12.927+00:00"}]}
```

### `requests.respond`

Answers a permission prompt: an agent that asks to use a tool opens a request, sent as a
[`request.opened`](#requestopened) event, and its thread is `waiting` until the request closes
(§8 Requests). [Who may answer a request](#who-may-answer-a-request) says which callers may
answer it.

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. |
| `request_id` | string, required | The `request_id` of the `request.opened` event. |
| `decision` | string, required | `"allow"` or `"deny"`. |
| `message` | string | At most 2,000 characters. What the agent is told with a `deny`; with an `allow` it is not sent. When it is missing or empty, the agent is told `Denied.` |

**Result:** the request's thread after the answer. Its `waiting` is `false` once it has no other
open request, with a `thread.state` event (`running`, `waiting: false`). The answer goes to the
agent after the call answers.

**The first answer wins.** A request closes once. The first answer closes it, with a
[`request.closed`](#requestclosed) event, and goes to the agent. Any later answer with another
command id gets `conflict`, `request <request_id> is closed`, and nothing is sent. A retry with
the same `id` returns the first answer word for word, even after the turn has moved on, and sends
nothing again (see [Command ids](#command-ids-and-safe-retries)). When the answer can't reach the
agent, for example because its process has gone, the decision stays recorded and the call still
answers with the thread. Loom never allows a request on its own: an `allow` comes only from a
`requests.respond` (§11).

**When nobody answers.** A request expires `request_timeout` seconds after it opened (default
600, see [`config.toml`](#configtoml)); its `request.opened` event gives the time as
`expires_at`. Loom checks once a second and denies each expired request: a `request.closed` event
with `reason: "timeout"`, and the agent is told
`No answer came within <request_timeout> s, so Loom denied this request.` So the deny comes up to
about a second after `expires_at`.

**When the turn ends first.** When the thread leaves `running` with a request still open (its
turn's result, a stop, sleep, a crash, a settle, a failure, or a restart of `loom serve`), Loom
closes the request as `deny` with `reason: "ended"`, and sends the agent nothing. A turn resumed
after a restart may ask again, as a new request.

**Errors**, checked in this order:

| Problem | Code | Message |
|---|---|---|
| `params` is not an object | `invalid` | `params must be an object` |
| `request_id` is missing or null | `invalid` | `request_id is required` |
| `request_id` is not a string | `invalid` | `request_id must be a string` |
| `decision` is missing or null | `invalid` | `decision is required` |
| `decision` is not `allow` or `deny` | `invalid` | `decision must be one of allow, deny` |
| `message` is null | `invalid` | `message must not be null` |
| `message` is not a string, or is over 2,000 characters | `invalid` | `message must be a string of at most 2000 characters` |
| A missing or bad `id` | `invalid` | `id must be a string of 1 to 200 characters` |
| The `id` was used for another call | `conflict` | `id was already used for <call>` |
| No request has this id | `not_found` | `no request with id '<request_id>'` |
| The caller is the thread that asked | `forbidden` | `a thread may not answer its own requests` |
| The thread's `requests` is `caller` and the caller is not its launcher | `forbidden` | `only the caller that launched this thread may answer its requests` |
| The thread is being stopped | `conflict` | `thread <thread id> is stopping` |
| The request is closed: answered, timed out or ended | `conflict` | `request <request_id> is closed` |

A retry with an `id` already used for `requests.respond` returns its first answer before the
checks after `id` run.

The person who launched `8408…` with `requests: "caller"` allows its request, in a run with
`request_timeout = 3`:

```json
{"v": "v1", "call": "requests.respond", "params": {"id": "c5", "request_id": "7ac9…", "decision": "allow"}}
{"ok":true,"result":{"id":"8408…","title":"Clean the build","runner":"claude","project_id":"demo-repo","workspace_path":"/home/me/src/demo","branch":"main","model":null,"permission_mode":"approval-required","state":"running","waiting":false,"reason":null,"parent_id":null,"origin":null,"audience":"agent","concurrency_key":null,"settle":null,"cause":null,"hops":0,"created_at":"2026-10-25T03:06:10.778+00:00"}}
```

A second answer, with another command id, comes too late:

```json
{"v": "v1", "call": "requests.respond", "params": {"id": "c6", "request_id": "7ac9…", "decision": "deny", "message": "Not now."}}
{"ok":false,"error":{"code":"conflict","message":"request 7ac9… is closed"}}
```

### `signals.emit`

Puts an outside event into Loom as a [`signal`](#signal) event, so that a client, such as the
factory, can say "run done" or "PR opened" and the scheduler's event triggers can start work on
it (§15 Signals). A signal belongs to no thread.

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. |
| `topic` | string, required | What happened, such as `factory.run.status`. 1 to 200 characters, a letter or digit and then letters, digits, `.`, `_`, `:` and `-`. Not one of Loom's own [event types](#events), such as `thread.settled`. |
| `payload` | object, required | Any JSON object, at most 16,384 bytes as compact UTF-8 JSON. Its text, every key and string in it, must be valid UTF-8, so an unpaired surrogate such as `"\ud800"` is refused. `{}` for none. |
| `project_id` | string | The project the signal is about. Default: none. |
| `key` | string | 1 to 200 characters: what the signal is about within its topic, such as a run id. Default: none. |
| `cause` | int | The id of the event behind this signal (see [Cause chains](#cause-chains)). Default: none. |

**Result:** the `signal` event it wrote, `{id, type, at, thread_id, data}`, as
[`threads.events`](#threadsevents) gives it. Its `id` is larger than every earlier event's. A
retry with the same `id` writes no second event and answers the first one (see
[Command ids](#command-ids-and-safe-retries)), so a signal is emitted once however often a client
retries it.

**Who emitted it.** A signal from a Loom thread records that thread's id as `by`, and its `cause`
and `hops` as [Cause chains](#cause-chains) says: an agent's signal without a `cause` carries its
thread's. A person's signal has no `by`, and `hops` 0 unless it names a `cause`.

**Errors**, checked in this order:

| Problem | Code | Message |
|---|---|---|
| `params` is not an object | `invalid` | `params must be an object` |
| `topic` is missing or null | `invalid` | `topic is required` |
| `topic` is not a string, is empty or is over 200 characters | `invalid` | `topic must be a string of 1 to 200 characters` |
| `topic` does not start with a letter or digit, or holds another character | `invalid` | `topic must start with a letter or digit and hold only letters, digits, ".", "_", ":" and "-"` |
| `topic` is a Loom event type | `invalid` | `topic must not be a Loom event type` |
| `payload` is missing or null | `invalid` | `payload is required` |
| `payload` is not an object | `invalid` | `payload must be a JSON object` |
| `payload` holds a key or string that is not valid UTF-8, such as an unpaired surrogate | `invalid` | `payload text must be valid UTF-8` |
| `payload` is over 16,384 bytes | `invalid` | `payload must be at most 16384 bytes as JSON` |
| `project_id` is null | `invalid` | `project_id must not be null` |
| `project_id` is not a string | `invalid` | `project_id must be a string` |
| `key` is null | `invalid` | `key must not be null` |
| `key` is not a string of 1 to 200 characters | `invalid` | `key must be a string of 1 to 200 characters` |
| `cause` is null, or not an integer of 1 or more | `invalid` | `cause must not be null`, `cause must be an event id` |
| A missing or bad `id` | `invalid` | `id must be a string of 1 to 200 characters` |
| The `id` was used for another call | `conflict` | `id was already used for <call>` |
| No project has this `project_id` | `not_found` | `no project with id '<project_id>'` |
| `cause` names no stored event | `invalid` | `cause names no stored event` |

The payload's size is the length in bytes of
`json.dumps(payload, separators=(',', ':'), ensure_ascii=False)` as UTF-8; exactly 16,384 bytes
is accepted.

A person's signal, then the same request again, which answers the same event:

```json
{"v": "v1", "call": "signals.emit", "params": {"id": "c2", "topic": "factory.run.status", "project_id": "demo-repo", "key": "LM-12", "payload": {"to": "done", "run": "LM-12"}}}
{"ok":true,"result":{"id":1,"type":"signal","at":"2026-10-25T04:30:58.829+00:00","thread_id":null,"data":{"topic":"factory.run.status","payload":{"to":"done","run":"LM-12"},"hops":0,"project_id":"demo-repo","key":"LM-12"}}}
{"v": "v1", "call": "signals.emit", "params": {"id": "c2", "topic": "factory.run.status", "project_id": "demo-repo", "key": "LM-12", "payload": {"to": "done", "run": "LM-12"}}}
{"ok":true,"result":{"id":1,"type":"signal","at":"2026-10-25T04:30:58.829+00:00","thread_id":null,"data":{"topic":"factory.run.status","payload":{"to":"done","run":"LM-12"},"hops":0,"project_id":"demo-repo","key":"LM-12"}}}
```

The thread `92fa…`, which the [launch](#threadslaunch) caused by that signal started, emits one
with `LOOM_THREAD` set to its id; it carries the thread's `cause` and `hops`:

```json
{"v": "v1", "call": "signals.emit", "params": {"id": "d1", "topic": "plan.ready", "project_id": "demo-repo", "payload": {"steps": 3}}}
{"ok":true,"result":{"id":10,"type":"signal","at":"2026-10-25T04:31:07.336+00:00","thread_id":null,"data":{"topic":"plan.ready","payload":{"steps":3},"hops":1,"project_id":"demo-repo","cause":1,"by":"92fa…"}}}
```

Refused signals:

```json
{"v": "v1", "call": "signals.emit", "params": {"id": "c3", "topic": "thread.settled", "payload": {}}}
{"ok":false,"error":{"code":"invalid","message":"topic must not be a Loom event type"}}
{"v": "v1", "call": "signals.emit", "params": {"id": "c3", "topic": "pr.opened", "payload": [14]}}
{"ok":false,"error":{"code":"invalid","message":"payload must be a JSON object"}}
{"v": "v1", "call": "signals.emit", "params": {"id": "c3", "topic": "pr.opened", "payload": {"title": "\ud800"}}}
{"ok":false,"error":{"code":"invalid","message":"payload text must be valid UTF-8"}}
{"v": "v1", "call": "signals.emit", "params": {"id": "c3", "topic": "pr.opened", "payload": {"pr": 14}, "cause": 999}}
{"ok":false,"error":{"code":"invalid","message":"cause names no stored event"}}
```

### How schedules run

A schedule runs a text on a trigger, with one of three actions (§7). The scheduler starts and
stops with `loom serve`. It wakes when the first schedule is due, and at least every 30 s, so it
notices a jump of the clock, such as a laptop waking from sleep. While it has an event trigger, it
also wakes each time Loom stores new events.

**Triggers.** `trigger.type` is one of these four:

| Trigger | Due | Checks |
|---|---|---|
| `{"type": "at", "at": "2026-10-25T09:00"}` | Once, at `at`. A time in the past is due at once. | `at` is an ISO 8601 date and time. Without an offset it is in the machine's local time zone. |
| `{"type": "interval", "everyMs": 3600000}` | First `everyMs` after the schedule is added, then `everyMs` after each run or skip. | `everyMs` is an integer from 60000 (60 s) to 31536000000 (365 days). |
| `{"type": "fixed_time", "timeOfDay": "9:00", "weekdays": [1, 2, 3, 4, 5]}` | At `timeOfDay` on each listed day, in the machine's local time zone. | `timeOfDay` is `H:MM` or `HH:MM`, from `0:00` to `23:59`. `weekdays` are 0 to 6, 0 is Sunday and 6 is Saturday; missing or `[]` means every day. |
| `{"type": "event", "topic": "factory.run.status", "project_id": "demo", "match": {"to": "done"}}` | Once for each event that matches it, from when the schedule is added (see Event triggers below). Its `next_run` is always null. | `topic` is a signal topic, as [`signals.emit`](#signalsemit) takes, or one of `thread.settled`, `thread.failed`, `request.opened` and `schedule.fired`. The optional `project_id` names a project. The optional `match` is an object of at most 20 fields and 4,096 bytes as compact UTF-8 JSON. The optional `hops_max` is an integer from 1 to 8 (default 8) and `rate_max` one from 1 to 30 (default 30), so they can only lower the limits. |

`{"type": "webhook"}` is part of `v1`, but `schedules.add` refuses it with `invalid` until Loom
can be reached from outside (§7). An interval is timed from when its last run ran or was
skipped, not from when it was due, so it never catches up with a burst. `at`, `interval` and
`fixed_time` are clock triggers; the rules for late and missed runs and for overlap below are
theirs.

**Actions.** `action` is one of these three:

- `post` (the default): sends the text into the schedule's thread with `threads.send` and
  `mode: "queue"`, so it waits for a running turn instead of steering it. Without `thread_id`,
  the thread is the caller's own, so an agent's schedule posts into the agent's thread. A person
  must give `thread_id`.
- `launch`: starts a new thread in `project_id` with `threads.launch`. The text, or the text its
  check printed (see Checks below), is its first message. Its title is the schedule's `title`,
  or else that text's first non-empty line, cut at 80 characters. Its `origin` is
  `schedule:<schedule id>`. The thread runs with the schedule's
  `workspace`, `runner` and `model` when they are given; without them it gets a new worktree,
  `claude` and the agent's own model. It always gets the project's mode, which none of the three
  changes. `launch` needs `project_id` and takes no `thread_id`. A schedule with
  `concurrency_key`, `on_busy`, `settle`, `runner`, `model` or `workspace` passes them to
  `threads.launch`: with a key its thread waits for, or joins, the thread working on the key,
  and with `settle` it can settle after its first result (see Concurrency keys and Settle on
  result under [`threads.launch`](#threadslaunch)). Without them it launches as before. The
  Overlap rule below still applies: while the thread the last run launched, or joined, waits
  `queued` on its key, the next run is skipped.
- `notify`: makes no call. The run only sends a [`schedule.fired`](#schedulefired) event, for a
  client such as Thread Voice to speak. Its thread is `thread_id`, or the caller's own, or none.

**Checks.** A `launch` can carry `check`, an argument list such as
`["python3", "tools/sweep-check.py"]` that Loom runs before each run, so a schedule pays for a
model turn only when there is work for one. Only a person may add a check: an agent's or an
unknown caller's `schedules.add` with `check` answers `forbidden`, told apart as under
[Callers](#agents-may-not-change-a-projects-mode). `post` and `notify` take no check.

- **Where.** It runs in the project's `workspace_root` as it was when the schedule was added. When
  the project is gone, the run fails with `no project with id '<project_id>'`, and when its root
  has changed, with `the project's root changed since the schedule was added`. The check does not
  run then.
- **What it gets.** The argument list is used as stored, never through a shell, and nothing from
  an event is filled into it. Its environment is the agent environment's allowlist (see
  [The agent's environment](#the-agents-environment)) plus `LOOM_SOCKET`, and never
  `LOOM_THREAD`. Its stdin is `/dev/null` and its stderr is dropped, so no reason holds either.
- **Limits.** A check that still runs, or whose children still hold its stdout open, 60 s after it
  started is killed with its whole process group, and the run fails with `check ran over 60 s`.
  One that prints more than 65,536 bytes to stdout is killed the same way, and the run fails with
  `check printed over 65536 bytes`.
- **What it says.**
  - Exit 0 with nothing but whitespace on stdout launches with the schedule's text, or for an
    event trigger the filled text.
  - Exit 0 with stdout that is one JSON object whose `text` is a non-empty string, such as
    `{"text": "Sweep: LM-12 is ready."}`, launches with that text as printed: nothing in it is
    filled.
  - Exit 0 with any other stdout fails the run with
    `check printed no JSON object with a non-empty text`.
  - Any exit above 0 means there is nothing to do. The run is `skipped_check` with
    `check exited with <code>`, nothing launches, and no event is sent. A check that crashes,
    such as a Python traceback with exit 1, reads as a skip too; its row keeps the code.
  - A program that can't start fails the run with `cannot run <program>: <reason>`, and one
    killed by a signal Loom did not send fails it with `check was killed by signal <n>`.
- **Order.** For a clock trigger the Overlap rule comes first, so a busy run is `skipped_busy`
  and its check does not run; then the check; then the launch. For an event trigger the skips
  (`own`, `hops`, `rate`) come first, so a skipped event runs no check. For a schedule with a
  check, `rate_max` counts its `fired`, `skipped_check` and `failed` runs, so matching events run
  its check at most `rate_max` times in 60 minutes; a schedule without a check counts its fired
  runs only.
- **The thread.** A late run puts its late line before the check's text too. The thread's title
  is the schedule's `title`, else the first non-empty line of the text it launches with, and the
  run's `schedule.fired` holds that text, without the late line.
- **One at a time.** The scheduler runs checks one after another. While a check runs, other
  schedules and event triggers wait, so a slow check delays them by up to 60 s.
- **After a restart.** When Loom stops while a check runs, the run has no row yet, so the check
  may run again after the restart. Its launch keeps its command id (see No run twice below), so
  the launch still happens once.
- **Who it is.** A check runs with no `LOOM_THREAD`, so a `loom` call it makes counts as the
  person's, `projects.set_mode` included. So a check should run a program agents can't change:
  an agent that can write in the project's root can change a script the check runs from there.

**Late runs.** A run is late when it starts more than 60 s after it was due; exactly 60 s is on
time. A late `post` or `launch` sends its text after a first line and a blank line:

```text
This run is late: it was due at 2026-10-24T22:20:00.000+00:00.

Look at the login test again.
```

Every late run, `notify` too, has `late: true` in its `schedule.fired` event.

**Missed runs.** A run is missed when Loom was not running at its time, or the machine slept.
The first pass after the server starts, or after the clock jumps, runs each schedule at most
once, never a burst:

- An `at` runs once, however late, and says it is late.
- An `interval` runs once, and its next run is `everyMs` after that.
- A `fixed_time` run more than 10 minutes late is skipped and logged (`skipped_late`), and the
  schedule goes on at its next time. One exactly 10 minutes late still runs, late.

**Overlap.** For a clock trigger, before a `post` or `launch` run, the scheduler gets the thread
the schedule's last fired run posted into or launched. When that thread is `queued`, `starting`
or `running`, the run is skipped and logged (`skipped_busy`), not queued. For a `post`, a turn
someone else started in the thread counts too. `notify` runs are never skipped this way.

**Event triggers.** An `event` trigger runs its schedule's action once for each event that
matches it (§15 Event triggers):

- **Topic.** A topic of `thread.settled`, `thread.failed`, `request.opened` or `schedule.fired`
  matches events of that type. Any other topic matches [`signal`](#signal) events with that
  `topic`.
- **The event's thread** is its `thread_id`, or for a signal, its `by`. The scheduler looks it up
  with `threads.get`; a thread that no longer exists counts as none.
- **Project.** With `project_id`, an event matches only when its project is that one: a
  signal's `project_id`; else its thread's project; else, for a `schedule.fired` with no thread,
  the project of the schedule that fired; else none, which never matches.
- **Match.** The event's payload is a signal's `payload`, or any other event's `data`. With
  `match`, an event matches only when each field of `match` is in the payload with an equal JSON
  value. Two values are equal when their compact JSON with sorted keys is the same text, so `1`
  and `true`, and `1` and `1.0`, differ. A field the payload lacks never matches, also when
  `match` asks for null.
- **Filling.** A matching event's text has `{{event.id}}` replaced with the event's id, and
  `{{payload.<field>}}` (a field of letters, digits, `_` and `-`) with that payload field: a
  string as it is, a number, bool, list or object as its compact JSON, and a missing or null
  field as nothing. Each value is cut to its first 2,000 characters, and the values of one text
  together to 8,000 (§11): values fill in the text's order, and once 8,000 characters are filled,
  a value is cut to what is left and later placeholders fill nothing. The schedule's own text is
  never cut. A filled value is not read again, so `{{event.id}}` inside a payload stays as it is,
  and so does any other `{{…}}`. Clock runs fill nothing.
- **Skips.** A matching event is skipped, checked in this order, and each skip is logged with a
  [`trigger.skipped`](#triggerskipped) event:
  - `own`: its thread was launched by this schedule (its `origin` is `schedule:<schedule id>`), or
    it is this schedule's own `schedule.fired`;
  - `hops`: its hops (see [Cause chains](#cause-chains)) are `hops_max` or more, so with the
    default 8, an event with hops 8 is skipped and one with hops 7 runs;
  - `rate`: the schedule has `rate_max` counted runs in the last 60 minutes (a run exactly 60
    minutes old no longer counts). Its `fired` runs count, and for a schedule with a check also
    its `skipped_check` and `failed` runs (see Checks). The first such skip in 60 minutes also
    sends a `notify` [`schedule.fired`](#schedulefired), with the schedule's thread (or none) and
    the text `Schedule <schedule id> fired <rate_max> times in the last hour, so it skipped event
    <event id>.`, where a schedule with a check says `ran` in place of `fired`. So a schedule
    sends at most one such notify an hour.
- **Running.** A `post` sends the filled text with `threads.send`, `mode: "queue"` and the
  event's id as `cause`. A `launch` calls `threads.launch` with the filled text, the event's id as
  `cause`, `origin` `schedule:<schedule id>`, and a title from the schedule's `title`, else the
  filled text's first non-empty line, cut at 80 characters. So what it starts has the event's
  hops + 1. A `notify` makes no call. The run's `schedule.fired` holds the filled text, `cause`
  and `hops`. A `launch` whose check printed a text uses that text in place of the filled one
  (see Checks).
- **No overlap rule, never late.** Each matching event runs, even while the last thread is still
  going; `rate_max`, `hops_max` and a concurrency key are what bound a burst. An event run has no
  late line and `late: false`.
- **The cursor.** Each event schedule keeps the id of the last event it handled. It starts at the
  newest event when the schedule is added, so an older event never runs it. Events are handled
  oldest first, and for each event the schedules oldest first. After a restart, each matching
  event after a schedule's cursor runs once, and one at or before it never runs again. Events are
  kept 30 days (§4), so a schedule catches up on at most that much.
- **Failures.** A run whose call fails with a Loom error is logged as `failed`, and the schedule
  goes on with the next event. So is a `post` or `launch` whose text is not valid UTF-8, such as a
  filled payload string with an unpaired surrogate (`"\ud800"` in the JSON) that an agent's stream
  carried in: that is a failed call, not a failure of the scheduler. Its row keeps the error's
  type name, `UnicodeEncodeError`, and the event is not tried again, so a check, when the schedule
  has one, runs only once for it. When the scheduler itself fails (the store, say), the schedule
  stays at the event before and tries it again after 5 s.

**Runs.** Each run is a row in the `schedule_runs` table of `loom.db`: when it was due, when it
ran, whether it was late, the thread it posted into or launched, its outcome, and for an event
trigger the event it ran for (`event_id`, with the event's time as when it was due). Rows older
than 30 days are deleted each time the server starts, and removing a schedule deletes its rows.
No `v1` call reads them.

| Outcome | When |
|---|---|
| `fired` | The run posted, launched or notified. Only these, and an event trigger's first `skipped_rate` in an hour, send `schedule.fired`. |
| `skipped_late` | A `fixed_time` run more than 10 minutes late. |
| `skipped_busy` | A `post` or `launch` of a clock trigger whose last thread is still going (see Overlap). |
| `skipped_check` | A launch whose check exited with a code above 0. The row keeps `check exited with <n>`. |
| `skipped_own` | An event from a thread the schedule launched, or the schedule's own `schedule.fired` (see Event triggers). |
| `skipped_hops` | An event whose hops reached the trigger's `hops_max`. |
| `skipped_rate` | An event past the trigger's `rate_max` in the last hour. |
| `failed` | The call failed, for example because the thread was settled, or a launch's check failed with one of the reasons under Checks. The row keeps the error message, cut at 500 characters. The run is not tried again; the schedule goes on at its next time, or with its next event. |

**No run twice.** A `post` or `launch` run calls with the command id `schedule:<schedule
id>:<due>`, with `<due>` in ISO 8601, UTC, or for an event trigger `schedule:<schedule
id>:event:<event id>`. When Loom stops after the call and before the run's
row is written, the run is tried again with the same id, so the server returns the first answer
instead of posting or launching again (see [Command ids](#command-ids-and-safe-retries)). A
restart never repeats a run.

**Pausing.** A paused schedule stays paused: `v1` has no call to resume it (§8). To run it again,
remove it and add it again.

### `schedules.add`

Adds a schedule (§7). See [How schedules run](#how-schedules-run) for the triggers and actions.

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. |
| `trigger` | object, required | An `at`, `interval`, `fixed_time` or `event` trigger. |
| `text` | string, required | Not empty. What it posts, launches with or notifies. |
| `action` | string | `post` (default), `launch` or `notify`. |
| `thread_id` | string | For `post`, the thread to post into; for `notify`, the thread it is about. Default: the caller's own thread. Not with `launch`. |
| `project_id` | string | Required for `launch`. With a thread, it must be the thread's project, which is the default. |
| `title` | string | Not empty. For `launch`, the title of each thread it starts. |
| `concurrency_key` | string | Only with `launch`. 1 to 200 characters; each run passes it to `threads.launch`. Default: no key. |
| `on_busy` | string | Only with `launch` and `concurrency_key`: `"queue"` (default) or `"coalesce"`, passed to `threads.launch`. |
| `settle` | string | Only with `launch`: `"on_result"`, passed to `threads.launch`. Default: each thread goes `idle` after its result. |
| `runner` | string | Only with `launch`: `"claude"`, `"codex"` or `"t3"`, passed to `threads.launch`. Default: `claude`. |
| `model` | string | Only with `launch`. Not empty; passed to `threads.launch`. Default: the agent's own model. |
| `workspace` | object | Only with `launch`: `{"strategy": "root"}`, the project's main checkout, or `{"strategy": "worktree", "base": "..."}`, a new worktree on a new branch for each run, with an optional `base` (see [Workspaces](#workspaces)); passed to `threads.launch`. `branch` is refused, because a fixed branch exists after the first run and every later run would fail; so are `path` and `existing_worktree`. Default: a new worktree. |
| `check` | array of strings | Only with `launch`, and only from a person: the program and its arguments, 1 to 64 strings, each valid text with no lone UTF-16 surrogate, the first not empty and none with a NUL character, at most 4,096 bytes as compact UTF-8 JSON. It runs in the project's root before each run (see Checks under [How schedules run](#how-schedules-run)). Default: no check. |

A param given as null is refused. The thread and the project must exist when the schedule is
added.

**Result:** the new [schedule](#schedule). Its `by` is the caller's thread, or null for a person,
and its `next_run` is its first due time, or null for an `event` trigger. A schedule due already,
such as an `at` in the past, runs right after the answer. An `event` trigger keeps only its own
fields.

**Errors:**

| Problem | Code | Message |
|---|---|---|
| A missing or bad `id` | `invalid` | `id must be a string of 1 to 200 characters` |
| No `trigger` | `invalid` | `trigger is required` |
| `trigger` is not an object | `invalid` | `trigger must be an object` |
| No `trigger.type` | `invalid` | `trigger.type is required` |
| A `webhook` trigger | `invalid` | `webhook triggers are not served yet` |
| Another `trigger.type` | `invalid` | `trigger.type must be one of at, interval, fixed_time, event` |
| No `at`, `everyMs` or `timeOfDay` for its type | `invalid` | `trigger.<field> is required` |
| A bad `at` | `invalid` | `trigger.at must be an ISO 8601 date and time` |
| A bad `everyMs` | `invalid` | `trigger.everyMs must be an integer from 60000 to 31536000000` |
| A bad `timeOfDay` | `invalid` | `trigger.timeOfDay must be H:MM or HH:MM, from 0:00 to 23:59` |
| `weekdays` is null | `invalid` | `trigger.weekdays must not be null` |
| A bad `weekdays` | `invalid` | `trigger.weekdays must be a list of integers from 0 (Sunday) to 6 (Saturday)` |
| No `topic` for an `event` trigger, or a null one | `invalid` | `trigger.topic is required` |
| A `topic` that is not a string or not a valid signal topic, or a Loom event type other than the four, such as `turn.text` or `signal` | `invalid` | `trigger.topic must be a signal topic or one of thread.settled, thread.failed, request.opened, schedule.fired` |
| The trigger's `project_id`, `match`, `hops_max` or `rate_max` is null | `invalid` | `trigger.<field> must not be null` |
| The trigger's `project_id` is not a string | `invalid` | `trigger.project_id must be a string` |
| `match` is not an object | `invalid` | `trigger.match must be a JSON object` |
| `match` has more than 20 fields | `invalid` | `trigger.match must have at most 20 fields` |
| `match` is over 4,096 bytes as compact UTF-8 JSON | `invalid` | `trigger.match must be at most 4096 bytes as JSON` |
| `hops_max` is not an integer from 1 to 8 | `invalid` | `trigger.hops_max must be an integer from 1 to 8` |
| `rate_max` is not an integer from 1 to 30 | `invalid` | `trigger.rate_max must be an integer from 1 to 30` |
| No `text` | `invalid` | `text is required` |
| An empty or non-string `text` | `invalid` | `text must be a non-empty string` |
| A bad `action` | `invalid` | `action must be one of post, launch, notify` |
| `action`, `thread_id`, `project_id` or `title` is null | `invalid` | `<field> must not be null` |
| `thread_id` or `project_id` is not a string | `invalid` | `<field> must be a string` |
| An empty or non-string `title` | `invalid` | `title must be a non-empty string` |
| A `post` from a person without `thread_id` | `invalid` | `thread_id is required to post from outside a thread` |
| A `launch` with `thread_id` | `invalid` | `thread_id does not go with launch` |
| A `launch` without `project_id` | `invalid` | `project_id is required to launch` |
| `concurrency_key`, `on_busy`, `settle`, `runner`, `model`, `workspace` or `check` without `action: "launch"` | `invalid` | `<field> goes only with launch`, naming the first given in that order |
| `concurrency_key`, `on_busy`, `settle`, `runner`, `model` or `workspace` is null | `invalid` | `<field> must not be null` |
| A non-string, empty or longer `concurrency_key` | `invalid` | `concurrency_key must be a string of 1 to 200 characters` |
| A bad `on_busy` | `invalid` | `on_busy must be one of queue, coalesce` |
| `on_busy` without `concurrency_key` | `invalid` | `on_busy needs concurrency_key` |
| A bad `settle` | `invalid` | `settle must be one of on_result` |
| A bad `runner` | `invalid` | `runner must be one of claude, codex, t3` |
| An empty or non-string `model` | `invalid` | `model must be a non-empty string` |
| `workspace` is not an object | `invalid` | `workspace must be an object` |
| No `workspace.strategy`, or one that is not `root` or `worktree`, `existing_worktree` included | `invalid` | `workspace.strategy must be one of root, worktree` |
| Another key in `workspace`, such as `branch` or `path` | `invalid` | `workspace.<key> does not go with a schedule`, naming the first such key |
| `workspace.base` with strategy `root` | `invalid` | `workspace.base goes only with strategy worktree` |
| An empty `workspace.base`, one that is not a string, starts with `-` or holds a NUL character | `invalid` | `workspace.base must be a non-empty string that does not start with - and has no NUL` |
| `check` is null | `invalid` | `check must not be null` |
| `check` is not a list of 1 to 64 strings, its first is empty, or one holds a NUL character | `invalid` | `check must be a list of 1 to 64 strings, the first not empty, with no NUL` |
| A string in `check` is not valid text, such as one with a lone UTF-16 surrogate (`"\ud800"` in the JSON) | `invalid` | `check arguments must be valid text` |
| `check` is over 4,096 bytes as compact UTF-8 JSON | `invalid` | `check must be at most 4096 bytes as JSON` |
| `check` from an agent thread, or from a caller the server can't tell (see [Callers](#agents-may-not-change-a-projects-mode)) | `forbidden` | `agent threads may not add a schedule with a check` |
| `project_id` is not the thread's | `invalid` | `project_id is not the thread's project` |
| The thread does not exist | `not_found` | `no thread with id '<thread_id>'` |
| The project, or the trigger's `project_id`, does not exist | `not_found` | `no project with id '<project_id>'` |
| The `id` was used for another call | `conflict` | `id was already used for <call>` |

```json
{"v": "v1", "call": "schedules.add", "params": {"id": "c3", "trigger": {"type": "interval", "everyMs": 3600000}, "text": "Run the tests and report what fails.", "thread_id": "8a63…"}}
{"ok":true,"result":{"id":"2cbf…","trigger":{"type":"interval","everyMs":3600000},"action":"post","text":"Run the tests and report what fails.","thread_id":"8a63…","project_id":"demo-repo","title":null,"concurrency_key":null,"on_busy":null,"settle":null,"runner":null,"model":null,"workspace":null,"check":null,"by":null,"paused":false,"next_run":"2026-10-24T23:31:13.320+00:00","created_at":"2026-10-24T22:31:13.320+00:00"}}
```

Added just after midnight on Sunday in Stockholm, a weekday stand-up at 9:00 is next due on
Monday at 08:00 UTC, because the clocks go back an hour that night:

```json
{"v": "v1", "call": "schedules.add", "params": {"id": "c4", "trigger": {"type": "fixed_time", "timeOfDay": "9:00", "weekdays": [1, 2, 3, 4, 5]}, "text": "Write the stand-up notes.", "action": "launch", "project_id": "demo-repo", "title": "Stand-up notes"}}
{"ok":true,"result":{"id":"0a5f…","trigger":{"type":"fixed_time","timeOfDay":"9:00","weekdays":[1,2,3,4,5]},"action":"launch","text":"Write the stand-up notes.","thread_id":null,"project_id":"demo-repo","title":"Stand-up notes","concurrency_key":null,"on_busy":null,"settle":null,"runner":null,"model":null,"workspace":null,"check":null,"by":null,"paused":false,"next_run":"2026-10-26T08:00:00.000+00:00","created_at":"2026-10-24T22:31:13.342+00:00"}}
```

```json
{"v": "v1", "call": "schedules.add", "params": {"id": "e11", "trigger": {"type": "interval", "everyMs": 3600000}, "text": "x"}}
{"ok":false,"error":{"code":"invalid","message":"thread_id is required to post from outside a thread"}}
```

In another run with a project `demo`, a schedule that launches a thread for each
`factory.run.status` signal about `demo` with `"to": "done"`, and two refused ones:

```json
{"v": "v1", "call": "schedules.add", "params": {"id": "c5", "trigger": {"type": "event", "topic": "factory.run.status", "project_id": "demo", "match": {"to": "done"}}, "text": "Land run {{payload.run}}: it is {{payload.to}} (event {{event.id}}).", "action": "launch", "project_id": "demo", "settle": "on_result"}}
{"ok":true,"result":{"id":"4ec6…","trigger":{"type":"event","topic":"factory.run.status","project_id":"demo","match":{"to":"done"}},"action":"launch","text":"Land run {{payload.run}}: it is {{payload.to}} (event {{event.id}}).","thread_id":null,"project_id":"demo","title":null,"concurrency_key":null,"on_busy":null,"settle":"on_result","runner":null,"model":null,"workspace":null,"check":null,"by":null,"paused":false,"next_run":null,"created_at":"2026-10-25T05:07:40.889+00:00"}}
{"v": "v1", "call": "schedules.add", "params": {"id": "c6", "trigger": {"type": "event", "topic": "turn.text"}, "text": "x", "action": "notify"}}
{"ok":false,"error":{"code":"invalid","message":"trigger.topic must be a signal topic or one of thread.settled, thread.failed, request.opened, schedule.fired"}}
{"v": "v1", "call": "schedules.add", "params": {"id": "c6", "trigger": {"type": "event", "topic": "demo.done", "hops_max": 9}, "text": "x", "action": "notify"}}
{"ok":false,"error":{"code":"invalid","message":"trigger.hops_max must be an integer from 1 to 8"}}
```

A launch every hour that runs a `t3` thread on `sonnet` in `demo`'s main checkout, and one
refused because it names a branch:

```json
{"v": "v1", "call": "schedules.add", "params": {"id": "c7", "trigger": {"type": "interval", "everyMs": 3600000}, "text": "Sweep the queue.", "action": "launch", "project_id": "demo", "runner": "t3", "model": "sonnet", "workspace": {"strategy": "root"}}}
{"ok":true,"result":{"id":"23aa…","trigger":{"type":"interval","everyMs":3600000},"action":"launch","text":"Sweep the queue.","thread_id":null,"project_id":"demo","title":null,"concurrency_key":null,"on_busy":null,"settle":null,"runner":"t3","model":"sonnet","workspace":{"strategy":"root"},"check":null,"by":null,"paused":false,"next_run":"2026-11-08T02:41:45.646+00:00","created_at":"2026-11-08T01:41:45.646+00:00"}}
{"v": "v1", "call": "schedules.add", "params": {"id": "c8", "trigger": {"type": "interval", "everyMs": 3600000}, "text": "x", "action": "launch", "project_id": "demo", "workspace": {"strategy": "worktree", "branch": "sweep"}}}
{"ok":false,"error":{"code":"invalid","message":"workspace.branch does not go with a schedule"}}
```

A person's launch every hour in `demo`'s main checkout that runs a check first, so it launches
only when the check says so:

```json
{"v": "v1", "call": "schedules.add", "params": {"id": "c9", "trigger": {"type": "interval", "everyMs": 3600000}, "text": "Sweep the queue.", "action": "launch", "project_id": "demo", "workspace": {"strategy": "root"}, "check": ["python3", "tools/sweep-check.py", "--project", "demo"]}}
{"ok":true,"result":{"id":"7b57…","trigger":{"type":"interval","everyMs":3600000},"action":"launch","text":"Sweep the queue.","thread_id":null,"project_id":"demo","title":null,"concurrency_key":null,"on_busy":null,"settle":null,"runner":null,"model":null,"workspace":{"strategy":"root"},"check":["python3","tools/sweep-check.py","--project","demo"],"by":null,"paused":false,"next_run":"2026-11-08T03:19:33.876+00:00","created_at":"2026-11-08T02:19:33.876+00:00"}}
```

### `schedules.list`

Lists schedules, oldest first. Paused schedules and `at` schedules that have run are listed too,
until they are removed.

| Param | Type | |
|---|---|---|
| `thread_id` | string | Only schedules with this `thread_id`. |
| `project_id` | string | Only schedules with this `project_id`. An unknown one gives `[]`. |

**Result:** a list of [schedules](#schedule).

**Errors:** `invalid` when a filter is null (`thread_id must not be null`) or not a string
(`thread_id must be a string`).

```json
{"v": "v1", "call": "schedules.list", "params": {"project_id": "demo"}}
{"ok":true,"result":[{"id":"403b…","trigger":{"type":"fixed_time","timeOfDay":"9:00","weekdays":[1,2,3,4,5]},"action":"launch","text":"Write the stand-up notes.","thread_id":null,"project_id":"demo","title":"Stand-up notes","concurrency_key":null,"on_busy":null,"settle":null,"runner":null,"model":null,"workspace":null,"check":null,"by":null,"paused":false,"next_run":"2026-10-26T08:00:00.000+00:00","created_at":"2026-10-24T22:33:10.399+00:00"}]}
```

### `schedules.pause`

Stops a schedule: it runs no more, and keeps its row and its runs. There is no resume in `v1`; to
run it again, remove it and add it again. Pausing a paused schedule changes nothing.

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. |
| `schedule_id` | string, required | |

**Result:** the [schedule](#schedule), with `paused: true` and `next_run: null`.

**Errors:** `not_found` (`no schedule with id '<schedule_id>'`); `invalid` when `schedule_id` is
missing (`schedule_id is required`) or not a string (`schedule_id must be a string`).

```json
{"v": "v1", "call": "schedules.pause", "params": {"id": "c8", "schedule_id": "2cbf…"}}
{"ok":true,"result":{"id":"2cbf…","trigger":{"type":"interval","everyMs":3600000},"action":"post","text":"Run the tests and report what fails.","thread_id":"8a63…","project_id":"demo-repo","title":null,"concurrency_key":null,"on_busy":null,"settle":null,"runner":null,"model":null,"workspace":null,"check":null,"by":null,"paused":true,"next_run":null,"created_at":"2026-10-24T22:31:13.320+00:00"}}
```

### `schedules.remove`

Deletes a schedule and its runs. The `schedule.fired` events it sent stay in the event log.

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. |
| `schedule_id` | string, required | |

**Result:** the [schedule](#schedule) as it was before it was removed.

**Errors:** `not_found` (`no schedule with id '<schedule_id>'`); `invalid` when `schedule_id` is
missing (`schedule_id is required`) or not a string (`schedule_id must be a string`).

```json
{"v": "v1", "call": "schedules.remove", "params": {"id": "c9", "schedule_id": "2cbf…"}}
{"ok":true,"result":{"id":"2cbf…","trigger":{"type":"interval","everyMs":3600000},"action":"post","text":"Run the tests and report what fails.","thread_id":"8a63…","project_id":"demo-repo","title":null,"concurrency_key":null,"on_busy":null,"settle":null,"runner":null,"model":null,"workspace":null,"check":null,"by":null,"paused":true,"next_run":null,"created_at":"2026-10-24T22:31:13.320+00:00"}}
```

```json
{"v": "v1", "call": "schedules.remove", "params": {"id": "c10", "schedule_id": "2cbf…"}}
{"ok":false,"error":{"code":"not_found","message":"no schedule with id '2cbf…'"}}
```

### `t3_threads.list`

Lists the threads of a project in the T3 app: any T3 thread, not only those Loom started (see
[T3 threads](#t3-threads)).

These rules hold for all five `t3_threads.*` calls:

- They need `loom t3 pair` once, and reach T3 with the same pairing and origin check as a `t3`
  thread.
- A `project_id` names a Loom project. Loom uses the T3 project whose workspace root is that
  project's `workspace_root`, and never creates one. A `thread_id` is T3's own thread id, such as
  `mcp:<uuid>`; Loom checks only that it is a string of 1 to 200 characters.
- Loom calls T3's tool of the same name (`t3_thread_list` for `t3_threads.list`, and so on) with
  each param given under T3's camelCase name (`title_contains` as `titleContains`), and leaves
  out a param not given. Before it, a `project_id` costs a `t3_project_list` to find the T3
  project, and an agent's send a `t3_thread_read` (see
  [Agents may not send to a wider T3 thread](#agents-may-not-send-to-a-wider-t3-thread)). The
  params are checked in the table's order before Loom calls T3, and a bad one calls nothing. An
  optional param sent as null is `invalid`, with its type's message.
- The result is T3's answer object as T3 gives it, unchanged, with T3's camelCase fields.
  Those fields are T3's, not Loom's, so `v1`'s stability (§8, [Versions](#versions)) does not
  cover them: Loom only ever adds to its own fields, and T3 may change its own.
- Each call ends within 25 s (`CALL_LIMIT`), below the client's 30 s answer timeout. When it runs
  out the answer is `failed`, `t3: timeout: T3 did not answer within 25 s`. Each request to T3
  also has its own 10 s limit, `t3: timeout: T3 did not answer within 10 s`. A send or an
  interrupt that T3 got may still happen after a timeout, and a retry with the same `id` doesn't
  repeat it (see [Command ids](#command-ids-and-safe-retries)).
- T3's errors: `not_found` with `t3: no T3 project at <path>` or
  `t3: thread_not_found: <T3's message>`; else `failed` with the one-line reason, such as
  `t3: not paired (run loom t3 pair)`, `t3: T3 is not running at the paired address`, a timeout,
  `t3: unreachable: <error>` or `t3: <code>: <message>` (see the reasons under
  [T3 threads](#t3-threads)).

| Param | Type | |
|---|---|---|
| `project_id` | string, required | The Loom project whose T3 project to list. It is required because T3's tool does not say what a caller without a project gets. |
| `statuses` | array of strings | Only threads with one of these T3 statuses, such as `running`. At most 10; Loom passes the values on as given. |
| `title_contains` | string | Only threads whose title holds this text. |
| `limit` | int | At most this many threads, 1 to 100. |
| `cursor` | int | 0 or more: where the next page starts, the cursor an earlier answer gave. |

**Result:** T3's `t3_thread_list` answer, as above.

**Errors:** `not_found` for an unknown project (`no project with id '<project_id>'`, with no call
to T3) or `t3: no T3 project at <path>`; `invalid` for `project_id is required`,
`project_id must be a string`, `statuses must be a list of at most 10 strings`,
`title_contains must be a string`, `limit must be an integer from 1 to 100` or
`cursor must be an integer of 0 or more`; `failed` as above.

```json
{"v": "v1", "call": "t3_threads.list", "params": {"project_id": "demo"}}
{"ok":false,"error":{"code":"failed","message":"t3: not paired (run loom t3 pair)"}}
```

```json
{"v": "v1", "call": "t3_threads.list", "params": {"project_id": "nope"}}
{"ok":false,"error":{"code":"not_found","message":"no project with id 'nope'"}}
```

### `t3_threads.search`

Searches the threads in the T3 app for a text.

| Param | Type | |
|---|---|---|
| `query` | string, required | Not empty. |
| `project_id` | string | Only the T3 project with this Loom project's root. Without it Loom sends T3 no project, and T3's tool says it then searches every T3 project. |
| `limit` | int | At most this many threads, 1 to 50. |

**Result:** T3's `t3_thread_search` answer, unchanged, with T3's fields (see
[`t3_threads.list`](#t3_threadslist)); `v1`'s stability does not cover them.

**Errors:** `invalid` for `query is required`, `query must be a non-empty string`,
`project_id must be a string` or `limit must be an integer from 1 to 50`; `not_found` with a
`project_id`, as for `t3_threads.list`; `failed` for T3's errors and the 25 s `CALL_LIMIT`, as
there.

Against a server that is paired, while T3 is not running:

```json
{"v": "v1", "call": "t3_threads.search", "params": {"query": "hello"}}
{"ok":false,"error":{"code":"failed","message":"t3: T3 is not running at the paired address"}}
```

### `t3_threads.read`

Reads a T3 thread's messages or its activity, a page at a time.

| Param | Type | |
|---|---|---|
| `thread_id` | string, required | A T3 thread id, 1 to 200 characters. |
| `view` | string | `messages` or `activity`. Default: T3's. |
| `after_position` | int | 0 or more: only the items after this position. |
| `limit` | int | At most this many items, 1 to 100. |
| `item_id` | string | Read this one item. |
| `text_offset` | int | 0 or more: where to go on in an item's text that T3 cut short. |

**Result:** T3's `t3_thread_read` answer, unchanged, with T3's fields (see
[`t3_threads.list`](#t3_threadslist)); `v1`'s stability does not cover them. With T3 0.1.2 the
`activity` view answered `{thread, recentRuns, items, nextPosition, hasMore}` (§6.1 Events).

**Errors:** `invalid` for `thread_id is required`,
`thread_id must be a string of 1 to 200 characters`, `view must be one of messages, activity`,
`after_position must be an integer of 0 or more`, `limit must be an integer from 1 to 100`,
`item_id must be a string` or `text_offset must be an integer of 0 or more`; `not_found` with
`t3: thread_not_found: <T3's message>`; `failed` for T3's other errors and the 25 s
`CALL_LIMIT`, as under [`t3_threads.list`](#t3_threadslist).

```json
{"v": "v1", "call": "t3_threads.read", "params": {"thread_id": "x", "limit": 0}}
{"ok":false,"error":{"code":"invalid","message":"limit must be an integer from 1 to 100"}}
```

```json
{"v": "v1", "call": "t3_threads.read", "params": {"thread_id": "mcp:7d2b…"}}
{"ok":false,"error":{"code":"not_found","message":"t3: thread_not_found: Thread mcp:7d2b… is no longer available."}}
```

### `t3_threads.send`

Sends a message into a T3 thread, as T3's own `t3_thread_send` does. A send from an agent's
thread into a T3 thread with a wider permission mode is refused (see
[Agents may not send to a wider T3 thread](#agents-may-not-send-to-a-wider-t3-thread)).

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. It becomes T3's `clientRequestId` (see [Command ids](#command-ids-and-safe-retries)). |
| `thread_id` | string, required | A T3 thread id, 1 to 200 characters. |
| `message` | string, required | Not empty. |
| `mode` | string | What happens when a turn is running: `steer` (default) adds it to the running turn, `queue` sends it after the turn, `interrupt` stops the turn and then sends it. Loom sends them to T3 as `steer`, `queue` and `restart`: `interrupt` is T3's `restart`. |

**Result:** T3's `t3_thread_send` answer, unchanged, with T3's fields (see
[`t3_threads.list`](#t3_threadslist)); `v1`'s stability does not cover them. With T3 0.1.2 it was
`{threadId, messageId, runId, status, delivery}`. A retry with the same `id` answers the same
`messageId` and `runId` and enters no second message.

**Errors:** `invalid` for `id must be a string of 1 to 200 characters`, `thread_id is required`,
`thread_id must be a string of 1 to 200 characters`, `message is required`,
`message must be a non-empty string` or `mode must be one of steer, queue, interrupt`;
`forbidden` from the send guard, with
`a thread may not send to a T3 thread whose permission mode is wider than its own` or
`cannot tell the permission mode of this thread or the T3 thread`; `not_found` with
`t3: thread_not_found: <T3's message>`; `failed` for T3's other errors and the 25 s
`CALL_LIMIT`, as under [`t3_threads.list`](#t3_threadslist).

```json
{"v": "v1", "call": "t3_threads.send", "params": {"id": "c1", "thread_id": "mcp:0c1e…", "message": "Reply with the single word ok.", "mode": "queue"}}
{"ok":true,"result":{"threadId":"mcp:0c1e…","messageId":"message:mcp:client%3A5a8f…:thread-send:9b3d…","runId":"run:thread:mcp%3A0c1e…:ordinal:1","status":"starting","delivery":"started"}}
```

### `t3_threads.interrupt`

Interrupts the running turn of a T3 thread, as T3's own `t3_thread_interrupt` does.

| Param | Type | |
|---|---|---|
| `id` | string, required | Command id. It becomes T3's `clientRequestId` (see [Command ids](#command-ids-and-safe-retries)). |
| `thread_id` | string, required | A T3 thread id, 1 to 200 characters. |
| `reason` | string | Why, at most 2,000 characters. |

**Result:** T3's `t3_thread_interrupt` answer, unchanged, with T3's fields (see
[`t3_threads.list`](#t3_threadslist)); `v1`'s stability does not cover them. With T3 0.1.2 it was
`{threadId, runId, status: "interrupt_requested"}`, and a retry with the same `id` gave the same
answer and no second interrupt.

**Errors:** `invalid` for `id must be a string of 1 to 200 characters`, `thread_id is required`,
`thread_id must be a string of 1 to 200 characters` or
`reason must be a string of at most 2000 characters`; `not_found` with
`t3: thread_not_found: <T3's message>`; `failed` for T3's other errors and the 25 s
`CALL_LIMIT`, as under [`t3_threads.list`](#t3_threadslist).

```json
{"v": "v1", "call": "t3_threads.interrupt", "params": {"id": "c4", "thread_id": "mcp:0c1e…"}}
{"ok":true,"result":{"threadId":"mcp:0c1e…","runId":"run:thread:mcp%3A0c1e…:ordinal:2","status":"interrupt_requested"}}
```

When T3 does not answer:

```json
{"v": "v1", "call": "t3_threads.interrupt", "params": {"id": "v1", "thread_id": "mcp:x"}}
{"ok":false,"error":{"code":"failed","message":"t3: timeout: T3 did not answer within 10 s"}}
```

## Events

Every change of a thread's state or audience, every turn's text and tool calls, every turn's
result, every message that entered a thread's conversation, every permission request that opened
or closed, every schedule run that fired, every signal and every event an event trigger skipped
is an event, with an id that only grows. Read them with [`threads.events`](#threadsevents). The
state in `threads.get` is the truth; events are a log to follow, kept 30 days (§4 Events).

```json
{"id": 5, "type": "turn.tool", "at": "2026-10-24T18:47:13.004+00:00", "thread_id": "3f2a…", "data": {"tool_use_id": "toolu_fake_1", "name": "Bash", "input": {"command": "true", "description": "Fake tool call 1"}}}
```

| Field | Type | |
|---|---|---|
| `id` | int | Grows by one or more with each event. |
| `type` | string | One of the fourteen types below. |
| `at` | string | ISO 8601, UTC, with milliseconds. |
| `thread_id` | string or null | |
| `data` | object | Depends on `type`. |

A turn in the log runs `thread.state` (`running`), `turn.started`, `message.entered` for the
message that starts the turn, any number of `turn.tool` and `turn.text`, `turn.result`, then
`thread.state` (`idle`). A message steered into the running turn adds its own `message.entered`
mid-turn, before the turn's shared `turn.result`. A turn the agent starts by itself, with no
message (Claude does when a task it left in the background ends), runs `turn.started`, then
`thread.state` (`running`), any number of `turn.tool` and `turn.text`, `turn.result`, then
`thread.state` (`idle`), with no `message.entered`. A turn that asks for permission also holds
`request.opened`, then `thread.state` with `waiting: true`, and later `request.closed`, then
`thread.state` with `waiting: false`. Text in events is written by the agent: show it as text,
never as markup or terminal codes (§11). A client should skip event types it does not know.

### `thread.state`

The thread's state changed, or its `waiting` flag or `reason` did.

| Field | Type | |
|---|---|---|
| `state` | string | The new state. |
| `waiting` | bool | |
| `reason` | string | Only when there is one: `stopping`, or why it failed. |

```json
{"id": 29, "type": "thread.state", "at": "2026-10-24T18:47:37.072+00:00", "thread_id": "3f2a…", "data": {"state": "idle", "waiting": false, "reason": "stopping"}}
```

### `thread.failed`

The thread failed; it comes right after the `thread.state` event with state `failed`. A thread
whose agent process keeps exiting mid-turn fails with the reason
`exited mid-turn after 3 continuations in 5 minutes` (see [`threads.send`](#threadssend)).

| Field | Type | |
|---|---|---|
| `reason` | string | |

```json
{"id": 37, "type": "thread.failed", "at": "2026-10-24T18:53:55.140+00:00", "thread_id": "5b7e…", "data": {"reason": "the project's root is not the top of a git repo"}}
```

### `thread.settled`

The thread settled; it comes right after the `thread.state` event with state `settled`. It is
sent for every settle: by [`threads.settle`](#threadssettle), of a failed thread too, and on a
result for a thread launched with `settle: "on_result"` (see Settle on result under
[`threads.launch`](#threadslaunch)).

| Field | Type | |
|---|---|---|
| `result` | string | Only when the thread settled on its result: the result's text, cut to its first 2,000 characters, or `""` when the result had no text. |

A thread launched with `"settle": "on_result"` and the message `The nightly build is green.`,
which the test agent repeats as its result:

```json
{"id": 26, "type": "thread.settled", "at": "2026-10-25T01:28:20.771+00:00", "thread_id": "f162…", "data": {"result": "The nightly build is green."}}
```

A settle by `threads.settle`:

```json
{"id": 10, "type": "thread.settled", "at": "2026-10-25T01:28:18.517+00:00", "thread_id": "008a…", "data": {}}
```

### `thread.updated`

The thread's audience changed, by [`threads.update`](#threadsupdate). An update to the audience
the thread already has sends none.

| Field | Type | |
|---|---|---|
| `audience` | string | The new audience, `person` or `agent`. |
| `previous_audience` | string | The audience it had before. |

Both fields are always there.

```json
{"id": 17, "type": "thread.updated", "at": "2026-10-24T23:48:49.036+00:00", "thread_id": "0844…", "data": {"audience": "person", "previous_audience": "agent"}}
```

### `turn.started`

The agent started a turn. Its `data` is `{}`.

```json
{"id": 4, "type": "turn.started", "at": "2026-10-24T18:47:12.997+00:00", "thread_id": "3f2a…", "data": {}}
```

### `turn.text`

Text the agent wrote.

| Field | Type | |
|---|---|---|
| `text` | string | |

```json
{"id": 6, "type": "turn.text", "at": "2026-10-24T18:47:13.010+00:00", "thread_id": "3f2a…", "data": {"text": "Make the login test pass."}}
```

### `turn.tool`

The agent called a tool.

| Field | Type | |
|---|---|---|
| `tool_use_id` | string | The agent's own id for this tool call. |
| `name` | string | The tool, such as `Bash`. |
| `input` | object | The tool's input, as the agent sent it. |

```json
{"id": 5, "type": "turn.tool", "at": "2026-10-24T18:47:13.004+00:00", "thread_id": "3f2a…", "data": {"tool_use_id": "toolu_fake_1", "name": "Bash", "input": {"command": "true", "description": "Fake tool call 1"}}}
```

### `turn.result`

The turn ended.

| Field | Type | |
|---|---|---|
| `state` | string | `completed`, `failed` or `stopped`. |
| `text` | string | The agent's final text, when it gave one. |
| `reason` | string | When there is one: `exited` when the agent process ended during the turn, `restart` when `loom serve` stopped during the turn, `stop` when a stop cut the turn. |

```json
{"id": 7, "type": "turn.result", "at": "2026-10-24T18:47:13.017+00:00", "thread_id": "3f2a…", "data": {"state": "completed", "text": "Make the login test pass."}}
```

### `message.entered`

A message reached the agent's conversation. Until its `message.entered`, a client shows the post
as waiting to go in (queued, which is not the thread state `queued`); after it, as entered.

| Field | Type | |
|---|---|---|
| `command_id` | string | The message's command id: the `id` of the [`threads.send`](#threadssend) call; `<id>:message` for the first message of `threads.launch` or `threads.delegate`; `<child thread id>:result` for a task's result posted to its parent; `<thread id>:continuation:<n>` for the message that resumes a thread after its agent process exited mid-turn. |
| `text` | string | The message. |

A Claude thread sends it when Claude replays the message into its conversation. So a message
steered into a running turn enters mid-turn and shares that turn's `turn.result`, and a `queue`
or `interrupt` message enters when its own turn starts. A runner that cannot steer (Codex)
emits it when the message starts its turn, right after `turn.started`. A message that never
enters sends none: one cancelled by a stop or an interrupt, one whose turn failed before it
started, one handed to an agent process that then exited, or one that was live when `loom serve`
restarted.

Loom keeps a message it has not handed to the agent, through an exit or a restart too, and drops it
only for a stop or a settle (see [`threads.send`](#threadssend)). A message it has handed to the
agent enters in the turn it went into or not at all: Loom does not send it again. So a client ends
a post's queued state with no `message.entered`, and shows that the post did not go in, at the
first of these events after the call that sent the post was answered:

- `thread.state` with the reason `stopping`, or with the state `settled` or `failed`. A stop and a
  settle drop every message of the thread that has not entered, and a failed thread runs no turn
  until a person's message wakes it.
- `turn.result`, for a post that went into the running turn: one sent with `mode` `steer` (the
  default) while the send's result shows the thread `running` without the reason `stopping`, to a
  runner that can steer (Claude or T3; Codex can't), or one moved there by a
  [`threads.steer`](#threadssteer) that was answered `ok`. A message that goes into a turn enters
  before that turn's `turn.result` or not at all, so a post with no `message.entered` by then was
  cut off with its turn, whatever the result's `state` and `reason`.

Any other post (one sent with `mode` `queue` or `interrupt`, one sent while the thread was not
`running` or was stopping, or one sent to a Codex thread) waits in Loom for a turn of its own,
after an exit or a restart too, and enters when that turn starts: a `turn.result` or the state
`idle` before then does not end its queued state.

When a post's `message.entered` comes after its queued state ended, the client shows the post as
entered. That can happen for a steered message that reached the agent just as the turn ended, and
for the messages a failed thread kept, which go in when a person's message wakes it.

There are three known limits. A post that Loom handed to the agent to start a turn, when the agent
process exited or `loom serve` restarted before it entered, is lost with no event that names it:
its queued state ends only at the thread's next stop, settle or failure. A second
[`threads.stop`](#threadsstop) while the thread is still stopping drops the messages sent since the
first one with no new `thread.state`, so their queued state ends the same way. And Loom matches an
entry to the messages it handed to the same agent process by their text, oldest first: when a
message that never entered there, such as one cancelled by an interrupt, has the same text as a
later one, the later one's `message.entered` carries the earlier one's `command_id`. A client then
shows the earlier post as entered, and the later one gets no `message.entered`.

A launch's message, from the launch with id `c1`:

```json
{"id": 5, "type": "message.entered", "at": "2026-10-25T07:41:09.318+00:00", "thread_id": "9c1d…", "data": {"command_id": "c1:message", "text": "Make the login test pass."}}
```

A message sent with id `c4` in the default mode, `steer`, into the running turn:

```json
{"id": 9, "type": "message.entered", "at": "2026-10-25T07:41:21.904+00:00", "thread_id": "9c1d…", "data": {"command_id": "c4", "text": "Skip the slow tests for now."}}
```

### `request.opened`

The agent asks for permission to use a tool, and the thread is `waiting`: a `thread.state` event
(`running`, `waiting: true`) follows. Answer it with [`requests.respond`](#requestsrespond); with
no answer by `expires_at`, Loom denies it.

| Field | Type | |
|---|---|---|
| `request_id` | string | The id to answer with. |
| `tool_name` | string | |
| `input` | object | |
| `description` | string | Only when the agent gave one. |
| `expires_at` | string | When Loom denies the request if nobody has answered: the time it opened plus `request_timeout` seconds, ISO 8601, UTC, with milliseconds. Every new request has it; an event stored before Loom wrote it has none. |

```json
{"id": 18, "type": "request.opened", "at": "2026-10-25T03:06:10.979+00:00", "thread_id": "8408…", "data": {"request_id": "7ac9…", "tool_name": "Bash", "input": {"command": "echo spike-233 > a.txt", "description": "Write spike-233 to a.txt"}, "description": "Write spike-233 to a.txt", "expires_at": "2026-10-25T03:06:13.979+00:00"}}
```

Loom opens no request, and denies it at once with the message
`Loom could not open this request.`, when the thread is not `running`, is being stopped, or asks
with a `request_id` Loom already has, or when the asking agent process is no longer the thread's.
No `request.opened` is sent for it.

### `request.closed`

A request closed: a client answered it, nobody answered in time, or the thread left `running`
first. It is sent once for each request. When the thread is still `running` and has no other
open request, a `thread.state` event (`running`, `waiting: false`) follows. When a turn ends with
a request open, the events come as `turn.result`, `request.closed`, then `thread.state`.

| Field | Type | |
|---|---|---|
| `request_id` | string | |
| `decision` | string | `allow` or `deny`. |
| `reason` | string | Left out when a client answered. `timeout` when nobody answered by `expires_at`, `ended` when the thread left `running` with the request still open (see [`requests.respond`](#requestsrespond)). Both come with `deny`. |

```json
{"id": 20, "type": "request.closed", "at": "2026-10-25T03:06:11.045+00:00", "thread_id": "8408…", "data": {"request_id": "7ac9…", "decision": "allow"}}
```

A request nobody answered, with `request_timeout = 3`:

```json
{"id": 57, "type": "request.closed", "at": "2026-10-25T03:06:39.522+00:00", "thread_id": "9498…", "data": {"request_id": "3b6f…", "decision": "deny", "reason": "timeout"}}
```

### `schedule.fired`

A schedule's run fired: it posted, launched or notified (see
[How schedules run](#how-schedules-run)). It is sent once for each fired run, and never for a
run that was skipped or failed, except for the one `notify` an hour that an event trigger's
`rate_max` skip sends.

The event's `thread_id` is the thread the run posted into or launched. For a `notify` it is the
schedule's `thread_id`, or null when the schedule has none. This holds for an event trigger's
runs too, and for the `notify` its `rate_max` skip sends (see Event triggers under
[How schedules run](#how-schedules-run)).

| Field | Type | |
|---|---|---|
| `schedule_id` | string | |
| `action` | string | `post`, `launch` or `notify`. |
| `text` | string | The schedule's text, without the late line. For an event trigger's run, the text as filled from the event. For a launch whose check printed a text, that text. |
| `late` | bool | Always there. `true` when the run started more than 60 s after it was due (§7). Always `false` for an event trigger's run. |
| `by` | string | The agent thread that made the schedule. Left out when a person made it. |
| `cause` | int | Only for an event trigger's run, and its rate `notify`: the id of the event it ran for or skipped. |
| `hops` | int | Only with `cause`: that event's hops + 1 (see [Cause chains](#cause-chains)), the same as the thread a `launch` starts. |

An agent's reminder, added six minutes after its `at`, so it ran at once and late:

```json
{"id": 9, "type": "schedule.fired", "at": "2026-10-24T22:31:20.775+00:00", "thread_id": "8a63…", "data": {"schedule_id": "9370…", "action": "notify", "text": "Stand-up in five minutes.", "late": true, "by": "8a63…"}}
```

A person's `launch`, on time, names the thread it started:

```json
{"id": 18, "type": "schedule.fired", "at": "2026-10-24T22:32:00.039+00:00", "thread_id": "7865…", "data": {"schedule_id": "f842…", "action": "launch", "text": "Check the nightly build.\nSay what broke.", "late": false}}
```

An event trigger's `launch` (the `schedules.add` example `c5`) ran for the signal 212, and a
trigger with `rate_max` 1 skipped event 29, so it sent its one notify of the hour:

```json
{"id": 214, "type": "schedule.fired", "at": "2026-10-25T05:07:41.001+00:00", "thread_id": "0c9b…", "data": {"schedule_id": "4ec6…", "action": "launch", "text": "Land run LM-12: it is done (event 212).", "late": false, "cause": 212, "hops": 1}}
{"id": 35, "type": "schedule.fired", "at": "2026-10-25T05:07:04.354+00:00", "thread_id": null, "data": {"schedule_id": "71c0…", "action": "notify", "text": "Schedule 71c0… fired 1 times in the last hour, so it skipped event 29.", "late": false, "cause": 29, "hops": 2}}
```

### `signal`

A client emitted a signal with [`signals.emit`](#signalsemit). Its `thread_id` is always null.

| Field | Type | |
|---|---|---|
| `topic` | string | |
| `payload` | object | As emitted. |
| `hops` | int | Always there: 0 for a person's signal without a `cause`, else as [Cause chains](#cause-chains) says. |
| `project_id` | string | Only when one was given. |
| `key` | string | Only when one was given. |
| `cause` | int | The event behind it: the given `cause`, else the emitting thread's. Left out when there is none. |
| `by` | string | The Loom thread that emitted it. Left out for a person's. |

A person's signal caused by the agent's signal 10, so one hop more:

```json
{"id": 11, "type": "signal", "at": "2026-10-25T04:31:17.442+00:00", "thread_id": null, "data": {"topic": "pr.opened", "payload": {"pr": 15}, "hops": 2, "project_id": "demo-repo", "key": "pr-15", "cause": 10}}
```

A `person` follower of [`threads.events`](#threadsevents) never gets it (see the `audience`
filter there).

### `trigger.skipped`

An event trigger sends it when it skips an event that matches it (§15 Cause chains), once per
schedule and event; see Event triggers under [How schedules run](#how-schedules-run). Its
`thread_id` is null. The skip's run is logged as `skipped_<reason>`, and the schedule goes on with
the next event.

| Field | Type | |
|---|---|---|
| `schedule_id` | string | The schedule whose trigger skipped. |
| `event_id` | int | The event it skipped. |
| `reason` | string | `own` when the event came from a thread the schedule launched (or is its own `schedule.fired`), `hops` when the event's hops reached the trigger's `hops_max`, `rate` when the trigger reached `rate_max` counted runs in the last hour (see Event triggers under [How schedules run](#how-schedules-run)). The first is checked first. |

Two `launch` schedules on `thread.settled` start each other's next step, and each skips the
`thread.settled` of the threads it launched. Event 200 is where their chain stopped, at an event
with hops 8, and event 240 an `own` skip in a later chain:

```json
{"id": 200, "type": "trigger.skipped", "at": "2026-10-25T05:07:11.947+00:00", "thread_id": null, "data": {"schedule_id": "8a73…", "event_id": 198, "reason": "hops"}}
{"id": 240, "type": "trigger.skipped", "at": "2026-10-25T05:07:42.155+00:00", "thread_id": null, "data": {"schedule_id": "8a73…", "event_id": 238, "reason": "own"}}
```

A `person` follower never gets it.

## `loom serve`

```sh
loom serve [--socket PATH] [--data-dir DIR] [--config FILE]
python -m loom_service serve [--socket PATH] [--data-dir DIR] [--config FILE]
```

Both forms are the same server: `loom serve` replaces itself with `python -m loom_service serve`
(same interpreter, same options), and exits 2 with `loom: loom-service is not installed` when the
package is missing. `loom --socket PATH serve` passes `--socket` on too.

| Option | Default |
|---|---|
| `--socket` | `$XDG_RUNTIME_DIR/loom/api.sock`. With `XDG_RUNTIME_DIR` unset or empty and no `--socket`, it exits 2. |
| `--data-dir` | `$XDG_DATA_HOME/loom`, else `~/.local/share/loom`. Mode 0700. |
| `--config` | `$XDG_CONFIG_HOME/loom/config.toml`, else `~/.config/loom/config.toml`. A missing file means all defaults. |

The data dir holds the store `loom.db` (mode 0600), the `worktrees/` Loom makes, the
`agent-token` file you put there, the [`t3-client.json`](#t3-clientjson) that `loom t3 pair`
writes, and `t3/`, where Loom keeps each T3 thread's id (see [T3 threads](#t3-threads)). `loom.db` also holds the schedules and their runs (the
`schedules` and `schedule_runs` tables). The scheduler starts with the server, once it listens,
and stops when the server stops. Runs missed while the server was down follow the
[missed-run rules](#how-schedules-run) on the first pass after it starts.

### `config.toml`

Every key is optional. `agents_max`, `idle_after` and `request_timeout` are whole numbers of 1
or more; every other value is a string.

| Key | Default | |
|---|---|---|
| `claude_bin` | `claude` | The Claude Code program to run. |
| `claude_config_dir` | none | Given to the agent as `CLAUDE_CONFIG_DIR`. |
| `agent_base_url` | none | Given to the agent as `ANTHROPIC_BASE_URL`. |
| `permission_mode` | `auto` | The mode for projects with none; one of the [permission modes](#permission-modes). |
| `agents_max` | The available memory at start, less 2 GiB, divided by 350 MiB, at least 1 | How many agent processes may be live at once (§4). |
| `idle_after` | `1200` | Seconds a thread may stay `idle` before it goes to `sleeping`. Loom checks every 30 s. A thread whose agent still runs work it left in the background stays `idle`. |
| `request_timeout` | `600` | Seconds a permission request may stay open before Loom denies it (see [`requests.respond`](#requestsrespond)). Loom checks every second. |
| `codex_bin` | `codex` | The Codex program to run. When its directory holds `node`, that directory goes on the end of the agent's `PATH`. |
| `codex_home` | none | Given to Codex as `CODEX_HOME`. |
| `codex_token_env` | `CLIPROXY_API_KEY` | The variable that gives Codex the [`agent-token`](#agent-token), such as `OPENAI_API_KEY`. It must be a variable name that Loom does not set itself and not an `ANTHROPIC_` or `CLAUDE` one. |
| `t3_home` | `~/.t3` | T3's home. Loom reads `userdata/server-runtime.json` there for T3's address and version, and `userdata/settings.json` for its default model. |
| `t3_bin` | `<t3_home>/runtime/versions/<serverVersion>/t3` | The `t3` program that `loom t3 pair` and `loom t3 unpair` run. `<serverVersion>` comes from `server-runtime.json`. |

```toml
claude_bin = "/usr/local/bin/claude"
permission_mode = "auto-accept-edits"
agents_max = 8
idle_after = 1800
request_timeout = 300
```

An unknown key, a string key whose value is not a string, a bad mode or a TOML error stops the
server with exit 2, naming the file and the problem. So does an `agents_max`, `idle_after` or
`request_timeout` that is not a whole number of 1 or more (a string, a float, `true`, 0 or
less): `<path>: request_timeout must be a whole number of 1 or more`, with the key's name. So
does a `codex_token_env` that is not such a variable name.

### `agent-token`

`<data_dir>/agent-token` holds the agent's API token. Loom reads it each time it starts an agent
and gives it to Claude only as `ANTHROPIC_AUTH_TOKEN` in its environment (with `ANTHROPIC_API_KEY`
set empty). The file must be a regular file with mode 0600 (no group or other bits), at most
64 KiB, in UTF-8; the space around the token is dropped. When the file is missing or empty the
agent starts without a token. When it breaks a rule, the server writes one line
`loom: warning: not using <path>: <why>` to stderr, never the token, and starts the agent without
it.

Loom gives the same token to Codex only in the variable `codex_token_env` names (default
`CLIPROXY_API_KEY`), and never gives Codex the `ANTHROPIC_*` variables. A Codex that logs in on
its own (`codex login`) needs no token file.

### `t3-client.json`

`<data_dir>/t3-client.json` holds Loom's pairing with T3: one JSON object with `origin`,
`access_token`, `expires_at`, `session_id`, `client_id` and `scope`. `loom t3 pair` writes it with
mode 0600, and `loom t3 unpair` deletes it (see [`loom t3`](#loom-t3)). Loom reads it each time
it starts a T3 thread, with the same checks as `agent-token`: a regular file with mode 0600, at
most 64 KiB, in UTF-8. When it is missing, a T3 thread fails to start as not paired; when it
breaks a rule, the server writes one line `loom: warning: not using <path>: <why>` to stderr,
never the file's content, and the thread fails the same way.

The token goes only in the `Authorization` header of a request to the paired `origin`, a
loopback address, and only while T3's `server-runtime.json` names that same origin. It never goes
into a log, an argument, an event or a reason.

### The agent's environment

Each agent gets only `HOME`, `LANG`, `LOGNAME`, `PATH`, `SHELL`, `USER` and `XDG_RUNTIME_DIR` from
the server's environment, those that are set, plus:

- `LOOM_SOCKET`: the server's socket path, so the agent can call Loom.
- `LOOM_THREAD`: the agent's own thread id. A `LOOM_THREAD` in the server's own environment is
  never passed on.
- The Claude settings above (§6 Environment). A message never goes in the agent's arguments.
- For a Codex thread: `CODEX_HOME` from `codex_home` and the token in `codex_token_env`'s variable, with
  `codex_bin`'s directory appended to `PATH` when it holds `node`.

A T3 thread gets no environment from Loom, since T3 runs its agent. Loom never gives T3 the
`agent-token` or the `ANTHROPIC_*` variables.

### Codex threads

The runner value `codex` is served by `threads.launch` and `threads.delegate` (`--runner codex`
in the CLI).

A Codex thread's `id` is Loom's uuid, not Codex's session id. Codex picks its own thread id (its
`thread.started` line), which Loom keeps in `<data_dir>/codex/<loom thread id>`: the file is
named by Loom's thread id and holds Codex's thread id (the folder mode 0700, each file 0600).
Loom reads it to resume the thread after it sleeps or the server restarts.

Codex runs in the sandbox of the thread's permission mode:

| Mode | Sandbox |
|---|---|
| `approval-required` | `read-only` |
| `auto-accept-edits` | `workspace-write` |
| `auto` | `workspace-write` |
| `full-access` | `danger-full-access` |

Codex never asks, so its threads open no requests. A `steer` message to a running Codex thread
waits for the turn to end. `interrupt` ends the turn's process and leaves the thread `idle`. A
Codex thread's message enters its conversation when its turn starts: its `message.entered` comes
right after that turn's `turn.started`.

### T3 threads

The runner value `t3` is served by `threads.launch` and `threads.delegate` (`--runner t3` in the
CLI). It drives a thread in the T3 app that runs on this machine, through T3's MCP API, and needs
`loom t3 pair` once (see [`loom t3`](#loom-t3)).

- **Project.** Loom uses the T3 project whose workspace root is the project's path, and never
  creates one. With none, the thread fails with `t3: no T3 project at <path>`. Loom still makes
  the thread's workspace itself (see [Workspaces](#workspaces)); a worktree must be on a branch.
- **Thread id.** T3 picks its own id. Loom keeps it in `<data_dir>/t3/<loom thread id>` (the folder
  mode 0700, each file 0600) and reads it to resume the thread after it sleeps or the server
  restarts. A T3 thread that is gone or archived in T3 fails the resume, and so does one whose
  `runtimeMode` is wider than the thread's `permission_mode` (ranked as under
  [Permission modes](#permission-modes)), or is none of the four modes.
- **Model.** With no `model`, the thread uses T3's default model. A `model` of the form
  `<instance>/<model>` sets both; a bare model keeps the default's instance.
- **Permission prompts** are answered in T3's app, not through Loom: a T3 thread opens no
  requests and has no `request.opened` events. While a prompt is open the turn stays running.
- **Messages.** A `steer` message joins the running turn, and a `queue` message waits for it to
  end. `interrupt` asks T3 to interrupt the turn, which ends `stopped`, and the message then
  starts the next turn.
- **Events.** T3 sends no stream, so Loom asks it for new activity every second while a turn
  runs and every 15 s while the thread is idle. A turn the user starts in T3's app is seen too,
  with its `turn.started`, `message.entered`, `turn.text`, `turn.tool` and `turn.result`.
- **Sleep and stop.** T3 owns the agent. When a T3 thread sleeps, closes or the server stops,
  Loom only stops asking; the T3 thread is never stopped or archived. `threads.stop` interrupts
  a running turn.
- **Callers.** The agent runs under T3, not under Loom, so it has no `LOOM_THREAD`. When it calls
  Loom it counts as the user (see [Callers](#callers)).
- **Other T3 threads.** The `t3_threads.*` calls (see [`t3_threads.list`](#t3_threadslist))
  reach any T3 thread, not only those Loom started, through the same pairing and checks: the
  token goes only to the paired origin while `server-runtime.json` names it, and errors are the
  reasons below.

A failed start or turn gives one reason line, cut to 200 characters, with the token replaced by
`[redacted]`:

| Reason | When |
|---|---|
| `t3: not paired (run loom t3 pair)` | `t3-client.json` is missing, broken or expired, or T3 answers 401. |
| `t3: T3 is not running at the paired address` | `<t3_home>/userdata/server-runtime.json` is missing or names another address. |
| `t3: no T3 project at <path>` | No T3 project has the project's path as its root. |
| `t3: no model: <why>` | No `model` and no usable default in `<t3_home>/userdata/settings.json`. |
| `t3: git: <why>` | Git can't tell the workspace's checkout or branch, such as a detached worktree. |
| `t3: mode: <why>` | On a resume, the T3 thread's `runtimeMode` is wider than the thread's `permission_mode`, or is missing or none of the four modes. |
| `t3: timeout: ...`, `t3: unreachable: ...` | T3 did not answer within 10 s, or the connection failed. The call is not sent again, since T3 may have acted on it. |
| `t3: <code>: <message>` | T3's own error, such as `t3: thread_not_found: ...`. |

### Output and exit codes

- When it listens, it writes `loom: agents_max <n>` (the configured value, or the one it
  computed from the available memory) and then `loom: serving on <socket path>` to stderr.
- On SIGINT or SIGTERM (Ctrl-C) it stops taking connections, ends follow streams, stops the
  scheduler, closes every agent, removes the socket file, writes `loom: stopped` and exits 0.
  Threads keep their state in the store. On the next start, threads that were `running` or
  `idle` are `sleeping`; a turn that was cut off fails (`turn.result` with reason `restart`) and
  resumes with the continuation message, as under [`threads.send`](#threadssend); queued starts
  stay queued and then start. These starts, the resumes included, take slots in the queue's
  order, and only as many run at once as `agents_max` allows. A stop that was in progress ends
  there.
- A failure to start exits 2 with one line `loom: <reason>` on stderr: no socket path, a bad
  config, another server already answering on the socket, a path that exists and is not a
  socket, a store whose threads can't be recovered (`cannot recover the threads in <data dir>:
  <error>`), or a store whose schedules can't be opened (`cannot open the schedules in <data
  dir>: <error>`). A store whose threads can't be recovered leaves no socket file. A socket
  file nobody answers on is left over from an earlier run, and is replaced. With no
  `agents_max` in the config and no way to read the available memory (`MemAvailable` in
  `/proc/meminfo`, else `sysconf`), it exits 2 with
  `loom: cannot read the available memory; set agents_max in the config` and leaves no socket
  file.
- An error inside the scheduler's own work, such as a store failure while it records a run,
  goes to stderr as the line `loom: internal error in the scheduler` and its traceback, as a
  call's internal error does (see [Error codes](#error-codes)). The scheduler goes on with its
  next pass.

```text
$ loom serve
loom: no socket path: XDG_RUNTIME_DIR is not set, so pass --socket
```

## The `loom` CLI

`loom` is a client like any other: one command per served call. It comes with `loom-client`
(`uv run loom` in this repo, or `python -m loom_client`).

### Global options

They go before the command.

- `--socket PATH`: the socket. Default `LOOM_SOCKET` when set and not empty, else
  `$XDG_RUNTIME_DIR/loom/api.sock`.
- `--json`: print the call's `result` as one line of JSON. `threads events` prints one JSON event
  per line instead.

### Commands

| Command | Call |
|---|---|
| `loom serve [--socket PATH] [--data-dir DIR] [--config FILE]` | starts the server, see [`loom serve`](#loom-serve) |
| `loom install` | registers `loom-mcp` with Claude Code and Codex, see [`loom install`](#loom-install) |
| `loom t3 pair\|unpair\|status [--data-dir DIR] [--config FILE]` | pairs Loom with T3, removes the pairing or shows it, see [`loom t3`](#loom-t3) |
| `loom threads launch <project_id> <title> <message> [--workspace root\|worktree\|existing_worktree] [--branch B] [--base B] [--path P] [--runner R] [--model M] [--requests caller\|any] [--origin O] [--audience person\|agent] [--concurrency-key K] [--on-busy queue\|coalesce] [--settle on_result] [--cause EVENT_ID] [--id ID]` | `threads.launch` |
| `loom threads delegate <parent_id> <task> [--workspace ...] [--branch B] [--base B] [--path P] [--runner R] [--model M] [--concurrency-key K] [--on-busy queue\|coalesce] [--settle on_result] [--id ID]` | `threads.delegate` |
| `loom threads send <thread_id> <message> [--mode steer\|queue\|interrupt] [--cause EVENT_ID] [--id ID]` | `threads.send` |
| `loom threads steer <thread_id> <message_id> [--id ID]` | `threads.steer` |
| `loom threads list [--project P] [--audience person\|agent]` | `threads.list` |
| `loom threads get <thread_id>` | `threads.get` |
| `loom threads stop <thread_id> [--id ID]` | `threads.stop` |
| `loom threads settle <thread_id> [--id ID]` | `threads.settle` |
| `loom threads update <thread_id> --audience person\|agent [--id ID]` | `threads.update` |
| `loom threads events [--after N] [--thread T] [--audience person\|agent] [--follow]` | `threads.events` |
| `loom projects add <title> <path> [--mode M] [--id ID]` | `projects.add` |
| `loom projects set-mode <project_id> <mode> [--id ID]` | `projects.set_mode` |
| `loom projects remove <project_id> [--id ID]` | `projects.remove` |
| `loom projects list` | `projects.list` |
| `loom schedules add <text> (--at DATETIME \| --every SECONDS \| --time H:MM [--weekdays LIST] \| --event TOPIC [--event-project P] [--match JSON]) [--action post\|launch\|notify] [--thread T] [--project P] [--title T] [--check JSON] [--workspace root\|worktree [--base B]] [--runner R] [--model M] [--concurrency-key K] [--on-busy queue\|coalesce] [--settle on_result] [--id ID]` | `schedules.add` |
| `loom schedules list [--thread T] [--project P]` | `schedules.list` |
| `loom schedules pause <schedule_id> [--id ID]` | `schedules.pause` |
| `loom schedules remove <schedule_id> [--id ID]` | `schedules.remove` |
| `loom requests respond <request_id> allow\|deny [--message M] [--id ID]` | `requests.respond` |
| `loom signals emit <topic> [--payload JSON\|-] [--project P] [--key K] [--cause EVENT_ID] [--id ID]` | `signals.emit` |
| `loom t3-threads list <project_id> [--status S] [--title TEXT] [--limit N] [--cursor N]` | `t3_threads.list` |
| `loom t3-threads search <query> [--project P] [--limit N]` | `t3_threads.search` |
| `loom t3-threads read <thread_id> [--view messages\|activity] [--after N] [--limit N] [--item I] [--offset N]` | `t3_threads.read` |
| `loom t3-threads send <thread_id> <message> [--mode steer\|queue\|interrupt] [--id ID]` | `t3_threads.send` |
| `loom t3-threads interrupt <thread_id> [--reason R] [--id ID]` | `t3_threads.interrupt` |

- `loom project ...` is the same as `loom projects ...`, `loom schedule ...` as
  `loom schedules ...`, `loom request ...` as `loom requests ...`, `loom signal ...` as
  `loom signals ...`, and `loom t3_threads ...` as `loom t3-threads ...`.
- `t3-threads list` takes `--status` any number of times and sends the values as `statuses`, in
  order. `--title`, `--project`, `--view`, `--after`, `--item`, `--offset` and `--reason` send
  `title_contains`, `project_id`, `view`, `after_position`, `item_id`, `text_offset` and
  `reason`, and `--limit` and `--cursor` send `limit` and `cursor`; one not given is not sent.
  `--limit`, `--cursor`, `--after` and `--offset` take a whole number, else it is a usage error.
  The server checks the ranges and answers `invalid`, exit 1.
- `--branch` and `--base` go with `--workspace worktree`, `--path` and `--branch` with
  `--workspace existing_worktree`; any other mix is a usage error.
- `--audience` sends `audience`: on `threads launch` the new thread's audience, on `threads list`
  and `threads events` a filter (see [`threads.events`](#threadsevents) for which events it
  keeps). Without it, nothing is sent. `threads update` requires it.
- `projects add` makes a relative path absolute from the current directory.
- `schedules add` takes exactly one trigger option, else it is a usage error:
  - `--at DATETIME` sends `{"type": "at", "at": DATETIME}`, with the time as given.
  - `--every SECONDS`, a whole number of 1 or more, sends
    `{"type": "interval", "everyMs": SECONDS * 1000}`.
  - `--time H:MM` sends `{"type": "fixed_time", "timeOfDay": H:MM}`. With `--weekdays LIST`,
    comma-separated whole numbers with 0 for Sunday (as `1,2,3,4,5` for Monday to Friday), it
    also sends `"weekdays"`. `--weekdays` without `--time` is a usage error.
  - `--event TOPIC` sends `{"type": "event", "topic": TOPIC}`. With `--event-project P` it also
    sends `"project_id"`, and with `--match JSON`, a JSON object, `"match"`. Either of them
    without `--event`, or a `--match` that is not JSON or not an object, is a usage error.

  The server checks the values (the 60 s floor, weekdays 0 to 6, the form of the time) and
  answers `invalid`, exit 1. `--action`, `--thread`, `--project`, `--title`,
  `--concurrency-key`, `--on-busy` and `--settle` send `action`, `thread_id`, `project_id`,
  `title`, `concurrency_key`, `on_busy` and `settle`; one not given is not sent.
- `schedules add --check JSON` sends `check`, a JSON list: the program and its arguments, run in
  the project's root before each launch. Text that is not JSON, or JSON that is not a list of
  strings, is a usage error. The server checks the rest, and answers `forbidden`, exit 1, when
  the command runs in an agent's thread (`LOOM_THREAD` set; see
  [Callers](#agents-may-not-change-a-projects-mode)).
- A `<message>`, `<task>` or `<text>` of `-` is read from stdin to the end. Prefer it in scripts
  and agents: a message given as an argument shows in the `loom` process's command line, which
  other users on the machine can read. `t3-threads send` is the exception: it sends its
  `<message>` as given, `-` too, so its message always shows in the command line.
- `--id` sets the command id, to retry a call safely (see
  [Command ids](#command-ids-and-safe-retries)). Without it, each run sends a new one. When a
  write command fails with exit 3 after it reached Loom, stderr ends in `retry with --id <id>`,
  the id it sent (`LoomConnectionError.command_id`), so run the same command again with that
  `--id`.
- `requests respond` sends `message` only with `--message`; the agent gets it only with `deny`.
  `--message` is not read from stdin, so it shows in the `loom` process's command line.
- `signals emit` sends `payload` from `--payload`, a JSON object, or `{}` without it; a
  `--payload` of `-` is read from stdin. Text that is not JSON, or JSON that is not an object, is
  a usage error. `--project`, `--key` and `--cause` send `project_id`, `key` and `cause`.
- `--concurrency-key K`, `--on-busy queue|coalesce` and `--settle on_result` on
  `threads launch`, `threads delegate` and `schedules add` send `concurrency_key`, `on_busy` and
  `settle`. A flag not given sends nothing, and another `--on-busy` or `--settle` value is a
  usage error. The server checks the rest, such as `--on-busy` without `--concurrency-key` or the
  three on a schedule that does not launch, and answers `invalid`, exit 1 (see Concurrency keys and
  Settle on result under [`threads.launch`](#threadslaunch), and [`schedules.add`](#schedulesadd)).
  `schedules add` takes `--workspace`, `--base`, `--runner` and `--model` as `threads launch` does,
  and the server refuses `--branch`, `--path` and `existing_worktree` on a schedule.
- `--cause EVENT_ID` on `threads launch`, `threads send` and `signals emit` sends `cause` as an
  integer; without it no `cause` is sent. Text that is not an integer is a usage error; the
  server checks the rest (see [Cause chains](#cause-chains)).

### Examples

Each example ran against a real server; the output is the human form, without `--json`.

```text
$ loom projects add Demo .
demo  default  /home/me/src/demo  Demo
$ loom projects set-mode demo auto-accept-edits
demo  auto-accept-edits  /home/me/src/demo  Demo
$ loom projects list
demo  auto-accept-edits  /home/me/src/demo  Demo
$ loom threads launch demo "Fix the login test" "Make the login test pass." --workspace root
be2a…  queued  demo  Fix the login test
$ loom threads list --project demo
be2a…  idle  demo  Fix the login test
$ loom threads get be2a…
id: be2a…
title: Fix the login test
runner: claude
project_id: demo
workspace_path: /home/me/src/demo
branch: main
model: -
permission_mode: auto-accept-edits
state: idle
waiting: false
reason: -
parent_id: -
origin: -
created_at: 2026-10-24T18:54:07.454+00:00
$ echo "Also run the linter." | loom threads send be2a… - --mode queue
be2a…  idle  demo  Fix the login test
$ loom threads events --thread be2a… --after 46
47 2026-10-24T18:54:08.678+00:00 be2a… turn.started
48 2026-10-24T18:54:08.682+00:00 be2a… turn.tool Bash {"command": "true", "description": "Fake tool call 2"} toolu_fake_2
49 2026-10-24T18:54:08.687+00:00 be2a… turn.text Also run the linter.\n
50 2026-10-24T18:54:08.692+00:00 be2a… turn.result completed Also run the linter.\n
51 2026-10-24T18:54:08.692+00:00 be2a… thread.state idle
$ loom threads delegate be2a… "Review the fix."
bd48…  queued  demo  Review the fix.
$ loom threads stop be2a…
be2a…  idle  demo  Fix the login test  stopping
$ loom threads settle bd48…
bd48…  settled  demo  Review the fix.
$ loom projects remove demo
loom: conflict: the project still has a live thread
$ loom threads settle be2a…
be2a…  settled  demo  Fix the login test
$ loom projects remove demo
demo  auto-accept-edits  /home/me/src/demo  Demo
```

Schedules, in another run with a project `demo`, at 00:33 on a Sunday in Stockholm (22:33 UTC
on Saturday). The `--at` time was five minutes in the past, so that reminder ran at once, late:

```text
$ loom threads launch demo "Fix the login test" "Make the login test pass." --workspace root
f6c4…  queued  demo  Fix the login test
$ loom schedules add "Run the tests and report what fails." --every 3600 --thread f6c4…
bc65…  2026-10-24T23:33:10.311+00:00  post  every 3600s  f6c4…  -  -  Run the tests and report what fails.
$ loom schedules add "Write the stand-up notes." --time 9:00 --weekdays 1,2,3,4,5 --action launch --project demo --title "Stand-up notes"
403b…  2026-10-26T08:00:00.000+00:00  launch  9:00 on 1,2,3,4,5  demo  -  -  Stand-up notes
$ loom schedules add "Stand-up in five minutes." --at 2026-10-25T00:28 --action notify
e6c4…  2026-10-24T22:28:00.000+00:00  notify  at 2026-10-25T00:28  -  -  -  Stand-up in five minutes.
$ loom schedules list
bc65…  2026-10-24T23:33:10.311+00:00  post  every 3600s  f6c4…  -  -  Run the tests and report what fails.
403b…  2026-10-26T08:00:00.000+00:00  launch  9:00 on 1,2,3,4,5  demo  -  -  Stand-up notes
e6c4…  done  notify  at 2026-10-25T00:28  -  -  -  Stand-up in five minutes.
$ loom threads events --after 8
9 2026-10-24T22:33:10.492+00:00 - schedule.fired e6c4… notify late Stand-up in five minutes.
$ loom schedules pause bc65…
bc65…  paused  post  every 3600s  f6c4…  -  -  Run the tests and report what fails.
$ loom schedules remove bc65…
bc65…  paused  post  every 3600s  f6c4…  -  -  Run the tests and report what fails.
$ loom schedules add "Ping." --every 30 --action notify
loom: invalid: trigger.everyMs must be an integer from 60000 to 31536000000
$ loom schedules add "Ping." --every 60
loom: invalid: thread_id is required to post from outside a thread
```

An event trigger, in the run of the `schedules.add` example `c5`. The first signal matches it,
the second does not, and event 2 is its run:

```text
$ loom schedules add 'Run {{payload.to}} for {{event.id}}' --event demo.done --match '{"to":"done"}' --action notify
bda8…  active  notify  on demo.done  -  -  -  Run {{payload.to}} for {{event.id}}
$ loom signals emit demo.done --payload '{"to":"done","run":"LM-12"}' --project demo
1 2026-10-25T05:06:42.640+00:00 - signal demo.done demo 0 {"to": "done", "run": "LM-12"}
$ loom signals emit demo.done --payload '{"to":"open"}'
3 2026-10-25T05:06:42.815+00:00 - signal demo.done 0 {"to": "open"}
$ loom threads events
1 2026-10-25T05:06:42.640+00:00 - signal demo.done demo 0 {"to": "done", "run": "LM-12"}
2 2026-10-25T05:06:42.678+00:00 - schedule.fired bda8… notify 1 1 Run done for 1
3 2026-10-25T05:06:42.815+00:00 - signal demo.done 0 {"to": "open"}
```

Audiences, in another run with a project `demo-repo`, an agent thread `0844…` and a thread
`31d4…` launched with `"audience": "person"`. Event 31 is a `notify` with no thread, so every
filter keeps it:

```text
$ loom threads list
0844…  idle  demo-repo  Fix the login test
31d4…  idle  demo-repo  Plan the week
$ loom threads list --audience person
31d4…  idle  demo-repo  Plan the week
$ loom threads update 0844… --audience person
0844…  idle  demo-repo  Fix the login test
$ loom threads list --audience person
0844…  idle  demo-repo  Fix the login test
31d4…  idle  demo-repo  Plan the week
$ loom threads events --audience person --after 30
31 2026-10-24T23:49:06.312+00:00 - schedule.fired cba9… notify late Stand-up in five minutes.
32 2026-10-24T23:49:20.137+00:00 0844… thread.updated person
$ loom threads update 0844…
usage: loom threads update [-h] --audience {person,agent} [--id ID] thread_id
loom threads update: error: the following arguments are required: --audience
```

Signals and causes, in the run of the [`signals.emit`](#signalsemit) examples, with the agent's
signal 10 and its thread `92fa…` at hops 1. A signal is one event line. `--id s1` twice gives
the same event, and the send raises `92fa…` to the hops of its cause:

```text
$ loom signals emit pr.opened --payload '{"pr":15}' --project demo-repo --key pr-15 --cause 10
11 2026-10-25T04:31:17.442+00:00 - signal pr.opened demo-repo pr-15 2 {"pr": 15}
$ loom --json signal emit pr.opened --payload '{"pr":15}' --id s1
{"id": 12, "type": "signal", "at": "2026-10-25T04:31:17.659+00:00", "thread_id": null, "data": {"topic": "pr.opened", "payload": {"pr": 15}, "hops": 0}}
$ loom signal emit pr.opened --payload '{"pr":15}' --id s1
12 2026-10-25T04:31:17.659+00:00 - signal pr.opened 0 {"pr": 15}
$ echo '{"pr": 16}' | loom signals emit pr.opened --payload -
13 2026-10-25T04:31:18.012+00:00 - signal pr.opened 0 {"pr": 16}
$ loom signals emit pr.opened --payload '[16]'
usage: loom signals emit [-h] [--payload JSON] [--project PROJECT] [--key KEY]
                         [--cause EVENT_ID] [--id ID]
                         topic
loom signals emit: error: --payload must be a JSON object
$ loom signals emit pr.opened --cause 0
loom: invalid: cause must be an event id
$ loom threads launch demo-repo "Review PR 15" "Review PR 15." --workspace root --cause 11
92e7…  queued  demo-repo  Review PR 15
$ loom threads send 92fa… "PR 15 was opened." --mode queue --cause 11
92fa…  idle  demo-repo  Plan the next step
$ loom threads get 92fa…
id: 92fa…
title: Plan the next step
runner: claude
project_id: demo-repo
workspace_path: /home/me/src/demo
branch: main
model: -
permission_mode: auto
state: idle
waiting: false
reason: -
parent_id: -
origin: -
audience: agent
concurrency_key: -
settle: -
cause: 11
hops: 3
created_at: 2026-10-25T04:31:06.869+00:00
$ loom schedules add "Stand-up in five minutes." --at 2026-10-25T05:00 --action notify
171d…  2026-10-25T04:00:00.000+00:00  notify  at 2026-10-25T05:00  -  -  -  Stand-up in five minutes.
$ loom threads events --audience person --after 10
28 2026-10-25T04:31:25.925+00:00 - schedule.fired 171d… notify late Stand-up in five minutes.
$ loom threads events --audience agent --after 10
11 2026-10-25T04:31:17.442+00:00 - signal pr.opened demo-repo pr-15 2 {"pr": 15}
12 2026-10-25T04:31:17.659+00:00 - signal pr.opened 0 {"pr": 15}
13 2026-10-25T04:31:18.012+00:00 - signal pr.opened 0 {"pr": 16}
14 2026-10-25T04:31:25.328+00:00 92e7… thread.state queued
…
27 2026-10-25T04:31:25.712+00:00 92fa… thread.state idle
28 2026-10-25T04:31:25.925+00:00 - schedule.fired 171d… notify late Stand-up in five minutes.
```

`threads events` printed events 15 to 26 there too, the two threads' turns; they are left out.

Permission requests, in another run with `request_timeout = 3` in the config. The agent asks to
run a Bash command; the first answer denies it, and the second comes too late. The second thread
gets no answer, so Loom denies its request after 3 s:

```text
$ loom projects add Demo . --mode approval-required
demo  approval-required  /home/me/src/demo  Demo
$ loom threads launch demo "Clean the build" "Ask for permission." --workspace root --requests caller
e3b3…  queued  demo  Clean the build
$ loom threads list
e3b3…  running waiting  demo  Clean the build
$ loom requests respond 2038… deny --message "Not now."
e3b3…  running  demo  Clean the build
$ loom request respond 2038… allow
loom: conflict: request 2038… is closed
$ loom threads events --after 5
6 2026-10-25T03:09:43.444+00:00 e3b3… request.opened 2038… Bash Write spike-233 to a.txt {"command": "echo spike-233 > a.txt", "description": "Write spike-233 to a.txt"}
7 2026-10-25T03:09:43.444+00:00 e3b3… thread.state running waiting
8 2026-10-25T03:09:44.250+00:00 e3b3… request.closed 2038… deny
9 2026-10-25T03:09:44.250+00:00 e3b3… thread.state running
10 2026-10-25T03:09:44.318+00:00 e3b3… turn.text The tool call was denied.
11 2026-10-25T03:09:44.382+00:00 e3b3… turn.result completed The tool call was denied.
12 2026-10-25T03:09:44.382+00:00 e3b3… thread.state idle
$ loom threads launch demo "Clean the build" "Ask for permission." --workspace root
8ed2…  queued  demo  Clean the build
$ loom threads events --after 17
18 2026-10-25T03:09:45.692+00:00 8ed2… request.opened a1ea… Bash Write spike-233 to a.txt {"command": "echo spike-233 > a.txt", "description": "Write spike-233 to a.txt"}
19 2026-10-25T03:09:45.692+00:00 8ed2… thread.state running waiting
20 2026-10-25T03:09:48.922+00:00 8ed2… request.closed a1ea… deny timeout
21 2026-10-25T03:09:48.922+00:00 8ed2… thread.state running
22 2026-10-25T03:09:48.947+00:00 8ed2… turn.text The tool call was denied.
23 2026-10-25T03:09:48.971+00:00 8ed2… turn.result completed The tool call was denied.
24 2026-10-25T03:09:48.972+00:00 8ed2… thread.state idle
```

The `t3-threads` commands, in another run, against a server that was not paired with T3 at first.
Then it had a `t3-client.json` whose origin T3's `server-runtime.json` did not name, and last an
origin where nothing answered:

```text
$ loom projects add demo repo
demo  default  /home/me/src/repo  demo
$ loom t3-threads list demo
loom: failed: t3: not paired (run loom t3 pair)
$ loom t3-threads list nope
loom: not_found: no project with id 'nope'
$ loom t3-threads read x --limit 0
loom: invalid: limit must be an integer from 1 to 100
$ LOOM_THREAD=not-a-thread loom t3-threads send mcp:x hi
loom: forbidden: cannot tell the permission mode of this thread or the T3 thread
$ loom t3-threads search hello
loom: failed: t3: T3 is not running at the paired address
$ loom --json t3-threads interrupt mcp:x --id v1
{"error": {"code": "failed", "message": "t3: timeout: T3 did not answer within 10 s"}}
loom: failed: t3: timeout: T3 did not answer within 10 s
```

### Following events

`loom threads events` without `--follow` prints every event after `--after` (default 0), asking
page after page until a page holds fewer than 1,000, and exits. With `--follow` it goes on
printing new events until you stop it with Ctrl-C (exit 130) or the server goes away. Then it
exits 3 and says where to resume:

```text
$ loom threads events --follow --after 80
81 2026-10-24T18:48:32.639+00:00 1abc… turn.result completed Make the login test pass.
82 2026-10-24T18:48:32.639+00:00 1abc… thread.state idle
loom: lost the connection to Loom at /run/user/1000/loom/api.sock after event 82; resume with --after 82
```

Run it again with `--after 82` to go on with nothing missed or repeated. With `--json`, each line
is the event object, so any language can follow Loom by reading the CLI's stdout:

```json
{"id": 51, "type": "turn.tool", "at": "2026-10-24T18:48:12.644+00:00", "thread_id": "9a03…", "data": {"tool_use_id": "toolu_fake_3", "name": "Bash", "input": {"command": "true", "description": "Fake tool call 3"}}}
```

### Output

- With `--json`, stdout gets the result as one line of JSON, or one line per event.
- Without it, a short human form, with two spaces between fields. A thread is one line: id,
  state (and `waiting`), project, title, and the reason when there is one. `threads get` prints
  one `field: value` line per field, and a `t3-threads` command one per top-level field of T3's
  answer, with a nested value as JSON. A project is one line: id, mode (or `default`), root and
  title. A schedule is one line: id, state (`paused` when paused, `active` for an `event`
  trigger, else its `next_run`, else `done`), action, trigger (`at <at>`, `every <seconds>s`,
  `<timeOfDay>`, `<timeOfDay> on <weekdays>` or `on <topic>`), the thread or else the project it
  targets, its runner, its model, and its title, else its text. An event is one line: id, time,
  thread (or `-`), type and its data fields, with single spaces. A null prints as `-`. A field an
  event lacks is left out: a `request.closed` line shows `request_id`, `decision` and, when it has
  one, `reason` (`request.closed r1 deny timeout`). A `request.opened` line shows `request_id`,
  `tool_name`, `description` and `input`, not `expires_at`. A `signal` line shows `topic`,
  `project_id`, `key`, `hops` and `payload`, and a `trigger.skipped` line `schedule_id`, `event_id`
  and `reason`. `signals emit` prints its event as one such line.
- Agent-written text is shown as text: each control character (newline and tab too, DEL and the
  C1 range) prints as an escape such as `\n`, `\t` or `\x1b`, so each event is one line. Each
  invisible format character (Unicode category Cf, such as the right-to-left override U+202E or
  the zero-width space U+200B) and the line and paragraph separators U+2028 and U+2029 print as
  escapes too, as `\u202e` (`\U` and eight hex digits above U+FFFF). Each text is cut at 2,000
  characters and then marked `…`; `--json` prints it whole.

### Exit codes

`loom serve`, `loom install` and `loom t3` have their own; see their sections.

| Code | When |
|---|---|
| 0 | Done. |
| 1 | The API answered `ok: false`, or `schedules add` found that Loom did not store a param it sent (see [`Client`](#client)). stderr gets `loom: <code>: <message>`; with `--json`, stdout also gets `{"error": {"code": ..., "message": ...}}`. |
| 2 | A usage error: an unknown command, a missing argument, an option outside its choices. |
| 3 | Loom can't be reached, the connection dropped or the answer broke the protocol. stderr gets `loom: <what happened>`; a lost follow adds `resume with --after <last event id>`, and a write command whose connection was lost after it reached Loom adds `retry with --id <the id it sent>`. |
| 130 | Ctrl-C, without a traceback. |
| 141 | stdout was closed before the output ended, for example piped to `head`; nothing goes to stderr. |

```text
$ loom --json threads get nope
{"error": {"code": "not_found", "message": "no thread with id 'nope'"}}
loom: not_found: no thread with id 'nope'
$ loom --socket /tmp/nothing.sock threads list
loom: cannot reach Loom at /tmp/nothing.sock: No such file or directory
```

### `loom install`

```sh
uv run loom install
```

`loom install` registers [`loom-mcp`](#loom-mcp) as the MCP server `loom` with Claude Code at
user scope and with Codex, so every agent you run, under Loom or not, gets Loom's tools (§9). It
takes no options and needs no running server.

The command it registers is `<python> -m loom_mcp`, where `<python>` is the interpreter
`loom install` runs under. With `uv run` that is this checkout's `.venv` python, so run it from
the checkout you keep, not from a worktree you will remove. When `loom_mcp` can't be found it
exits 2 with `loom: loom-mcp is not installed` and runs nothing.

It registers in the homes its own environment names. Loom's agents use the `claude_config_dir`
and `codex_home` of [`loom serve`'s config](#configtoml), so when those keys are set, run it with
the same values:

```sh
CLAUDE_CONFIG_DIR=<claude_config_dir> CODEX_HOME=<codex_home> uv run loom install
```

| Agent | Config file it reads | `loom` missing | `loom` there but different |
|---|---|---|---|
| Claude Code | `$CLAUDE_CONFIG_DIR/.claude.json` when `CLAUDE_CONFIG_DIR` is set and not empty, else `$HOME/.claude.json` | `claude mcp add --scope user loom -- <python> -m loom_mcp` | `claude mcp remove --scope user loom`, then the add |
| Codex | `$CODEX_HOME/config.toml` when `CODEX_HOME` is set and not empty, else `$HOME/.codex/config.toml` | `codex mcp add loom -- <python> -m loom_mcp`, then the `env_vars` write | `codex mcp remove loom`, then the add, then the `env_vars` write |

- Claude's entry is `mcpServers.loom`. It matches when its `command` and `args` are the
  registered command. `loom install` only reads Claude's file; `claude` writes it. A file that
  is missing or not JSON counts as no entry.
- Codex's entry is the `[mcp_servers.loom]` table. It matches when its `command` and `args` are
  the registered command and its `env_vars` is
  `["LOOM_THREAD", "LOOM_SOCKET", "XDG_RUNTIME_DIR"]`. Codex passes an MCP server only its
  table's `env` and `env_vars`, and `loom-mcp` needs these three to know its thread and find the
  socket. `codex mcp add` can't set `env_vars`, so `loom install` writes that line into the
  table itself, as its last key, before any sub-table such as `[mcp_servers.loom.env]`. An
  entry with the right command but other `env_vars` gets only this write, and `codex` doesn't
  run.
- The `env_vars` write changes only that line and keeps the rest of the file, comments
  included. It checks that the new text parses to the same config plus `env_vars`, then
  replaces the file through a temp file in the same folder, with the old file's permission
  bits. When it can't make the change that way (for example a `loom` entry written inline
  under `[mcp_servers]`), it writes nothing and fails with `codex: cannot set env_vars in
  <path>`.
- A `config.toml` that doesn't parse is left as it is: `codex: cannot read <path>: <reason>`,
  and `codex` doesn't run.
- A second run changes nothing. When both entries match, no `claude` or `codex` runs, no file
  is written, and each agent prints `loom is already registered`.
- `claude` and `codex` are looked up on `PATH`. One that isn't there is skipped. They run with
  argument lists, at most 60 s each, and get only these variables from `loom install`'s
  environment, those that are set: `PATH`, `HOME`, `USER`, `LOGNAME`, `SHELL`, `LANG`,
  `LC_ALL`, `LC_CTYPE`, `TERM`, `TMPDIR`, `TZ`, `XDG_CONFIG_HOME`, `XDG_DATA_HOME`,
  `XDG_CACHE_HOME`, `XDG_RUNTIME_DIR`, `CLAUDE_CONFIG_DIR` and `CODEX_HOME`.

Each agent prints one line. These go to stdout:

- `<agent>: registered loom`
- `<agent>: loom is already registered`
- `<agent>: not found, skipped`

Failures go to stderr, and the other agent still runs:

- `<agent>: <command> failed (exit <n>): <detail>`, with the command's words (such as
  `claude mcp add`) and its stderr, then its stdout, on one line and cut to 500 characters.
- `<agent>: <command> failed (timed out after 60 s)`
- `codex: cannot read <path>: <reason>`
- `codex: cannot set env_vars in <path>`

| Code | When |
|---|---|
| 0 | Each agent is registered, was already registered, or was skipped as not found. |
| 1 | An agent failed. |
| 2 | `loom-mcp` is not installed, or a usage error. |

```text
$ uv run loom install
claude: registered loom
codex: registered loom
$ uv run loom install
claude: loom is already registered
codex: loom is already registered
```

### `loom t3`

```sh
uv run loom t3 pair [--data-dir DIR] [--config FILE]
uv run loom t3 unpair [--data-dir DIR] [--config FILE]
uv run loom t3 status [--data-dir DIR] [--config FILE]
```

`loom t3` pairs Loom with the T3 app that runs on this machine, so that `--runner t3` threads
can start (see [T3 threads](#t3-threads)). It replaces itself with
`python -m loom_runner_t3 <action>` (same interpreter), passing on only the options given, and
needs no running server. When `loom_runner_t3` can't be found it exits 2 with
`loom: loom-runner-t3 is not installed`, and when it can't start it, with
`loom: cannot start loom-runner-t3: <why>`. `--socket` does not apply.

| Option | Default |
|---|---|
| `--data-dir` | `$XDG_DATA_HOME/loom`, else `~/.local/share/loom`, as for `loom serve`. |
| `--config` | `$XDG_CONFIG_HOME/loom/config.toml`, else `~/.config/loom/config.toml`. A missing file means the defaults. Only `t3_home` and `t3_bin` are read (see [`config.toml`](#configtoml)). |

- `pair` asks T3 for full access with no browser, approved with the `t3` program, and writes
  [`t3-client.json`](#t3-clientjson) (mode 0600). It prints
  `Paired as 'Loom' (full access, <n> days). Remove it with loom t3 unpair or in T3 Settings → Connections.`
  Pairing again replaces the file, then revokes the old session; when that revoke fails it
  warns and still exits 0. A failure is one line `loom: t3: pairing failed: <step>: <why>`, or
  `loom: t3: T3 is not running (no origin in its server-runtime.json)`, and writes no file.
- `unpair` revokes the session in T3, deletes the file and prints `Unpaired.`. With no file it
  prints `Not paired.` and exits 0. When the revoke fails, or the file has no usable session id,
  the file is deleted anyway and stderr gets
  `loom: t3: could not revoke the session (<why>); remove 'Loom' in T3 Settings → Connections`,
  exit 1.
- `status`, when paired, prints `Paired with T3 at <origin>: <n> days left.`, and under 7 days
  also `Warning: the pairing ends in <n> days; run loom t3 pair to renew it.`. Not paired, it
  prints `Not paired. Run loom t3 pair.`; expired, `The pairing expired on <YYYY-MM-DD>. Run loom
  t3 pair.` (a local date); both exit 1. A file it can't use gives one line `loom: t3: <why>`
  on stderr, exit 1.

`<n>` is the whole days left, rounded down. A pairing is expired from its `expires_at` on. The
output of the `t3` program, which holds the pairing code, is never shown.

| Code | When |
|---|---|
| 0 | Done: paired, unpaired, not paired on `unpair`, or paired on `status`. |
| 1 | Failed: one stderr line `loom: t3: <reason>`; or `status` found no pairing or an expired one. |
| 2 | A usage error, an empty `--data-dir` or `--config`, a config file that is not valid TOML or has a `t3_home` or `t3_bin` that is not a string (`loom: <path>: <problem>`), or `loom-runner-t3` missing. |

```text
$ uv run loom t3 status
Not paired. Run loom t3 pair.
$ uv run loom t3 pair
Paired as 'Loom' (full access, 30 days). Remove it with loom t3 unpair or in T3 Settings → Connections.
$ uv run loom t3 status
Paired with T3 at http://127.0.0.1:3773: 29 days left.
```

## `loom-mcp`

`loom-mcp` is the stdio MCP server that gives agents Loom's tools (§9): any agent can launch,
delegate to, message and schedule threads, emit signals, and read, search, message and interrupt
T3 threads, with one tool call. It is the `loom-mcp` package. It depends only on `loom-client`
and makes each call through `loom_client.Client`, so the server checks every call as it checks
any client's.

To register it with Claude Code and Codex, run [`loom install`](#loom-install).

### Running it

```sh
uv run python -m loom_mcp
```

`python -m loom_mcp` and the `loom-mcp` script are the same server. It takes no arguments and is
run by an MCP client, such as Claude Code or Codex, which `loom install` registers it with as the
MCP server `loom`. Use the `python` of the workspace's venv, which has `loom_mcp` installed.

It reads four environment variables: `LOOM_THREAD` and `CLAUDE_CODE_SESSION_ID` (see
[Who it serves](#who-it-serves)), and `LOOM_SOCKET` and `XDG_RUNTIME_DIR`, which give the socket
as for any client: `LOOM_SOCKET` when it is set and not empty, else
`$XDG_RUNTIME_DIR/loom/api.sock` (see [The socket](#the-socket)). With neither, each tool answers
a tool error that begins `no socket path`. It opens one connection per call and waits at most
30 s for each answer.

### Protocol

MCP over stdin and stdout: JSON-RPC 2.0, one JSON object per line on stdin and one answer per
line on stdout. stdout carries nothing else; tracebacks go to stderr. When stdin ends, it exits 0.

| Method | Answer |
|---|---|
| `initialize` | `{"protocolVersion": <v>, "capabilities": {"tools": {}}, "serverInfo": {"name": "loom", "version": "0.1.0"}}`. `<v>` is the client's `protocolVersion` when it is `2024-11-05`, `2025-03-26`, `2025-06-18` or `2025-11-25`, else `2025-11-25`. |
| `ping` | `{}` |
| `tools/list` | `{"tools": [...]}`: the fifteen tools below, each with a `name`, a `description` and an `inputSchema`. |
| `tools/call` | `{"content": [{"type": "text", "text": <text>}], "isError": <bool>}`. On success `<text>` is the tool's result as compact JSON; on a tool error it is a one-line message. |

A message without `id` is a notification and gets no answer, whatever its method. It has no
resources, prompts, logging or progress. Errors come as JSON-RPC `error` objects, and the next
line is read as usual:

| Problem | Code | `id` |
|---|---|---|
| The line is not JSON | `-32700` | null |
| The JSON value is not an object, a batch (array) included | `-32600` | null |
| The line is over 1,048,576 bytes before its `\n` (`request line is over 1048576 bytes`) | `-32600` | null |
| `method` is missing or not a string | `-32600` | the request's |
| An unknown method (`unknown method: <method>`) | `-32601` | the request's |
| `params` is not an object (null counts as missing) | `-32602` | the request's |
| `tools/call` whose `name` is missing, not a string, or not one of the fifteen (`unknown tool: <name>`) | `-32602` | the request's |
| `tools/call` whose `arguments` is not an object (missing or null means `{}`) | `-32602` | the request's |
| An error inside a tool (`internal error`; the traceback goes to stderr) | `-32603` | the request's |

A line of exactly 1,048,576 bytes is read and answered. The rest of a longer line is skipped
without being kept in memory.

### Who it serves

`loom-mcp` works out once which thread it acts for, the caller:

- `LOOM_THREAD`, when it is set and not empty, is the caller's Loom thread. Every agent Loom
  starts has it (see [The agent's environment](#the-agents-environment)).
- Else `CLAUDE_CODE_SESSION_ID`, when it is set and not empty, is looked up with `threads.get`.
  When Loom has that thread, it is the caller's thread; when it answers `not_found`, the caller is
  an outside thread with that session id. Either answer is kept until the process ends. Any other
  error fails the tool call that needed it, and the next such call looks it up again.
- Else the caller is an outside thread with no id: an agent Loom didn't start, such as Claude
  Code in a terminal or a T3 thread.

Only `launch_thread`, `delegate`, `task_status`, `task_cancel`, and `t3_thread_list` without
`project_id`, need the caller; the other tools never look it up. `v1` has no call that registers
an outside thread, so `launch_thread` records the caller in the new thread's `origin`:
`thread:<thread id>` for a Loom thread, `outside:<CLAUDE_CODE_SESSION_ID>` for an outside thread
with a session id, and `outside` otherwise. An outside thread has no tasks, so `delegate`,
`task_status` and `task_cancel` answer it
`this agent is not a Loom thread, so it has no tasks; use launch_thread`.

### Tools

Each tool makes the call in its row, and its result is the call's result. `?` marks an optional
argument. Every argument is a string, except `workspace`, `trigger` and `payload`, which are
objects, `statuses`, an array of strings, and `cause`, `limit`, `cursor`, `after_position` and
`text_offset`, which are integers.

| Tool | Arguments | Call | Result |
|---|---|---|---|
| `launch_thread` | `title`, `message`, `project_id?`, `workspace?`, `runner?`, `model?`, `audience?`, `concurrency_key?`, `on_busy?`, `settle?` | [`threads.launch`](#threadslaunch), with `origin` as above | the new thread |
| `delegate` | `task`, `workspace?`, `runner?`, `model?`, `concurrency_key?`, `on_busy?`, `settle?` | [`threads.delegate`](#threadsdelegate) with `parent_id` the caller's thread | `{"task_id": <the child's id>, "thread": <the child>}` |
| `task_status` | `task_id` | [`threads.get`](#threadsget) | the task's thread |
| `task_cancel` | `task_id` | [`threads.get`](#threadsget), then [`threads.stop`](#threadsstop) | the thread `threads.stop` answers |
| `thread_send` | `thread_id`, `message`, `mode?` | [`threads.send`](#threadssend) | the thread |
| `threads` | `project_id?` | [`threads.list`](#threadslist) | the list of threads |
| `emit` | `topic`, `payload`, `project_id?`, `key?`, `cause?` | [`signals.emit`](#signalsemit) | the `signal` event |
| `schedule` | `trigger`, `text`, `action?`, `thread_id?`, `project_id?`, `title?`, `concurrency_key?`, `on_busy?`, `settle?`, `workspace?`, `runner?`, `model?` | [`schedules.add`](#schedulesadd) | the new schedule |
| `schedules` | none | [`schedules.list`](#scheduleslist) | the list of schedules |
| `unschedule` | `id` | [`schedules.remove`](#schedulesremove) with `schedule_id` the `id` | the removed schedule |
| `t3_thread_list` | `project_id?`, `statuses?`, `title_contains?`, `limit?`, `cursor?` | [`t3_threads.list`](#t3_threadslist), with `project_id` as below | T3's answer |
| `t3_thread_search` | `query`, `project_id?`, `limit?` | [`t3_threads.search`](#t3_threadssearch) | T3's answer |
| `t3_thread_read` | `thread_id`, `view?`, `after_position?`, `limit?`, `item_id?`, `text_offset?` | [`t3_threads.read`](#t3_threadsread) | T3's answer |
| `t3_thread_send` | `thread_id`, `message`, `mode?` | [`t3_threads.send`](#t3_threadssend) | T3's answer |
| `t3_thread_interrupt` | `thread_id`, `reason?` | [`t3_threads.interrupt`](#t3_threadsinterrupt) | T3's answer |

- `launch_thread` without `project_id` starts the thread in the caller's thread's project, which
  it reads with `threads.get`. An outside thread must give `project_id`. Without `audience` the
  thread is `agent`, the server's default.
- `task_status` and `task_cancel` act only on the caller's own tasks: the threads whose
  `parent_id` is the caller's thread. On any other thread they answer
  `<task_id> is not a task of this thread`, and `task_cancel` stops nothing.
- `emit` doesn't look up the caller and sends no thread id: the server records the Loom thread in
  `LOOM_THREAD` as the signal's `by`, and a signal from an outside thread counts as a person's
  (see [`signals.emit`](#signalsemit) and [Callers](#callers)).
- `schedule`'s `trigger` is any trigger `schedules.add` takes, an event trigger included (see
  [How schedules run](#how-schedules-run)). `concurrency_key`, `on_busy`, `settle`,
  `workspace`, `runner` and `model` go only with a `launch`; the tool passes them on as given,
  and the server refuses them with another action.
- `t3_thread_list` without `project_id` lists the T3 threads of the caller's thread's project,
  which it reads with `threads.get`, as `launch_thread` does; an outside thread must give
  `project_id`. `t3_thread_search` without `project_id` sends none, so T3 searches every T3
  project. The tool checks only that `statuses` is an array; the server checks its entries.
- The T3 tools act on any thread in the T3 app, and `t3_thread_send` is refused into a T3 thread
  with a wider permission mode than the caller's thread (see
  [Agents may not send to a wider T3 thread](#agents-may-not-send-to-a-wider-t3-thread)).
- No tool adds a project, changes a project's mode or removes a project, no tool adds a
  schedule with a check, and no tool takes a permission mode, `requests` or a command id. The
  `schedule` tool answers a `check` argument with the tool error
  `an agent may not add a schedule with a check` and sends nothing. A thread a tool starts gets
  its project's mode (§11), and the server tells an agent's calls apart as under
  [Callers](#agents-may-not-change-a-projects-mode).

### Tool errors

A tool error is a tool result with `isError: true` and a one-line `text`:

| Problem | Text |
|---|---|
| A required argument is missing or null | `<name> is required` |
| An argument of the wrong JSON type | `<name> must be a string`, `<name> must be an object` for `workspace`, `trigger` and `payload`, `<name> must be an array` for `statuses`, or `<name> must be an integer` for `cause`, `limit`, `cursor`, `after_position` and `text_offset` (`true`, `false` and `5.0` included) |
| An outside thread's `launch_thread` or `t3_thread_list` without `project_id` | `project_id is required outside a Loom thread` |
| A `launch_thread` or `t3_thread_list` without `project_id`, when the caller's thread has no `project_id` string | `cannot tell this thread's project; give project_id` |
| An outside thread's `delegate`, `task_status` or `task_cancel` | `this agent is not a Loom thread, so it has no tasks; use launch_thread` |
| A `task_status` or `task_cancel` on a thread that is not the caller's task | `<task_id> is not a task of this thread` |
| Loom answers `ok: false` | `<code>: <message>`, such as `conflict: thread <id> is stopping` |
| A `schedule` whose answer lacks an argument it sent | `invalid: ` and the [`schedules_add`](#client) message, such as `invalid: Loom did not store model, so it runs older code than this client; the schedule was removed. Restart loom serve and add it again.` |
| Loom can't be reached, the connection drops, or the answer breaks the protocol | the [`loom_client` error](#errors)'s message |

The arguments are checked in the table's order before any call. An optional argument that is
null is the same as one left out, and arguments a tool doesn't list are ignored. Values, such as
an empty `title`, a `runner` or a trigger, are checked by the server, and its answer comes back as
`invalid: <message>`.

**Retries.** Each call that changes something (`launch_thread`, `delegate`, `task_cancel`'s
stop, `thread_send`, `emit`, `schedule`, `unschedule`, `t3_thread_send` and
`t3_thread_interrupt`) sends a new command id. When the connection fails before the answer, it
sends the same request once more with the same id, so a call that already ran returns its first
answer and runs only once; for the two T3 tools, T3 enters the message or the interrupt once and
answers the retry itself (see [Command ids](#command-ids-and-safe-retries)). When that fails too,
the text for `launch_thread`, `delegate`, `task_cancel`'s stop, `thread_send`, `schedule` and
`unschedule` is the error's message followed by `; the call may have run, so check with threads
or schedules before calling again`. For `t3_thread_send` and `t3_thread_interrupt` it is the
error's message followed by `; the call may have run, so check with t3_thread_read before
calling again`. For `emit` it is the error's message followed by
`; the signal may have been written, and emitting it again writes a second one`, because a new
call sends a new command id and only a retry with the same id writes no second event (see
[`signals.emit`](#signalsemit)). A read (`threads`, `schedules`, `task_status`,
`t3_thread_list`, `t3_thread_search`, `t3_thread_read`, and the `threads.get` calls) is not
tried again.

### Example

An agent Loom didn't start launches a thread, and the project gives it its mode:

```json
{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "demo", "version": "1"}}}
{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"loom","version":"0.1.0"}}}
{"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "launch_thread", "arguments": {"title": "Fix the login test", "message": "Make the login test pass.", "project_id": "demo", "workspace": {"strategy": "root"}}}}
{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"{\"id\":\"a33b…\",\"title\":\"Fix the login test\",\"runner\":\"claude\",\"project_id\":\"demo\",\"workspace_path\":\"/home/me/src/demo\",\"branch\":null,\"model\":null,\"permission_mode\":\"approval-required\",\"state\":\"queued\",\"waiting\":false,\"reason\":null,\"parent_id\":null,\"origin\":\"outside\",\"audience\":\"agent\",\"concurrency_key\":null,\"settle\":null,\"cause\":null,\"hops\":0,\"created_at\":\"2026-10-25T00:50:10.571+00:00\"}"}],"isError":false}}
{"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "delegate", "arguments": {"task": "Review it."}}}
{"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"this agent is not a Loom thread, so it has no tasks; use launch_thread"}],"isError":true}}
```

The launched thread's agent, with `LOOM_THREAD=a33b…`, delegates a task:

```json
{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "delegate", "arguments": {"task": "Review the login test fix."}}}
{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"{\"task_id\":\"43e0…\",\"thread\":{\"id\":\"43e0…\",\"title\":\"Review the login test fix.\",\"runner\":\"claude\",\"project_id\":\"demo\",\"workspace_path\":\"/home/me/src/demo\",\"branch\":null,\"model\":null,\"permission_mode\":\"approval-required\",\"state\":\"queued\",\"waiting\":false,\"reason\":null,\"parent_id\":\"a33b…\",\"origin\":null,\"audience\":\"agent\",\"concurrency_key\":null,\"settle\":null,\"cause\":null,\"hops\":0,\"created_at\":\"2026-10-25T00:50:19.080+00:00\"}}"}],"isError":false}}
```

An agent Loom didn't start uses the T3 tools, in another run against a server that was not
paired with T3:

```json
{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"t3_thread_list","arguments":{"project_id":"demo"}}}
{"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"failed: t3: not paired (run loom t3 pair)"}],"isError":true}}
{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"t3_thread_list","arguments":{}}}
{"jsonrpc":"2.0","id":4,"result":{"content":[{"type":"text","text":"project_id is required outside a Loom thread"}],"isError":true}}
{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"t3_thread_list","arguments":{"project_id":"demo","statuses":"running"}}}
{"jsonrpc":"2.0","id":5,"result":{"content":[{"type":"text","text":"statuses must be an array"}],"isError":true}}
{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"t3_thread_search","arguments":{"query":"LM-99"}}}
{"jsonrpc":"2.0","id":6,"result":{"content":[{"type":"text","text":"failed: t3: not paired (run loom t3 pair)"}],"isError":true}}
```

The same server, with `LOOM_THREAD=not-a-thread`:

```json
{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"t3_thread_send","arguments":{"thread_id":"mcp:x","message":"hi"}}}
{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"forbidden: cannot tell the permission mode of this thread or the T3 thread"}],"isError":true}}
```

## The Python API

`loom_client` is a stdlib-only client, in the `loom-client` package (it depends only on
`loom-contracts`).

```python
import os

from loom_client import Client, LoomApiError, LoomConnectionError

client = Client()
project = client.projects_add('Demo', os.getcwd())
thread = client.threads_launch(project['id'], 'Fix the login test', 'Make the login test pass.',
                               workspace={'strategy': 'root'})
try:
    for event in client.follow_events(thread_id=thread['id']):
        print(event['id'], event['type'], event['data'])
        if event['type'] == 'turn.result':
            break
except LoomConnectionError as error:
    print('lost; resume with after =', error.last_event_id)

try:
    client.threads_get('nope')
except LoomApiError as error:
    print(error.code, error.message)
```

```text
75 thread.state {'state': 'queued', 'waiting': False}
76 thread.state {'state': 'starting', 'waiting': False}
77 thread.state {'state': 'running', 'waiting': False}
78 turn.started {}
79 turn.tool {'tool_use_id': 'toolu_fake_1', 'name': 'Bash', 'input': {'command': 'true', 'description': 'Fake tool call 1'}}
80 turn.text {'text': 'Make the login test pass.'}
81 turn.result {'state': 'completed', 'text': 'Make the login test pass.'}
not_found no thread with id 'nope'
```

### `Client`

- `default_socket() -> str`: `LOOM_SOCKET` when set and not empty, else
  `$XDG_RUNTIME_DIR/loom/api.sock`; with neither it raises `LoomConnectionError`.
- `Client(socket_path=None, timeout=30.0)`: `None` means `default_socket()`. Each call opens one
  connection, sends one request and reads one answer; `timeout` is in seconds.
- `Client.call(name, params) -> object`: the raw call. It returns `result` and raises
  `LoomApiError` on `ok: false`.
- One method per `v1` call, named after it with `_` for `.`. Required params are positional; the
  rest are keywords, and a keyword left `None` is not sent:
  - `threads_launch(project_id, title, message, *, workspace=None, runner=None, model=None, requests=None, origin=None, audience=None, concurrency_key=None, on_busy=None, settle=None, cause=None, id=None)`
  - `threads_delegate(parent_id, task, *, workspace=None, runner=None, model=None, concurrency_key=None, on_busy=None, settle=None, id=None)`
  - `threads_send(thread_id, message, *, mode=None, cause=None, id=None)`
  - `threads_steer(thread_id, message_id, *, id=None)`
  - `threads_list(project_id=None, *, audience=None)`, `threads_get(thread_id)`
  - `threads_stop(thread_id, *, id=None)`, `threads_settle(thread_id, *, id=None)`
  - `threads_update(thread_id, audience, *, id=None)`
  - `threads_events(after=0, thread_id=None, *, audience=None)`: one page
  - `projects_add(title, path, *, permission_mode=None, id=None)`
  - `projects_set_mode(project_id, permission_mode, *, id=None)`
  - `projects_remove(project_id, *, id=None)`, `projects_list()`
  - `schedules_add(trigger, text, *, action=None, thread_id=None, project_id=None, title=None, concurrency_key=None, on_busy=None, settle=None, runner=None, model=None, workspace=None, check=None, id=None)`
  - `schedules_list(thread_id=None, project_id=None)`
  - `schedules_pause(schedule_id, *, id=None)`, `schedules_remove(schedule_id, *, id=None)`
  - `requests_respond(request_id, decision, *, message=None, id=None)`
  - `signals_emit(topic, payload, *, project_id=None, key=None, cause=None, id=None) -> Event`:
    the `signal` event
  - `t3_threads_list(project_id, *, statuses=None, title_contains=None, limit=None, cursor=None)`
  - `t3_threads_search(query, *, project_id=None, limit=None)`
  - `t3_threads_read(thread_id, *, view=None, after_position=None, limit=None, item_id=None,
    text_offset=None)`
  - `t3_threads_send(thread_id, message, *, mode=None, id=None)`
  - `t3_threads_interrupt(thread_id, *, reason=None, id=None)`: each of the five returns T3's
    answer as a `dict`
- A call that changes something sends a new uuid4 `id` when `id` is `None`. Pass the same `id`
  again to retry it safely. When such a call fails after it connected (the connection dropped,
  the answer timed out or broke the protocol), the `LoomConnectionError` has `command_id`, the
  `id` it sent: pass it as `id=` on the retry. It is missing when the socket couldn't be reached.
- `schedules_add` checks its answer. When the answer is an object that lacks a key for a param it
  sent (`id` aside), the server runs older code than the client and ignored that param (see
  [Request](#request)). It then removes the new schedule with `schedules_remove` and raises
  `LoomApiError` with code `invalid` and the message `Loom did not store <fields>, so it runs older
  code than this client; the schedule was removed. Restart loom serve and add it again.`, `<fields>`
  being the missing params in the order sent, such as `runner, model`. A `not_found` answer to the
  remove counts as removed. When the remove fails otherwise, the message is `Loom did not store
  <fields>, so it runs older code than this client, and removing schedule <id> failed: <reason>.
  Remove it, restart loom serve and add it again.` When the answer's `id` is not a non-empty string,
  it sends no remove and the message is `Loom did not store <fields>, so it runs older code than
  this client, and its answer names no schedule id. Find the schedule with loom schedules list,
  remove it, restart loom serve and add it again.` It returns an answer that is not an object as it
  is. The `loom` CLI's `schedules add` and `loom-mcp`'s `schedule` tool go through it.
- `Client.follow_events(after=0, thread_id=None, *, audience=None) -> Iterator[Event]`: yields
  every event after `after`, then each new one, until you stop iterating. When the connection is
  lost it raises `LoomConnectionError` whose `last_event_id` is the id of the last event it
  yielded (or `after` when none was); follow again from there.

### Errors

| Class | When |
|---|---|
| `LoomApiError` | The answer was `ok: false`, or `schedules_add` found a param missing from its answer (see [`Client`](#client)). It has `.code` and `.message`. |
| `LoomConnectionError` | The socket can't be reached, or the connection dropped. It has `.message` and `.last_event_id` (an int after a lost follow, else `None`). When a call whose params hold a string `id` fails after the socket connected, it also has `.command_id`, the `id` it sent; otherwise that attribute is missing, so read it with `getattr(error, 'command_id', None)`. The subclass `LoomProtocolError` carries it the same way. |
| `LoomProtocolError` | A subclass of `LoomConnectionError`: the answer broke this protocol, for example a line that is not JSON. |
