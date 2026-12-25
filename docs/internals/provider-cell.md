# Cell provider

A cell is a project that lives in a Durable Object on a vim.app tenant: its files, a Codex-protocol
agent loop over the OpenAI Responses API, a shell and a TypeScript compiler, and child cells for
delegated work. The `cell` driver in [`packages/provider-cell`](../../packages/provider-cell) runs a
T3 thread on one cell over its HTTP and WebSocket API. The cell's own design and protocol are in the
vim repository (`docs/cell-edition.md`). This page holds the rules the adapter keeps, why they are
as they are, and what the source does not say.

## What a cell is to T3

T3 thinks of a provider as a process on the environment's machine that works in a folder the
environment owns. A cell is neither: it runs on a remote origin, keeps the conversation and the
project's files itself, and works on whether or not T3 listens. Three things follow:

- **T3's project folder means nothing to it.** The folder is the thread's home in the sidebar.
  Diffs, checkpoints, worktrees and the terminal show a folder the cell never touches. The honest
  shape is a workspace without a local checkout, which T3 does not have yet.
- **The cell is the thread's only copy.** One thread is one cell project. Its name is the instance's
  prefix and 20 hex characters of a hash of the whole thread id: fixed in width, so that child cells
  keep room for their suffix below a Durable Object name's 64 characters, and never a slice of the
  id, so that two ids with a common tail cannot share a cell. It is read back from the thread's
  native ref, where a tag of the native thread's own may follow it: T3 may ask for a new native
  thread and tells it from the last by its id, but the cell has one conversation. T3 never starts
  another cell in place of one it cannot reach (`resumeThread` fails with
  `ProviderAdapterThreadInUseError`, whose message is the cell's reason), and never deletes one.
- **Its work outlives T3's sessions.** A closed socket, a released session or a stopped server ends
  nothing in the cell. Whatever T3 wants ended it must ask for, and what it does not end it must be
  able to take back. Changing an instance's address or token does end a turn in progress: T3 replaces
  the instance, and its interrupt cancels the run.

An instance is a tenant's base URL, an API token and the prefix. There is no default instance, since
one without a URL can do nothing.

## What a cell thread does not have

"Not supported" is declared the way upstream declares it, never imitated:

- **Permission modes but Full access**, approvals and questions. The cell is its own sandbox: it
  reaches neither the machine nor the network, and asks nothing. T3 turns a stored mode a provider
  does not offer into Supervised, which a cell does not enforce, so the adapter refuses to attach or
  to send a prompt in any mode but Full access and says how to switch. The check is in
  `ensureThread` and `resumeThread` because T3 does not show why `openSession` failed.
- **Native forks, rewinds, thread snapshots.** A fork or a side chat becomes a new cell that gets
  the conversation as a handoff and none of the files.
- **A fresh session in a thread**, as `/clear` or a schedule asks for one. The cell has one
  conversation, and only `POST /reset` ends it, for its page too. The adapter refuses the turn once,
  told by a new row without a handoff, and says what to do instead. A recovery of T3's asks for a new
  native thread as well, but forces it or found the row broken, and brings the history with it.
- **Steering.** The cell takes one prompt at a time, so a message meant for the running turn stops
  it and starts the next.
- **`/compact` and prepared summaries.** The cell shortens its own transcript before a model request
  that would not fit, and has no route to ask for it.
- **Tab suggestions, titles, commit messages.** A cell has no one-off answers.
- **T3's MCP tools.** Its agent has a fixed tool list and no network.
- **Attachments and streamed text.** The adapter refuses a turn with an attachment instead of
  pretending the agent saw it. Text arrives when a model step ends.
- **Models.** The tenant decides the one model, and `state` names it on every connection. A thread
  stored with another one, which the operator has changed since, goes on with the tenant's, and T3
  is told so (`thread_model_selection.updated`).
- **A row in `model-manifest.json` and an updater.** Nothing on the environment can update a cell.
  The protocol level in `GET state` is the version check.

## The protocol

The adapter speaks protocol level 3 and nothing older: a tenant below it is refused before anything
is posted. What the rules below build on:

- Every event has a number (`seq`) that only grows, through resets too, and every event of a run
  carries the run's id. The 202 to a prompt names the run and its first number.
- A prompt carries a request id (`x-request-id`) that the cell keeps on the run. The same id again
  is answered with the same run instead of a second one.
- `POST cancel` with `x-run-id` ends that run and no other. Without a run in progress it is a 204
  that did nothing; with another one it is a 409 naming it.
- Every socket opens with `state`, then the whole `tasks` roster at the same number, then events.
  `GET events?after=` reads a gap back while the cell's bounded log still has it.
- `done` says how a run ended, with a code when it failed, and what it used.

An event type this build does not know is ignored, so that a newer cell keeps working. A known one
that cannot be read breaks the connection when it is live, and is skipped in the log, which would
only present it again.

The adapter sends one empty message as its socket opens. On workerd a close the cell makes reaches a
client that never sent anything 10 to 40 seconds late, and with it the 4401 that says the login
ended. Every version of the cell ignores the message.

## Which events are T3's

Other clients can use the same cell at the same time, the tenant's own page above all. So nothing a
run broadcasts belongs to a T3 turn until the cell has said which run is T3's: by the 202, or by the
request id on the run when that answer was lost. Events that arrive before are candidates, put
through the same rule once the run is named: an event is the turn's exactly when it carries the
run's id. The cell runs one agent loop at a time, so another run's event numbered after the turn's
first one proves that T3's run ended unseen, and the turn fails rather than adopt the stranger.

A prompt whose answer was lost is never recovered by its text, which another client may have sent
too. A 5xx counts as lost unless its body has the cell's own refusal shape (`runId` and `error`),
since a proxy may have answered for a cell that did start the run.

A reconnect may come between the prompt and its answer. A snapshot numbered below the run's first
event was taken before the run began and says nothing about it.

Runtime mode and attachments are checked for prompts only. A run the cell started by itself,
or one taken back after a restart, is shown whatever the thread is set to by then.

## Stop

The user's Stop is `interruptTurn` with `requestRuntimeRestart`. It ends the run in progress, the
delegated tasks, and any run no turn has taken yet, also when the turn is over and only such work is
left. A steer or a detach interrupts without the flag, ends the turn's run alone and leaves the
delegated tasks running.

- **The cancel names the turn's run**, so it waits for the prompt's answer, and a Stop that comes too
  late cannot end the next run.
- **Only a 4xx refuses a Stop.** 409 means that the run is over already, 401 is the end of the login
  (below). After any other T3 asks again, five times in all, and the turn goes on.
- **Everything else is unconfirmed**: no answer in 5 seconds, a 5xx, or an accepted cancel with no
  `done` in 8. The turn stays open and T3 offers Force stop. A late `done` still ends the turn. The
  session manager gives the whole Stop 15 seconds and then says the same.
- **After Stop the agent rests.** The cell tells its agent how every delegated task ended, a
  cancelled one too, in a run of its own that starts before the task's cancel is answered or as the
  stopped run ends. Without more, Stop would so set the agent to work again. From Stop until the
  next prompt, T3's or another client's, the adapter cancels such runs unseen, and Stop returns once
  the cell does nothing any more. What the run would have told the agent stays in the task's record,
  where `task_status` reads it, and on the task's row. A run another client had in progress goes on,
  but the report of a task it delegates afterwards is cancelled in the same way.
- **Stopping one task** is not a Stop of the agent: it hears of it, and its answer is a new turn.

A run cancelled in the cell by another client, or ended by the user on the tenant's page, is an
interrupted turn, not a failed one.

## Runs the cell starts by itself

A delegated task that ends while the cell is idle wakes its agent: a `wake` event, then an ordinary
run. The adapter queues the run and offers it to T3 as a continuation whose message id is derived
from the run's id; the turn T3 starts for that message takes exactly that run, replays what was
buffered and follows the rest. A continuation whose run is gone completes empty, or says that the
conversation was reset.

A continuation the user cancels while it is queued ends its run in the cell. One that T3 clears for
another reason does not: its result is in the cell's transcript.

A finished turn's run listens on while the last roster it was sent lists work, and stores the rows of
a task that settles then. Without one, the adapter's update of the thread is `sessionScoped`. Task
rows have ids derived from the thread and the task's id, not from a turn, so a task that ends
sessions later settles the row that showed it start.

## Reconnect

A cell closes its sockets whenever it moves. Frames and connection boundaries go through one queue,
so a `done` read just before a close is applied before the next snapshot is judged.

- The gap is read back first, up to the snapshot's number, and the roster applied after it. A run of
  T3's that the snapshot does not run, and whose `done` the log did not have, ended unseen: the turn
  fails and says that its result is in the cell.
- A task the roster no longer lists ended while nobody listened, and is settled as cancelled.
- A gap the cell no longer keeps fails the turn, and marks a queued run as incomplete even when its
  `done` arrives.
- A number lower than the last one applied is another history: nothing carries over.
- Three connections in a row that end before their snapshot is usable fail the turn, or the attach.
  The socket goes on reconnecting, with a backoff for connections that die young.

## Restarts

The stored thread says which run is T3's: `nativeConversationHeadRef` is strong while a run is in
progress, with the run's id, the prompt's request id as `fingerprint`, and as `ordinal` the last
number whose rows were emitted, never the last one received. It becomes weak when the turn ends, and
a weak head restores nothing. A session that closes emits no terminal for its turn, since the run
goes on.

The next session reads the log on from that number before it does anything else. T3's restart
continuation then takes the run back instead of sending its text. When none comes, the next prompt
offers the rest as a continuation behind its own turn; while the cell still works on that run, the
prompt itself is refused and says so.

T3's recovery takes for granted that a restart ends the background work of a provider, cancels its
rows and tells the agent. A cell's tasks run on, so `ProviderRuntimeRecoveryService` leaves the
native tasks of the `cell` driver as they are, in one filter over what it recovers. The filter goes
by the driver's name because every stored row carries it, while a capability would have to be asked
of an instance that may be gone. The tasks settle in the next session: from the roster, or as
cancelled when the cell does not list them any more. Their rows stay open until the thread's next
turn attaches a session.

Not recovered:

- A run the cell started by itself while no session was open. Its answer is in the cell's transcript.
- A prompt whose 202 had not arrived. The next one is refused, naming a run T3 cannot prove to be
  its own.

A handoff in that window may have arrived or not, so T3 opens a new native thread, which is the same
cell under another tag, and hands the history over again. The cell's transcript may hold it twice.

## Deletion

Deleting a thread keeps the cell but ends its work there. The session manager asks the adapter for
it (`cancelBackgroundWork`) as the first step of the detach a deletion queues, for at most 10
seconds, and goes on whatever comes of it. The adapter does what the user's Stop does. It has to be
done while the socket is open: T3 interrupts an abandoned turn by itself, but only after the session
is closed, when nothing hears of the run that follows. An archived thread keeps its tasks running.
A thread without an open session asks the cell nothing.

## The login

A deployed tenant answers only requests with a session, and T3 uses an API token of the tenant. A
token that was refused never holds again, so one 401 ends the session's reading for good:

- **It is judged in one place.** The one function that makes the session's requests sees every
  answer first, whatever was asked and whether or not the turn that asked is still open. After a
  socket closed with 4401, or one that never opened, the adapter asks `GET state` once, behind the
  frames it already has, because a WebSocket client is not told why a handshake was refused.
- **It is entered once, under the lock every event is applied under.** The turn in progress ends
  with one failure that says how to make a new token, buffered runs are dropped, no request leaves,
  no socket opens, and every later turn fails at once with the same message. A changed setting
  rebuilds the instance, which starts afresh.
- **403 and 503 refuse one request, not the token.** The session reads on.

A tenant's spent daily allowance is refused at the prompt as `usage_limit` with its reset time, or
ends a run the same way. Its other bounds (runs at a time, a run's length) are failures in the
cell's words, and the next message goes through once the bound clears.

## Failures

`provider_error` is what the cell said, `transport_error` what T3 could not see, `usage_limit` a
limit with its reset time. A prompt that surely never entered the cell's transcript is reported with
`promptDropped`, so that T3 sends its context again; one that may have is not. A turn that fails
while delegated tasks run sets `childTurnsContinue`, since each is a cell of its own.

## Decided against

- **An ACP bridge**: a process to install and update between two ends that T3 can connect by itself.
- **One tenant project with a child cell per thread**: a child is a fork of its parent's files and
  reports back to it. A thread needs a root of its own.
- **The socket's own replay** (`ws?after=`): the HTTP log is paged and has a clear end, inside the
  handling of the connection that revealed the gap.
- **A `POST reset` on deletion**: it would throw away a conversation the user can still open on the
  tenant.

## Testing

The replay fixtures under `apps/server/testkit/fixtures/*/cell_transcript.ndjson` were recorded from
a real cell with a scripted model. `apps/server/replays/CellBackgroundWork.replay.test.ts` runs a
restart and a deletion over the fake cell of `@t3tools/provider-cell/testing`, which speaks the
protocol, the login's refusals included. The adapter's tests use that fake, and a socket driven by
hand for races between a request's answer and the frames around it.

What only a real cell shows is checked by hand, with a cell that runs on this machine and a scripted
model. From a checkout of the vim repository, build the cell (`./scripts/build-cell.sh`) and serve
it with a file of variables: `OPENAI_API_KEY=sk-test`,
`OPENAI_BASE_URL=http://127.0.0.1:9815/v1` and `MODEL_RETRY_DELAY_MS=1`. The last one matters:
with the default backoff a retried failure outlasts the task whose end `cell_wake_after_failure`
waits for, and the recording never ends.

```bash
# in apps/server: the scripted model (port, how long it holds an answer in ms)
node scripts/live-cell-api.mjs 9815 8000
# in vim
./scripts/serve-cell.sh --listen 127.0.0.1:9884 --data <scratch> --vars <file>
# in apps/server
node scripts/live-cell-probe.ts --url http://127.0.0.1:9884
node scripts/live-cell-driver.ts --scenario <name> --url http://127.0.0.1:9884 --log <scratch>
node scripts/record-cell-replay-fixture.ts --scenario <fixture> --url http://127.0.0.1:9884 --out <file>
```

Every scenario checks its own outcome and exits non-zero when it is not met. Each run gets a cell
project of its own, unless `--tag` repeats one.

- **Without the login**: `shell`, `delegate`, `limit`, `interrupt` (Stop during a command),
  `stop-model` (before the model's first answer), `stop-delegated` (after the turn, while its task
  runs), `delete-run`, `delete-delegate`, `reconnect` (the socket drops and stays away for
  `RECONNECT_HOLD_MS`), `attach-retry` (the first socket ends before its roster) and `restart` (a
  second server takes the run back). `stop-delegated` and `delete-delegate` need a model started
  with `CHILD_DELAY_MS=30000`, so that the task still runs when it is ended; the recordings need one
  without.
- **With the login** (`CELL_BASE_DOMAIN`, `SESSION_SECRET` and `INVITE_SECRET` in the variables, and
  `--token` with a token made as a user makes one): all of the above, `access` with a token the
  tenant refuses or none, `allowance` with a small `TENANT_DAILY_TOKENS`, `runs-bound` with
  `TENANT_MAX_RUNS=1`, and `revoke` with the operator's `--suspend` and `--resume` tokens, which
  `cell/invite.mjs` in vim signs.
- **Recordings**: a fixture is recorded once per fresh `--data`, since the test runtime mints the same
  request ids every time and a kept cell answers a repeated id with the run it had.
  `--write-fixture` replaces a checked-in transcript once its replay has verified the recording.
