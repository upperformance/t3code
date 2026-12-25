# Cell

A cell is a project that runs entirely on a [vim.app](https://vim.app) tenant: its files, its shell, its compiler, and the coding agent that works on them. Nothing is installed on the environment's machine; T3 Code talks to the tenant over the network. Cell is in beta and disabled by default.

## Set up a tenant

1. Open `https://<tenant>.vim.app/login` in a browser and log in: with the invite code and a new passphrase the first time, with the passphrase after that.
2. Choose **Account** in the editor's toolbar (or open `/login` again), then **Create an API token**. The token is shown once, so copy it now.
3. In **Settings → Providers**, select the environment and add a **Cell** instance.
4. Set **Base URL** to your tenant, such as `https://acme.vim.app`, and paste the token into **Access token**. Refresh the provider's status.

Then pick Cell in a thread's model picker, and set the thread to **Full access**.

- **Token**: It lasts 90 days. It ends earlier when the tenant's passphrase is reset with a new invite code or when the operator suspends the tenant, and never works again after that. Provider status and the thread then say so: create a new token and paste it in. Logging out in the browser does not end a token.
- **A server of your own**: Use its address as the **Base URL**. A tenant without a login needs no token. For one with a login use `https`, unless it runs on the environment's own machine: over plain `http` the token travels unencrypted.
- **Older tenants**: T3 Code needs cell protocol 3 or later. Provider status names the protocol an older tenant speaks; its operator has to update it.

## How a thread works

- **One thread, one cell project**: The first message creates it, named with the instance's **Project prefix** and a code derived from the thread. Open it on the tenant's page to browse and edit its files, also while the agent works.
- **The cell keeps the conversation.** Reopening the thread goes on where it left off.
- **Delegated tasks**: The agent can delegate to child cells. A task that finishes while the thread is idle wakes the agent, and its answer arrives as a new turn. A subagent's own **Stop** ends one task.
- **Stop** ends the run in the cell and every task the agent delegated. The agent then rests until your next message; what it would have said about the ended tasks is not shown.
- **A follow-up while the agent works** stops the turn and starts the next one. Delegated tasks go on.
- **Deleting a thread** ends its run and tasks if the thread is open in T3 Code at the time, but keeps the cell. Archiving ends nothing.

## What is different

- **No local files**: The diff view, checkpoints, worktrees, and the terminal show the local project, which the cell never changes.
- **Permissions**: Cell runs only in **Full access**. The cell is its own sandbox, which cannot reach your machine or the network, so there is nothing to approve. A thread in another mode does not run: its message fails with a note to switch and send it again.
- **Model**: The tenant decides it, and the picker shows that one. When its operator changes it, your threads go on with the new one.
- **Attachments** are not delivered to a cell. Send text only.
- **Forks and side chats** get the conversation but none of the files: they start with a cell of their own, which is empty. The same holds for a thread you switch to Cell from another provider. A thread that you switch back to Cell goes on in the cell it had, and its agent learns what was said meanwhile. **Rewind** is not available.
- **Fresh sessions**: A cell has one conversation, so `/clear`, and a schedule that starts a fresh session in the same thread, send nothing: the message fails with a note. Choose **New conversation** on the tenant's page to start over with the same files, or start a new thread.
- **Compaction**: The cell shortens a long conversation by itself; there is no `/compact`.
- **T3 Code's tools** and your MCP servers do not reach a cell, so its agent cannot link pull requests, delegate to T3 threads, or return the structured result that a [workflow](./workflows.md) asks for.
- **Text generation** for thread titles and commit messages uses another provider, and a cell [suggests no next prompt](./composer.md#suggested-next-prompt).

## Limits of a tenant

A message refused for one of these fails with the tenant's words. The operator may have set other numbers.

- **Model tokens per day** (5,000,000): Shows as a usage limit with the time it renews, midnight UTC.
- **Runs at a time** (4): Send the message again once a run ends.
- **Length of a run** (30 minutes): A run stopped at its limit keeps what it finished, and the next message goes on from there.
- **Projects** (200, child cells included): Every thread takes one for good, and so does the provider's status check. Deleting a thread frees none; ask the operator to delete projects. A child cell's place comes back once its task is removed (**Remove** in the task list on the tenant's page).

## Lost connections and restarts

- **A lost connection**: T3 Code reconnects by itself and reads back what it missed. If the tenant no longer has all of it, or the run ended without saying how, the turn fails with a note that its result is in the cell. The next message goes on in the same conversation.
- **A lost answer**: If T3 Code cannot tell whether a message reached the cell, it asks the cell, and otherwise says whether to send it again or to look there for the result.
- **Someone else in the same cell**: While a run started on the tenant's page is in progress, your message fails with a note to wait for it. T3 Code never takes another client's run for its own.
- **T3 Code stops or updates while a cell works**: The cell and its delegated tasks work on. With **Continue threads after restarts** on (the default), T3 Code opens the thread again and shows the rest of the turn without sending anything twice. With it off, your next message does that; while the cell is still busy with the earlier run, that message fails with a note to send it again.
- **A delegated task across a restart** shows as running until your next message in the thread, which brings its result. What the agent said about it meanwhile is on the tenant's page.
- **After a longer absence**: The tenant keeps a limited log. If more happened than it holds, the resumed turn fails and says so; the tenant's page has the whole transcript. The last output before a restart may appear twice.
