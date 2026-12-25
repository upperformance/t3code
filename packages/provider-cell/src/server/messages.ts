/** What a T3 thread says when the cell cannot take a prompt or the end of a run could not be seen. */

export const UNOBSERVED_END_MESSAGE =
  "The cell's run for this turn ended without saying how; its result stayed in the cell. Send another message to continue the conversation there.";
export const WAKE_LOST_MESSAGE =
  "The cell finished this delegated work while T3 was disconnected; its result stayed in the cell. Send another message to continue the conversation there.";
export const WAKE_RESET_MESSAGE =
  "The cell conversation was reset from another client before this delegated result reached T3, and the reset discarded it. Send another message to continue there.";
export const ALREADY_RUNNING_MESSAGE =
  "The cell is busy with a run this thread did not start: another client's, or one that reports a delegated task. Wait for it to finish, then send the message again.";
export const OWN_RUN_RUNNING_MESSAGE =
  "The cell is still running the turn that was in progress when T3 Code last stopped; its output will follow in this thread. Wait for it to finish, then send the message again.";
export const RESTORED_LOST_MESSAGE =
  "The cell's run for the turn in progress when T3 Code last stopped ended while T3 Code was down, and how it ended could not be read back; its result stayed in the cell. Send another message to continue the conversation there.";
export const RESTORED_RESET_MESSAGE =
  "The cell conversation was reset from another client after T3 Code last stopped, which discarded the run for the turn then in progress; whatever that run produced before the reset is shown above, and nothing more will come from it. Send another message to continue in the reset conversation.";
export const RESET_MESSAGE =
  "The cell conversation was reset from another client while the turn ran.";
export const UNNAMED_RUN_MESSAGE =
  "The cell accepted the prompt without naming its run and the number of its first event, so T3 cannot tell which output is this turn's. Its result stays in the cell; send another message to continue there.";
export const FRESH_SESSION_MESSAGE =
  "A cell has one conversation, so T3 Code cannot start a fresh session in this thread, and nothing was sent. Send the message again to go on in the conversation as it is. To start over, choose New conversation on the cell's page first, or start a new thread.";
export const ATTACHMENTS_MESSAGE =
  "Cell threads cannot receive attachments yet. Send the message without them.";

export const unconfirmedPromptMessage = (detail: string) =>
  `The cell did not answer the prompt (${detail}), and neither its state nor its log shows a run started with the request id T3 sent, so T3 cannot tell whether this message ran. If it did, its result stays in the cell; wait for the cell to be idle, then send another message.`;
export const neverStartedMessage = (detail: string) =>
  `The cell did not answer the prompt (${detail}) and is idle with no run started with the request id T3 sent, so the message most likely never started. Send it again.`;
export const reconnectGivenUpMessage = (attempts: number, reason: string) =>
  `The connection to the cell could not be re-established: ${attempts} connections in a row were dropped because ${reason}. The turn's result stays in the cell; send another message once the tenant is healthy.`;
export const attachGivenUpMessage = (attempts: number, detail: string) =>
  `Could not connect to the cell: ${attempts} connections in a row ended before the cell's snapshot could be used, the last because ${detail}`;
export const seqRegressedMessage = (from: number, to: number) =>
  `The cell's event numbering went backwards, from ${from} to ${to}, so the history T3 was following is gone. The turn's result, if any, stays in the cell; T3 has attached afresh at the new numbering, so send another message to continue there.`;
export const gapLostMessage = (after: number, upTo: number) =>
  `The connection to the cell dropped while the turn ran, and the cell no longer retains the events numbered ${after + 1} to ${upTo} that T3 missed, so part of this turn's output cannot be read back. The cell's own transcript has all of it; send another message to continue there.`;
/** The cell answers a repeated request id with the run it started for it, which ended before T3 attached. */
export const staleAcceptanceMessage = (runId: string, firstSeq: number, attachedAt: number) =>
  `The cell answered the prompt with run ${runId}, which began at number ${firstSeq} and had already ended when T3 attached at number ${attachedAt}: the request id T3 sent was not new to the cell, so this message did not start a run. Send it again.`;
