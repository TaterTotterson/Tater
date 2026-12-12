# Terminal task execution

Terminal receives the original natural-language request and recent conversation directly from Hydra. It chooses its own tools and commands and owns execution of the complete task. There is no task step limit. The existing Full host access, restricted execution and administrator checks still apply.

## Tasks and jobs

A task owns its controller and any background command or interactive terminal jobs. Each job has an independent ID, output stream, status and exit code. Stop marks the task and its jobs stopped before cancelling the controller and terminating their processes. Stopped tasks cannot start another action until explicitly continued.

The agent can open interactive terminals, send keyboard input, poll incremental output, list jobs and stop a particular job. Interactive terminals retain their working directory, environment and SSH connection. These use the same POSIX terminal implementation as the manual Terminal workspace and require Full host access. Background command jobs are also available with the existing restricted command checks.

Job output keeps recent logs with monotonic sequence numbers. The controller sees active jobs and the latest 20 finished jobs; it can still poll an older owned job by ID. After a runtime restart, unavailable jobs are reported as interrupted rather than pretending their processes or connections survived.

Interactive input records delivery to the shell. The runtime looks at new output and process status for results. Repeated input without new evidence pauses the task while silent polls can continue waiting for a running job.

## Conversation continuity

Follow-up Terminal requests reuse a task bound to trusted platform, person, conversation and device identity. Calls without a stable trusted identity start independent tasks. To start with an empty context, create a new chat in Terminal.

The original goal, plan, memory, recent structured tool observations, working folder and owned jobs remain available. A concurrent request cannot start a second controller on the same active task. Closing a task closes and removes its owned jobs as well.

If SSH rejects authentication, Terminal saves the task and asks the user to restore access. A remote result requires verification on the remote host.

## File tools

- `read_file`: read a line range with `start_line` and `line_count`, or continue from `next_offset` using `offset`. Reads return a SHA-256 digest for files up to 8 MiB.
- `edit_file`: replace exact text, rejecting missing or ambiguous matches. `replace_all: true` explicitly replaces every match. `expected_sha256` can protect the preimage read by the agent. Pending edit approvals reject a file changed since the edit was prepared.
- `apply_patch`: apply a unified text diff using `a/` and `b/` paths. It supports adds, edits and deletes within the selected project, under Full host access. Patches are checked and applied in a temporary staging folder before any real file is changed. Commit checks the preimages and rolls back earlier writes if a later write fails.

Edit tools accept UTF-8 text files up to 8 MiB; patches accept up to 4 MiB of diff text and 100 files. Binary files, symbolic-link patches and renames are rejected explicitly. Larger or other file operations remain available through host commands when permitted.

## Completion

File changes, commands that may change state, and interactive input invalidate earlier verification. The model classifies foreground commands by intended effect. Read-only observations can be reported directly from their output. Commands that may change state require verification. This classification is independent of access and approval settings. A `verify` action must check the requested result after the latest work before Terminal reports completion. Inspection commands can themselves be `verify` actions. A finished owned job can be verified against its actual status and exit code.

A failed check or a job that fails after verification prevents a completion claim. Terminal can resolve the issue and verify again, or report a failure/blocker. Answering a question about unfinished work leaves the task marked Answered rather than completing its plan. Repeated completion claims without verification produce an error rather than a false success.

Each command records its own exit code, output, error, and SSH destination when identifiable. A state-changing command with an uncertain result calls for a separate read-only check. A check on another destination leaves that SSH target pending. A passing check can confirm the requested outcome after an earlier attempt failed or a retry found the desired state already in place.

## Native tools and context

Terminal requires native function calls. Every action, question and final reply uses a declared tool with validated arguments and task mode/access checks. Plain JSON action text is rejected and is never repaired into an executable action. Unsupported providers fail without retrying through the old protocol. Previously saved compatibility preferences are ignored and removed when settings are saved.

The controller pins one model server for each turn, detects its configured context window where available, reserves space for the response, and compacts older observations before approaching the limit. Unknown model limits use a conservative 16,384-token estimate; users can override this in Terminal's advanced settings. Token counts are estimates, with one more aggressive retry for an explicit provider context-limit error.

Compaction retains the original task and recent user corrections verbatim, along with the saved plan, memory, jobs and verification. Older prompt content is archived under the owning task with private filesystem permissions. `read_context` retrieves exact archive pages; another task cannot read them. Context that cannot fit without cutting the original request produces a clear error instead of silently changing its details. Closing a task removes its archives.

## Questions and corrections

`ask_user` saves a question and optional choices, returns control to the user, and leaves the task waiting for input. An answer resumes the same task, plan and jobs. Stale question IDs are rejected. Phone conversations use their existing trusted task binding and Hydra's pending clarification handling.

The workspace can send a correction while a task runs. Corrections are queued and applied after the current action; if one arrives during planning, the unexecuted decision is discarded. Stop still cancels running work immediately. Queuing a correction never launches a second controller on the same task.

The Terminal model checks the target, arguments and user constraints when planning each command. It can use several commands to gather the requested evidence before reporting the result.

Repeated identical failures and unchanged repeated work receive recovery feedback, then leave the task saved with a blocker if repetition continues. Successful work has no step limit, and waiting for a running job does not count as a failure.

## Password SSH

When the user supplies an inline SSH login in the form `user:password@host`, Terminal keeps the password in memory, removes it from model input, and uses it only for that account, host and port. OpenSSH reads it through its password prompt helper with host key checking enabled. A saved transcript cannot supply a password after the app restarts.

For a direct password SSH command, Terminal launches the SSH client with password authentication and one prompt by default, while honoring explicit authentication options and existing host key checks. The password is passed to the child process without placing it in its arguments. Terminal masks recognized SSH passwords in command output, progress, logs, task details and context archives. A rejected password should be corrected before retrying.

When a direct SSH login uses an account, host, and password supplied in the current request and succeeds, Terminal keeps that login in memory for subsequent commands to the same account, host, and port. A new message clears this reuse so Terminal can apply updated connection details.

## Verification

The focused regression tests cover tool-schema rejection, rejection of legacy text responses, archive ownership, request preservation, stale answers, resumable questions, live steering, repeated failures and the existing execution lifecycle. `scripts/terminal_model_acceptance.py` is an opt-in smoke suite for an existing OpenAI-compatible model server. It runs file editing, missing-file recovery, an offline fixture package installation and question/answer resumption in a temporary workspace. It does not test arbitrary third-party packages, credentials or remote SSH servers.
