# Hooks

Configure optional scripts under `[hooks]` in `config.toml`. Omit a hook to keep the default behavior.

## Available Hooks

| Hook | Timing | Use Case |
|------|--------|----------|
| `pre_boot` | Before agent pool creation | Bootstrap files, sync from S3, install CLIs |
| `pre_shutdown` | After pool shutdown, before exit | Backup state, sync to S3 |
| `pre_prompt` | Once per accepted request, before steering or buffering | Look up context for a sender or conversation |

## Per-request context

Use a small trusted executable that reads one newline-terminated JSON object from stdin and writes UTF-8 context to stdout. This example uses a local script and allows delivery to continue if the lookup fails.

```toml
[hooks.pre_prompt]
script = "/opt/openab/context.sh"
timeout_seconds = 3
on_failure = "warn"
```

For example, this Unix script uses `jq` to select a fixed note for one channel.

```sh
#!/bin/sh
exec jq -r 'select(.channel == "slack" and .channel_id == "C123") | "Use UTC for dates in this channel."'
```

- **Input** is the same JSON object as the message's `<sender_context>`, including any optional thread or recovered context fields. OpenAB does not append the current prompt or attachments to stdin. Treat all strings as data. Only return information appropriate for the conversation's readers.
- **Placement** is immediately after that message's standalone `<sender_context>` and before transcripts, typed text and images. OpenAB labels the output as untrusted and escapes `&`, `<` and `>` inside `<injected_context>`. Only the original sender metadata identifies the sender. Hook output grants no permissions and never changes routing or access checks.
- **Limits** are 1–60 seconds per invocation (default 60), covering source resolution, I/O and process exit, and 16 KiB of stdout before escaping. Blank output adds nothing. Oversize output, invalid UTF-8, nonzero exit, I/O errors or a timeout discard the entire output. Stderr is discarded. With `warn`, OpenAB forwards the original request. With `abort` (default), only that request stops.
- **Delivery** runs the hook for each Discord, Slack, gateway and cron request, including each arrival in a batch. An unsuccessful steer reuses the same context when queued. A public steer quote excludes the injected block. The durable queue stores the original input, so a restart runs the hook again on replay. Keep the script idempotent.

Finish all work before returning. OpenAB stops remaining workers in the hook's Unix process group or Windows Job Object on exit, timeout or cancellation. On Unix, scripts must keep their workers in the group. On Windows, a hook that cannot join the job fails before its script runs.

## Configuration

Each hook supports exactly **one** script source:

### Option A: File path

```toml
[hooks.pre_boot]
script = "/etc/openab/pre-boot.sh"
timeout_seconds = 60
on_failure = "abort"
```

### Option B: Inline script

```toml
[hooks.pre_boot]
inline = '''
#!/bin/sh
set -e
aws s3 sync "$BOOTSTRAP_URI" "$HOME/"
'''
timeout_seconds = 120
on_failure = "abort"
```

### Option C: Remote URL (with SHA-256 verification)

```toml
[hooks.pre_boot]
url = "https://raw.githubusercontent.com/acme/config/main/pre-boot.sh"
sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
timeout_seconds = 60
on_failure = "abort"
```

## Fields

| Field | Default | Description |
|-------|---------|-------------|
| `script` | — | Absolute path to an executable script |
| `inline` | — | Script content (written to temp file and executed) |
| `url` | — | Remote script URL (max 1 MiB) |
| `sha256` | — | Required with `url` — hex-encoded SHA-256 of the script |
| `timeout_seconds` | `60` | Wall-clock limit in seconds (1–60 for `pre_prompt`) |
| `on_failure` | `"abort"` | `"abort"` fails the current operation. `"warn"` logs and continues. |

## Validation Rules

- Exactly one of `script`, `inline`, or `url` must be set
- `url` requires `sha256`
- `script` must be an absolute path

Validation runs at startup — config errors are caught before any side effects.

## Environment

Scripts run with a sanitized environment:

**Always passed:**
- `HOME`, `PATH`, `USER` (unix) / `USERPROFILE`, `USERNAME`, `SystemRoot`, `SystemDrive` (windows)

`pre_prompt` receives only the baseline variables above. The following additional variables are available to lifecycle scripts (`pre_boot` and `pre_shutdown`) only.

**Cloud credentials (auto-detected and passed through):**
- `AWS_*`, `AMAZON_*`, `ECS_CONTAINER_METADATA_URI*`
- `GOOGLE_*`, `GCLOUD_*`, `CLOUDSDK_*`
- `AZURE_*`

**Bootstrap variables (passed if set):**
- `BOOTSTRAP_URI`, `BOOTSTRAP_BASE_URI`, `BOOTSTRAP_PERSONAL_URI`
- `STATE_BUCKET`, `TASK_FAMILY`

**OpenAB identity (passed if set):**
- `OPENAB_AGENT_NAME` — the agent's configured name
- `OPENAB_BACKEND_AGENT` — the backend agent type (e.g. `claude`, `codex`)

> **Note:** `DISCORD_BOT_TOKEN` and other openab secrets are NOT exposed to hook scripts.

## Security

- Temp files are created atomically with `0700` permissions (unix)
- Remote scripts require SHA-256 verification — openab refuses to execute on mismatch
- Scripts run as the container's UID (not root, unless the container runs as root)
- Remote script size is capped at 1 MiB

## Examples

### Sync config from S3 on startup

```toml
[hooks.pre_boot]
timeout_seconds = 120
on_failure = "abort"
inline = '''
#!/bin/sh
set -e
if [ ! -f "$HOME/AGENTS.md" ]; then
  aws s3 sync "$BOOTSTRAP_BASE_URI" "$HOME/"
fi
'''
```

### Backup state on shutdown (ECS Fargate)

```toml
[hooks.pre_shutdown]
timeout_seconds = 30
on_failure = "warn"
inline = '''
#!/bin/sh
aws s3 sync "$HOME/" "s3://$STATE_BUCKET/$TASK_FAMILY/" \
  --exclude "aws-cli/*" --exclude "bin/*" --quiet
'''
```

### Conditional OAuth token refresh

```toml
[hooks.pre_boot]
script = "/etc/openab/pre-boot.sh"
timeout_seconds = 60
on_failure = "warn"
```

```bash
#!/bin/sh
# /etc/openab/pre-boot.sh
set -e
if [ -f "$HOME/.kiro/auth.json" ]; then
  EXPIRES=$(jq -r '.expires' "$HOME/.kiro/auth.json")
  NOW=$(date +%s)
  if [ "$NOW" -gt "$EXPIRES" ]; then
    kiro-cli auth refresh || true
  fi
fi
```

## Platform Comparison

| Option | Best for | Requires redeploy? | Network at boot? |
|--------|----------|--------------------|-------------------|
| `script` | k8s (ConfigMap mount), EFS, image bake | Only if image-baked | No |
| `inline` | ECS, Docker Compose, bare metal | Config change only | No |
| `url` + `sha256` | Central script repo, multi-cluster | No (update sha256 to roll) | Yes |
