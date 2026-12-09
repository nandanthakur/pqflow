"""Claude Code: one `claude -p` process per agent run, prompt on stdin, one JSON result on stdout."""

import json
import re
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from runtimes import writable_dirs

NAME = "claude"
BINARY = "claude"
NPM_PACKAGE = "@anthropic-ai/claude-code"
CAPS = {"resume": True, "reports_cost": True, "reports_tokens": True,
        "efforts": ["low", "medium", "high", "xhigh", "max"], "stop_hook": True, "silent_new_session": False}

# The tools each agent had as a Claude Code subagent (its old `tools:` frontmatter).
TOOLS = {
    "intake": "Read,Grep,Glob,Write",
    "spec-writer": "Read,Grep,Glob,Bash,Write",
    "builder": "Read,Grep,Glob,Bash,Edit,Write,Skill",
    "approver": "Read,Grep,Glob,Bash,Write",
    "learner": "Read,Grep,Glob,Write,Skill",
}
REVIEWER_TOOLS = "Read,Grep,Glob,Bash,Write"


def tools(role):
    return REVIEWER_TOOLS if role.startswith("reviewer-") else TOOLS[role]


def sandbox_writes(data, dirs):
    """runner-settings with `dirs` added to the sandbox's write paths. Through the sandbox rather than
    --add-dir: only sandboxed commands (`job push`, git) may write there, not the Edit and Write
    tools, which could otherwise plant a hook in the main checkout's .git/hooks."""
    sandbox = dict(data.get("sandbox") or {})
    fs = dict(sandbox.get("filesystem") or {})
    fs["allowWrite"] = [*fs.get("allowWrite", []), *(str(d) for d in dirs)]
    return {**data, "sandbox": {**sandbox, "filesystem": fs}}


def settings(repo, role, dirs=()):
    """runner-settings.json for every agent, with `dirs` writable by its sandboxed commands; the
    builder also gets the gate's Stop hook, which sends it back to work while checks.sh fails (it
    was a hook in the builder's subagent frontmatter)."""
    data = sandbox_writes(json.loads((repo / "factory" / "runner-settings.json").read_text()), dirs)
    if role != "builder":
        return data
    hook = {"type": "command", "command": f'"{repo}/factory/bin/gate" --hook'}
    hooks = dict(data.get("hooks") or {})
    hooks["Stop"] = [*hooks.get("Stop", []), {"hooks": [hook]}]
    return {**data, "hooks": hooks}


def build(run):
    path = run["settings_dir"] / f"{run['stem']}.settings.json"
    path.write_text(json.dumps(settings(run["repo"], run["role"], writable_dirs(run)), indent=2) + "\n")
    # No user settings: a user's `ask` rule (say Bash(git commit:*)) beats our allow, and with no
    # one to answer it the call is denied. runner-settings carries the deny rules agents need.
    argv = [BINARY, "-p", "--output-format", "json", "--model", run["model"], "--effort", run["effort"],
            "--append-system-prompt-file", str(run["system_path"]), "--tools", tools(run["role"]),
            "--allowedTools", tools(run["role"]),
            "--settings", str(path), "--setting-sources", "project,local",
            "--permission-mode", "dontAsk"]
    # --allowedTools: with SCRUB set, claude forces the default permission mode over dontAsk, and
    # refuses tool calls not allowed explicitly (reads of the job folder outside the worktree).
    # runner-settings' deny rules and the sandbox still apply.
    if run.get("resume"):
        argv += ["--resume", run["resume"]]
    elif run.get("session_id"):
        argv += ["--session-id", run["session_id"]]
    # SCRUB keeps the token out of hooks and tests claude starts; FACTORY_RUNNER quiets plugin
    # SessionStart hooks; FACTORY_JOB tells the gate's Stop hook which job this is.
    env = {"CLAUDE_CODE_SUBPROCESS_ENV_SCRUB": "1", "FACTORY_RUNNER": "1", "FACTORY_JOB": run["job_id"]}
    return argv, env


def result_object(stdout):
    text = stdout.strip()
    candidates = [text, *reversed(text.splitlines())]
    for candidate in candidates:
        try:
            data = json.loads(candidate)
        except ValueError:
            continue
        if isinstance(data, dict) and data.get("type") == "result":
            return data
    raise ValueError("no result object in claude's output")


# "You've hit your 5-hour limit · resets 6:50pm (Europe/Stockholm)", as the interactive session showed it
# on 2026-11-13. claude -p's result for a limit isn't recorded yet, so a 429 counts too.
LIMIT_RE = re.compile(r"hit your .*limit|usage limit|rate limit", re.I)
RESET_RE = re.compile(r"resets (?:at )?(\d{1,2})(?::(\d{2}))?\s*([ap]m)\s*\(([^)]+)\)", re.I)


def reset_time(text, now):
    """The UTC time a "resets 6:50pm (Europe/Stockholm)" message names, the next one after `now`; None if unreadable."""
    m = RESET_RE.search(text or "")
    if not m or not 1 <= int(m[1]) <= 12:
        return None
    try:
        zone = ZoneInfo(m[4])
    except (ZoneInfoNotFoundError, ValueError):
        return None
    hour = int(m[1]) % 12 + (12 if m[3].lower() == "pm" else 0)
    local = now.astimezone(zone)
    at = local.replace(hour=hour, minute=int(m[2] or 0), second=0, microsecond=0)
    if at <= local:
        at += timedelta(days=1)
    return at.astimezone(timezone.utc)


def limit_of(data):
    text = str(data.get("result") or "")
    if not data.get("is_error") or not (data.get("api_error_status") == 429 or LIMIT_RE.search(text)):
        return None
    return {"message": text, "until": reset_time(text, datetime.now(timezone.utc))}


def parse(stdout):
    data = result_object(stdout)
    by_model = {model: round(float(u.get("costUSD") or 0.0), 6)
                for model, u in (data.get("modelUsage") or {}).items()}
    cost = data.get("total_cost_usd")
    return {
        "session_id": data.get("session_id"),
        "model": max(by_model, key=by_model.get) if by_model else None,
        "usage": data.get("usage"),
        "cost_usd": round(float(cost), 6) if cost is not None else None,
        "cost_source": "cli" if cost is not None else None,
        "cost_cumulative": cost is not None,
        "cost_by_model": by_model,
        "error": bool(data.get("is_error")),
        "limit": limit_of(data),
    }
