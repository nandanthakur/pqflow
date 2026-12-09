"""Runs agents as child processes, at most `concurrency` jobs at a time (job queue decides), and hands
each finished batch to the pipeline."""

import json
import os
import signal
import subprocess
import time
import uuid
from dataclasses import replace
from datetime import datetime, timedelta, timezone

from orchestrator import agents, readonly
from orchestrator.pipeline import Done, Stop

POLL_SECONDS = 0.5
REFILL_SECONDS = 60  # how often a running batch lets the queue look again for replies, feedback and labels
LOG_TAIL = 40
LIMIT_WAIT = timedelta(hours=1)  # when a usage limit names no reset time
UTC_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def utc(fmt=UTC_FORMAT):
    return datetime.now(timezone.utc).strftime(fmt)


def kill_group(proc):
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass  # the group already exited


class Loop:
    def __init__(self, cli, pipeline, runtime, say=print, poll=POLL_SECONDS, agent_env=None, concurrency=1):
        self.cli, self.pipe, self.rt, self.say, self.poll = cli, pipeline, runtime, say, poll
        self.concurrency = concurrency
        self.agent_env = dict(agent_env or {})  # credentials only agents get
        self.repo = cli.repo
        self.batches = {}        # key (job id, or learning:<tag>) → batch
        self.started = {}        # issue → (stage, note) when it was begun: a job that stops isn't restarted
                                 # until the queue says something new about it
        self.touched = []
        self.spent = 0.0
        self.session_totals = {}  # claude session id → its running cost, as of its last run this process
        self.paused = False
        self.limit = None        # until when the runtime's usage limit holds, once an agent hits it
        self.stopping = False
        self.code = 0

    # ---- processes ---------------------------------------------------------------

    def launch(self, key, i, spawn):
        batch = self.batches[key]
        agent = agents.load(self.repo, spawn.role)
        runs = spawn.folder / "runs"
        runs.mkdir(parents=True, exist_ok=True)
        stem = f"{utc('%Y%m%dT%H%M%S')}{time.time_ns() % 1_000_000:06d}-{spawn.role}"
        (runs / f"{stem}.system.md").write_text(agent["body"])
        (runs / f"{stem}.prompt.md").write_text(spawn.prompt)
        run = {"repo": self.repo, "job_id": spawn.job_id, "role": spawn.role, "access": agent["access"],
               "model": spawn.model, "effort": spawn.effort, "system_path": runs / f"{stem}.system.md",
               "prompt_path": runs / f"{stem}.prompt.md", "settings_dir": runs, "stem": stem, "resume": spawn.resume,
               "session_id": None if spawn.resume else str(uuid.uuid4())}
        argv, env = self.rt.build(run)
        record = {"spawn": spawn, "stem": stem, "runs": runs, "started": utc(), "proc": None}
        try:
            with (runs / f"{stem}.prompt.md").open() as stdin, (runs / f"{stem}.out").open("w") as out, \
                    (runs / f"{stem}.log").open("w") as err:
                record["proc"] = subprocess.Popen(argv, cwd=spawn.cwd, env={**os.environ, **self.agent_env, **env},
                                                  stdin=stdin, stdout=out, stderr=err, start_new_session=True)
        except OSError as exc:
            batch["done"][i] = Done(spawn, False, None, f"could not start {argv[0]}: {exc}")
            return
        batch["runs"][i] = record

    def finish(self, key, i, record, code):
        batch, spawn = self.batches[key], record["spawn"]
        text = (record["runs"] / f"{record['stem']}.out").read_text()
        try:
            parsed = self.rt.parse(text)
            problem = "an error result" if parsed["error"] else (f"exit {code}" if code else None)
        except ValueError as exc:
            parsed, problem = None, f"exit {code}, output unreadable ({exc})"
        self.record(spawn, record, code, parsed)
        if parsed and parsed.get("limit"):
            # Not the job's fault and not worth a retry: leave the job where it is for the next run.
            self.hit_limit(parsed["limit"])
            batch["done"][i] = Done(spawn, False, parsed.get("session_id"), "usage limit")
            batch["limited"] = True
            return
        if problem and spawn.resume:
            fresh = replace(spawn, resume=None, prompt=spawn.fresh_prompt or spawn.prompt, fresh_prompt=None)
            self.say(f"{spawn.job_id}: {spawn.role} couldn't resume ({problem}); starting a fresh one")
            batch["spawns"][i] = fresh
            self.launch(key, i, fresh)
            return
        if problem:
            batch["tries"][i] = batch["tries"].get(i, 0) + 1
            if batch["tries"][i] < 2:
                self.say(f"{spawn.job_id}: {spawn.role} failed ({problem}); trying once more")
                self.launch(key, i, spawn)
                return
            log = record["runs"] / f"{record['stem']}.log"
            tail = "\n".join(log.read_text(errors="replace").splitlines()[-LOG_TAIL:])
            batch["done"][i] = Done(spawn, False, None,
                                    f"failed twice ({problem}). Last lines of runs/{log.name}:\n\n```\n{tail}\n```")
            return
        batch["done"][i] = Done(spawn, True, parsed.get("session_id"))
        if spawn.role.startswith("reviewer-"):
            self.cli.job("sync", spawn.job_id)

    def limited_path(self):
        return self.repo / "factory" / "jobs" / "limited.json"

    def hit_limit(self, limit):
        until = limit.get("until") or datetime.now(timezone.utc) + LIMIT_WAIT
        if self.limit is None or until > self.limit:
            self.limit = until
            path = self.limited_path()
            tmp = path.with_name(path.name + ".tmp")
            tmp.write_text(json.dumps({"until": until.strftime(UTC_FORMAT), "message": limit.get("message", "")}) + "\n")
            tmp.replace(path)

    def limit_in_force(self):
        """The until time in limited.json while it's in the future; an expired file is removed."""
        path = self.limited_path()
        try:
            until = datetime.fromisoformat(json.loads(path.read_text())["until"].replace("Z", "+00:00"))
        except (OSError, ValueError, KeyError, TypeError):
            return None
        if until > datetime.now(timezone.utc):
            return until
        path.unlink(missing_ok=True)
        return None

    def record(self, spawn, record, code, parsed):
        p = parsed or {}
        data = {"role": spawn.role, "runtime": self.rt.NAME, "model": p.get("model") or spawn.model,
                "effort": spawn.effort, "session_id": p.get("session_id"), "started": record["started"],
                "ended": utc(), "exit": code, "usage": p.get("usage"), "cost_usd": p.get("cost_usd"),
                "cost_source": p.get("cost_source"), "cost_by_model": p.get("cost_by_model") or {},
                "cost_cumulative": bool(p.get("cost_cumulative")), "log": f"runs/{record['stem']}.log"}
        out = self.cli.job("record-run", spawn.job_id, spawn.role, stdin=json.dumps(data))
        if not out.ok:
            self.say(f"{spawn.job_id}: record-run failed: {out.text}")
        self.spent += self.run_cost(data)

    def run_cost(self, data):
        """This run's cost; a resumed claude session reports its running total, so only the rise counts."""
        cost = data["cost_usd"] or 0.0
        if not data["cost_cumulative"] or not data["session_id"]:
            return cost
        base = self.session_totals.get(data["session_id"], 0.0)
        self.session_totals[data["session_id"]] = cost
        return max(0.0, cost - base)

    # ---- batches -----------------------------------------------------------------

    def start(self, key, spawns):
        first = spawns[0]
        read_only = all(agents.load(self.repo, s.role)["access"] == "read" for s in spawns)
        snap = readonly.snapshot(first.folder, first.cwd, first.cwd != self.repo) if read_only else None
        self.batches[key] = {"spawns": list(spawns), "runs": {}, "done": {}, "tries": {}, "snap": snap}
        for i, spawn in enumerate(spawns):
            self.launch(key, i, spawn)

    def settle(self, key):
        batch = self.batches.pop(key)
        dones = [batch["done"][i] for i in range(len(batch["spawns"]))]
        first = batch["spawns"][0]
        if batch.get("limited"):
            self.say(f"{first.job_id}: {first.role} hit the usage limit; the job resumes after the reset")
            return
        if batch["snap"] is not None and all(d.ok for d in dones):
            own = {f for s in batch["spawns"] for f in s.own}
            after = readonly.snapshot(first.folder, first.cwd, first.cwd != self.repo)
            problems = readonly.violations(batch["snap"], after, own)
            if problems:
                readonly.quarantine(first.folder, own)
                note = "broke the read-only rule: " + "; ".join(problems)
                dones = [Done(d.spawn, False, d.session_id, note) for d in dones]
        try:
            nxt = self.pipe.after(first.job_id, dones)
        except Stop as exc:
            self.say(f"{first.job_id}: stopped: {exc}")
            nxt = []
        if nxt:
            self.start(key, nxt)

    def reap(self):
        for key in list(self.batches):
            batch = self.batches[key]
            for i, record in list(batch["runs"].items()):
                code = record["proc"].poll()
                if code is None:
                    continue
                kill_group(record["proc"])  # on purpose: stops dev servers the agent left behind
                del batch["runs"][i]
                self.finish(key, i, record, code)
            if not batch["runs"] and len(batch["done"]) == len(batch["spawns"]):
                self.settle(key)
                if not key.startswith("learning:"):
                    self.fill(self.only)

    # ---- the queue -----------------------------------------------------------------

    only = None

    def fill(self, only):
        if self.stopping or self.pipe.daily or self.limit:
            return
        out = self.cli.job("queue")
        if not out.ok:
            self.say(f"queue: {out.text}")
            self.code = 1
            return
        lines = out.out.splitlines()
        if lines and lines[0].startswith("PAUSED:"):
            if not self.paused:
                self.say(lines[0])
            self.paused = True
            return
        for line in lines:
            row = line.split("\t")
            if len(row) < 5:
                continue
            action, issue, job_id, note = row[0], row[1], row[2], row[4]
            if only is not None and issue != str(only):
                continue
            if action == "wait" and note.startswith("daily budget"):
                self.say(f"{note}: starting nothing else")
                self.pipe.daily = True
                return
            if action not in ("resume", "new") or job_id in self.batches or self.full():
                continue
            state = (row[3], note)
            if self.started.get(issue) == state:
                continue
            self.started[issue] = state
            self.begin(row)

    def full(self):
        """Every concurrency slot holds a live job batch, so a resumed job waits for a slot."""
        return len([k for k in self.batches if not k.startswith("learning:")]) >= self.concurrency

    def begin(self, row):
        try:
            job_id, spawns = self.pipe.begin(row)
        except Stop as exc:
            self.say(f"#{row[1]}: stopped: {exc}")
            return
        if job_id not in self.touched:
            self.touched.append(job_id)
        if spawns:
            self.start(job_id, spawns)

    # ---- the run -------------------------------------------------------------------

    def drain(self):
        refilled = time.monotonic()
        while self.batches and not self.stopping:
            time.sleep(self.poll)
            self.reap()
            if time.monotonic() - refilled >= REFILL_SECONDS:
                refilled = time.monotonic()
                self.fill(self.only)

    def run(self, only=None):
        self.only = only
        self.limit = self.limit_in_force()
        if self.limit:
            self.wrap_up(only)
            return self.code
        if only is None:
            for line in self.cli.job("watch").out.splitlines():
                if line.strip() and line.strip() != "WATCH: off":
                    self.say(line)
        self.fill(only)
        self.drain()
        if only is None and not (self.pipe.daily or self.paused or self.stopping or self.code or self.limit):
            try:
                learners = self.pipe.learn()
            except Stop as exc:
                self.say(f"learn: {exc}")
                learners = []
            for spawn in learners:
                self.start(f"learning:{spawn.job_id}", [spawn])
            self.drain()
        self.wrap_up(only)
        return self.code

    def wrap_up(self, only):
        if self.touched:
            self.say(self.cli.job("summary", *self.touched).text)
        for line in self.pipe.learn_files:
            self.say(line)
        if only is None:
            self.cli.job("report", "--write")
            for line in self.cli.job("digest").out.splitlines():
                if line.startswith(("DIGEST:", "NOTE:")):
                    self.say(line)
        if self.limit:
            self.say(f"LIMITED: until {self.limit.strftime(UTC_FORMAT)}")
        self.say(f"SPENT: ${self.spent:.2f}")

    def stop(self):
        self.stopping = True
        for batch in self.batches.values():
            for record in batch["runs"].values():
                kill_group(record["proc"])
