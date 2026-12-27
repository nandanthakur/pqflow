#!/usr/bin/env python3
"""Refuse a Bash command that compiles pqflow or starts its servers outside dev/run, and name the
one to use.

Each set of features builds its own copy of DataFusion, and together they have filled the disk
(issue 217). Servers started by hand kept running for days after their tests. This reads the commands an agent writes, to stop a habit; it is no sandbox. Its
tests: python3 .claude/hooks/use-dev-run.py --test
"""

import json
import re
import shlex
import sys

COMPILES = {
    "bench", "b", "build", "c", "check", "clippy", "d", "doc", "fix", "install", "llvm-cov",
    "miri", "nextest", "r", "run", "rustc", "rustdoc", "t", "test",
}
SUITES = re.compile(r"(^|/)scripts/(bench|(adbc|azure|cluster|db|gcs|odbc|s3|upgrade)-test)\.sh$")
SHELLS = {"bash", "sh", "zsh"}
# What a command can stand behind and still run here.
PREFIXES = {"caffeinate", "command", "env", "exec", "nice", "nohup", "time", "timeout", "xargs"}
SEPARATORS = set(";&|()\n")
STARTS = {"create", "restart", "run", "start", "up"}
MESSAGE = """pqflow is compiled and tested by dev/run, in containers that are gone afterwards (AGENTS.md,
"Building and testing").
  dev/run changed                    format, lints and the tests of what you changed
  dev/run check                      format and clippy
  dev/run test [cargo test args]     the tests
  dev/run gcs|postgres|cluster|...   one suite, with the server it needs
  dev/run exec CMD...                anything else, such as: dev/run exec cargo run -- run
`cargo fmt` is fine here."""


def commands(text):
    """The simple commands in `text`, as lists of words."""
    lexer = shlex.shlex(text.replace("\\\n", " "), posix=True, punctuation_chars=";&|()\n")
    lexer.whitespace = " \t\r"
    lexer.whitespace_split = True
    lexer.commenters = ""
    command = []
    for word in lexer:
        if word and set(word) <= SEPARATORS:
            yield command
            command = []
        else:
            command.append(word)
    yield command


def without_heredocs(text):
    """`text` without the lines that are the input of a command."""
    kept, end = [], None
    for line in text.split("\n"):
        if end is not None:
            if line.strip() == end:
                end = None
            continue
        kept.append(line)
        start = re.search(r"<<-?\s*(['\"]?)(\w+)\1", line)
        end = start and start.group(2)
    return "\n".join(kept)


def compiles(words):
    words = list(words)
    while words and (
        re.match(r"^\w+=", words[0])
        or words[0] in PREFIXES
        or words[0] in {"{", "!", "do", "else", "if", "then", "until", "while"}
        or re.match(r"^(-.*|\d+[smh]?)$", words[0])
    ):
        words.pop(0)
    if not words:
        return False
    program, rest = words[0], words[1:]
    name = program.rsplit("/", 1)[-1]
    if name in SHELLS:
        if "-c" in rest[:-1]:
            return refused(rest[rest.index("-c") + 1])
        return any(SUITES.search(word) for word in rest[:1])
    if name == "cargo":
        subcommand = next((w for w in rest if not w.startswith(("-", "+"))), "")
        return subcommand in COMPILES
    if name == "docker-compose" or (name == "docker" and "compose" in rest):
        return any(word in STARTS for word in rest)
    return bool(SUITES.search(program))


def refused(text):
    try:
        return any(compiles(command) for command in commands(without_heredocs(text)))
    except ValueError:
        # An unfinished quote: the shell will say so.
        return False


def test():
    for text in [
        "cargo build",
        "cd /x && cargo test --test it",
        "RUST_LOG=debug cargo +nightly clippy",
        "~/.cargo/bin/cargo run -- run",
        "cargo --offline check 2>&1 | tail",
        "nohup cargo t &",
        "timeout 60 cargo build",
        "bash -c 'cargo build'",
        "scripts/s3-test.sh",
        "./scripts/cluster-test.sh",
        "bash scripts/db-test.sh postgres",
        "scripts/upgrade-test.sh",
        "git status\ncargo test",
        "for i in 1 2; do cargo test; done",
        "x=$(cargo build)",
        "docker compose up -d",
        "docker compose --profile cluster up -d --wait minio",
        "docker-compose start postgres",
    ]:
        assert refused(text), f"allowed: {text}"
    for text in [
        "cargo fmt --all",
        "cargo tree -i arrow",
        "cargo metadata",
        "cargo clean",
        "dev/run check",
        "dev/run exec cargo run -- run",
        "dev/run exec sh -c 'cargo test'",
        "scripts/docs-test.sh",
        "git commit -m 'run cargo test in Docker'",
        "grep -rn 'cargo build' docs",
        "cat scripts/s3-test.sh",
        "cat > notes.md <<'EOF'\ncargo build\nEOF",
        "echo \"it's fine; cargo build\"",
        "docker exec x cargo build",
        "docker compose ps -a",
        "docker compose -p pqflow down --volumes",
        "docker run --rm alpine true",
    ]:
        assert not refused(text), f"refused: {text}"


if __name__ == "__main__":
    if sys.argv[1:] == ["--test"]:
        test()
    # In CI, a container or a cloud session, the machine is thrown away.
    elif sys.platform == "darwin":
        command = json.load(sys.stdin).get("tool_input", {}).get("command", "")
        if refused(command):
            print(MESSAGE, file=sys.stderr)
            sys.exit(2)
