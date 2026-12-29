"""Stream command output to the console and keep plain-text logs on disk."""

import subprocess

from integration.reporting import console


def stream_command(command, cwd, env, log_path, *, on_line=None):
    with (
        log_path.open("w", encoding="utf-8", buffering=1) as log,
        subprocess.Popen(command, cwd=cwd, env=env, text=True, errors="replace",
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as process,
    ):
        try:
            failure = None
            for line in process.stdout:
                plain = console.ANSI.sub("", line)
                log.write(plain)
                if on_line:
                    reason = on_line(line, plain)
                    failure = failure or reason
                else:
                    print(line, end="", flush=True)
            if process.wait():
                raise subprocess.CalledProcessError(process.returncode, command, output=failure)
        finally:
            if process.poll() is None:
                process.terminate()
