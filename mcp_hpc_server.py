"""MCP server for managing Slurm clusters over SSH.

This server exposes a small, security-conscious set of HPC capabilities through
the Model Context Protocol (MCP):

- Tool: ``list_jobs`` to query the Slurm queue
- Tool: ``submit_slurm_job`` to upload and submit an ``sbatch`` script
- Resource: ``job_log://{job_id}`` to read a job's standard output log
- Tool: ``diagnose_error`` to classify common HPC runtime failures

Environment variables
---------------------
Required:
- ``SLURM_SSH_HOST``: SSH hostname of the login node
- ``SLURM_SSH_USERNAME``: SSH username

Optional:
- ``SLURM_SSH_PORT``: SSH port, default ``22``
- ``SLURM_SSH_KEY_PATH``: private key path for key-based auth
- ``SLURM_SSH_PASSWORD``: password for password-based auth
- ``SLURM_SSH_ALLOW_UNKNOWN_HOSTS``: ``true`` to auto-trust unknown host keys
- ``SLURM_REMOTE_WORKDIR``: remote directory for temporary sbatch scripts
- ``SLURM_CONNECT_TIMEOUT``: SSH connect timeout in seconds
- ``SLURM_COMMAND_TIMEOUT``: remote command timeout in seconds
- ``SLURM_LOG_MAX_BYTES``: max bytes to read from a log resource
- ``MCP_TRANSPORT``: ``stdio`` (default), ``sse``, or ``streamable-http``

Runtime dependencies
--------------------
- ``mcp[cli]`` Python SDK
- ``paramiko``
"""

import atexit
import logging
import os
import posixpath
import re
import shlex
import socket
import sys
import threading
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

try:
    import paramiko
except ImportError as exc:  # pragma: no cover - import-time dependency check
    raise RuntimeError("paramiko is required to run this MCP server.") from exc

try:
    from mcp.server.fastmcp import FastMCP
except ImportError as exc:  # pragma: no cover - import-time dependency check
    raise RuntimeError("The MCP Python SDK is required. Install with: pip install 'mcp[cli]'") from exc


LOGGER = logging.getLogger("mcp_hpc_server")


def configure_logging() -> None:
    """Configure stderr-only logging, which is safe for STDIO-based MCP servers."""

    if logging.getLogger().handlers:
        return
    logging.basicConfig(
        level=os.getenv("MCP_HPC_LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        stream=sys.stderr,
    )


configure_logging()


class ConfigurationError(RuntimeError):
    """Raised when required server configuration is missing or invalid."""


class SSHConnectionError(RuntimeError):
    """Raised when the SSH client cannot connect to the remote login node."""


class SSHCommandError(RuntimeError):
    """Raised when a remote command fails unexpectedly or times out."""


class ActionGuardError(RuntimeError):
    """Raised when a submitted Slurm script violates safety policies."""


@dataclass(slots=True)
class ServerConfig:
    """Configuration for the MCP server and remote Slurm environment."""

    ssh_host: str
    ssh_username: str
    ssh_port: int = 22
    ssh_key_path: str | None = None
    ssh_password: str | None = None
    allow_unknown_hosts: bool = False
    remote_workdir: str = "/tmp/mcp-slurm"
    connect_timeout: int = 15
    command_timeout: int = 60
    log_max_bytes: int = 200_000

    @classmethod
    def from_env(cls) -> "ServerConfig":
        """Load validated configuration from environment variables."""

        host = os.getenv("SLURM_SSH_HOST", "").strip()
        username = os.getenv("SLURM_SSH_USERNAME", "").strip()
        if not host:
            raise ConfigurationError("Missing required environment variable: SLURM_SSH_HOST")
        if not username:
            raise ConfigurationError("Missing required environment variable: SLURM_SSH_USERNAME")

        remote_workdir = os.getenv("SLURM_REMOTE_WORKDIR", "/tmp/mcp-slurm").strip() or "/tmp/mcp-slurm"
        if not remote_workdir.startswith("/"):
            raise ConfigurationError("SLURM_REMOTE_WORKDIR must be an absolute POSIX path.")

        key_path = os.getenv("SLURM_SSH_KEY_PATH")
        if key_path:
            key_path = str(Path(key_path).expanduser())

        return cls(
            ssh_host=host,
            ssh_username=username,
            ssh_port=int(os.getenv("SLURM_SSH_PORT", "22")),
            ssh_key_path=key_path,
            ssh_password=os.getenv("SLURM_SSH_PASSWORD"),
            allow_unknown_hosts=os.getenv("SLURM_SSH_ALLOW_UNKNOWN_HOSTS", "false").strip().lower()
            in {"1", "true", "yes", "on"},
            remote_workdir=remote_workdir,
            connect_timeout=int(os.getenv("SLURM_CONNECT_TIMEOUT", "15")),
            command_timeout=int(os.getenv("SLURM_COMMAND_TIMEOUT", "60")),
            log_max_bytes=int(os.getenv("SLURM_LOG_MAX_BYTES", "200000")),
        )


@dataclass(slots=True)
class SSHCommandResult:
    """Result of a remote SSH command."""

    stdout: str
    stderr: str
    exit_code: int


@dataclass(slots=True)
class JobInfo:
    """Structured representation of a Slurm job entry."""

    job_id: str
    user: str
    state: str
    partition: str
    time_used: str
    nodes: str
    node_or_reason: str
    name: str


@dataclass(slots=True)
class PartitionInfo:
    """Structured representation of a Slurm partition entry."""

    partition: str
    availability: str
    time_limit: str
    nodes: str
    state: str


@dataclass(slots=True)
class GuardReport:
    """Result of validating a submitted Slurm script."""

    allowed: bool
    violations: list[str] = field(default_factory=list)


@dataclass(slots=True)
class DiagnosisResult:
    """Structured diagnosis result for job or runtime logs."""

    error_type: str
    confidence: float
    matched_keywords: list[str]
    suggested_fix: str


class SSHSlurmClient:
    """Minimal SSH/SFTP client for remote Slurm operations."""

    def __init__(self, config: ServerConfig):
        self.config = config
        self._client: paramiko.SSHClient | None = None
        self._lock = threading.Lock()

    def connect(self) -> None:
        """Establish the SSH connection if one is not already open."""

        with self._lock:
            if self._client is not None:
                transport = self._client.get_transport()
                if transport is not None and transport.is_active():
                    return
                self.close()

            client = paramiko.SSHClient()
            if self.config.allow_unknown_hosts:
                client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            else:
                client.load_system_host_keys()
                client.set_missing_host_key_policy(paramiko.RejectPolicy())

            connect_kwargs: dict[str, Any] = {
                "hostname": self.config.ssh_host,
                "port": self.config.ssh_port,
                "username": self.config.ssh_username,
                "timeout": self.config.connect_timeout,
                "banner_timeout": self.config.connect_timeout,
                "auth_timeout": self.config.connect_timeout,
            }
            if self.config.ssh_key_path:
                connect_kwargs["pkey"] = self._load_private_key(self.config.ssh_key_path)
                connect_kwargs["look_for_keys"] = False
                connect_kwargs["allow_agent"] = False
            elif self.config.ssh_password:
                connect_kwargs["password"] = self.config.ssh_password
                connect_kwargs["look_for_keys"] = False
                connect_kwargs["allow_agent"] = False

            try:
                client.connect(**connect_kwargs)
            except Exception as exc:
                raise SSHConnectionError(
                    f"Failed to connect to {self.config.ssh_username}@{self.config.ssh_host}:{self.config.ssh_port}: {exc}"
                ) from exc

            self._client = client
            LOGGER.info("SSH connection established to %s", self.config.ssh_host)

    def _load_private_key(self, key_path: str) -> paramiko.PKey:
        """Load a private key with explicit fallback across common key formats."""

        key_loaders = []
        for key_type_name in ("RSAKey", "Ed25519Key", "ECDSAKey", "DSSKey"):
            key_type = getattr(paramiko, key_type_name, None)
            if key_type is not None and hasattr(key_type, "from_private_key_file"):
                key_loaders.append(key_type.from_private_key_file)
        last_error: Exception | None = None
        for loader in key_loaders:
            try:
                key = loader(key_path)
                LOGGER.info("Loaded private key %s with loader %s", key_path, loader.__qualname__)
                return key
            except Exception as exc:
                last_error = exc
        raise SSHConnectionError(f"Failed to load private key {key_path}: {last_error}")

    def close(self) -> None:
        """Close the SSH connection if it is open."""

        with self._lock:
            if self._client is not None:
                self._client.close()
                self._client = None
                LOGGER.info("SSH connection closed")

    def execute(self, command: str, timeout: int | None = None) -> SSHCommandResult:
        """Execute a command on the remote login node and return its output."""

        self.connect()
        assert self._client is not None
        effective_timeout = timeout or self.config.command_timeout

        with self._lock:
            try:
                _, stdout, stderr = self._client.exec_command(command, timeout=effective_timeout)
                stdout.channel.settimeout(effective_timeout)
                stderr.channel.settimeout(effective_timeout)
                exit_code = stdout.channel.recv_exit_status()
                result = SSHCommandResult(
                    stdout=stdout.read().decode("utf-8", errors="replace"),
                    stderr=stderr.read().decode("utf-8", errors="replace"),
                    exit_code=exit_code,
                )
                LOGGER.debug("Remote command finished with exit_code=%s: %s", exit_code, command)
                return result
            except socket.timeout as exc:
                raise SSHCommandError(f"Remote command timed out after {effective_timeout}s: {command}") from exc
            except Exception as exc:
                raise SSHCommandError(f"Remote command execution failed: {exc}") from exc

    def write_remote_text(self, remote_path: str, content: str, mode: int = 0o600) -> None:
        """Write text content to a remote file using SFTP."""

        self.connect()
        assert self._client is not None
        with self._lock:
            sftp = self._client.open_sftp()
            try:
                self._mkdir_p(sftp, posixpath.dirname(remote_path))
                with sftp.file(remote_path, "w") as handle:
                    handle.write(content)
                sftp.chmod(remote_path, mode)
            except Exception as exc:
                raise SSHCommandError(f"Failed to write remote file {remote_path}: {exc}") from exc
            finally:
                sftp.close()

    def read_remote_text(self, remote_path: str, max_bytes: int | None = None) -> str:
        """Read text from a remote file, optionally truncating to the last bytes."""

        self.connect()
        assert self._client is not None
        with self._lock:
            sftp = self._client.open_sftp()
            try:
                with sftp.file(remote_path, "r") as handle:
                    data = handle.read()
            except FileNotFoundError as exc:
                raise SSHCommandError(f"Remote file does not exist: {remote_path}") from exc
            except Exception as exc:
                raise SSHCommandError(f"Failed to read remote file {remote_path}: {exc}") from exc
            finally:
                sftp.close()

        if isinstance(data, bytes):
            text = data.decode("utf-8", errors="replace")
        else:
            text = str(data)
        if max_bytes is not None and len(text.encode("utf-8")) > max_bytes:
            encoded = text.encode("utf-8")
            tail = encoded[-max_bytes:].decode("utf-8", errors="replace")
            return "[truncated to last bytes]\n" + tail
        return text

    def path_exists(self, remote_path: str) -> bool:
        """Check whether a remote path exists."""

        self.connect()
        assert self._client is not None
        with self._lock:
            sftp = self._client.open_sftp()
            try:
                sftp.stat(remote_path)
                return True
            except OSError:
                return False
            finally:
                sftp.close()

    def list_matching(self, directory: str, pattern: str) -> list[str]:
        """Return files in a directory that match a shell glob pattern."""

        command = (
            f"cd {shlex.quote(directory)} >/dev/null 2>&1 && "
            f"find . -maxdepth 1 -type f -name {shlex.quote(pattern)} -printf '%f\\n' | sort"
        )
        result = self.execute(command)
        if result.exit_code != 0:
            return []
        return [line.strip() for line in result.stdout.splitlines() if line.strip()]

    def _mkdir_p(self, sftp: paramiko.SFTPClient, remote_dir: str) -> None:
        if not remote_dir or remote_dir == "/":
            return
        pending: list[str] = []
        current = remote_dir
        while current not in ("", "/"):
            pending.append(current)
            current = posixpath.dirname(current)
        for path in reversed(pending):
            try:
                sftp.stat(path)
            except OSError:
                sftp.mkdir(path)


class ActionGuard:
    """Validate Slurm scripts before they are uploaded and submitted."""

    _DANGEROUS_PATTERNS: list[tuple[re.Pattern[str], str]] = [
        (
            re.compile(r"(^|[\s;&|])rm\s+-rf\s+/(?:\s|$|[\"'/*])", re.IGNORECASE),
            "Destructive root-level deletion is not allowed.",
        ),
        (
            re.compile(r"\bmkfs(?:\.[a-z0-9_+-]+)?\b", re.IGNORECASE),
            "Filesystem formatting commands are not allowed.",
        ),
        (
            re.compile(r"\bdd\b.*\bof=/dev/", re.IGNORECASE),
            "Direct block device writes are not allowed.",
        ),
        (
            re.compile(r":\s*\(\s*\)\s*\{\s*:\s*\|\s*:\s*&\s*\}\s*;", re.IGNORECASE),
            "Fork bombs are not allowed.",
        ),
        (
            re.compile(r"\b(?:shutdown|reboot|poweroff|halt)\b", re.IGNORECASE),
            "System power-management commands are not allowed.",
        ),
        (
            re.compile(r"\bsudo\b", re.IGNORECASE),
            "Privilege escalation with sudo is not allowed.",
        ),
        (
            re.compile(r"\bchmod\s+-R\s+777\s+/", re.IGNORECASE),
            "Recursive permission changes on the filesystem root are not allowed.",
        ),
    ]

    def inspect_slurm_script(self, script_content: str) -> GuardReport:
        """Inspect an ``sbatch`` script for obviously dangerous commands."""

        if not script_content.strip():
            return GuardReport(False, ["The Slurm script is empty."])
        if "\x00" in script_content:
            return GuardReport(False, ["The Slurm script contains NUL bytes and is not valid text."])

        first_line = script_content.splitlines()[0] if script_content.splitlines() else ""
        if not first_line.startswith("#!"):
            return GuardReport(
                False,
                [
                    "The first line of the Slurm script must start with '#!' followed by an interpreter path, "
                    "for example '#!/bin/bash'.",
                ],
            )

        violations: list[str] = []
        for line_number, raw_line in enumerate(script_content.splitlines(), start=1):
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            for pattern, message in self._DANGEROUS_PATTERNS:
                if pattern.search(line):
                    violations.append(f"Line {line_number}: {message} Offending content: {line}")

        if "#SBATCH" not in script_content:
            violations.append("The script does not contain any #SBATCH directives and does not look like an sbatch file.")

        return GuardReport(allowed=not violations, violations=violations)

    def enforce(self, script_content: str) -> None:
        """Raise ``ActionGuardError`` if the script fails safety validation."""

        report = self.inspect_slurm_script(script_content)
        if not report.allowed:
            raise ActionGuardError("\n".join(report.violations))


class ErrorDiagnoser:
    """Classify common Slurm/HPC failure modes from log text."""

    _MISSING_MODULE_RE = re.compile(r"No module named ['\"]([^'\"]+)['\"]")

    _SIGNATURES: list[tuple[str, list[str], str, float]] = [
        (
            "python_module_missing",
            ["no module named", "modulenotfounderror", "importerror"],
            (
                "Install the missing Python package in the target runtime environment, "
                "or load the correct module/conda environment before launching the job."
            ),
            0.99,
        ),
        (
            "cuda_error",
            [
                "cuda error",
                "cuda out of memory",
                "device-side assert triggered",
                "cublas status",
                "cudnn status",
                "nccl",
                "driver version is insufficient",
            ],
            (
                "Verify GPU allocation, CUDA driver/runtime compatibility, and library versions. "
                "If memory-related, reduce batch size or request a GPU with more memory."
            ),
            0.96,
        ),
        (
            "out_of_memory",
            [
                "out of memory",
                "memoryerror",
                "oom-kill",
                "oom kill",
                "detected 1 oom-kill event",
                "state=out_of_memory",
            ],
            (
                "Increase the Slurm memory request, reduce in-process memory usage, "
                "or lower node-level parallelism before retrying."
            ),
            0.94,
        ),
        (
            "timeout",
            [
                "time limit",
                "timelimit",
                "due to time limit",
                "state=timeout",
                "cancelled at",
            ],
            (
                "Increase wall time, checkpoint intermediate state, or split the workload "
                "into smaller tasks before resubmitting."
            ),
            0.93,
        ),
        (
            "mpi_error",
            [
                "libmpi.so",
                "mpirun",
                "mpiexec",
                "mpi_init",
                "unable to locate a modulefile",
                "conflicts with the currently loaded module",
            ],
            (
                "Repair the MPI runtime environment by loading a compatible MPI module, "
                "checking LD_LIBRARY_PATH, and ensuring the job script activates the right stack."
            ),
            0.9,
        ),
    ]

    def diagnose(self, log_content: str) -> DiagnosisResult:
        """Return a structured diagnosis for a job log or scheduler diagnostic."""

        lowered = (log_content or "").lower()
        missing_modules = sorted(set(self._MISSING_MODULE_RE.findall(log_content or "")))
        if missing_modules:
            matched = ["No module named"] + missing_modules
            return DiagnosisResult(
                error_type="python_module_missing",
                confidence=0.99,
                matched_keywords=matched,
                suggested_fix=(
                    "Install the missing package(s) in the remote environment, for example with "
                    f"pip/conda, and ensure the Slurm script activates that environment first: {', '.join(missing_modules)}."
                ),
            )

        for error_type, keywords, fix, confidence in self._SIGNATURES:
            matched = [keyword for keyword in keywords if keyword in lowered]
            if matched:
                return DiagnosisResult(
                    error_type=error_type,
                    confidence=confidence,
                    matched_keywords=matched,
                    suggested_fix=fix,
                )

        if "traceback" in lowered:
            return DiagnosisResult(
                error_type="python_runtime_error",
                confidence=0.75,
                matched_keywords=["traceback"],
                suggested_fix=(
                    "Inspect the Python stack trace, verify function inputs and dependencies, "
                    "and rerun the job interactively if possible to reproduce the failure."
                ),
            )

        return DiagnosisResult(
            error_type="unknown",
            confidence=0.2,
            matched_keywords=[],
            suggested_fix=(
                "No known error signature was detected. Inspect the full Slurm stdout/stderr, "
                "scheduler state via sacct/scontrol, and environment setup before retrying."
            ),
        )


class SlurmLogResolver:
    """Resolve the standard output path for a completed or running Slurm job."""

    def __init__(self, client: SSHSlurmClient):
        self.client = client

    def resolve_stdout_path(self, job_id: str) -> str:
        """Resolve the stdout log path for a Slurm job ID."""

        scontrol = self.client.execute(f"scontrol show job {shlex.quote(job_id)}")
        if scontrol.exit_code != 0:
            raise SSHCommandError(
                f"Unable to inspect job {job_id} with scontrol: {self._best_error(scontrol)}"
            )

        job_name = self._extract_scontrol_field(scontrol.stdout, "JobName")
        workdir = self._extract_scontrol_field(scontrol.stdout, "WorkDir")
        stdout_path = self._extract_scontrol_field(scontrol.stdout, "StdOut")

        sacct = self.client.execute(
            f"sacct -j {shlex.quote(job_id)} --format=JobIDRaw,JobName,WorkDir -P -n"
        )
        if sacct.exit_code == 0:
            for row in self._parse_sacct_rows(sacct.stdout):
                if row.get("JobIDRaw") == job_id:
                    job_name = row.get("JobName") or job_name
                    workdir = row.get("WorkDir") or workdir
                    break

        paths = self._resolve_job_paths(
            client=self.client,
            job_id=job_id,
            job_name=job_name,
            workdir=workdir,
            stdout_path=stdout_path,
            stderr_path=self._extract_scontrol_field(scontrol.stdout, "StdErr"),
        )
        if paths.stdout:
            return paths.stdout
        raise SSHCommandError(f"Unable to resolve the stdout log path for job {job_id}.")

    def _parse_sacct_rows(self, text: str) -> list[dict[str, str]]:
        rows: list[dict[str, str]] = []
        for raw_line in (text or "").splitlines():
            line = raw_line.strip()
            if not line:
                continue
            parts = line.split("|")
            rows.append(
                {
                    "JobIDRaw": parts[0] if len(parts) > 0 else "",
                    "JobName": parts[1] if len(parts) > 1 else "",
                    "WorkDir": parts[2] if len(parts) > 2 else "",
                }
            )
        return rows

    def _parse_sacct_rows_extended(self, text: str) -> list[dict[str, str]]:
        rows: list[dict[str, str]] = []
        for raw_line in (text or "").splitlines():
            line = raw_line.strip()
            if not line:
                continue
            parts = line.split("|")
            rows.append(
                {
                    "JobIDRaw": parts[0] if len(parts) > 0 else "",
                    "JobName": parts[1] if len(parts) > 1 else "",
                    "State": parts[2] if len(parts) > 2 else "",
                    "ExitCode": parts[3] if len(parts) > 3 else "",
                    "Reason": parts[4] if len(parts) > 4 else "",
                    "Partition": parts[5] if len(parts) > 5 else "",
                    "WorkDir": parts[6] if len(parts) > 6 else "",
                }
            )
        return rows

    def _resolve_job_paths(
        self,
        client: SSHSlurmClient,
        job_id: str,
        job_name: str | None,
        workdir: str | None,
        stdout_path: str | None,
        stderr_path: str | None,
    ) -> Any:
        resolved_stdout = self._expand_slurm_path(stdout_path, job_id, job_name)
        resolved_stderr = self._expand_slurm_path(stderr_path, job_id, job_name)

        if not resolved_stdout and workdir:
            if job_name:
                candidate = posix_join(workdir, f"{job_name}_{job_id}.out")
                if client.path_exists(candidate):
                    resolved_stdout = candidate
            if not resolved_stdout:
                candidate = posix_join(workdir, f"slurm-{job_id}.out")
                if client.path_exists(candidate):
                    resolved_stdout = candidate
            if not resolved_stdout:
                matches = client.list_matching(workdir, f"*{job_id}*.out")
                if matches:
                    resolved_stdout = posix_join(workdir, matches[0])

        if not resolved_stderr and workdir:
            if job_name:
                candidate = posix_join(workdir, f"{job_name}_{job_id}.err")
                if client.path_exists(candidate):
                    resolved_stderr = candidate
            if not resolved_stderr:
                candidate = posix_join(workdir, f"slurm-{job_id}.err")
                if client.path_exists(candidate):
                    resolved_stderr = candidate
            if not resolved_stderr:
                matches = client.list_matching(workdir, f"*{job_id}*.err")
                if matches:
                    resolved_stderr = posix_join(workdir, matches[0])

        return type(
            "ResolvedPaths",
            (),
            {"stdout": resolved_stdout, "stderr": resolved_stderr, "workdir": workdir},
        )()

    def _extract_scontrol_field(self, text: str, key: str) -> str | None:
        match = re.search(rf"{key}=([^ \n]+)", text or "")
        return match.group(1) if match else None

    def _expand_slurm_path(self, remote_path: str | None, job_id: str, job_name: str | None) -> str | None:
        if not remote_path:
            return None
        expanded = remote_path
        replacements = {"%j": job_id, "%J": job_id, "%A": job_id}
        if job_name:
            replacements["%x"] = job_name
        for token, value in replacements.items():
            expanded = expanded.replace(token, value)
        return expanded

    def _best_error(self, result: SSHCommandResult) -> str:
        return (result.stderr or result.stdout or f"exit_code={result.exit_code}").strip()


class HPCMCPService:
    """Facade that coordinates SSH access, Action Guard, and diagnostics."""

    def __init__(self, config: ServerConfig):
        self.config = config
        self.client = SSHSlurmClient(config)
        self.guard = ActionGuard()
        self.diagnoser = ErrorDiagnoser()
        self.log_resolver = SlurmLogResolver(self.client)

    def close(self) -> None:
        self.client.close()

    def list_jobs(self, user: str | None = None) -> list[dict[str, Any]]:
        """List Slurm jobs in a structured format."""

        user_clause = f" -u {shlex.quote(user)}" if user else ""
        command = (
            f"squeue -h{user_clause} "
            "-o '%A|%u|%T|%P|%M|%D|%R|%j'"
        )
        result = self.client.execute(command)
        if result.exit_code != 0:
            raise SSHCommandError(f"squeue failed: {(result.stderr or result.stdout).strip()}")

        jobs: list[dict[str, Any]] = []
        for line in result.stdout.splitlines():
            parts = [part.strip() for part in line.split("|")]
            if len(parts) != 8:
                continue
            jobs.append(
                asdict(
                    JobInfo(
                        job_id=parts[0],
                        user=parts[1],
                        state=parts[2],
                        partition=parts[3],
                        time_used=parts[4],
                        nodes=parts[5],
                        node_or_reason=parts[6],
                        name=parts[7],
                    )
                )
            )
        return jobs

    def list_partitions(self) -> list[dict[str, Any]]:
        """List Slurm partitions in a structured format."""

        result = self.client.execute("sinfo -h -o '%P|%a|%l|%D|%t'")
        if result.exit_code != 0:
            raise SSHCommandError(f"sinfo failed: {(result.stderr or result.stdout).strip()}")

        partitions: list[dict[str, Any]] = []
        for line in result.stdout.splitlines():
            parts = [part.strip() for part in line.split("|")]
            if len(parts) != 5:
                continue
            partitions.append(
                asdict(
                    PartitionInfo(
                        partition=parts[0],
                        availability=parts[1],
                        time_limit=parts[2],
                        nodes=parts[3],
                        state=parts[4],
                    )
                )
            )
        return partitions

    def get_job_status(self, job_id: str) -> dict[str, Any]:
        """Return scheduler-visible status for a specific job."""

        quoted_job_id = shlex.quote(job_id)
        sacct = self.client.execute(
            f"sacct -j {quoted_job_id} --format=JobIDRaw,JobName,State,ExitCode,Reason,Partition,WorkDir -P -n"
        )
        scontrol = self.client.execute(f"scontrol show job {quoted_job_id}")

        if sacct.exit_code != 0 and scontrol.exit_code != 0:
            details = "; ".join(
                message
                for message in (
                    (sacct.stderr or sacct.stdout).strip(),
                    (scontrol.stderr or scontrol.stdout).strip(),
                )
                if message
            )
            raise SSHCommandError(f"Unable to query job status: {details or 'scheduler query failed'}")

        status = {
            "job_id": job_id,
            "job_name": "",
            "state": "UNKNOWN",
            "exit_code": "unknown",
            "reason": "unknown",
            "partition": "",
            "workdir": "",
        }

        for row in self.log_resolver._parse_sacct_rows_extended(sacct.stdout):
            if row.get("JobIDRaw") != job_id:
                continue
            status["job_name"] = row.get("JobName", "")
            status["state"] = row.get("State", "UNKNOWN")
            status["exit_code"] = row.get("ExitCode", "unknown")
            status["reason"] = row.get("Reason", "unknown")
            status["partition"] = row.get("Partition", "")
            status["workdir"] = row.get("WorkDir", "")
            break

        status["job_name"] = status["job_name"] or (
            self.log_resolver._extract_scontrol_field(scontrol.stdout, "JobName") or ""
        )
        status["state"] = self.log_resolver._extract_scontrol_field(scontrol.stdout, "JobState") or status["state"]
        status["reason"] = self.log_resolver._extract_scontrol_field(scontrol.stdout, "Reason") or status["reason"]
        status["partition"] = (
            self.log_resolver._extract_scontrol_field(scontrol.stdout, "Partition") or status["partition"]
        )
        status["workdir"] = self.log_resolver._extract_scontrol_field(scontrol.stdout, "WorkDir") or status["workdir"]

        paths = self.log_resolver._resolve_job_paths(
            client=self.client,
            job_id=job_id,
            job_name=status["job_name"] or None,
            workdir=status["workdir"] or None,
            stdout_path=self.log_resolver._extract_scontrol_field(scontrol.stdout, "StdOut"),
            stderr_path=self.log_resolver._extract_scontrol_field(scontrol.stdout, "StdErr"),
        )
        status["stdout_path"] = paths.stdout
        status["stderr_path"] = paths.stderr
        return status

    def submit_slurm_job(self, script_content: str) -> dict[str, Any]:
        """Upload an sbatch script to the remote workspace and submit it safely."""

        normalized_script = self._normalize_batch_script(script_content)
        self.guard.enforce(normalized_script)

        remote_path = posix_join(
            self.config.remote_workdir,
            f"mcp_job_{time.strftime('%Y%m%dT%H%M%S')}_{uuid.uuid4().hex[:8]}.slurm",
        )
        self.client.write_remote_text(remote_path, normalized_script)

        submit_cmd = f"sbatch --parsable {shlex.quote(remote_path)}"
        result = self.client.execute(submit_cmd)
        if result.exit_code != 0:
            raise SSHCommandError(f"sbatch failed: {(result.stderr or result.stdout).strip()}")

        stdout = result.stdout.strip()
        job_id = stdout.split(";", 1)[0].strip()
        if not job_id.isdigit():
            raise SSHCommandError(f"Unable to parse Job ID from sbatch output: {stdout}")

        return {
            "job_id": job_id,
            "remote_script_path": remote_path,
            "scheduler_message": stdout,
        }

    def _normalize_batch_script(self, script_content: str) -> str:
        """Normalize batch script text before validation and upload."""

        text = (script_content or "").replace("\r\n", "\n").replace("\r", "\n")
        text = text.lstrip("\ufeff")

        lines = text.splitlines()
        while lines and not lines[0].strip():
            lines.pop(0)
        normalized = "\n".join(lines)
        if normalized and not normalized.endswith("\n"):
            normalized += "\n"
        return normalized

    def read_job_log(self, job_id: str) -> str:
        """Read the standard output log for a Slurm job ID."""

        resolved_path = self.log_resolver.resolve_stdout_path(job_id)
        LOGGER.info("Resolved stdout path for job %s: %s", job_id, resolved_path)
        return self.client.read_remote_text(resolved_path, max_bytes=self.config.log_max_bytes)

    def diagnose_error(self, log_content: str) -> dict[str, Any]:
        """Classify a log string and return a structured remediation hint."""

        return asdict(self.diagnoser.diagnose(log_content))


def posix_join(base: str, name: str) -> str:
    """Join two POSIX path fragments without depending on the local OS."""

    return (base.rstrip("/") + "/" + name.lstrip("/")) if base else name


_SERVICE: HPCMCPService | None = None
_SERVICE_LOCK = threading.Lock()


def get_service() -> HPCMCPService:
    """Return a lazily initialized service singleton."""

    global _SERVICE
    with _SERVICE_LOCK:
        if _SERVICE is None:
            config = ServerConfig.from_env()
            _SERVICE = HPCMCPService(config)
            atexit.register(_SERVICE.close)
            LOGGER.info("Initialized HPC MCP service for host=%s", config.ssh_host)
        return _SERVICE


mcp = FastMCP(
    name="slurm-hpc",
    instructions=(
        "Tools in this server operate on a remote Slurm cluster over SSH. "
        "Use list_jobs and list_partitions to inspect scheduler state, get_job_status to inspect a specific job, "
        "submit_slurm_job to submit validated sbatch scripts, job_log://{job_id} to read stdout logs, "
        "and diagnose_error to classify failures."
    ),
    json_response=True,
)


@mcp.tool()
def list_jobs(user: str | None = None) -> list[dict[str, Any]]:
    """List current Slurm jobs visible from the configured login node.

    Args:
        user: Optional Slurm username filter. When omitted, the server returns
            all jobs visible to the connected account via ``squeue``.

    Returns:
        A list of structured job objects. Each object includes ``job_id``,
        ``user``, ``state``, ``partition``, ``time_used``, ``nodes``,
        ``node_or_reason``, and ``name``.

    Notes:
        This tool is read-only. It does not change cluster state.
    """

    try:
        return get_service().list_jobs(user=user)
    except Exception as exc:
        LOGGER.exception("list_jobs failed")
        raise RuntimeError(f"list_jobs failed: {exc}") from exc


@mcp.tool()
def submit_slurm_job(script_content: str) -> dict[str, Any]:
    """Validate, upload, and submit an ``sbatch`` script to the Slurm cluster.

    Args:
        script_content: Full text of the Slurm batch script. The content should
            include a shebang and the required ``#SBATCH`` directives.

    Returns:
        A dictionary containing:
        - ``job_id``: the parsed Slurm Job ID
        - ``remote_script_path``: the path of the uploaded script on the login node
        - ``scheduler_message``: the raw ``sbatch --parsable`` output

    Safety:
        Before submission, the server runs an Action Guard check to block
        obviously dangerous commands such as destructive root deletion, block
        device writes, privilege escalation, or reboot/shutdown operations.

    Failure modes:
        The tool raises an error if the SSH connection fails, the remote upload
        fails, the script is rejected by Action Guard, or ``sbatch`` returns a
        non-zero exit status.
    """

    try:
        return get_service().submit_slurm_job(script_content)
    except Exception as exc:
        LOGGER.exception("submit_slurm_job failed")
        raise RuntimeError(f"submit_slurm_job failed: {exc}") from exc


@mcp.tool()
def list_partitions() -> list[dict[str, Any]]:
    """List partitions and their basic scheduler state.

    Returns:
        A list of partition objects containing ``partition``, ``availability``,
        ``time_limit``, ``nodes``, and ``state``.
    """

    try:
        return get_service().list_partitions()
    except Exception as exc:
        LOGGER.exception("list_partitions failed")
        raise RuntimeError(f"list_partitions failed: {exc}") from exc


@mcp.tool()
def get_job_status(job_id: str) -> dict[str, Any]:
    """Query the scheduler-visible status of a specific Slurm job.

    Args:
        job_id: Slurm Job ID to inspect.

    Returns:
        A structured object containing scheduler state, exit code, reason,
        partition, workdir, and resolved stdout/stderr paths when available.
    """

    try:
        return get_service().get_job_status(job_id)
    except Exception as exc:
        LOGGER.exception("get_job_status failed")
        raise RuntimeError(f"get_job_status failed: {exc}") from exc


@mcp.resource("job_log://{job_id}")
def job_log(job_id: str) -> str:
    """Read the standard output log for a Slurm job.

    Args:
        job_id: Slurm Job ID whose stdout log should be retrieved.

    Returns:
        The textual contents of the resolved stdout log. If the log is larger
        than the configured byte limit, the resource returns the last bytes with
        a truncation notice.

    Resolution strategy:
        The server first queries ``scontrol show job`` to locate ``StdOut``.
        If that path is not available, it falls back to ``sacct`` and common
        Slurm naming conventions such as ``slurm-<jobid>.out``.
    """

    try:
        return get_service().read_job_log(job_id)
    except Exception as exc:
        LOGGER.exception("job_log resource failed")
        raise RuntimeError(f"job_log resource failed: {exc}") from exc


@mcp.tool()
def diagnose_error(log_content: str) -> dict[str, Any]:
    """Classify common HPC failure patterns from job output or scheduler logs.

    Args:
        log_content: Raw stdout, stderr, or scheduler diagnostic text captured
            from a Slurm job.

    Returns:
        A structured diagnosis with:
        - ``error_type``: normalized category such as ``out_of_memory``,
          ``python_module_missing``, ``cuda_error``, or ``timeout``
        - ``confidence``: heuristic confidence score between 0 and 1
        - ``matched_keywords``: key phrases that triggered the classification
        - ``suggested_fix``: actionable remediation guidance for the operator or LLM

    Notes:
        This tool uses deterministic keyword-based classification. It does not
        call an LLM and is suitable for guardrailed automatic recovery flows.
    """

    try:
        return get_service().diagnose_error(log_content)
    except Exception as exc:
        LOGGER.exception("diagnose_error failed")
        raise RuntimeError(f"diagnose_error failed: {exc}") from exc


def main() -> None:
    """Start the MCP server using the configured transport."""

    transport = os.getenv("MCP_TRANSPORT", "stdio").strip().lower() or "stdio"
    LOGGER.info("Starting MCP server with transport=%s", transport)
    mcp.run(transport=transport)


if __name__ == "__main__":
    main()
