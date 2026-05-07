import sys
import types
import unittest

fastmcp_module = types.ModuleType("mcp.server.fastmcp")


class _FakeFastMCP:
    def __init__(self, *args, **kwargs):
        self.args = args
        self.kwargs = kwargs

    def tool(self):
        def decorator(fn):
            return fn

        return decorator

    def resource(self, _uri):
        def decorator(fn):
            return fn

        return decorator

    def run(self, transport="stdio"):
        return None


fastmcp_module.FastMCP = _FakeFastMCP
server_module = types.ModuleType("mcp.server")
server_module.fastmcp = fastmcp_module
mcp_module = types.ModuleType("mcp")
mcp_module.server = server_module
sys.modules.setdefault("mcp", mcp_module)
sys.modules.setdefault("mcp.server", server_module)
sys.modules.setdefault("mcp.server.fastmcp", fastmcp_module)

from mcp_hpc_server import ActionGuard, ErrorDiagnoser, HPCMCPService, ServerConfig, SlurmLogResolver


class FakeClient:
    def __init__(self, responses):
        self.responses = responses

    def execute(self, command: str, timeout=None):
        for needle, result in self.responses:
            if needle in command:
                return result
        raise AssertionError(f"Unexpected command: {command}")

    def path_exists(self, remote_path: str) -> bool:
        return remote_path.endswith(".out") or remote_path.endswith(".err")

    def list_matching(self, directory: str, pattern: str):
        return []


class SimpleResult:
    def __init__(self, stdout="", stderr="", exit_code=0):
        self.stdout = stdout
        self.stderr = stderr
        self.exit_code = exit_code


class MCPServerLogicTests(unittest.TestCase):
    def setUp(self) -> None:
        self.config = ServerConfig(
            ssh_host="example.com",
            ssh_username="tester",
            ssh_key_path=None,
            ssh_password="secret",
        )

    def test_action_guard_requires_shebang(self) -> None:
        guard = ActionGuard()
        report = guard.inspect_slurm_script("echo hello\n")
        self.assertFalse(report.allowed)
        self.assertIn("first line", report.violations[0].lower())

    def test_normalize_batch_script_strips_leading_blank_lines_and_bom(self) -> None:
        service = HPCMCPService(self.config)
        normalized = service._normalize_batch_script("\ufeff\n\n#!/bin/bash\r\n#SBATCH --job-name=x\r\n")
        self.assertTrue(normalized.startswith("#!/bin/bash\n"))
        self.assertNotIn("\r", normalized)

    def test_diagnose_error_detects_missing_module(self) -> None:
        result = ErrorDiagnoser().diagnose("ModuleNotFoundError: No module named 'mpi4py'")
        self.assertEqual(result.error_type, "python_module_missing")
        self.assertIn("mpi4py", result.matched_keywords)

    def test_list_partitions_parses_sinfo(self) -> None:
        service = HPCMCPService(self.config)
        service.client = FakeClient(
            [
                (
                    "sinfo -h -o",
                    SimpleResult(stdout="wzhdtest|up|3-00:00:00|18|alloc\n"),
                )
            ]
        )
        partitions = service.list_partitions()
        self.assertEqual(partitions[0]["partition"], "wzhdtest")
        self.assertEqual(partitions[0]["state"], "alloc")

    def test_get_job_status_parses_scheduler_data(self) -> None:
        service = HPCMCPService(self.config)
        service.client = FakeClient(
            [
                (
                    "sacct -j 37285107",
                    SimpleResult(
                        stdout="37285107|mcp_test|COMPLETED|0:0|None|wzhdtest|/work/home/acuh962xut\n"
                    ),
                ),
                (
                    "scontrol show job 37285107",
                    SimpleResult(
                        stdout=(
                            "JobName=mcp_test JobState=COMPLETED Reason=None Partition=wzhdtest "
                            "StdOut=/work/home/acuh962xut/slurm-37285107.out "
                            "StdErr=/work/home/acuh962xut/slurm-37285107.err "
                            "WorkDir=/work/home/acuh962xut"
                        )
                    ),
                ),
            ]
        )
        service.log_resolver = SlurmLogResolver(service.client)
        status = service.get_job_status("37285107")
        self.assertEqual(status["state"], "COMPLETED")
        self.assertEqual(status["partition"], "wzhdtest")
        self.assertTrue(status["stdout_path"].endswith("slurm-37285107.out"))


if __name__ == "__main__":
    unittest.main()
