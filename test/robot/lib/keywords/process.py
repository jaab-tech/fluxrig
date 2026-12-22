# Copyright (c) 2026 JAAB Tech SAS, Uruguay
# SPDX-License-Identifier: Apache-2.0

import os
import subprocess
import signal
import shutil
import time
import tomli
from robot.api import logger
from robot.api.deco import keyword

from binpaths import bin_dir
from ports import materialize, port as shifted_port

_FALLBACK_ROOT = None


def _fallback_work_root():
    """One run root per process when run.sh did not provide one."""
    global _FALLBACK_ROOT
    if _FALLBACK_ROOT is None:
        stamp = time.strftime("%Y%m%d_%H%M%S")
        run_root = os.path.join("/tmp/fluxrig", f"robot_run_{stamp}_{os.getpid()}")
        _FALLBACK_ROOT = os.path.join(run_root, "work")
        os.makedirs(_FALLBACK_ROOT, exist_ok=True)
        # The owner, so run.sh's pruning keeps this root while the run lives.
        with open(os.path.join(run_root, ".owner"), "w") as fh:
            fh.write(str(os.getpid()))
    return _FALLBACK_ROOT


class ProcessKeywords:
    """
    Keywords for managing fluxrig processes (Mixer, Rack) and workspace.
    Expects 'self.processes' and 'self.root_dir' to be available on the instance.
    """

    def _parse_toml(self, config_file: str) -> dict:
        with open(config_file, "rb") as f:
            return tomli.load(f)

    def _prepare_component_dir(self, comp_home):
        # Create Isolated Directory Structure
        os.makedirs(os.path.join(comp_home, "data"), exist_ok=True)
        os.makedirs(os.path.join(comp_home, "logs"), exist_ok=True)
        return comp_home

    @keyword
    def force_cleanup_environment(self, *suite_ports):
        """
        Stops the fluxrig processes that this Robot run started and left
        running, such as those of a suite whose teardown failed, then checks
        that the suites' shared ports, and those given as arguments, are free.

        Only children of this process are signalled. Never by name or by port
        alone: the host can be shared, and another run's Mixer has both.
        """
        pids = []
        for name in ("fluxrig", "fluxrig-mixer", "iso8583-tool"):
            found = subprocess.run(
                ["pgrep", "-P", str(os.getpid()), "-x", name], capture_output=True, text=True
            )
            pids += [int(p) for p in found.stdout.split()]

        if pids:
            logger.info(f"Stopping what this run left running (PIDs: {pids})")
            for sig in (signal.SIGTERM, signal.SIGKILL):
                for pid in pids:
                    try:
                        os.kill(pid, sig)
                    except ProcessLookupError:
                        continue
                if sig == signal.SIGTERM:
                    time.sleep(1.0)

        script = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "e2e", "utils", "require_free_ports.sh"
        )
        # The suites' shared ports, moved by FLUXRIG_TEST_PORT_OFFSET. A suite
        # passes its own ports already moved.
        ports = [str(shifted_port(p)) for p in (4222, 8090, 8583, 8590, 54321)] + [str(p) for p in suite_ports]
        check = subprocess.run(["bash", script] + ports, capture_output=True, text=True)
        if check.returncode != 0:
            raise AssertionError(check.stderr.strip())

    @keyword
    def setup_workspace(self, suite_path: str, output_dir: str = None):
        """
        Creates the suite's workspace under the run root and symlinks it to the
        suite directory. Symlinks 'results' to the Robot Framework Output
        Directory (if provided).

        The run root is FLUXRIG_ROBOT_WORK_ROOT, which run.sh sets to the
        `work` directory it prints. Without it (robot called directly), one
        root per process is created under /tmp/fluxrig. The workspace is
        <root>/<suite directory name>. Several .robot files share a suite
        directory, so a second workspace for the same name gets a suffix
        rather than replacing the first one's logs. The root is new for every
        run, so every workspace starts empty.
        """
        suite_name = os.path.basename(os.path.normpath(suite_path))
        root = os.environ.get("FLUXRIG_ROBOT_WORK_ROOT") or _fallback_work_root()
        work_dir = os.path.join(root, suite_name)
        n = 1
        while os.path.exists(work_dir):
            n += 1
            work_dir = os.path.join(root, f"{suite_name}-{n}")
        os.makedirs(work_dir)

        # Link 'work' -> the workspace
        link_path = os.path.join(suite_path, "work")
        if os.path.islink(link_path) or os.path.exists(link_path):
            os.remove(link_path)
        os.symlink(work_dir, link_path)

        # Link 'results' -> Robot Output Dir (where logs/reports are)
        if output_dir:
            results_link = os.path.join(suite_path, "results")
            if os.path.islink(results_link) or os.path.exists(results_link):
                os.remove(results_link)
            # Ensure output_dir is absolute
            abs_output = os.path.abspath(output_dir)
            os.symlink(abs_output, results_link)
            logger.info(f"Workspace created: {work_dir} -> {link_path}")
            logger.info(f"Results linked: {abs_output} -> {results_link}")
        else:
            logger.info(f"Workspace created: {work_dir} -> {link_path} (No results link)")
        logger.console(f"Workspace: {work_dir}")

        return work_dir

    @keyword
    def generate_cluster_key(self, work_dir: str):
        """
        Generates a cluster key in the component's data directory.
        Uses absolute paths.
        """
        # Key location: <work_dir>/data/cluster.key
        target_dir = os.path.join(work_dir, "data")
        os.makedirs(target_dir, exist_ok=True)
        
        bin_path = os.path.join(bin_dir(self.root_dir), "fluxrig")
        key_path = os.path.join(target_dir, "cluster.key")
        
        cmd = [bin_path, "keys", "gen-cluster", "-o", key_path]
        logger.info(f"Generating Key: {' '.join(cmd)}")
        
        subprocess.check_call(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return key_path

    @keyword
    def start_mixer(self, config_file: str, work_dir: str, alias: str = "mixer", extra_args: list = None):
        """
        Starts the fluxrig Mixer process.
        Uses CWD Isolation so TOML relative paths populate the component directory.
        """
        bin_path = os.path.join(bin_dir(self.root_dir), "fluxrig-mixer")
        if not os.path.isabs(config_file):
            config_file = os.path.abspath(config_file)
        # With FLUXRIG_TEST_PORT_OFFSET, a copy with the ports moved.
        config_file = materialize(config_file)
            
        # Parse TOML for Port and Log File
        cfg = self._parse_toml(config_file)
        port = cfg.get("api", {}).get("port", shifted_port(8090))
        snake_port = cfg.get("snake", {}).get("port", shifted_port(4222))
        log_rel_path = cfg.get("logging", {}).get("filename", "logs/mixer.log")

        # work_dir IS the component home now
        comp_home = self._prepare_component_dir(work_dir)
        
        # Determine expected absolute log path (for verification)
        # Since we run with CWD=comp_home, the log will be created at comp_home/log_rel_path
        abs_log_path = os.path.join(comp_home, log_rel_path)
        
        # Don't Override Logs/Store via Env - rely on CWD
        env = os.environ.copy()
        # Remove any lingering overrides if they exist in shell
        env.pop("FLUXRIG_STORE_DIR", None)
        env.pop("FLUXRIG_LOGGING_FILENAME", None)
        # The suites run every Mixer on 127.0.0.1 in an ephemeral, fully local,
        # trusted environment: exactly the deliberate opt-out
        # api.auth_disabled_dangerously exists for. Real deployments set a
        # real api.auth_token instead; Start() refuses to run without one of
        # the two.
        env["FLUXRIG_API_AUTH_DISABLED_DANGEROUSLY"] = "true"

        cmd = [bin_path, "-c", config_file]
        if extra_args:
            cmd.extend(extra_args)
            
        logger.info(f"Starting Mixer '{alias}': {' '.join(cmd)}")
        logger.info(f"  > CWD: {comp_home}")
        logger.info(f"  > Expected Log: {abs_log_path}")
        
        # Capture stdout/stderr to a debug log
        debug_log = os.path.join(comp_home, "logs", "process_stdout.log")
        
        proc = subprocess.Popen(
            cmd,
            stdout=open(debug_log, "w"),
            stderr=subprocess.STDOUT,
            cwd=comp_home, # ISOLATION: Run inside the component dir
            env=env,
            preexec_fn=os.setsid
        )
        
        # Store metadata
        self.processes[alias] = {
            "proc": proc,
            "log_file": abs_log_path,
            "home": comp_home
        }
        
        # Call wait_for_healthy (must be available in the main class or mixin)
        # Since this is a mixin, self.wait_for_healthy works if guaranteed to exist.
        if hasattr(self, 'wait_for_healthy'):
            self.wait_for_healthy(port, snake_port=snake_port)
        else:
            logger.warn("wait_for_healthy not found, skipping health check.")

    @keyword
    def start_rack(self, config_file: str, work_dir: str, mixer_home: str = None, alias: str = "rack", extra_args: list = None):
        """
        Starts a fluxrig Rack process.
        Uses CWD Isolation.
        """
        bin_path = os.path.join(bin_dir(self.root_dir), "fluxrig")
        if not os.path.isabs(config_file):
            config_file = os.path.abspath(config_file)
        # With FLUXRIG_TEST_PORT_OFFSET, a copy with the ports moved.
        config_file = materialize(config_file)

        cfg = self._parse_toml(config_file)
        log_rel_path = cfg.get("logging", {}).get("filename", "logs/rack.log")

        comp_home = self._prepare_component_dir(work_dir)
        store_dir = os.path.join(comp_home, "data")
        abs_log_path = os.path.join(comp_home, log_rel_path)

        # Copy Cluster Key
        if mixer_home:
             mixer_key = os.path.join(mixer_home, "data", "cluster.key")
             rack_key = os.path.join(store_dir, "cluster.key")
             if os.path.exists(mixer_key):
                 shutil.copy(mixer_key, rack_key)
                 logger.info(f"Provisioned cluster key to {rack_key}")
             else:
                 logger.warn(f"Mixer cluster key not found at {mixer_key}")
        
        env = os.environ.copy()
        env.pop("FLUXRIG_STORE_DIR", None)
        env.pop("FLUXRIG_LOGGING_FILENAME", None)

        cmd = [bin_path, "rack", "-c", config_file]
        if extra_args:
            cmd.extend(extra_args)
            
        logger.info(f"Starting Rack '{alias}': {' '.join(cmd)}")
        logger.info(f"  > CWD: {comp_home}")

        debug_log = os.path.join(comp_home, "logs", "process_stdout.log")
        
        proc = subprocess.Popen(
            cmd,
            stdout=open(debug_log, "w"),
            stderr=subprocess.STDOUT,
            cwd=comp_home, # ISOLATION
            env=env,
            preexec_fn=os.setsid
        )
        self.processes[alias] = {
            "proc": proc,
            "log_file": abs_log_path,
            "home": comp_home
        }

    @keyword
    def stop_process(self, alias: str):
        """Stops a specific process by alias."""
        if alias in self.processes:
            entry = self.processes[alias]
            proc = entry["proc"]
            logger.info(f"Stopping {alias} (PID: {proc.pid})")
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
                proc.wait(timeout=5)
            except (ProcessLookupError, subprocess.TimeoutExpired):
                 try:
                     os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                 except:
                     pass
            del self.processes[alias]

    @keyword
    def process_should_have_exited(self, alias: str):
        """Fails while the process started under alias still runs. Returns its
        exit code, and forgets the process so the teardown does not stop it."""
        if alias not in self.processes:
            raise AssertionError(f"no process was started as {alias}")
        proc = self.processes[alias]["proc"]
        code = proc.poll()
        if code is None:
            raise AssertionError(f"{alias} (PID {proc.pid}) still runs")
        del self.processes[alias]
        logger.info(f"{alias} exited with {code}")
        return code

    @keyword
    def stop_all_processes(self):
        """Stops all managed processes."""
        for alias in list(self.processes.keys()):
            self.stop_process(alias)

    @keyword
    def wait_for_port(self, port: int, timeout: int = 30):
        """Waits for a TCP port to be listening using lsof."""
        start = time.time()
        while time.time() - start < timeout:
            try:
                # lsof -i :<port> -sTCP:LISTEN -t
                cmd = ["lsof", "-i", f":{port}", "-sTCP:LISTEN", "-t"]
                output = subprocess.check_output(cmd)
                if output.strip():
                    logger.info(f"Port {port} is listening.")
                    return
            except subprocess.CalledProcessError:
                pass
            time.sleep(1)
        raise RuntimeError(f"Timeout waiting for port {port}")
    @keyword
    def fluxrig_check(self, config_file: str, work_dir: str):
        """
        Runs 'fluxrig check' to verify the environment health.
        """
        bin_path = os.path.join(bin_dir(self.root_dir), "fluxrig")
        if not os.path.isabs(config_file):
            config_file = os.path.abspath(config_file)
        # With FLUXRIG_TEST_PORT_OFFSET, a copy with the ports moved.
        config_file = materialize(config_file)
            
        cmd = [bin_path, "check", "-c", config_file]
        logger.info(f"Running Check: {' '.join(cmd)}")
        # A Rack config names the bus and not the Mixer API, so check would
        # probe the usual port. The suite's Mixer listens on the moved one.
        env = os.environ.copy()
        env.setdefault("FLUXRIG_API_URL", f"http://localhost:{shifted_port(8090)}")

        try:
            output = subprocess.check_output(cmd, stderr=subprocess.STDOUT, cwd=work_dir, env=env).decode()
            logger.info(output)
            if "FAIL" in output:
                 raise AssertionError(f"fluxrig Check Failed:\n{output}")
        except subprocess.CalledProcessError as e:
            raise AssertionError(f"fluxrig Check Error (Code {e.returncode}):\n{e.output.decode()}")
