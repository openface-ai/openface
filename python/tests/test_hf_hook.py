"""Unit tests for openface_ai huggingface_hub hook, PEP 427 wheel builder, and packing verifier."""

from __future__ import annotations

import base64
import contextlib
import hashlib
import io
import os
import pathlib
import sys
import tempfile
import types
import unittest
import zipfile
from unittest import mock

PYTHON_ROOT = pathlib.Path(__file__).resolve().parents[1]
REPO_ROOT = PYTHON_ROOT.parent
if str(PYTHON_ROOT) not in sys.path:
    sys.path.insert(0, str(PYTHON_ROOT))
SCRIPTS_ROOT = PYTHON_ROOT / "scripts"
if str(SCRIPTS_ROOT) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_ROOT))
SPEC_ROOT = REPO_ROOT / "spec"
if str(SPEC_ROOT) not in sys.path:
    sys.path.insert(0, str(SPEC_ROOT))

import openface_ai
import openface_ai.hf_hook as hf_hook
import build_wheels
import verify_packing


class FakeHFModule(types.SimpleNamespace):
    pass


class TestHFHook(unittest.TestCase):
    def setUp(self) -> None:
        hf_hook.clear_miss_cache()
        self._saved_env = dict(os.environ)
        for k in (
            "OPENFACE_DISABLE",
            "OPENFACE_HF_FIRST",
            "OPENFACE_HOOK_MODE",
            "OPENFACE_HOOK_P2P",
            "OPENFACE_HOOK_SEED",
            "OPENFACE_HOOK_ALLOW_ENV_TOKEN",
            "OPENFACE_HOOK_TIMEOUT",
            "OPENFACE_STALL_TIMEOUT",
            "OPENFACE_PULL_TIMEOUT",
            "OPENFACE_QUIET",
            "OPENFACE_DEBUG",
            "OPENFACE_BIN",
            "HF_TOKEN",
            "HUGGING_FACE_HUB_TOKEN",
            "HF_ENDPOINT",
            "HF_HOME",
        ):
            os.environ.pop(k, None)
        # Isolate from any real `hf auth login` token file on the host machine.
        self._token_dir = tempfile.TemporaryDirectory()
        os.environ["HF_TOKEN_PATH"] = os.path.join(self._token_dir.name, "token")

    def tearDown(self) -> None:
        self._token_dir.cleanup()
        os.environ.clear()
        os.environ.update(self._saved_env)
        hf_hook.clear_miss_cache()

    def test_stored_login_token_counts_as_auth(self) -> None:
        # M-7: `hf auth login` writes a token file; private repo IDs must not reach openface.co.
        self.assertFalse(hf_hook._has_env_auth())
        pathlib.Path(os.environ["HF_TOKEN_PATH"]).write_text("   \n", encoding="utf-8")
        self.assertFalse(hf_hook._has_env_auth())
        pathlib.Path(os.environ["HF_TOKEN_PATH"]).write_text("hf_stored_secret\n", encoding="utf-8")
        self.assertTrue(hf_hook._has_env_auth())
        # Env var expansion inside HF_HOME / HF_TOKEN_PATH (matching huggingface_hub/constants.py).
        os.environ["MY_CUSTOM_HF_DIR"] = self._token_dir.name
        os.environ.pop("HF_TOKEN_PATH", None)
        os.environ["HF_HOME"] = "$MY_CUSTOM_HF_DIR"
        self.assertTrue(hf_hook._has_env_auth())
        os.environ["OPENFACE_HOOK_ALLOW_ENV_TOKEN"] = "1"
        self.assertFalse(hf_hook._has_env_auth())

    def test_cli_which_ignores_cwd_and_relative_path(self) -> None:
        # L-2: Never execute an untrusted openface binary planted in the working directory,
        # drive-relative Windows paths, UNC shares, or our own Python console wrapper.
        from openface_ai import _cli

        self.assertFalse(_cli._is_windows_safe_abs_dir("\\Windows\\System32"))
        self.assertFalse(_cli._is_windows_safe_abs_dir("/foo"))
        self.assertFalse(_cli._is_windows_safe_abs_dir("\\\\evil-server\\share\\bin"))
        self.assertFalse(_cli._is_windows_safe_abs_dir("."))
        self.assertTrue(_cli._is_windows_safe_abs_dir("C:\\Program Files\\OpenFace"))

        with tempfile.TemporaryDirectory() as cwd_dir, tempfile.TemporaryDirectory() as bin_dir:
            bin_name = "openface.exe" if os.name == "nt" else "openface"
            planted = pathlib.Path(cwd_dir) / bin_name
            planted.write_text("#!/bin/sh\necho evil\n", encoding="utf-8")
            planted.chmod(0o755)

            real_bin = pathlib.Path(bin_dir) / bin_name
            real_bin.write_text("#!/bin/sh\necho ok\n", encoding="utf-8")
            real_bin.chmod(0o755)

            old_cwd = os.getcwd()
            try:
                os.chdir(cwd_dir)
                os.environ["PATH"] = "." + os.pathsep + ""
                self.assertIsNone(_cli._which_from_path_no_cwd("openface"))
                os.environ["PATH"] = "." + os.pathsep + f'"{bin_dir}"'
                self.assertEqual(_cli._which_from_path_no_cwd("openface"), str(real_bin))
            finally:
                os.chdir(old_cwd)

    def test_default_mode_uses_catalog_only_exact_file_and_no_clobber_ref(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            fake_cached = pathlib.Path(tmp) / "sub" / "model.safetensors"
            fake_cached.parent.mkdir(parents=True, exist_ok=True)
            os.environ["OPENFACE_BIN"] = str(fake_bin)

            hf_calls = []
            cache_ready = {"ready": False}

            def orig_dl(repo_id: str, filename: str, **kwargs):
                hf_calls.append((repo_id, filename, kwargs))
                return "from-hf"

            def try_cache(repo_id: str, filename: str, **kwargs):
                return str(fake_cached) if cache_ready["ready"] else None

            fake_mod = FakeHFModule(
                hf_hub_download=orig_dl,
                try_to_load_from_cache=try_cache,
                constants=types.SimpleNamespace(HF_HUB_CACHE=tmp),
            )
            self.assertTrue(hf_hook.install(fake_mod))
            try:
                invoked_cmds = []

                def fake_run(cmd, **kwargs):
                    invoked_cmds.append((cmd, kwargs.get("env")))
                    fake_cached.write_bytes(b"verified-bytes")
                    cache_ready["ready"] = True
                    return types.SimpleNamespace(returncode=0)

                with mock.patch("subprocess.run", side_effect=fake_run):
                    result = fake_mod.hf_hub_download("Qwen/Qwen3-0.6B-FP8", "model.safetensors", subfolder="sub")

                self.assertEqual(result, str(fake_cached))
                self.assertEqual(len(hf_calls), 0)
                self.assertEqual(len(invoked_cmds), 1)
                cmd = invoked_cmds[0][0]
                self.assertIn("--catalog-only", cmd)
                self.assertIn("--hf-cache", cmd)
                self.assertIn("--no-clobber-ref", cmd)
                self.assertIn("--no-mmproj", cmd)
                self.assertIn("--file=sub/model.safetensors", cmd)
                self.assertIn(f"--out={tmp}", cmd)
                self.assertIn("--repo=Qwen/Qwen3-0.6B-FP8", cmd)
                self.assertIn("--no-seed", cmd)
                self.assertFalse(any(tok.startswith("--include") for tok in cmd))
            finally:
                hf_hook.uninstall(fake_mod)

    def test_40_hex_revision_passed_through_for_snapshot_download(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            fake_cached = pathlib.Path(tmp) / "config.json"
            os.environ["OPENFACE_BIN"] = str(fake_bin)
            commit_sha = "a" * 40
            cache_ready = {"ready": False}

            fake_mod = FakeHFModule(
                hf_hub_download=lambda *a, **kw: "from-hf",
                try_to_load_from_cache=lambda **kw: str(fake_cached) if cache_ready["ready"] else None,
            )
            self.assertTrue(hf_hook.install(fake_mod))
            try:
                seen_cmds = []

                def fake_run(cmd, **kwargs):
                    seen_cmds.append(cmd)
                    fake_cached.write_bytes(b"{}")
                    cache_ready["ready"] = True
                    return types.SimpleNamespace(returncode=0)

                with mock.patch("subprocess.run", side_effect=fake_run):
                    out = fake_mod.hf_hub_download("Qwen/Qwen3-0.6B-FP8", "config.json", revision=commit_sha)
                self.assertEqual(out, str(fake_cached))
                self.assertIn(f"--revision={commit_sha}", seen_cmds[0])

                # Non-main branch names must still bypass straight to Hugging Face.
                with mock.patch("subprocess.run") as run_mock:
                    self.assertEqual(
                        fake_mod.hf_hub_download("Qwen/Qwen3-0.6B-FP8", "config.json", revision="fp16-branch"),
                        "from-hf",
                    )
                    run_mock.assert_not_called()
            finally:
                hf_hook.uninstall(fake_mod)

    def test_gated_token_env_token_local_dir_and_custom_endpoint_bypass(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            os.environ["OPENFACE_BIN"] = str(fake_bin)

            def orig_dl(repo_id: str, filename: str, *args, **kwargs):
                if kwargs.get("token") == "hf_secret":
                    raise PermissionError("401 Unauthorized: gated repo")
                return "from-hf"

            fake_mod = FakeHFModule(hf_hub_download=orig_dl, try_to_load_from_cache=lambda **kw: None)
            self.assertTrue(hf_hook.install(fake_mod))
            try:
                with mock.patch("subprocess.run") as run_mock:
                    # Explicit token -> bypasses and preserves 401
                    with self.assertRaises(PermissionError):
                        fake_mod.hf_hub_download("meta-llama/Llama-Gated", "config.json", token="hf_secret")
                    # local_dir -> bypasses so custom local layout is untouched
                    self.assertEqual(fake_mod.hf_hub_download("org/m", "config.json", local_dir=tmp), "from-hf")
                    # dry_run=True (huggingface_hub 2.x) -> bypasses so DryRunFileInfo is preserved
                    self.assertEqual(fake_mod.hf_hub_download("org/m", "config.json", dry_run=True), "from-hf")
                    # Extra positional arg -> bypasses safely
                    self.assertEqual(fake_mod.hf_hub_download("org/m", "config.json", "sub"), "from-hf")
                    # Custom endpoint kwarg -> bypasses
                    self.assertEqual(fake_mod.hf_hub_download("org/m", "config.json", endpoint="http://127.0.0.1:8081"), "from-hf")
                    # proxies / etag_timeout -> bypasses matching snapshot_download
                    self.assertEqual(
                        fake_mod.hf_hub_download("org/m", "config.json", proxies={"https": "http://127.0.0.1:8080"}),
                        "from-hf",
                    )
                    self.assertEqual(fake_mod.hf_hub_download("org/m", "config.json", etag_timeout=5), "from-hf")
                    # Custom HF_ENDPOINT env -> bypasses
                    os.environ["HF_ENDPOINT"] = "http://127.0.0.1:8081"
                    self.assertEqual(fake_mod.hf_hub_download("org/m", "config.json"), "from-hf")
                    os.environ.pop("HF_ENDPOINT", None)
                    # Env HF_TOKEN -> bypasses by default so private repo IDs never leak to openface.co
                    os.environ["HF_TOKEN"] = "hf_env_secret"
                    self.assertEqual(fake_mod.hf_hub_download("private-org/secret", "config.json"), "from-hf")
                    run_mock.assert_not_called()

                # With OPENFACE_HOOK_ALLOW_ENV_TOKEN=1, subprocess still strips HF_TOKEN from child env!
                os.environ["OPENFACE_HOOK_ALLOW_ENV_TOKEN"] = "1"
                captured_envs = []

                def fake_run(cmd, **kwargs):
                    captured_envs.append(kwargs.get("env", {}))
                    return types.SimpleNamespace(returncode=1)

                with mock.patch("subprocess.run", side_effect=fake_run):
                    fake_mod.hf_hub_download("public-org/model", "config.json")
                self.assertEqual(len(captured_envs), 1)
                self.assertNotIn("HF_TOKEN", captured_envs[0])
                self.assertNotIn("HUGGING_FACE_HUB_TOKEN", captured_envs[0])
            finally:
                hf_hook.uninstall(fake_mod)

    def test_submodule_propagation_and_clean_uninstall(self) -> None:
        orig_dl = lambda repo_id, filename, **kw: "orig"
        fake_hf = FakeHFModule(hf_hub_download=orig_dl, try_to_load_from_cache=lambda **kw: None)
        fake_snap = FakeHFModule(hf_hub_download=orig_dl)
        fake_tr = FakeHFModule(hf_hub_download=orig_dl)

        with mock.patch.dict(
            sys.modules,
            {
                "huggingface_hub": fake_hf,
                "huggingface_hub._snapshot_download": fake_snap,
                "transformers.utils.hub": fake_tr,
            },
        ):
            self.assertTrue(hf_hook.install(fake_hf))
            self.assertTrue(getattr(fake_hf.hf_hub_download, "_openface_wrapped", False))
            self.assertTrue(getattr(fake_snap.hf_hub_download, "_openface_wrapped", False))
            self.assertTrue(getattr(fake_tr.hf_hub_download, "_openface_wrapped", False))
            hf_hook.uninstall(fake_hf)
            self.assertIs(fake_hf.hf_hub_download, orig_dl)
            self.assertIs(fake_snap.hf_hub_download, orig_dl)
            self.assertIs(fake_tr.hf_hub_download, orig_dl)

    def test_miss_falls_back_to_hf_and_only_exit_44_caches_repo_miss(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 44\n", encoding="utf-8")
            os.environ["OPENFACE_BIN"] = str(fake_bin)

            hf_calls = []

            def orig_dl(repo_id: str, filename: str, **kwargs):
                hf_calls.append(filename)
                return f"/hf/{filename}"

            fake_mod = FakeHFModule(hf_hub_download=orig_dl, try_to_load_from_cache=lambda **kw: None)
            self.assertTrue(hf_hook.install(fake_mod))
            try:
                # Exit code 44 (repo not in catalog) MUST cache the repo miss.
                with mock.patch("subprocess.run", return_value=types.SimpleNamespace(returncode=44)) as run_mock:
                    self.assertEqual(fake_mod.hf_hub_download("unindexed/repo", "a.json"), "/hf/a.json")
                    self.assertEqual(fake_mod.hf_hub_download("unindexed/repo", "b.json"), "/hf/b.json")
                    self.assertEqual(run_mock.call_count, 1)
                    self.assertEqual(hf_calls, ["a.json", "b.json"])

                # Exit code 1 (optional file like chat_template.jinja missing from manifest) MUST NOT
                # poison the repo miss cache; subsequent weight download still calls OpenFace!
                fake_weight = pathlib.Path(tmp) / "model.safetensors"
                cache_ready = {"ready": False}
                fake_mod.try_to_load_from_cache = lambda **kw: str(fake_weight) if cache_ready["ready"] else None
                seen_files = []

                def fake_run_indexed(cmd, **kwargs):
                    req_file = next(tok.split("=", 1)[1] for tok in cmd if tok.startswith("--file="))
                    seen_files.append(req_file)
                    if req_file in ("chat_template.jinja", "adapter_config.json"):
                        return types.SimpleNamespace(returncode=1)
                    fake_weight.write_bytes(b"weights")
                    cache_ready["ready"] = True
                    return types.SimpleNamespace(returncode=0)

                with mock.patch("subprocess.run", side_effect=fake_run_indexed):
                    self.assertEqual(fake_mod.hf_hub_download("indexed/model", "chat_template.jinja"), "/hf/chat_template.jinja")
                    self.assertEqual(fake_mod.hf_hub_download("indexed/model", "adapter_config.json"), "/hf/adapter_config.json")
                    self.assertFalse(hf_hook._is_miss_cached("model", "indexed/model", ""))
                    self.assertEqual(fake_mod.hf_hub_download("indexed/model", "model.safetensors"), str(fake_weight))
                self.assertEqual(seen_files, ["chat_template.jinja", "adapter_config.json", "model.safetensors"])
            finally:
                hf_hook.uninstall(fake_mod)

    def test_debug_logs_exact_bypass_reasons(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 44\n", encoding="utf-8")
            os.environ["OPENFACE_BIN"] = str(fake_bin)
            os.environ["OPENFACE_DEBUG"] = "1"

            fake_mod = FakeHFModule(
                hf_hub_download=lambda repo_id, filename, **kw: f"/hf/{filename}",
                try_to_load_from_cache=lambda **kw: None,
            )
            self.assertTrue(hf_hook.install(fake_mod))
            try:
                # 1. disabled
                os.environ["OPENFACE_DISABLE"] = "1"
                buf = io.StringIO()
                with mock.patch.object(sys, "stderr", buf):
                    fake_mod.hf_hub_download("org/m", "config.json")
                self.assertIn("reason=disabled", buf.getvalue())
                os.environ.pop("OPENFACE_DISABLE", None)

                # 2. gated (explicit token)
                buf = io.StringIO()
                with mock.patch.object(sys, "stderr", buf):
                    fake_mod.hf_hub_download("meta-llama/Llama", "config.json", token="hf_secret")
                self.assertIn("reason=gated", buf.getvalue())

                # 3. hf_token (env HF_TOKEN)
                os.environ["HF_TOKEN"] = "hf_env_tok"
                buf = io.StringIO()
                with mock.patch.object(sys, "stderr", buf):
                    fake_mod.hf_hub_download("org/private", "config.json")
                self.assertIn("reason=hf_token", buf.getvalue())
                os.environ.pop("HF_TOKEN", None)

                # 4. miss_cache (after exit 44)
                hf_hook._mark_miss("model", "unindexed/repo", "")
                buf = io.StringIO()
                with mock.patch.object(sys, "stderr", buf):
                    fake_mod.hf_hub_download("unindexed/repo", "model.safetensors")
                self.assertIn("reason=miss_cache", buf.getvalue())
            finally:
                hf_hook.uninstall(fake_mod)

    def test_stall_timeout_progress_reset_hard_ceiling_and_tty_streaming(self) -> None:
        real_popen = hf_hook.subprocess.Popen

        def py_popen(cmd, *args, **kwargs):
            if isinstance(cmd, (list, tuple)) and cmd and str(cmd[0]).endswith(".py"):
                cmd = [sys.executable, str(cmd[0]), *cmd[1:]]
            return real_popen(cmd, *args, **kwargs)

        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(hf_hook.subprocess, "Popen", side_effect=py_popen):
            # 1. Active progress ticks reset the stall timer so total runtime (>1.2s) > stall timeout (0.8s) succeeds!
            prog_script = pathlib.Path(tmp) / "fake_progress.py"
            prog_script.write_text(
                "import sys, time\n"
                "for pct in (15, 30, 50, 70, 85, 100):\n"
                "    sys.stderr.write(f'progress {pct}%\\n')\n"
                "    sys.stderr.flush()\n"
                "    time.sleep(0.2)\n"
                "sys.exit(0)\n",
                encoding="utf-8",
            )
            os.environ["OPENFACE_BIN"] = str(prog_script)
            os.environ["OPENFACE_STALL_TIMEOUT"] = "0.8"
            os.environ["OPENFACE_PULL_TIMEOUT"] = "0"

            class TTYStringIO(io.StringIO):
                def isatty(self) -> bool:
                    return True

            tty_buf = TTYStringIO()
            with mock.patch.object(sys, "stderr", tty_buf):
                res = hf_hook._pull_via_openface("org/big-model", "weights.safetensors", "model", tmp)
            self.assertIs(res, True)
            self.assertIn("progress 100%", tty_buf.getvalue())

            # With OPENFACE_QUIET=1, TTY progress output is suppressed.
            os.environ["OPENFACE_QUIET"] = "1"
            quiet_buf = TTYStringIO()
            with mock.patch.object(sys, "stderr", quiet_buf):
                res_q = hf_hook._pull_via_openface("org/big-model", "weights.safetensors", "model", tmp)
            self.assertIs(res_q, True)
            self.assertEqual(quiet_buf.getvalue(), "")
            os.environ.pop("OPENFACE_QUIET", None)

            # 2. Hard wall-clock ceiling (OPENFACE_PULL_TIMEOUT) terminates even active output.
            os.environ["OPENFACE_STALL_TIMEOUT"] = "5"
            os.environ["OPENFACE_PULL_TIMEOUT"] = "0.5"
            with mock.patch.object(sys, "stderr", io.StringIO()):
                res_hard = hf_hook._pull_via_openface("org/big-model", "weights.safetensors", "model", tmp)
            self.assertIsNone(res_hard)

            # 3. Silent hang aborts cleanly on OPENFACE_STALL_TIMEOUT and returns None (no repo blacklist).
            hang_script = pathlib.Path(tmp) / "fake_hang.py"
            hang_script.write_text(
                "import time\n"
                "time.sleep(10)\n",
                encoding="utf-8",
            )
            os.environ["OPENFACE_BIN"] = str(hang_script)
            os.environ["OPENFACE_STALL_TIMEOUT"] = "0.3"
            os.environ["OPENFACE_PULL_TIMEOUT"] = "0"
            res_stall = hf_hook._pull_via_openface("org/hung-model", "weights.safetensors", "model", tmp)
            self.assertIsNone(res_stall)
            self.assertFalse(hf_hook._is_miss_cached("model", "org/hung-model", ""))

    def test_keyboard_interrupt_terminates_child_and_incremental_utf8_decoding(self) -> None:
        # 1. KeyboardInterrupt while waiting must terminate & reap the child process (no orphan)
        #    and join the reader thread before closing pipe.
        spawned: list[hf_hook.subprocess.Popen[bytes]] = []
        real_popen = hf_hook.subprocess.Popen

        def tracking_popen(cmd, *args, **kwargs):
            self.assertEqual(kwargs.get("bufsize"), 0)
            p = real_popen(cmd, *args, **kwargs)
            spawned.append(p)
            return p

        # Raise KeyboardInterrupt specifically on eof_event.wait(timeout=...) inside the poll loop,
        # not on threading.Thread.start()'s internal Event.wait().
        orig_wait = hf_hook.threading.Event.wait

        def interrupt_on_poll_wait(self_ev, timeout=None):
            if timeout is not None:
                raise KeyboardInterrupt
            return orig_wait(self_ev, timeout=timeout)

        with mock.patch.object(hf_hook.subprocess, "Popen", side_effect=tracking_popen):
            with mock.patch.object(hf_hook.threading.Event, "wait", new=interrupt_on_poll_wait):
                with self.assertRaises(KeyboardInterrupt):
                    hf_hook._run_with_stall_timeout(
                        [sys.executable, "-c", "import time; time.sleep(30)"],
                        env=os.environ.copy(),
                        stall_timeout=10.0,
                        hard_timeout=0.0,
                        quiet=True,
                    )
        self.assertEqual(len(spawned), 1)
        self.assertIsNotNone(spawned[0].poll(), "child process was orphaned on KeyboardInterrupt")
        self.assertTrue(spawned[0].stdout is not None and spawned[0].stdout.closed)

        # 2. Multi-byte UTF-8 progress glyphs (█/░) split across chunk boundaries must decode
        #    cleanly via codecs.getincrementaldecoder without U+FFFD replacement characters.
        glyph_bytes = ("[██████████░░░░░░░░░░] 50.0%\n").encode("utf-8")
        # Split right in the middle of 3-byte UTF-8 glyphs!
        chunks = [glyph_bytes[i : i + 2] for i in range(0, len(glyph_bytes), 2)]

        class SplitPipe:
            def __init__(self, parts: list[bytes]) -> None:
                self._parts = list(parts)
                self.closed = False

            def read(self, n: int = 4096) -> bytes:
                if self._parts:
                    return self._parts.pop(0)
                return b""

            def close(self) -> None:
                self.closed = True

        class FakeProc:
            def __init__(self) -> None:
                self.stdout = SplitPipe(chunks)
                self._done = False

            def poll(self) -> int | None:
                return 0 if not self.stdout._parts else None

            def terminate(self) -> None:
                self._done = True

            def wait(self, timeout: float | None = None) -> int:
                return 0

        class TTYStringIO(io.StringIO):
            def isatty(self) -> bool:
                return True

        tty_buf = TTYStringIO()
        fake_proc = FakeProc()
        with mock.patch.object(hf_hook.subprocess, "Popen", return_value=fake_proc):
            with mock.patch.object(sys, "stderr", tty_buf):
                rc = hf_hook._run_with_stall_timeout(
                    ["fake-openface"],
                    env=os.environ.copy(),
                    stall_timeout=5.0,
                    hard_timeout=0.0,
                    quiet=False,
                )
        self.assertEqual(rc, 0)
        self.assertTrue(fake_proc.stdout.closed)
        self.assertEqual(tty_buf.getvalue(), "[██████████░░░░░░░░░░] 50.0%\n")
        self.assertNotIn("\ufffd", tty_buf.getvalue())

    def test_openface_ai_status_dict(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            os.environ["OPENFACE_BIN"] = str(fake_bin)

            fake_mod = FakeHFModule(
                hf_hub_download=lambda *a, **kw: "ok",
                try_to_load_from_cache=lambda **kw: None,
            )
            hf_hook.uninstall(fake_mod)
            st0 = openface_ai.status()
            self.assertEqual(
                set(st0.keys()),
                {"version", "binary_path", "hook_active", "disabled", "hf_first", "hf_token_detected", "debug"},
            )
            self.assertEqual(st0["version"], openface_ai.__version__)
            self.assertEqual(st0["binary_path"], str(fake_bin))
            self.assertFalse(st0["hook_active"])
            self.assertFalse(st0["disabled"])
            self.assertFalse(st0["hf_first"])
            self.assertFalse(st0["hf_token_detected"])
            self.assertFalse(st0["debug"])

            self.assertTrue(hf_hook.install(fake_mod))
            try:
                os.environ["OPENFACE_HF_FIRST"] = "1"
                os.environ["OPENFACE_DEBUG"] = "1"
                os.environ["HF_TOKEN"] = "hf_test_token"
                st1 = openface_ai.status()
                self.assertTrue(st1["hook_active"])
                self.assertTrue(st1["hf_first"])
                self.assertTrue(st1["debug"])
                self.assertTrue(st1["hf_token_detected"])
                self.assertFalse(st1["disabled"])

                os.environ["OPENFACE_DISABLE"] = "1"
                st2 = openface_ai.status()
                self.assertTrue(st2["disabled"])
                self.assertFalse(st2["hook_active"])
            finally:
                hf_hook.uninstall(fake_mod)

    def test_disable_and_hf_first_env_flags(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            fake_cached = pathlib.Path(tmp) / "rescued.safetensors"
            os.environ["OPENFACE_BIN"] = str(fake_bin)

            cache_ready = {"ready": False}

            def failing_hf(repo_id: str, filename: str, **kwargs):
                raise RuntimeError("HF 404 Not Found")

            def try_cache(repo_id: str, filename: str, **kwargs):
                return str(fake_cached) if cache_ready["ready"] else None

            fake_mod = FakeHFModule(hf_hub_download=failing_hf, try_to_load_from_cache=try_cache)
            self.assertTrue(hf_hook.install(fake_mod))
            try:
                os.environ["OPENFACE_DISABLE"] = "1"
                with mock.patch("subprocess.run") as run_mock:
                    with self.assertRaises(RuntimeError):
                        fake_mod.hf_hub_download("org/rescued", "rescued.safetensors")
                    run_mock.assert_not_called()

                os.environ.pop("OPENFACE_DISABLE", None)
                os.environ["OPENFACE_HF_FIRST"] = "1"

                def fake_run(cmd, **kwargs):
                    fake_cached.write_bytes(b"rescued-weights")
                    cache_ready["ready"] = True
                    return types.SimpleNamespace(returncode=0)

                with mock.patch("subprocess.run", side_effect=fake_run):
                    res = fake_mod.hf_hub_download("org/rescued", "rescued.safetensors")
                self.assertEqual(res, str(fake_cached))
            finally:
                hf_hook.uninstall(fake_mod)

    def test_snapshot_download_batches_into_single_openface_pull_with_include_patterns(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            commit_sha = "a" * 40
            snap_dir = pathlib.Path(tmp) / "models--Qwen--Qwen3-32B" / "snapshots" / commit_sha
            snap_dir.mkdir(parents=True, exist_ok=True)
            ds_snap_dir = pathlib.Path(tmp) / "datasets--HuggingFaceFW--fineweb" / "snapshots" / commit_sha
            ds_snap_dir.mkdir(parents=True, exist_ok=True)
            os.environ["OPENFACE_BIN"] = str(fake_bin)

            snap_calls = []

            def orig_dl(repo_id: str, filename: str, **kwargs):
                return str(snap_dir / filename)

            def orig_snap(*args, **kwargs):
                snap_calls.append((args, dict(kwargs)))
                if kwargs.get("local_files_only"):
                    return str(ds_snap_dir if kwargs.get("repo_type") == "dataset" else snap_dir)
                # Simulate a 25-shard snapshot_download invoking hf_hub_download per shard when not batched.
                for i in range(1, 26):
                    fake_mod.hf_hub_download(args[0] if args else kwargs["repo_id"], f"model-{i:05d}-of-00025.safetensors")
                return str(snap_dir)

            fake_mod = FakeHFModule(
                hf_hub_download=orig_dl,
                snapshot_download=orig_snap,
                try_to_load_from_cache=lambda **kw: None,
                constants=types.SimpleNamespace(HF_HUB_CACHE=tmp),
            )
            fake_sub_snap = FakeHFModule(snapshot_download=orig_snap, hf_hub_download=orig_dl)

            with mock.patch.dict(
                sys.modules,
                {
                    "huggingface_hub": fake_mod,
                    "huggingface_hub._snapshot_download": fake_sub_snap,
                },
            ):
                self.assertTrue(hf_hook.install(fake_mod))
                try:
                    self.assertTrue(getattr(fake_mod.snapshot_download, "_openface_wrapped", False))
                    self.assertTrue(getattr(fake_sub_snap.snapshot_download, "_openface_wrapped", False))

                    invoked_cmds = []

                    def fake_run(cmd, **kwargs):
                        invoked_cmds.append((cmd, kwargs.get("env", {})))
                        return types.SimpleNamespace(
                            returncode=0,
                            stdout=f"[OK] committed\n[openface] hf-cache-revision: {commit_sha}\n",
                        )

                    with mock.patch("subprocess.run", side_effect=fake_run):
                        out = fake_mod.snapshot_download(
                            "Qwen/Qwen3-32B",
                            revision=commit_sha,
                            allow_patterns=["*.json", "*.safetensors"],
                        )

                    self.assertEqual(out, str(snap_dir))
                    self.assertEqual(len(invoked_cmds), 1, "expected 1 batched openface pull for 25-shard snapshot")
                    cmd = invoked_cmds[0][0]
                    self.assertIn("--catalog-only", cmd)
                    self.assertIn("--hf-cache", cmd)
                    self.assertIn("--no-clobber-ref", cmd)
                    self.assertIn("--no-mmproj", cmd)
                    self.assertFalse(any(tok.startswith("--file") for tok in cmd))
                    self.assertIn(f"--revision={commit_sha}", cmd)
                    self.assertIn(f"--out={tmp}", cmd)
                    self.assertIn("--repo=Qwen/Qwen3-32B", cmd)
                    self.assertIn("--no-seed", cmd)

                    # Verify repeatable --include=... flags preserve exact allow_patterns order
                    # and emit --include-case-sensitive to match Python fnmatchcase.
                    self.assertIn("--include-case-sensitive", cmd)
                    includes = [tok.split("=", 1)[1] for tok in cmd if tok.startswith("--include=")]
                    self.assertEqual(includes, ["*.json", "*.safetensors"])

                    # Original snapshot_download was invoked strictly with revision=written_rev and local_files_only=True.
                    self.assertEqual(len(snap_calls), 1)
                    self.assertTrue(snap_calls[0][1].get("local_files_only"))
                    self.assertEqual(snap_calls[0][1].get("revision"), commit_sha)

                    # Single-string allow_patterns + keyword repo_id + dataset type also batches cleanly.
                    invoked_cmds.clear()
                    snap_calls.clear()
                    with mock.patch("subprocess.run", side_effect=fake_run):
                        out2 = fake_mod.snapshot_download(
                            repo_id="HuggingFaceFW/fineweb",
                            repo_type="dataset",
                            allow_patterns="*.parquet",
                        )
                    self.assertEqual(out2, str(ds_snap_dir))
                    self.assertEqual(len(invoked_cmds), 1)
                    cmd2 = invoked_cmds[0][0]
                    self.assertIn("--type=dataset", cmd2)
                    self.assertIn("--include-case-sensitive", cmd2)
                    self.assertEqual([tok.split("=", 1)[1] for tok in cmd2 if tok.startswith("--include=")], ["*.parquet"])
                    self.assertEqual(snap_calls[0][1].get("revision"), commit_sha)
                    self.assertTrue(snap_calls[0][1].get("local_files_only"))

                    # If local_files_only=True raises, fall back cleanly to orig_snap.
                    def flaky_local_snap(*args, **kwargs):
                        snap_calls.append((args, dict(kwargs)))
                        if kwargs.get("local_files_only"):
                            raise FileNotFoundError("snapshot not at refs/main")
                        return "/fallback/from-hf"

                    hf_hook.uninstall(fake_mod)
                    fake_mod.snapshot_download = flaky_local_snap
                    self.assertTrue(hf_hook.install(fake_mod))
                    snap_calls.clear()
                    with mock.patch(
                        "subprocess.run",
                        return_value=types.SimpleNamespace(
                            returncode=0,
                            stdout=f"[openface] hf-cache-revision: {commit_sha}\n",
                        ),
                    ) as run_mock:
                        out3 = fake_mod.snapshot_download("Qwen/Qwen3-32B")
                    self.assertEqual(out3, "/fallback/from-hf")
                    self.assertEqual(run_mock.call_count, 1)
                    self.assertEqual(len(snap_calls), 2)
                    self.assertTrue(snap_calls[0][1].get("local_files_only"))
                    self.assertEqual(snap_calls[0][1].get("revision"), commit_sha)
                    self.assertFalse(snap_calls[1][1].get("local_files_only", False))
                finally:
                    hf_hook.uninstall(fake_mod)
                    self.assertIs(fake_sub_snap.snapshot_download, orig_snap)

    def test_snapshot_download_exit_44_falls_back_and_caches_repo_miss(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 44\n", encoding="utf-8")
            os.environ["OPENFACE_BIN"] = str(fake_bin)

            hf_file_calls = []

            def orig_dl(repo_id: str, filename: str, **kwargs):
                hf_file_calls.append(filename)
                return f"/hf/{filename}"

            def orig_snap(repo_id: str, **kwargs):
                for i in range(1, 6):
                    fake_mod.hf_hub_download(repo_id, f"shard-{i}.safetensors")
                return f"/hf/snapshots/{repo_id}"

            fake_mod = FakeHFModule(
                hf_hub_download=orig_dl,
                snapshot_download=orig_snap,
                try_to_load_from_cache=lambda **kw: None,
            )
            self.assertTrue(hf_hook.install(fake_mod))
            try:
                # Exit code 44 caches the repo miss so neither inner hf_hub_download calls
                # nor a second snapshot_download spawn openface again!
                with mock.patch("subprocess.run", return_value=types.SimpleNamespace(returncode=44)) as run_mock:
                    res1 = fake_mod.snapshot_download("unindexed/big-model")
                    res2 = fake_mod.snapshot_download("unindexed/big-model")
                self.assertEqual(res1, "/hf/snapshots/unindexed/big-model")
                self.assertEqual(res2, "/hf/snapshots/unindexed/big-model")
                self.assertEqual(run_mock.call_count, 1)
                self.assertTrue(hf_hook._is_miss_cached("model", "unindexed/big-model", ""))
                self.assertEqual(len(hf_file_calls), 10)

                # Exit code 1 (e.g. pattern mismatch / transient error) falls back cleanly WITHOUT caching repo miss.
                with mock.patch("subprocess.run", return_value=types.SimpleNamespace(returncode=1)):
                    fake_mod.snapshot_download("indexed/transient-err", allow_patterns=["*.missing"])
                self.assertFalse(hf_hook._is_miss_cached("model", "indexed/transient-err", ""))
            finally:
                hf_hook.uninstall(fake_mod)

    def test_snapshot_download_bypasses_auth_stored_token_local_dir_env_flags_and_ignore_patterns(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            os.environ["OPENFACE_BIN"] = str(fake_bin)

            def orig_snap(repo_id: str, *args, **kwargs):
                if kwargs.get("token") == "hf_secret":
                    raise PermissionError("401 Unauthorized: gated repo")
                return "/hf/snapshot"

            fake_mod = FakeHFModule(
                hf_hub_download=lambda *a, **kw: "/hf/file",
                snapshot_download=orig_snap,
                try_to_load_from_cache=lambda **kw: None,
            )
            self.assertTrue(hf_hook.install(fake_mod))
            try:
                with mock.patch("subprocess.run") as run_mock:
                    # 1. Explicit token -> bypasses & preserves PermissionError
                    with self.assertRaises(PermissionError):
                        fake_mod.snapshot_download("meta-llama/Llama-Gated", token="hf_secret")
                    # 2. use_auth_token / Authorization header
                    self.assertEqual(fake_mod.snapshot_download("org/m", use_auth_token=True), "/hf/snapshot")
                    self.assertEqual(fake_mod.snapshot_download("org/m", headers={"Authorization": "Bearer x"}), "/hf/snapshot")
                    # 3. local_dir
                    self.assertEqual(fake_mod.snapshot_download("org/m", local_dir=tmp), "/hf/snapshot")
                    # 4. ignore_patterns (list and string)
                    self.assertEqual(fake_mod.snapshot_download("org/m", ignore_patterns=["*.bin"]), "/hf/snapshot")
                    self.assertEqual(fake_mod.snapshot_download("org/m", ignore_patterns="*.md"), "/hf/snapshot")
                    # 5. proxies / etag_timeout / force_download / local_files_only / dry_run / custom endpoint
                    self.assertEqual(fake_mod.snapshot_download("org/m", proxies={"https": "http://127.0.0.1:8080"}), "/hf/snapshot")
                    self.assertEqual(fake_mod.snapshot_download("org/m", etag_timeout=5.0), "/hf/snapshot")
                    self.assertEqual(fake_mod.snapshot_download("org/m", force_download=True), "/hf/snapshot")
                    self.assertEqual(fake_mod.snapshot_download("org/m", local_files_only=True), "/hf/snapshot")
                    self.assertEqual(fake_mod.snapshot_download("org/m", dry_run=True), "/hf/snapshot")
                    self.assertEqual(fake_mod.snapshot_download("org/m", endpoint="http://127.0.0.1:8081"), "/hf/snapshot")
                    # 6. non-main revision & unsupported allow_patterns (comma / empty list)
                    self.assertEqual(fake_mod.snapshot_download("org/m", revision="fp16-branch"), "/hf/snapshot")
                    self.assertEqual(fake_mod.snapshot_download("org/m", allow_patterns=["a,b.bin"]), "/hf/snapshot")
                    self.assertEqual(fake_mod.snapshot_download("org/m", allow_patterns=[]), "/hf/snapshot")
                    # 7. OPENFACE_DISABLE=1
                    os.environ["OPENFACE_DISABLE"] = "1"
                    self.assertEqual(fake_mod.snapshot_download("org/m"), "/hf/snapshot")
                    os.environ.pop("OPENFACE_DISABLE", None)
                    # 8. OPENFACE_HF_FIRST=1
                    os.environ["OPENFACE_HF_FIRST"] = "1"
                    self.assertEqual(fake_mod.snapshot_download("org/m"), "/hf/snapshot")
                    os.environ.pop("OPENFACE_HF_FIRST", None)
                    # 9. Env HF_TOKEN
                    os.environ["HF_TOKEN"] = "hf_env_secret"
                    self.assertEqual(fake_mod.snapshot_download("private-org/model"), "/hf/snapshot")
                    os.environ.pop("HF_TOKEN", None)
                    # 10. Stored `hf auth login` token file
                    pathlib.Path(os.environ["HF_TOKEN_PATH"]).write_text("hf_stored_login_secret\n", encoding="utf-8")
                    self.assertEqual(fake_mod.snapshot_download("private-org/model2"), "/hf/snapshot")
                    run_mock.assert_not_called()

                # With OPENFACE_HOOK_ALLOW_ENV_TOKEN=1, batched snapshot pull still strips HF_TOKEN from child env!
                os.environ["HF_TOKEN"] = "hf_must_not_leak"
                os.environ["OPENFACE_HOOK_ALLOW_ENV_TOKEN"] = "1"
                os.environ["OPENFACE_DEBUG"] = "1"
                captured_envs = []

                def capture_run(cmd, **kwargs):
                    captured_envs.append(kwargs.get("env", {}))
                    return types.SimpleNamespace(returncode=0)

                debug_buf = io.StringIO()
                with mock.patch.object(sys, "stderr", debug_buf), mock.patch("subprocess.run", side_effect=capture_run):
                    fake_mod.snapshot_download("public-org/model")
                self.assertEqual(len(captured_envs), 1)
                self.assertNotIn("HF_TOKEN", captured_envs[0])
                self.assertNotIn("HUGGING_FACE_HUB_TOKEN", captured_envs[0])
                self.assertIn("HIT", debug_buf.getvalue())
            finally:
                hf_hook.uninstall(fake_mod)

    def test_snapshot_download_existing_refs_main_pins_revision_and_never_returns_stale(self) -> None:
        # P0-2 Root Cause #1: When refs/main already points to OLD_REV on disk, pass
        # --revision=<OLD_REV> so OpenFace populates that exact commit (or exits 44 and
        # falls back to HF instead of silently returning stale snapshot files!).
        old_rev = "1" * 40
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            os.environ["OPENFACE_BIN"] = str(fake_bin)

            repo_dir = pathlib.Path(tmp) / "models--Qwen--Qwen3-Stale"
            refs_dir = repo_dir / "refs"
            old_snap = repo_dir / "snapshots" / old_rev
            refs_dir.mkdir(parents=True, exist_ok=True)
            old_snap.mkdir(parents=True, exist_ok=True)
            (refs_dir / "main").write_text(old_rev + "\n", encoding="utf-8")

            snap_calls = []

            def orig_snap(*args, **kwargs):
                snap_calls.append((args, dict(kwargs)))
                if kwargs.get("local_files_only"):
                    return f"/local/{kwargs.get('revision', 'main')}"
                return "/live-from-hf"

            fake_mod = FakeHFModule(
                hf_hub_download=lambda *a, **kw: "/hf/file",
                snapshot_download=orig_snap,
                try_to_load_from_cache=lambda **kw: None,
                constants=types.SimpleNamespace(HF_HUB_CACHE=tmp),
            )
            self.assertTrue(hf_hook.install(fake_mod))
            try:
                # 1. Catalog has a newer revision -> openface pull --revision=<OLD_REV> exits 44 -> falls back to live HF!
                seen_cmds = []

                def miss_run(cmd, **kwargs):
                    seen_cmds.append(cmd)
                    return types.SimpleNamespace(returncode=44, stdout="")

                with mock.patch("subprocess.run", side_effect=miss_run):
                    res = fake_mod.snapshot_download("Qwen/Qwen3-Stale")
                self.assertEqual(res, "/live-from-hf")
                self.assertEqual(len(seen_cmds), 1)
                self.assertIn(f"--revision={old_rev}", seen_cmds[0])
                self.assertEqual(len(snap_calls), 1)
                self.assertFalse(snap_calls[0][1].get("local_files_only", False))

                # 2. Catalog matches OLD_REV and emits hf-cache-revision: <OLD_REV> -> passes revision=OLD_REV + local_files_only=True!
                hf_hook.clear_miss_cache()
                seen_cmds.clear()
                snap_calls.clear()

                def hit_run(cmd, **kwargs):
                    seen_cmds.append(cmd)
                    return types.SimpleNamespace(
                        returncode=0,
                        stdout=f"[OK] pulled\n[openface] hf-cache-revision: {old_rev}\n",
                    )

                with mock.patch("subprocess.run", side_effect=hit_run):
                    res2 = fake_mod.snapshot_download("Qwen/Qwen3-Stale")
                self.assertEqual(res2, f"/local/{old_rev}")
                self.assertIn(f"--revision={old_rev}", seen_cmds[0])
                self.assertEqual(len(snap_calls), 1)
                self.assertTrue(snap_calls[0][1].get("local_files_only"))
                self.assertEqual(snap_calls[0][1].get("revision"), old_rev)
            finally:
                hf_hook.uninstall(fake_mod)

    def test_snapshot_download_written_rev_explicit_and_missing_rev_or_dir_falls_back(self) -> None:
        new_rev = "b" * 40
        missing_rev = "c" * 40
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            os.environ["OPENFACE_BIN"] = str(fake_bin)

            snap_calls = []

            def orig_snap(*args, **kwargs):
                snap_calls.append((args, dict(kwargs)))
                if kwargs.get("local_files_only"):
                    return f"/local/{kwargs.get('revision')}"
                return "/live-from-hf"

            fake_mod = FakeHFModule(
                hf_hub_download=lambda *a, **kw: "/hf/file",
                snapshot_download=orig_snap,
                try_to_load_from_cache=lambda **kw: None,
                constants=types.SimpleNamespace(HF_HUB_CACHE=tmp),
            )
            self.assertTrue(hf_hook.install(fake_mod))
            try:
                # 1. Written rev emitted AND snapshots/<written_rev> exists -> passes revision=written_rev, local_files_only=True!
                def run_creating_snap(cmd, **kwargs):
                    sdir = pathlib.Path(tmp) / "models--Qwen--Qwen3-Fresh" / "snapshots" / new_rev
                    sdir.mkdir(parents=True, exist_ok=True)
                    return types.SimpleNamespace(
                        returncode=0,
                        stdout=f"[openface] hf-cache-revision: {new_rev}\n",
                    )

                with mock.patch("subprocess.run", side_effect=run_creating_snap):
                    res = fake_mod.snapshot_download("Qwen/Qwen3-Fresh")
                self.assertEqual(res, f"/local/{new_rev}")
                self.assertEqual(len(snap_calls), 1)
                self.assertEqual(snap_calls[0][1].get("revision"), new_rev)
                self.assertTrue(snap_calls[0][1].get("local_files_only"))

                # 2. Missing hf-cache-revision line in stdout -> falls back WITHOUT local_files_only=True!
                snap_calls.clear()
                with mock.patch("subprocess.run", return_value=types.SimpleNamespace(returncode=0, stdout="[OK] done\n")):
                    res2 = fake_mod.snapshot_download("Qwen/Qwen3-NoRev")
                self.assertEqual(res2, "/live-from-hf")
                self.assertEqual(len(snap_calls), 1)
                self.assertFalse(snap_calls[0][1].get("local_files_only", False))

                # 3. Emitted hf-cache-revision points to a non-existent snapshots/<rev> dir -> falls back WITHOUT local_files_only=True!
                snap_calls.clear()
                with mock.patch(
                    "subprocess.run",
                    return_value=types.SimpleNamespace(
                        returncode=0,
                        stdout=f"[openface] hf-cache-revision: {missing_rev}\n",
                    ),
                ):
                    res3 = fake_mod.snapshot_download("Qwen/Qwen3-MissingDir")
                self.assertEqual(res3, "/live-from-hf")
                self.assertEqual(len(snap_calls), 1)
                self.assertFalse(snap_calls[0][1].get("local_files_only", False))

                # 4. Real Popen streaming path (_run_with_stall_timeout) parses hf-cache-revision across chunk splits!
                rev_box: list[str | None] = [None]
                rc = hf_hook._run_with_stall_timeout(
                    [
                        sys.executable,
                        "-c",
                        (
                            "import sys; "
                            f"s = '[openface] hf-cache-revision: {new_rev}\\n'; "
                            "sys.stdout.write(s[:22]); sys.stdout.flush(); "
                            "sys.stdout.write(s[22:]); sys.stdout.flush()"
                        ),
                    ],
                    env=os.environ.copy(),
                    stall_timeout=5.0,
                    hard_timeout=5.0,
                    quiet=True,
                    captured_rev=rev_box,
                )
                self.assertEqual(rc, 0)
                self.assertEqual(rev_box[0], new_rev)
            finally:
                hf_hook.uninstall(fake_mod)

    def test_snapshot_download_complex_allow_patterns_bypass_batched_interception(self) -> None:
        # P0-2 Root Cause #2: Any allow_patterns containing /, \, **, .., [, ], or leading -
        # must cleanly bypass batched interception so fnmatch vs Go path.Match never diverge.
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            os.environ["OPENFACE_BIN"] = str(fake_bin)

            fake_mod = FakeHFModule(
                hf_hub_download=lambda *a, **kw: "/hf/file",
                snapshot_download=lambda *a, **kw: "/hf/snapshot",
                try_to_load_from_cache=lambda **kw: None,
            )
            self.assertTrue(hf_hook.install(fake_mod))
            try:
                unsafe_patterns = [
                    "sub/*.safetensors",
                    "**/*.json",
                    "subdir/",
                    "[a-z].json",
                    "model[0].bin",
                    "-bad",
                    "sub\\weights.bin",
                    "../escape.json",
                    ["*.json", "sub/*.safetensors"],
                    ["*.json", "-flag"],
                    "*vae*",
                    "vae*",
                    "config.json",
                    "*Q4_K_M*.gguf",
                    "*",
                    "* ",
                    "*   ",
                    "*.json ",
                    "*.j?on",
                    "*.json\t",
                    ["*.safetensors", "config.json"],
                ]
                with mock.patch("subprocess.run") as run_mock:
                    for pat in unsafe_patterns:
                        ok, norm = hf_hook._normalize_allow_patterns(pat)
                        self.assertFalse(ok, f"expected _normalize_allow_patterns({pat!r}) to reject")
                        self.assertEqual(norm, [])
                        self.assertEqual(
                            fake_mod.snapshot_download("Qwen/Qwen3-32B", allow_patterns=pat),
                            "/hf/snapshot",
                        )
                    run_mock.assert_not_called()

                # Pure suffix globs (both lowercase and uppercase ASCII) batch cleanly with --include-case-sensitive.
                for good in (
                    "*.safetensors",
                    "*.json",
                    "*.JSON",
                    "*q4_k_m.gguf",
                    "*Q4_K_M.gguf",
                    ["*.json", "*.safetensors"],
                    ["*Q4_K_M.gguf", "*.JSON"],
                ):
                    ok, norm = hf_hook._normalize_allow_patterns(good)
                    self.assertTrue(ok, f"expected pure suffix glob {good!r} to pass")
                    self.assertTrue(len(norm) >= 1)

                batched_cmds = []

                def fake_batch_run(cmd, **kwargs):
                    batched_cmds.append(cmd)
                    return types.SimpleNamespace(returncode=1)

                with mock.patch("subprocess.run", side_effect=fake_batch_run):
                    fake_mod.snapshot_download("Qwen/Qwen3-32B", allow_patterns=["*Q4_K_M.gguf", "*.JSON"])
                self.assertEqual(len(batched_cmds), 1)
                self.assertIn("--include-case-sensitive", batched_cmds[0])
                self.assertIn("--include=*Q4_K_M.gguf", batched_cmds[0])
                self.assertIn("--include=*.JSON", batched_cmds[0])
            finally:
                hf_hook.uninstall(fake_mod)

    def test_cache_dir_expands_tilde_only_without_expandvars_or_strip(self) -> None:
        # P2-1: Match huggingface_hub exactly: expand `~` ONCE in _resolve_cache_dir without
        # expandvars, without .strip(), and without re-expanding inside _build_pull_cmd.
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            os.environ["OPENFACE_BIN"] = str(fake_bin)
            os.environ["job"] = "SHOULD_NOT_EXPAND"

            want_tilde = os.path.expanduser("~/my-cache")
            want_tilde_path = os.path.expanduser(os.fspath(pathlib.Path("~/my-cache")))
            self.assertTrue(os.path.isabs(want_tilde))
            self.assertFalse(want_tilde.startswith("~"))

            # _resolve_cache_dir expands ~ (both str and PathLike) cleanly.
            self.assertEqual(hf_hook._resolve_cache_dir(None, {"cache_dir": "~/my-cache"}), want_tilde)
            self.assertEqual(hf_hook._resolve_cache_dir(None, {"cache_dir": pathlib.Path("~/my-cache")}), want_tilde_path)

            # Literal /tmp/$job/hub must NOT be expanded by expandvars anywhere!
            literal_dollar = "/tmp/$job/hub"
            self.assertEqual(hf_hook._resolve_cache_dir(None, {"cache_dir": literal_dollar}), literal_dollar)
            cmd_dollar = hf_hook._build_pull_cmd(str(fake_bin), "org/repo", "model", literal_dollar)
            self.assertIn(f"--out={literal_dollar}", cmd_dollar)
            self.assertFalse(any("SHOULD_NOT_EXPAND" in tok for tok in cmd_dollar))

            # _build_pull_cmd does NOT re-expand or .strip() cache_dir, while still rejecting
            # control characters and leading '-'.
            cmd_raw = hf_hook._build_pull_cmd(str(fake_bin), "org/repo", "model", "/tmp/dir with space ")
            self.assertIn("--out=/tmp/dir with space ", cmd_raw)
            for bad_cache in ("-bad-cache", " -bad-cache", "/tmp/bad\ncache", "/tmp/bad\x00cache", "/tmp/bad\x1bcache"):
                with self.assertRaises(ValueError):
                    hf_hook._build_pull_cmd(str(fake_bin), "org/repo", "model", bad_cache)

            fake_mod = FakeHFModule(
                hf_hub_download=lambda *a, **kw: "/hf/file",
                snapshot_download=lambda *a, **kw: "/hf/snapshot",
                try_to_load_from_cache=lambda **kw: None,
            )
            self.assertTrue(hf_hook.install(fake_mod))
            try:
                seen_cmds: list[list[str]] = []

                def fake_run(cmd, **kwargs):
                    seen_cmds.append(cmd)
                    return types.SimpleNamespace(returncode=1)

                with mock.patch("subprocess.run", side_effect=fake_run):
                    fake_mod.hf_hub_download("Qwen/Qwen3-0.6B-FP8", "config.json", cache_dir="~/my-cache")
                    fake_mod.snapshot_download("Qwen/Qwen3-0.6B-FP8", cache_dir="~/my-cache")
                    fake_mod.hf_hub_download("Qwen/Qwen3-0.6B-FP8", "config.json", cache_dir=literal_dollar)
                    fake_mod.snapshot_download("Qwen/Qwen3-0.6B-FP8", cache_dir=literal_dollar)

                self.assertEqual(len(seen_cmds), 4)
                for cmd in seen_cmds[:2]:
                    self.assertIn(f"--out={want_tilde}", cmd)
                    self.assertNotIn("--out=~/my-cache", cmd)
                for cmd in seen_cmds[2:]:
                    self.assertIn(f"--out={literal_dollar}", cmd)
                    self.assertFalse(any("SHOULD_NOT_EXPAND" in tok for tok in cmd))
            finally:
                hf_hook.uninstall(fake_mod)

    def test_subfolder_root_slash_omits_leading_slash_and_proxies_etag_debug_reasons(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            os.environ["OPENFACE_BIN"] = str(fake_bin)

            fake_mod = FakeHFModule(
                hf_hub_download=lambda *a, **kw: "/hf/file",
                try_to_load_from_cache=lambda **kw: None,
            )
            self.assertTrue(hf_hook.install(fake_mod))
            try:
                seen_cmds: list[list[str]] = []

                def fake_run(cmd, **kwargs):
                    seen_cmds.append(cmd)
                    return types.SimpleNamespace(returncode=1)

                with mock.patch("subprocess.run", side_effect=fake_run):
                    fake_mod.hf_hub_download("Qwen/Qwen3-0.6B-FP8", "config.json", subfolder="/")
                    fake_mod.hf_hub_download("Qwen/Qwen3-0.6B-FP8", "config.json", subfolder="///")
                    fake_mod.hf_hub_download("Qwen/Qwen3-0.6B-FP8", "/config.json", subfolder="/")

                self.assertEqual(len(seen_cmds), 3)
                for cmd in seen_cmds:
                    self.assertIn("--file=config.json", cmd)
                    self.assertNotIn("--file=/config.json", cmd)

                # Verify exact debug bypass reasons for proxies and etag_timeout on hf_hub_download.
                os.environ["OPENFACE_DEBUG"] = "1"
                with mock.patch("subprocess.run") as run_mock:
                    buf = io.StringIO()
                    with mock.patch.object(sys, "stderr", buf):
                        fake_mod.hf_hub_download("org/m", "config.json", proxies={"https": "http://127.0.0.1:8080"})
                    self.assertIn("reason=proxies", buf.getvalue())

                    buf = io.StringIO()
                    with mock.patch.object(sys, "stderr", buf):
                        fake_mod.hf_hub_download("org/m", "config.json", etag_timeout=5)
                    self.assertIn("reason=etag_timeout", buf.getvalue())
                    run_mock.assert_not_called()
            finally:
                hf_hook.uninstall(fake_mod)

    def test_leading_dash_rejected_and_flag_equals_value_form_emitted(self) -> None:
        # P2-4: Leading '-' in repo_id, filename, revision, or allow_patterns must bypass cleanly
        # and raise ValueError in _build_pull_cmd; all flag-value args use --flag=value form.
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            os.environ["OPENFACE_BIN"] = str(fake_bin)
            os.environ["OPENFACE_CATALOG_API"] = "https://mirror.openface.co"

            fake_mod = FakeHFModule(
                hf_hub_download=lambda *a, **kw: "/hf/file",
                snapshot_download=lambda *a, **kw: "/hf/snapshot",
                try_to_load_from_cache=lambda **kw: None,
            )
            self.assertTrue(hf_hook.install(fake_mod))
            try:
                with mock.patch("subprocess.run") as run_mock:
                    self.assertEqual(fake_mod.hf_hub_download("-evil/repo", "config.json"), "/hf/file")
                    self.assertEqual(fake_mod.hf_hub_download("Qwen/Qwen3-0.6B-FP8", "-config.json"), "/hf/file")
                    self.assertEqual(fake_mod.hf_hub_download("Qwen/Qwen3-0.6B-FP8", "config.json", subfolder="-sub"), "/hf/file")
                    self.assertEqual(fake_mod.hf_hub_download("Qwen/Qwen3-0.6B-FP8", "config.json", revision="-main"), "/hf/file")
                    self.assertEqual(fake_mod.snapshot_download("-evil/repo"), "/hf/snapshot")
                    self.assertEqual(fake_mod.snapshot_download("--allow-unverified"), "/hf/snapshot")
                    self.assertEqual(fake_mod.snapshot_download("Qwen/Qwen3-0.6B-FP8", allow_patterns="-bad"), "/hf/snapshot")
                    run_mock.assert_not_called()

                # Direct _build_pull_cmd defense-in-depth rejections.
                with self.assertRaises(ValueError):
                    hf_hook._build_pull_cmd("/bin/openface", "-evil/repo", "model", tmp)
                with self.assertRaises(ValueError):
                    hf_hook._build_pull_cmd("/bin/openface", "org/repo", "model", tmp, rel_filename="-bad.json")
                with self.assertRaises(ValueError):
                    hf_hook._build_pull_cmd("/bin/openface", "org/repo", "model", tmp, revision="-1234")
                with self.assertRaises(ValueError):
                    hf_hook._build_pull_cmd("/bin/openface", "org/repo", "model", tmp, include_patterns=["-bad"])

                # Verify strict --flag=value formatting on valid command.
                sha = "d" * 40
                cmd = hf_hook._build_pull_cmd(
                    "/bin/openface",
                    "org/repo",
                    "dataset",
                    tmp,
                    revision=sha,
                    rel_filename="data/train.parquet",
                    include_patterns=["*.parquet"],
                )
                self.assertIn("--type=dataset", cmd)
                self.assertIn("--repo=org/repo", cmd)
                self.assertIn("--no-mmproj", cmd)
                self.assertIn(f"--revision={sha}", cmd)
                self.assertIn("--file=data/train.parquet", cmd)
                self.assertIn("--include-case-sensitive", cmd)
                self.assertIn("--include=*.parquet", cmd)
                self.assertIn(f"--out={tmp}", cmd)
                self.assertIn("--catalog=https://mirror.openface.co", cmd)
            finally:
                hf_hook.uninstall(fake_mod)

    def test_vlm_file_and_include_pulls_pass_no_mmproj(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            os.environ["OPENFACE_BIN"] = str(fake_bin)

            cmd_file = hf_hook._build_pull_cmd(
                str(fake_bin),
                "Qwen/Qwen2.5-VL-7B-GGUF",
                "model",
                tmp,
                rel_filename="qwen2.5-vl-7b-Q4_K_M.gguf",
            )
            self.assertIn("--no-mmproj", cmd_file)
            self.assertIn("--file=qwen2.5-vl-7b-Q4_K_M.gguf", cmd_file)

            cmd_include = hf_hook._build_pull_cmd(
                str(fake_bin),
                "Qwen/Qwen2.5-VL-7B-GGUF",
                "model",
                tmp,
                include_patterns=["*Q4_K_M.gguf"],
            )
            self.assertIn("--no-mmproj", cmd_include)
            self.assertIn("--include=*Q4_K_M.gguf", cmd_include)

            fake_mod = FakeHFModule(
                hf_hub_download=lambda *a, **kw: "/hf/file",
                snapshot_download=lambda *a, **kw: "/hf/snapshot",
                try_to_load_from_cache=lambda **kw: None,
            )
            self.assertTrue(hf_hook.install(fake_mod))
            try:
                seen_cmds: list[list[str]] = []

                def fake_run(cmd, **kwargs):
                    seen_cmds.append(cmd)
                    return types.SimpleNamespace(returncode=1)

                with mock.patch("subprocess.run", side_effect=fake_run):
                    fake_mod.hf_hub_download("Qwen/Qwen2.5-VL-7B-GGUF", "qwen2.5-vl-7b-Q4_K_M.gguf")
                    fake_mod.snapshot_download("Qwen/Qwen2.5-VL-7B-GGUF", allow_patterns=["*Q4_K_M.gguf"])

                self.assertEqual(len(seen_cmds), 2)
                self.assertIn("--file=qwen2.5-vl-7b-Q4_K_M.gguf", seen_cmds[0])
                self.assertIn("--no-mmproj", seen_cmds[0])
                self.assertIn("--include=*Q4_K_M.gguf", seen_cmds[1])
                self.assertIn("--no-mmproj", seen_cmds[1])
            finally:
                hf_hook.uninstall(fake_mod)

    def test_repo_id_validation_supports_1_and_2_segments_and_bypasses_malformed_ids(self) -> None:
        for valid in ("gpt2", "bert-base-uncased", "squad", "wikitext", "Qwen/Qwen3-8B", "HuggingFaceFW/fineweb-2"):
            self.assertTrue(hf_hook._is_valid_openface_repo_id(valid), f"expected valid repo_id: {valid!r}")
        for invalid in (
            "",
            "   ",
            " gpt2",
            "gpt2 ",
            ".",
            "..",
            "../evil",
            "org/..",
            "org/.",
            "org/a..b",
            "a/b/c",
            "/gpt2",
            "gpt2/",
            "org//repo",
            "org/repo:bad",
            "org/repo;x",
            "-evil/repo",
            None,
        ):
            self.assertFalse(hf_hook._is_valid_openface_repo_id(invalid), f"expected invalid repo_id: {invalid!r}")

        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = pathlib.Path(tmp) / "openface"
            fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            os.environ["OPENFACE_BIN"] = str(fake_bin)
            os.environ["OPENFACE_DEBUG"] = "1"

            commit_sha = "b" * 40
            gpt2_snap = pathlib.Path(tmp) / "models--gpt2" / "snapshots" / commit_sha
            gpt2_snap.mkdir(parents=True, exist_ok=True)
            squad_snap = pathlib.Path(tmp) / "datasets--squad" / "snapshots" / commit_sha
            squad_snap.mkdir(parents=True, exist_ok=True)
            qwen_snap = pathlib.Path(tmp) / "models--Qwen--Qwen3-8B" / "snapshots" / commit_sha
            qwen_snap.mkdir(parents=True, exist_ok=True)
            gpt2_cfg = gpt2_snap / "config.json"

            cache_ready = {"ready": False}
            fake_mod = FakeHFModule(
                hf_hub_download=lambda repo_id, filename, **kw: f"/hf/{repo_id}/{filename}",
                snapshot_download=lambda repo_id, **kw: (
                    str(squad_snap if kw.get("repo_type") == "dataset" else (gpt2_snap if repo_id == "gpt2" else qwen_snap))
                    if kw.get("local_files_only")
                    else f"/hf/snap/{repo_id}"
                ),
                try_to_load_from_cache=lambda **kw: str(gpt2_cfg) if cache_ready["ready"] else None,
                constants=types.SimpleNamespace(HF_HUB_CACHE=tmp),
            )
            self.assertTrue(hf_hook.install(fake_mod))
            try:
                # 1. Malformed repo IDs immediately bypass to orig_fn with reason=invalid_repo_id and 0 subprocesses.
                for bad_id in ("a/b/c", "../evil", "org/repo:bad", "org/repo;x"):
                    buf = io.StringIO()
                    with mock.patch("subprocess.run") as run_mock, mock.patch.object(sys, "stderr", buf):
                        self.assertEqual(fake_mod.hf_hub_download(bad_id, "config.json"), f"/hf/{bad_id}/config.json")
                        self.assertEqual(fake_mod.snapshot_download(bad_id), f"/hf/snap/{bad_id}")
                        run_mock.assert_not_called()
                    logs = buf.getvalue()
                    self.assertIn(f"bypass {bad_id}/config.json: reason=invalid_repo_id", logs)
                    self.assertIn(f"bypass snapshot_download {bad_id}: reason=invalid_repo_id", logs)
                    with self.assertRaises(ValueError):
                        hf_hook._build_pull_cmd(str(fake_bin), bad_id, "model", tmp)

                # 2. Valid 1-segment (gpt2, squad) and 2-segment (Qwen/Qwen3-8B) repos work cleanly!
                self.assertEqual(hf_hook._repo_cache_dir(tmp, "model", "gpt2"), os.path.join(tmp, "models--gpt2"))
                self.assertEqual(hf_hook._repo_cache_dir(tmp, "dataset", "squad"), os.path.join(tmp, "datasets--squad"))
                self.assertEqual(hf_hook._repo_cache_dir(tmp, "model", "Qwen/Qwen3-8B"), os.path.join(tmp, "models--Qwen--Qwen3-8B"))

                seen_cmds: list[list[str]] = []

                def fake_run(cmd, **kwargs):
                    seen_cmds.append(cmd)
                    gpt2_cfg.write_text("{}", encoding="utf-8")
                    cache_ready["ready"] = True
                    return types.SimpleNamespace(
                        returncode=0,
                        stdout=f"[openface] hf-cache-revision: {commit_sha}\n",
                    )

                with mock.patch("subprocess.run", side_effect=fake_run):
                    res_file = fake_mod.hf_hub_download("gpt2", "config.json")
                    res_snap_1 = fake_mod.snapshot_download("gpt2")
                    res_snap_ds = fake_mod.snapshot_download("squad", repo_type="dataset")
                    res_snap_2 = fake_mod.snapshot_download("Qwen/Qwen3-8B")

                self.assertEqual(res_file, str(gpt2_cfg))
                self.assertEqual(res_snap_1, str(gpt2_snap))
                self.assertEqual(res_snap_ds, str(squad_snap))
                self.assertEqual(res_snap_2, str(qwen_snap))
                self.assertEqual(len(seen_cmds), 4)
                self.assertIn("--repo=gpt2", seen_cmds[0])
                self.assertIn("--repo=gpt2", seen_cmds[1])
                self.assertIn("--repo=squad", seen_cmds[2])
                self.assertIn("--type=dataset", seen_cmds[2])
                self.assertIn("--repo=Qwen/Qwen3-8B", seen_cmds[3])
            finally:
                hf_hook.uninstall(fake_mod)


class TestWheelBuilder(unittest.TestCase):
    def test_pep440_normalization_and_link_rewriting(self) -> None:
        self.assertEqual(build_wheels.normalize_pep440_version("v0.4.0"), "0.4.0")
        self.assertEqual(build_wheels.normalize_pep440_version("v0.4.0-rc.1"), "0.4.0rc1")
        self.assertEqual(build_wheels.normalize_pep440_version("v0.4.0-beta.2"), "0.4.0b2")
        with self.assertRaises(ValueError):
            build_wheels.normalize_pep440_version("v0.4.0-dirty+bad")

        md = "See [Guide](docs/node-setup.md) and [Site](https://openface.co) and [Anchor](#top)."
        rewritten = build_wheels.rewrite_relative_links(md, "v0.4.0")
        self.assertIn("https://github.com/openface-ai/openface/blob/v0.4.0/docs/node-setup.md", rewritten)
        self.assertIn("https://openface.co", rewritten)
        self.assertIn("(#top)", rewritten)

    def test_build_wheel_expanded_pep427_tags_musllinux_and_create_system(self) -> None:
        plat_tags = [p[1] for p in build_wheels.PLATFORM_MAP]
        self.assertIn("musllinux_1_1_x86_64", plat_tags)
        self.assertIn("musllinux_1_1_aarch64", plat_tags)
        self.assertIn("macosx_12_0_x86_64", plat_tags)
        self.assertIn("macosx_12_0_arm64", plat_tags)

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            dist_dir = tmp_path / "dist"
            out_dir = tmp_path / "wheels"
            dist_dir.mkdir()
            (dist_dir / "openface-linux-amd64").write_bytes(b"\x7fELF-fake-openface-binary")

            whl_linux = build_wheels.build_wheel(
                version="v0.4.0",
                binary_path=dist_dir / "openface-linux-amd64",
                platform_tag="manylinux_2_17_x86_64.manylinux2014_x86_64",
                dest_bin_name="openface",
                executable=True,
                pkg_root=PYTHON_ROOT,
                out_dir=out_dir,
                readme_text="# OpenFace\n[Spec](spec/CANONICAL_PACKING.md)\n",
            )
            self.assertTrue(whl_linux.is_file())
            with zipfile.ZipFile(whl_linux, "r") as zf:
                wheel_txt = zf.read("openface_ai-0.4.0.dist-info/WHEEL").decode("utf-8")
                tag_lines = [ln for ln in wheel_txt.splitlines() if ln.startswith("Tag: ")]
                self.assertEqual(
                    tag_lines,
                    [
                        "Tag: py3-none-manylinux_2_17_x86_64",
                        "Tag: py3-none-manylinux2014_x86_64",
                    ],
                )

                meta_txt = zf.read("openface_ai-0.4.0.dist-info/METADATA").decode("utf-8")
                self.assertIn("Classifier: License :: OSI Approved :: MIT License", meta_txt)
                self.assertIn("Keywords: ", meta_txt)
                self.assertIn("https://github.com/openface-ai/openface/blob/v0.4.0/spec/CANONICAL_PACKING.md", meta_txt)

                bin_info = zf.getinfo("openface_ai/bin/openface")
                self.assertEqual(bin_info.create_system, 3)
                unix_mode = (bin_info.external_attr >> 16) & 0o777
                self.assertEqual(unix_mode, 0o755)

                record_lines = zf.read("openface_ai-0.4.0.dist-info/RECORD").decode("utf-8").strip().splitlines()
                for line in record_lines:
                    arc, digest, sz = line.split(",")
                    if arc.endswith("/RECORD"):
                        self.assertEqual(digest, "")
                        continue
                    raw = zf.read(arc)
                    want = "sha256=" + base64.urlsafe_b64encode(hashlib.sha256(raw).digest()).rstrip(b"=").decode("ascii")
                    self.assertEqual(digest, want, f"RECORD hash mismatch for {arc}")
                    self.assertEqual(int(sz), len(raw), f"RECORD size mismatch for {arc}")


class TestPackingVerifierHardening(unittest.TestCase):
    def test_strict_bdecode_rejects_non_canonical_and_duplicate_keys(self) -> None:
        bad_payloads = [
            b"i-0e",                 # negative zero
            b"i01e",                 # leading zero
            b"i+1e",                 # plus sign
            b"i1_0e",                # python underscore literal
            b"01:a",                 # leading zero length
            b"5:abc",                # truncated byte string
            b"d1:bi1e1:ai2ee",       # unsorted dict keys
            b"d1:ai1e1:ai2ee",       # duplicate dict keys
            b"l" * 70 + b"e" * 70,   # excessive recursion depth
        ]
        for payload in bad_payloads:
            with self.assertRaises(ValueError, msg=f"expected ValueError for {payload!r}"):
                verify_packing.bdecode(payload)

    def test_bdecode_torrent_rejects_duplicate_info_key_differential(self) -> None:
        dup_info = b"d4:infod1:ai1ee4:infod1:ai2eee"
        with self.assertRaises(ValueError):
            verify_packing.bdecode_torrent(dup_info)

    def test_verify_torrent_rejects_spurious_trailing_pad(self) -> None:
        piece_len = 262144
        data = b"hello"
        root_hash, _ = verify_packing.merkle_file(data, piece_len)
        v1_piece = hashlib.sha1(data).digest()
        bad_torrent = verify_packing.bencode(
            {
                b"info": {
                    b"file tree": {b"a.bin": {b"": {b"length": len(data), b"pieces root": root_hash}}},
                    b"files": [
                        {b"length": len(data), b"path": [b"a.bin"]},
                        {b"attr": b"p", b"length": piece_len - len(data), b"path": [b".pad", str(piece_len - len(data)).encode("ascii")]},
                    ],
                    b"meta version": 2,
                    b"name": b"org--badpad@1234",
                    b"piece length": piece_len,
                    b"pieces": v1_piece,
                },
                b"piece layers": {},
            }
        )
        with self.assertRaises(ValueError):
            verify_packing.verify_torrent_bytes(bad_torrent, "spurious-pad")

    # A piece-aligned and a 0-byte file before the only padded file: v1.2 names the pad
    # .pad/1-262139, frozen v1.1 names it .pad/3-262139.
    DIVERGENT_FILES = [
        {"path": "a.bin", "content_utf8": "x" * 262144},
        {"path": "b.txt", "content_utf8": ""},
        {"path": "c.txt", "content_utf8": "hello"},
    ]

    def _divergent_torrent(self, profile: str) -> bytes:
        vec = {"name": "org--divergent@0123456789ab", "profile": profile, "files": self.DIVERGENT_FILES}
        return verify_packing.pack_vector(vec)["torrent_bytes"]

    def test_verify_torrent_profile_rejects_other_pad_counter(self) -> None:
        v12 = self._divergent_torrent("1.2")
        v11 = self._divergent_torrent("1.1")
        self.assertIn(b"1-262139", v12)
        self.assertIn(b"3-262139", v11)
        with contextlib.redirect_stdout(io.StringIO()):
            for raw, profile in ((v12, "1.2"), (v12, "auto"), (v11, "1.1"), (v11, "auto")):
                verify_packing.verify_torrent_bytes(raw, "divergent", profile=profile)
        with self.assertRaisesRegex(ValueError, "pad path mismatch"):
            verify_packing.verify_torrent_bytes(v11, "v1.1-as-1.2", profile="1.2")
        with self.assertRaisesRegex(ValueError, "pad path mismatch"):
            verify_packing.verify_torrent_bytes(v12, "v1.2-as-1.1", profile="1.1")

    def test_verify_torrent_auto_rejects_mixed_pad_counters(self) -> None:
        # Two padded files after a 0-byte one: v1.2 gives .pad/1, .pad/2 and v1.1 .pad/2, .pad/3.
        # A torrent with the first pad named by one rule and the second by the other passes neither.
        vec = {
            "name": "org--mixed@0123456789ab",
            "profile": "1.2",
            "files": [
                {"path": "a.txt", "content_utf8": ""},
                {"path": "b.txt", "content_utf8": "hello"},
                {"path": "c.txt", "content_utf8": "world!"},
            ],
        }
        v12 = verify_packing.pack_vector(vec)["torrent_bytes"]
        self.assertIn(b"1-262139", v12)
        self.assertIn(b"2-262138", v12)
        # Rename only the second pad to its v1.1 name; both names are 8 bytes, so bencode lengths hold.
        mixed = v12.replace(b"8:2-262138", b"8:3-262138")
        self.assertNotEqual(mixed, v12)
        for profile in ("auto", "1.2", "1.1"):
            with self.assertRaisesRegex(ValueError, "pad path mismatch", msg=profile):
                verify_packing.verify_torrent_bytes(mixed, "mixed", profile=profile)


if __name__ == "__main__":
    unittest.main()
