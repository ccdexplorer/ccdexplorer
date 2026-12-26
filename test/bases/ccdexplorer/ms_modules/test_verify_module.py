"""verify_module hands cargo the module it saved, and says what cargo said.

A third party's testnet module (built with the wasm32v1 image) was shown as
"Unverifiable: the source does not correspond to the module". It never got
compared: verify-build was given /app/bases/ccdexplorer/ms_modules/tmp/<ref>.out
-- a path worked out from the module's own location, which stopped being where
anything is written when the code moved into the Polylith layout -- and died
with "Failed reading file". Every non-zero exit was then reported as a
mismatch, so the one line that would have said so was thrown away.
"""

import io
import os
import subprocess
import tarfile
from types import SimpleNamespace

import pytest

from ccdexplorer.domain.generic import NET
from ccdexplorer.ms_modules.subscriber import module as module_under_test
from ccdexplorer.ms_modules.subscriber.module import (
    Module,
    cargo_concordium_for,
    verify_failure_explanation,
)

REF = "196930b8de58a1ef92a97480322cd0c0051c99be3fdb2f459567e9c426e6fdde"
WASM32V1_IMAGE = "concordium/verifiable-sc-wasm32v1:1"
OLD_IMAGE = "concordium/verifiable-sc:1.85.0"


def _tar_with(*names: str) -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as tar:
        for name in names:
            data = b"fn main() {}"
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return buffer.getvalue()


class _Verifier(Module):
    """Module's verify_module with the outside world replaced.

    Nothing here knows where the module file should be: that is what the
    tests are checking, so the fakes only record what they were asked.
    """

    def __init__(self, saved: list):
        self.motor_mainnet = self.motor_testnet = {}
        self.saved = saved

    async def save_and_send(self, net, module_ref, db_to_use, verification):
        self.saved.append(verification)


class _Client:
    """save_module writes where the real one does: tmp/<ref>.out in the cwd."""

    def save_module(self, net, module_ref):
        os.makedirs("tmp", exist_ok=True)
        with open(f"tmp/{module_ref}.out", "wb") as f:
            f.write(b"module")


CHUNK = 1024 * 1024


@pytest.fixture
def world(tmp_path, monkeypatch):
    """A working directory, a recording subprocess.run, and a tarball to serve."""
    monkeypatch.chdir(tmp_path)
    calls: list[dict] = []
    state = SimpleNamespace(
        calls=calls,
        build_info=(
            f"Build image used: {WASM32V1_IMAGE}\n"
            "Build command used: cargo build\n"
            "Hash of the archive: abc\n"
            "Link to source code: https://example.test/src.tar\n"
        ),
        build_info_timeout=False,
        verify_returncode=0,
        verify_stderr="Source and module match.\n",
        verify_timeout=False,
        tarball=_tar_with("pkg-0.1.0/src/lib.rs"),
        endless=False,
        chunks_served=0,
        requested=[],
        clients=[],
    )

    def fake_run(args, **kwargs):
        record = {
            "args": list(args),
            "cwd": kwargs.get("cwd"),
            "timeout": kwargs.get("timeout"),
            "module_exists": None,
        }
        calls.append(record)
        if "verify-build" in args:
            module_arg = args[args.index("--module") + 1]
            record["module_exists"] = os.path.exists(module_arg)
            record["module_arg"] = module_arg
            if "--source" in args:
                with open(args[args.index("--source") + 1], "rb") as f:
                    record["source_content"] = f.read()
            if state.verify_timeout:
                raise subprocess.TimeoutExpired(args, kwargs.get("timeout"))
            return SimpleNamespace(
                returncode=state.verify_returncode, stderr=state.verify_stderr, stdout=""
            )
        if state.build_info_timeout:
            raise subprocess.TimeoutExpired(args, kwargs.get("timeout"))
        return SimpleNamespace(returncode=0, stderr=state.build_info, stdout="")

    class _Stream:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return False

        def raise_for_status(self):
            pass

        async def aiter_bytes(self):
            if state.endless:
                # Far more than any cap, but finite so a missing cap fails
                # the test instead of hanging it.
                for _ in range(50):
                    state.chunks_served += 1
                    yield b"\0" * CHUNK
                return
            for start in range(0, len(state.tarball), CHUNK):
                state.chunks_served += 1
                yield state.tarball[start : start + CHUNK]

    class _Http:
        def __init__(self, **_kwargs):
            self.closed = False
            state.clients.append(self)

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            self.closed = True
            return False

        def stream(self, method, url, **_kwargs):
            state.requested.append(url)
            return _Stream()

    monkeypatch.setattr("ccdexplorer.ms_modules.subscriber.module.subprocess.run", fake_run)
    monkeypatch.setattr("ccdexplorer.ms_modules.subscriber.module.httpx.AsyncClient", _Http)
    return state


def _verify_calls(world) -> list[dict]:
    return [c for c in world.calls if "verify-build" in c["args"]]


async def _verify(world) -> list:
    saved: list = []
    await _Verifier(saved).verify_module(NET.TESTNET, _Client(), REF)  # type: ignore[arg-type]
    return saved


# --- the module file cargo is pointed at ------------------------------------


async def test_verify_build_is_given_the_file_that_was_saved(world):
    await _verify(world)

    verify = next(c for c in world.calls if "module_arg" in c)
    assert verify["module_exists"] is True


async def test_the_module_path_does_not_depend_on_the_working_directory_of_cargo(world, tmp_path):
    """cargo runs inside the unpacked source, so a relative path would break."""
    await _verify(world)

    verify = next(c for c in world.calls if "module_arg" in c)
    assert os.path.isabs(verify["module_arg"])
    assert verify["module_arg"] == str(tmp_path / "tmp" / f"{REF}.out")


# --- what is reported when cargo fails --------------------------------------


async def test_a_cargo_failure_reports_what_cargo_said(world):
    world.verify_returncode = 1
    world.verify_stderr = "Error: Failed reading file: No such file or directory\n"

    (verification,) = await _verify(world)

    assert verification.verified is False
    assert "Failed reading file" in verification.explanation
    assert "does not correspond" not in verification.explanation


async def test_a_real_mismatch_is_still_reported_as_one(world):
    world.verify_returncode = 1
    world.verify_stderr = "Error: Source and module do not match.\n"

    (verification,) = await _verify(world)

    assert "do not match" in verification.explanation


async def test_a_match_is_verified(world):
    (verification,) = await _verify(world)

    assert verification.verified is True
    assert verification.explanation == "Source and module match."


def test_the_explanation_is_the_end_of_stderr_without_colour_codes():
    noisy = "\x1b[31mnoise\x1b[0m\n" * 200 + "\x1b[1;31mError:\x1b[0m the real reason\n"

    explanation = verify_failure_explanation(noisy)

    assert "\x1b" not in explanation
    assert explanation.endswith("the real reason")
    assert len(explanation) <= 600


def test_an_empty_stderr_still_says_something():
    assert verify_failure_explanation("") != ""


# --- the archive is somebody else's -------------------------------------------


async def test_an_archive_cannot_write_outside_its_folder(world, tmp_path):
    """The tarball comes from a link anyone can embed in a module."""
    world.tarball = _tar_with("pkg-0.1.0/src/lib.rs", "../../escaped.txt")

    saved = await _verify(world)

    assert not (tmp_path / "escaped.txt").exists()
    assert not (tmp_path.parent / "escaped.txt").exists()
    assert saved  # the run ended with a verdict, whichever it was


# --- which cargo-concordium builds which image ---------------------------------


def test_the_wasm32v1_image_is_built_by_cargo_concordium_5():
    """4.x and 5.x images are not interchangeable in either direction."""
    assert cargo_concordium_for(WASM32V1_IMAGE) == "cargo-concordium-5"


def test_older_images_stay_on_the_cargo_concordium_they_were_built_with():
    assert cargo_concordium_for(OLD_IMAGE) == "cargo-concordium"


def test_an_unknown_image_falls_back_to_the_default():
    assert cargo_concordium_for(None) == "cargo-concordium"


async def test_verify_build_runs_the_cargo_that_matches_the_image(world):
    await _verify(world)

    verify = next(c for c in world.calls if "module_arg" in c)
    assert verify["args"][0] == "cargo-concordium-5"


# --- the explanation is cargo's last error, not the end of a page of warnings -----

REAL_MISMATCH_STDERR = (
    "   Compiling concordium v0.1.0 (/b)\n"
    "warning: unused variable: `state`\n"
    "   --> src/lib.rs:466:9\n"
    "    |\n"
    "466 |         state: &mut State,\n"
    "    |         ^^^^^ help: if this is intentional, prefix it with an underscore\n"
    "    Finished release [optimized] target(s) in 47.72s\n"
    "Error: \n"
    "The source does not correspond to the module.\n"
)


def test_a_real_mismatch_is_reported_as_the_verdict_cargo_gave():
    """The first version cut the last 500 characters wherever they began, which
    on a build with warnings started mid-way through a source snippet."""
    explanation = verify_failure_explanation(REAL_MISMATCH_STDERR)

    assert explanation == "The source does not correspond to the module."


def test_another_error_is_cargos_last_error_not_the_noise_before_it():
    stderr = (
        "warning: unused variable\n    |\n    ^^^^\n"
        "Error: Failed reading file: No such file or directory (os error 2)\n\n"
        "Caused by:\n    No such file or directory (os error 2)\n"
    )

    explanation = verify_failure_explanation(stderr)

    assert explanation.startswith("Verification did not complete: Failed reading file")
    assert "unused variable" not in explanation
    assert "\n" not in explanation


# --- whose image is built ----------------------------------------------------------


async def test_an_image_that_is_not_concordiums_is_never_built(world):
    """The build image is whatever the deployer embedded. Refused before the
    source is even downloaded; the docker wrapper refuses it again."""
    world.build_info = world.build_info.replace(WASM32V1_IMAGE, "attacker/miner:1")

    (verification,) = await _verify(world)

    assert verification.verified is False
    assert verification.verification_status == "verified_failed"
    assert "attacker/miner:1" in verification.explanation
    assert verification.build_image_used == "attacker/miner:1"
    assert _verify_calls(world) == []
    assert world.requested == []


async def test_concordiums_older_image_is_still_built(world):
    world.build_info = world.build_info.replace(WASM32V1_IMAGE, OLD_IMAGE)

    (verification,) = await _verify(world)

    assert verification.verified is True
    assert _verify_calls(world)[0]["args"][0] == "cargo-concordium"


# --- nothing runs forever -------------------------------------------------------------


async def test_neither_cargo_call_can_run_forever(world):
    await _verify(world)

    assert len(world.calls) == 2
    assert all(c["timeout"] for c in world.calls)


async def test_the_build_outlives_the_wrappers_own_timeout():
    """The wrapper removes a stuck container when its timeout fires. cargo's
    must fire later, or killing cargo would leave the container running."""
    from ccdexplorer.ms_modules.verify_runtime import DEFAULT_TIMEOUT_S

    assert module_under_test.VERIFY_BUILD_TIMEOUT_S > DEFAULT_TIMEOUT_S


async def test_a_build_that_never_finishes_is_reported_as_such(world):
    world.verify_timeout = True

    (verification,) = await _verify(world)

    assert verification.verified is False
    assert verification.verification_status == "verified_failed"
    assert "did not finish" in verification.explanation


async def test_build_info_that_cannot_be_read_in_time_is_a_failure(world):
    world.build_info_timeout = True

    (verification,) = await _verify(world)

    assert verification.verified is False
    assert _verify_calls(world) == []


# --- the archive is fetched once, within limits ---------------------------------------


async def test_cargo_builds_the_archive_that_was_checked(world):
    """Handed over with --source, so cargo does not download it a second
    time -- possibly getting something else."""
    await _verify(world)

    (verify,) = _verify_calls(world)
    assert verify["source_content"] == world.tarball


async def test_an_oversized_archive_is_not_read_to_the_end(world):
    """cargo-concordium refuses archives of 10 MiB and up, so nothing that
    could be verified is lost by stopping there."""
    world.endless = True

    (verification,) = await _verify(world)

    assert verification.verified is False
    assert "too large" in verification.explanation
    assert world.chunks_served <= 11
    assert _verify_calls(world) == []


async def test_the_http_client_is_closed(world):
    await _verify(world)

    assert world.clients
    assert all(client.closed for client in world.clients)


async def test_an_archive_that_unpacks_too_large_is_refused(world, monkeypatch):
    monkeypatch.setattr(module_under_test, "MAX_UNPACKED_BYTES", 20)
    world.tarball = _tar_with("pkg-0.1.0/src/lib.rs", "pkg-0.1.0/src/other.rs")

    (verification,) = await _verify(world)

    assert verification.verified is False
    assert "too large" in verification.explanation
    assert _verify_calls(world) == []


async def test_an_archive_with_too_many_files_is_refused(world, monkeypatch):
    monkeypatch.setattr(module_under_test, "MAX_ARCHIVE_MEMBERS", 2)
    world.tarball = _tar_with("pkg-0.1.0/src/lib.rs", "pkg-0.1.0/a.rs", "pkg-0.1.0/b.rs")

    (verification,) = await _verify(world)

    assert verification.verified is False
    assert "too many" in verification.explanation
    assert _verify_calls(world) == []


# --- nothing is left behind -------------------------------------------------------------


async def test_nothing_is_left_behind_after_a_match(world, tmp_path):
    await _verify(world)

    assert list((tmp_path / "tmp").iterdir()) == []


async def test_nothing_is_left_behind_after_a_failure(world, tmp_path):
    world.verify_returncode = 1
    world.verify_stderr = "Error: Compilation failed.\n"

    await _verify(world)

    assert list((tmp_path / "tmp").iterdir()) == []


async def test_nothing_is_left_behind_when_the_build_hangs(world, tmp_path):
    world.verify_timeout = True

    await _verify(world)

    assert list((tmp_path / "tmp").iterdir()) == []


# --- reading print-build-info -------------------------------------------------
#
# Fields are read by their labels, not by line number. On 2026-12-26 two
# testnet modules were recorded as "No embedded build information found" by
# main_local.py on a Mac: gRPC, with a channel open in the parent, logged
# "FD from fork parent still in poll list" into the child's stderr, so cargo's
# four lines arrived as five and the line count check threw them all away.

B, R = "\x1b[1m", "\x1b[0m"
REAL_BUILD_INFO = (
    f"    - Build image used: {B}{WASM32V1_IMAGE}@sha256:c839542a0ba402019a1f430d4279f519f43c40aff82ec44e6c467e70cd395e78{R}\n"
    f"    - Build command used: {B}cargo +1.96.0 build --target wasm32v1-none{R}\n"
    f"    - Hash of the archive: {B}62205ae9{R}\n"
    f"    - Link to source code: {B}https://example.test/tab_bureau.wasm.v1.tar{R}\n"
)
GRPC_NOISE = (
    "I1226 16:13:08.876057 18908581 ev_poll_posix.cc:588] "
    "FD from fork parent still in poll list: fd(16, generation: 1)\n"
)


async def test_cargo_output_as_it_really_looks_is_read(world):
    world.build_info = REAL_BUILD_INFO

    (verification,) = await _verify(world)

    assert verification.verified is True
    assert verification.build_image_used == f"{WASM32V1_IMAGE}@sha256:c839542a0ba402019a1f430d4279f519f43c40aff82ec44e6c467e70cd395e78"
    assert verification.build_command_used == "cargo +1.96.0 build --target wasm32v1-none"
    assert verification.archive_hash == "62205ae9"
    assert verification.link_to_source_code == "https://example.test/tab_bureau.wasm.v1.tar"


async def test_a_stray_log_line_in_the_output_does_not_hide_the_build_info(world):
    world.build_info = GRPC_NOISE + REAL_BUILD_INFO

    (verification,) = await _verify(world)

    assert verification.verified is True
    assert verification.archive_hash == "62205ae9"


async def test_a_module_without_build_info_says_so(world):
    world.build_info = "Error: The module does not contain build information.\n"

    (verification,) = await _verify(world)

    assert verification.verified is False
    assert verification.explanation == "No embedded build information found."
    assert _verify_calls(world) == []


async def test_a_module_without_a_source_link_says_so(world):
    world.build_info = REAL_BUILD_INFO.replace(
        f"    - Link to source code: {B}https://example.test/tab_bureau.wasm.v1.tar{R}\n",
        "    - No link to source code embedded.\n",
    )

    (verification,) = await _verify(world)

    assert verification.verified is False
    assert verification.explanation == "No source code found."
    assert _verify_calls(world) == []
