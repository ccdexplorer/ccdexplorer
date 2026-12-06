"""The docker that cargo-concordium finds is a wrapper, not docker.

`cargo concordium verify-build` runs `docker run ... <image> /run-copy.sh ...`
with the image named in the module's build info, and anyone can deploy a
module. Even Concordium's own image runs the module author's build.rs and
proc macros, so an image allowlist alone is not enough: the build also runs
on an isolated network, with limits.

The wrapper accepts exactly the one command cargo-concordium sends, refuses
everything else, and adds the sandbox to it.
"""

import subprocess
from pathlib import Path

import pytest

from ccdexplorer.ms_modules.verify_runtime import (
    Refused,
    build_image_allowed,
    main,
    sandboxed_run_args,
)

REPO = Path(__file__).resolve().parents[4]
TMP = "/vbtmp"
MAPPING = f"{TMP}/.tmpAbC123:/artifacts:Z"
OLD_IMAGE = "concordium/verifiable-sc:1.85.0"
WASM32V1_IMAGE = "concordium/verifiable-sc-wasm32v1:1"
DIGEST = "sha256:" + "a" * 64
ENV = {
    "TMPDIR": TMP,
    "MODULE_VERIFY_NETWORK": "ccd-verify-testnet",
    "MODULE_VERIFY_PROXY": "http://verify-proxy:3128",
}


def cargo_argv(
    image=OLD_IMAGE,
    mapping=MAPPING,
    target="wasm32-unknown-unknown",
    command=("cargo", "--locked", "build", "--target", "wasm32-unknown-unknown", "--release"),
):
    """What cargo-concordium 4.0.0 and 5.0.0 both pass (build.rs, build_archive)."""
    return [
        "run",
        "-v",
        mapping,
        "--rm",
        "--workdir",
        "/b",
        image,
        "/run-copy.sh",
        "/artifacts/archive.tar",
        f"/b/t/{target}/release",
        *command,
    ]


def flag_values(args, flag):
    return [args[i + 1] for i, a in enumerate(args[:-1]) if a == flag]


# --- which images may run --------------------------------------------------


@pytest.mark.parametrize(
    "image",
    [
        OLD_IMAGE,
        WASM32V1_IMAGE,
        "concordium/verifiable-sc:1.70.0",
        "docker.io/concordium/verifiable-sc:1.85.0",
        "index.docker.io/concordium/verifiable-sc-wasm32v1:1",
        "registry-1.docker.io/concordium/verifiable-sc:1.85.0",
        f"concordium/verifiable-sc@{DIGEST}",
        f"concordium/verifiable-sc:1.85.0@{DIGEST}",
        "concordium/verifiable-sc",
    ],
)
def test_concordiums_build_images_are_allowed(image):
    assert build_image_allowed(image)


@pytest.mark.parametrize(
    "image",
    [
        None,
        "",
        "attacker/verifiable-sc:1",
        "concordium/verifiable-sc-evil:1",
        "concordium/other:1",
        "ghcr.io/concordium/verifiable-sc:1.85.0",
        "localhost:5000/concordium/verifiable-sc:1.85.0",
        "docker.io.attacker.test/concordium/verifiable-sc:1",
        "Concordium/verifiable-sc:1.85.0",
        "concordium/verifiable-sc:1.85.0 --privileged",
        "--privileged",
        "concordium/verifiable-sc:../../x",
        "concordium/verifiable-sc@sha256:short",
        "concordium/verifiable-sc:1\n",
    ],
)
def test_anything_else_is_refused(image):
    """Including a flag: cargo passes the image as its own argv element, so
    an image of `--privileged` would reach docker as a flag."""
    assert not build_image_allowed(image)


# --- the command cargo sends, with the sandbox added ----------------------------


def test_the_build_joins_the_isolated_network():
    args = sandboxed_run_args(cargo_argv(), ENV, "ccd-verify-x")

    assert flag_values(args, "--network") == ["ccd-verify-testnet"]


def test_the_build_is_limited():
    args = sandboxed_run_args(cargo_argv(), ENV, "ccd-verify-x")

    assert flag_values(args, "--memory") == ["4g"]
    assert flag_values(args, "--memory-swap") == ["4g"]
    assert flag_values(args, "--cpus") == ["2"]
    assert flag_values(args, "--pids-limit") == ["1024"]
    assert "no-new-privileges" in flag_values(args, "--security-opt")
    assert {"NET_RAW", "MKNOD", "SYS_CHROOT"} <= set(flag_values(args, "--cap-drop"))


def test_the_container_is_named_so_a_timeout_can_remove_it():
    args = sandboxed_run_args(cargo_argv(), ENV, "ccd-verify-x")

    assert flag_values(args, "--name") == ["ccd-verify-x"]


def test_the_build_reaches_the_registries_through_the_proxy():
    args = sandboxed_run_args(cargo_argv(), ENV, "ccd-verify-x")

    env = flag_values(args, "-e")
    assert "https_proxy=http://verify-proxy:3128" in env
    assert "CARGO_HTTP_PROXY=http://verify-proxy:3128" in env


def test_without_a_proxy_there_is_no_proxy_env():
    env = {k: v for k, v in ENV.items() if k != "MODULE_VERIFY_PROXY"}

    args = sandboxed_run_args(cargo_argv(), env, "ccd-verify-x")

    assert flag_values(args, "-e") == []


def test_a_sandboxing_runtime_can_be_named():
    args = sandboxed_run_args(
        cargo_argv(), {**ENV, "MODULE_VERIFY_OCI_RUNTIME": "runsc"}, "ccd-verify-x"
    )

    assert flag_values(args, "--runtime") == ["runsc"]


def test_what_cargo_asked_for_is_passed_on_unchanged():
    """The image, the mapping and the build command are cargo's; only flags
    before them are added."""
    original = cargo_argv(image=WASM32V1_IMAGE, target="wasm32v1-none")

    args = sandboxed_run_args(original, ENV, "ccd-verify-x")

    assert args[0] == "run"
    assert args[-len(original) + 1 :] == original[1:]


# --- refusals ---------------------------------------------------------------


def test_no_isolated_network_configured_means_no_build():
    """Fail closed: without the network the build would land on the default
    bridge, which is what this replaces."""
    env = {k: v for k, v in ENV.items() if k != "MODULE_VERIFY_NETWORK"}

    with pytest.raises(Refused, match="MODULE_VERIFY_NETWORK"):
        sandboxed_run_args(cargo_argv(), env, "ccd-verify-x")


@pytest.mark.parametrize("network", ["host", "bridge", "default", "container:abc", "-x", ""])
def test_a_network_that_is_not_isolated_is_refused(network):
    with pytest.raises(Refused):
        sandboxed_run_args(cargo_argv(), {**ENV, "MODULE_VERIFY_NETWORK": network}, "n")


def test_an_image_that_is_not_concordiums_is_refused():
    with pytest.raises(Refused, match="image"):
        sandboxed_run_args(cargo_argv(image="attacker/x:1"), ENV, "n")


def test_an_image_that_is_a_flag_is_refused():
    with pytest.raises(Refused):
        sandboxed_run_args(cargo_argv(image="--privileged"), ENV, "n")


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["ps"],
        ["version"],
        ["exec", "x", "sh"],
        ["run", "--privileged", *cargo_argv()[1:]],
        ["run", "-v", "/var/run/docker.sock:/var/run/docker.sock", *cargo_argv()[1:]],
        cargo_argv()[:7],
        [*cargo_argv()[:6], "--network", "host", *cargo_argv()[6:]],
    ],
)
def test_any_other_docker_command_is_refused(argv):
    with pytest.raises(Refused):
        sandboxed_run_args(argv, ENV, "n")


@pytest.mark.parametrize(
    "mapping",
    [
        "/:/artifacts:Z",
        "/var/run/docker.sock:/artifacts:Z",
        f"{TMP}:/artifacts:Z",
        f"{TMP}/../etc:/artifacts:Z",
        f"{TMP}/.tmpAbC123/deeper:/artifacts:Z",
        "/tmp/.tmpAbC123:/artifacts:Z",
        f"{TMP}/.tmpAbC123:/b:Z",
        f"{TMP}/.tmpAbC123:/artifacts",
        f"{TMP}/.tmpAbC123:/artifacts:rw",
        "relative/.tmpAbC123:/artifacts:Z",
    ],
)
def test_only_cargos_own_temporary_directory_is_mounted(mapping):
    with pytest.raises(Refused):
        sandboxed_run_args(cargo_argv(mapping=mapping), ENV, "n")


@pytest.mark.parametrize("target", ["../../etc", "wasm32 x", ""])
def test_the_output_directory_stays_where_cargo_puts_it(target):
    with pytest.raises(Refused):
        sandboxed_run_args(cargo_argv(target=target), ENV, "n")


# --- running it --------------------------------------------------------------


class _Run:
    def __init__(self, returncode=0, timeout_on_first=False):
        self.calls = []
        self.returncode = returncode
        self.timeout_on_first = timeout_on_first

    def __call__(self, args, **kwargs):
        self.calls.append((list(args), kwargs))
        if self.timeout_on_first and len(self.calls) == 1:
            raise subprocess.TimeoutExpired(args, kwargs.get("timeout"))
        return subprocess.CompletedProcess(args, self.returncode)


def test_the_real_docker_runs_the_sandboxed_command():
    run = _Run(returncode=0)

    code = main(cargo_argv(), ENV, run=run)

    assert code == 0
    ((args, kwargs),) = run.calls
    assert args[0] == "/usr/local/libexec/ccdexplorer/docker"
    assert args[1] == "run"
    assert "--network" in args
    assert kwargs["timeout"] == 900


def test_dockers_exit_code_is_passed_back_to_cargo():
    assert main(cargo_argv(), ENV, run=_Run(returncode=3)) == 3


def test_the_real_docker_and_the_timeout_can_be_configured():
    run = _Run()

    main(
        cargo_argv(),
        {**ENV, "MODULE_VERIFY_DOCKER": "/opt/docker", "MODULE_VERIFY_TIMEOUT_S": "60"},
        run=run,
    )

    ((args, kwargs),) = run.calls
    assert args[0] == "/opt/docker"
    assert kwargs["timeout"] == 60


def test_a_refusal_runs_nothing_and_says_why(capsys):
    run = _Run()

    code = main(cargo_argv(image="attacker/x:1"), ENV, run=run)

    assert code == 125
    assert run.calls == []
    assert "attacker/x:1" in capsys.readouterr().err


def test_a_build_that_runs_too_long_is_removed():
    """Killing the docker CLI leaves the container running: it has to be
    removed by name."""
    run = _Run(timeout_on_first=True)

    code = main(cargo_argv(), ENV, run=run)

    assert code == 124
    (first, _), (second, _) = run.calls
    name = first[first.index("--name") + 1]
    assert second == ["/usr/local/libexec/ccdexplorer/docker", "rm", "-f", name]


def test_every_run_gets_its_own_name():
    run = _Run()

    main(cargo_argv(), ENV, run=run)
    main(cargo_argv(), ENV, run=run)

    names = [args[args.index("--name") + 1] for args, _ in run.calls]
    assert names[0] != names[1]
    assert all(n.startswith("ccd-verify-") for n in names)


# --- how it is installed -------------------------------------------------------


def test_the_shim_does_not_import_from_the_working_directory():
    """cargo runs verify-build inside the module author's unpacked source.
    `python -m` would put that directory first on sys.path, so a tarball
    holding ccdexplorer/ms_modules/verify_runtime.py would run in place of
    this one -- next to the docker socket. -I keeps it off sys.path."""
    shim = (REPO / "projects/ms_modules/docker-wrapper.sh").read_text()

    assert "-I" in shim.split()
    assert "ccdexplorer.ms_modules.verify_runtime" in shim
    assert shim.startswith("#!/bin/sh")


def test_the_image_puts_the_wrapper_where_docker_was():
    """cargo-concordium finds `docker` on PATH. The env var that would point
    it elsewhere only exists in some versions, so the wrapper takes the name
    itself and the real CLI moves out of PATH."""
    dockerfile = (REPO / "projects/ms_modules/Dockerfile").read_text()

    assert "docker-wrapper.sh /usr/local/bin/docker" in dockerfile
    assert "/usr/local/bin/docker /usr/local/libexec/ccdexplorer/docker" in dockerfile
