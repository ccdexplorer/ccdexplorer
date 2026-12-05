"""The `docker` that cargo-concordium runs when it verifies a module.

`cargo concordium verify-build` rebuilds a module with
`docker run -v <tmp>:/artifacts:Z --rm --workdir /b <image> /run-copy.sh ...`,
where the image and the build command come from the module's embedded build
info -- that is, from whoever deployed it. Even in Concordium's own image the
build runs the author's build.rs and proc macros. So this stands in for the
docker CLI (installed as /usr/local/bin/docker in the ms_modules image, with
the real one moved off PATH), accepts only that one command, only with
Concordium's build images, and adds the sandbox: an isolated network whose
only way out is the registry proxy, resource limits, fewer capabilities and a
timeout.

Standard library only: it starts once per verification, as a subprocess of
cargo, and must not depend on anything a module could influence.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
import uuid
from collections.abc import Callable, Mapping, Sequence

#: Where the image keeps the real docker CLI, out of PATH.
REAL_DOCKER = "/usr/local/libexec/ccdexplorer/docker"

#: A build that has not finished by then is not going to.
DEFAULT_TIMEOUT_S = 900

#: The Docker Hub repositories Concordium publishes its verifiable-build
#: images under. Any tag or digest of these is Concordium's content.
ALLOWED_IMAGE_REPOSITORIES = frozenset(
    {"concordium/verifiable-sc", "concordium/verifiable-sc-wasm32v1"}
)

#: Ways of spelling Docker Hub, which is where an unqualified name resolves.
_DOCKER_HUB = ("docker.io/", "index.docker.io/", "registry-1.docker.io/")

_IMAGE = re.compile(
    r"(?P<repository>[a-z0-9]+(?:[._-][a-z0-9]+)*/[a-z0-9]+(?:[._-][a-z0-9]+)*)"
    r"(?::[A-Za-z0-9_][A-Za-z0-9_.-]{0,127})?"
    r"(?:@sha256:[0-9a-f]{64})?"
)
_TARGET = re.compile(r"[a-z0-9][a-z0-9_-]*")
_NETWORK = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")
#: Docker's own networks: none of them is isolated.
_SHARED_NETWORKS = frozenset({"host", "bridge", "default"})

LIMITS = [
    "--memory", "4g",
    "--memory-swap", "4g",
    "--cpus", "2",
    "--pids-limit", "1024",
    "--security-opt", "no-new-privileges",
]  # fmt: skip

#: Docker's default capabilities a build has no use for. Not ALL: the build
#: runs as root in the image and writes into cargo's 0700 temporary directory,
#: which belongs to another uid, so it keeps DAC_OVERRIDE and friends.
DROPPED_CAPABILITIES = [
    "NET_RAW",
    "MKNOD",
    "AUDIT_WRITE",
    "SETFCAP",
    "SYS_CHROOT",
    "NET_BIND_SERVICE",
]

_PROXY_VARIABLES = ["https_proxy", "HTTPS_PROXY", "http_proxy", "HTTP_PROXY", "CARGO_HTTP_PROXY"]


class Refused(Exception):
    """A docker command this wrapper will not run."""


def build_image_allowed(image: str | None) -> bool:
    """Whether `image` is one of Concordium's verifiable-build images."""
    if not image:
        return False
    for prefix in _DOCKER_HUB:
        if image.startswith(prefix):
            image = image[len(prefix) :]
            break
    match = _IMAGE.fullmatch(image)
    return bool(match) and match["repository"] in ALLOWED_IMAGE_REPOSITORIES


def _check_mapping(mapping: str, env: Mapping[str, str]) -> None:
    """cargo mounts a fresh tempdir of its own at /artifacts, and nothing else."""
    parts = mapping.split(":")
    if len(parts) != 3 or parts[1:] != ["/artifacts", "Z"]:
        raise Refused(f"unexpected volume {mapping!r}")
    host = parts[0]
    tmp_root = os.path.normpath(env.get("TMPDIR") or "/tmp")
    if (
        not os.path.isabs(host)
        or os.path.normpath(host) != host
        or os.path.dirname(host) != tmp_root
        or os.path.basename(host) in ("", ".", "..")
    ):
        raise Refused(f"volume {host!r} is not a temporary directory directly under {tmp_root}")


def _network(env: Mapping[str, str]) -> str:
    network = env.get("MODULE_VERIFY_NETWORK", "")
    if not network:
        raise Refused(
            "MODULE_VERIFY_NETWORK is not set, so there is no isolated network to build in"
        )
    if not _NETWORK.fullmatch(network) or network in _SHARED_NETWORKS:
        raise Refused(f"MODULE_VERIFY_NETWORK={network!r} is not an isolated network")
    return network


def sandboxed_run_args(argv: Sequence[str], env: Mapping[str, str], name: str) -> list[str]:
    """The arguments for the real docker: cargo's command with the sandbox added.

    Raises Refused for anything that is not exactly cargo-concordium's
    `docker run`, with an image that is not Concordium's, or without an
    isolated network to run it on.
    """
    argv = list(argv)
    if (
        len(argv) < 10
        or argv[0] != "run"
        or argv[1] != "-v"
        or argv[3:6] != ["--rm", "--workdir", "/b"]
    ):
        raise Refused(f"not cargo-concordium's build command: {argv[:8]!r}")
    mapping, image, script, archive, output_dir = argv[2], argv[6], argv[7], argv[8], argv[9]
    _check_mapping(mapping, env)
    if not build_image_allowed(image):
        raise Refused(f"build image {image!r} is not one of Concordium's verifiable-build images")
    if script != "/run-copy.sh" or archive != "/artifacts/archive.tar":
        raise Refused(f"unexpected build entry point {script!r} {archive!r}")
    target = output_dir.removeprefix("/b/t/").removesuffix("/release")
    if output_dir != f"/b/t/{target}/release" or not _TARGET.fullmatch(target):
        raise Refused(f"unexpected output directory {output_dir!r}")

    sandbox = ["--name", name, "--network", _network(env), *LIMITS]
    for capability in DROPPED_CAPABILITIES:
        sandbox += ["--cap-drop", capability]
    if proxy := env.get("MODULE_VERIFY_PROXY"):
        for variable in _PROXY_VARIABLES:
            sandbox += ["-e", f"{variable}={proxy}"]
    if runtime := env.get("MODULE_VERIFY_OCI_RUNTIME"):
        sandbox += ["--runtime", runtime]
    return ["run", *sandbox, *argv[1:]]


def main(
    argv: Sequence[str] | None = None,
    env: Mapping[str, str] | None = None,
    run: Callable[..., subprocess.CompletedProcess] = subprocess.run,
) -> int:
    argv = sys.argv[1:] if argv is None else argv
    env = os.environ if env is None else env
    docker = env.get("MODULE_VERIFY_DOCKER") or REAL_DOCKER
    timeout = int(env.get("MODULE_VERIFY_TIMEOUT_S") or DEFAULT_TIMEOUT_S)
    name = f"ccd-verify-{uuid.uuid4().hex[:12]}"
    try:
        args = sandboxed_run_args(argv, env, name)
    except Refused as refusal:
        print(f"Refused by the ccdexplorer docker wrapper: {refusal}", file=sys.stderr)
        return 125
    try:
        return run([docker, *args], timeout=timeout).returncode
    except subprocess.TimeoutExpired:
        print(f"Build {name} did not finish within {timeout}s; removing it.", file=sys.stderr)
        try:
            run([docker, "rm", "-f", name], timeout=60, capture_output=True)
        except (subprocess.SubprocessError, OSError) as error:
            print(f"Could not remove {name}: {error}", file=sys.stderr)
        return 124


if __name__ == "__main__":
    sys.exit(main())
