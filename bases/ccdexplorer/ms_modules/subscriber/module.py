import datetime as dt
import io
import os
import re
import shutil
import subprocess
import tarfile

import ccdexplorer.grpc_client.wadze as wadze
import httpx2 as httpx
from ccdexplorer.domain.generic import NET
from pymongo.asynchronous.collection import AsyncCollection
from ccdexplorer.grpc_client import GRPCClient
from ccdexplorer.grpc_client.CCD_Types import CCD_BlockItemSummary
from ccdexplorer.domain.mongo import ModuleVerification
from ccdexplorer.mongodb import (
    Collections,
    net_db,
)
from ccdexplorer.tooter import Tooter
from pymongo import ReplaceOne
from pymongo.collection import Collection
from rich.console import Console

from ccdexplorer.concordium_client import ConcordiumClient
from ccdexplorer.ms_modules.verify_runtime import build_image_allowed


console = Console()

_ANSI = re.compile(r"\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")

#: How much of cargo's stderr is kept as the reason a verification failed.
#: A build prints pages of progress before the line that matters, and that
#: line is at the end.
EXPLANATION_CHARS = 500

# The source archive and the build both belong to whoever deployed the
# module, so every step that touches them is bounded.

#: cargo-concordium itself refuses archives of 10 MiB and up.
MAX_SOURCE_BYTES = 10 * 1024 * 1024
MAX_UNPACKED_BYTES = 100 * 1024 * 1024
MAX_ARCHIVE_MEMBERS = 10_000
DOWNLOAD_TIMEOUT_S = 60
BUILD_INFO_TIMEOUT_S = 60
#: Longer than the docker wrapper's own timeout (verify_runtime), so that one
#: fires first and removes the container; killing cargo would not.
VERIFY_BUILD_TIMEOUT_S = 1200


#: The labels `cargo concordium print-build-info` puts before each field.
_BUILD_INFO_LABELS = {
    "build_image_used": "Build image used:",
    "build_command_used": "Build command used:",
    "archive_hash": "Hash of the archive:",
    "link_to_source_code": "Link to source code:",
}
_BUILD_INFO_REQUIRED = ("build_image_used", "build_command_used", "archive_hash")


def parse_build_info(stderr: str) -> dict[str, str] | None:
    """The fields of `cargo concordium print-build-info`, read by their labels.

    Not by line number: anything else that writes to the child's stderr shifts
    the lines. On a Mac, gRPC with a channel open in the parent logs "FD from
    fork parent still in poll list" there, and counting lines turned two good
    modules into "No embedded build information found".

    None if the image, command or archive hash is missing. The source link is
    left out when cargo says "No link to source code embedded."
    """
    found: dict[str, str] = {}
    for line in _ANSI.sub("", stderr).splitlines():
        text = line.strip().removeprefix("-").strip()
        for field, label in _BUILD_INFO_LABELS.items():
            if text.startswith(label):
                found[field] = text[len(label) :].strip()
    if not all(found.get(field) for field in _BUILD_INFO_REQUIRED):
        return None
    if not found.get("link_to_source_code"):
        found.pop("link_to_source_code", None)
    return found


class SourceArchiveRefused(Exception):
    """A source archive past one of the limits above."""


async def download_source(url: str) -> bytes:
    """The archive at `url`, read no further than MAX_SOURCE_BYTES."""
    data = bytearray()
    async with httpx.AsyncClient(follow_redirects=True, timeout=DOWNLOAD_TIMEOUT_S) as client:
        async with client.stream("GET", url) as response:
            response.raise_for_status()
            async for chunk in response.aiter_bytes():
                data += chunk
                if len(data) >= MAX_SOURCE_BYTES:
                    raise SourceArchiveRefused(
                        f"the source archive is too large ({MAX_SOURCE_BYTES // 2**20} MiB or more)."
                    )
    return bytes(data)


def unpack_source(archive_bytes: bytes, into: str) -> None:
    """Extract the archive, after checking what it would unpack to.

    The sizes are the ones the tar headers declare, which are also how much
    data each member occupies, so the check reads no more than the limit.
    """
    with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:*") as archive:
        unpacked = 0
        for count, member in enumerate(archive, start=1):
            if count > MAX_ARCHIVE_MEMBERS:
                raise SourceArchiveRefused(
                    f"the source archive has too many files (more than {MAX_ARCHIVE_MEMBERS})."
                )
            unpacked += member.size
            if unpacked > MAX_UNPACKED_BYTES:
                raise SourceArchiveRefused(
                    f"the source archive is too large unpacked "
                    f"(more than {MAX_UNPACKED_BYTES // 2**20} MiB)."
                )
        archive.extractall(path=into, filter="data")


def cargo_concordium_for(build_image: str | None) -> str:
    """The cargo-concordium that can rebuild a module made with `build_image`.

    Version 5 builds for wasm32v1-none in a different image, and the images of
    4.x and 5.x are not interchangeable in either direction: 4.x run against
    the wasm32v1 image stops at "cannot stat wasm32-unknown-unknown/release".
    So both are installed and the image the module names picks between them.
    """
    if build_image and "wasm32v1" in build_image:
        return "cargo-concordium-5"
    return "cargo-concordium"


def verify_failure_explanation(stderr: str) -> str:
    """Why verify-build failed, in cargo's own words.

    Every non-zero exit used to be reported as "the source does not
    correspond to the module", including the ones where nothing was compared
    because cargo could not open the file -- which told the author their
    build was wrong when ours was.
    """
    text = _ANSI.sub("", stderr or "").strip()
    # cargo ends with its verdict or its error; everything before is the
    # build's progress and warnings, and the end of a fixed-size window over
    # that began wherever it happened to cut.
    marker = text.rfind("Error:")
    reason = text[marker + len("Error:") :] if marker >= 0 else text[-EXPLANATION_CHARS:]
    reason = " ".join(reason.split())[:EXPLANATION_CHARS]
    if not reason:
        return "Verification did not complete: cargo concordium verify-build exited with an error."
    if "does not correspond" in reason or "do not match" in reason:
        # A verdict: the build ran and the result differs.
        return reason
    return "Verification did not complete: " + reason


class Module:
    async def process_block_for_module(self, db_to_use, block_height: int, net: NET):
        self.concordium_client: ConcordiumClient
        pipeline = [{"$match": {"block_info.height": block_height}}]
        txs = [
            CCD_BlockItemSummary(**x)
            for x in db_to_use[Collections.transactions].aggregate(pipeline)
        ]
        for tx in txs:
            print(f"Processing transaction: {tx}")
            if tx.account_transaction:
                if tx.account_transaction.effects.module_deployed:
                    module_ref = tx.account_transaction.effects.module_deployed
                    print(f"Found module_deployed: {module_ref}")
                    await self.process_new_module(net, module_ref, tx)
                    print(f"Processed new module: {module_ref}, now verifying...")
                    await self.verify_module(net, self.concordium_client, module_ref)
                    print(f"Verified module: {module_ref}")

    # Add this helper at class level
    def get_module_metadata(self, net: NET, block_hash: str, module_ref: str) -> dict[str, str]:
        """
        Retrieves metadata for a specified module. Parses the web assembly source code.

        Args:
            net (NET): The network from which to retrieve the module.
            block_hash (str): The hash of the block containing the module.
            module_ref (str): The reference identifier for the module.

        Returns:
            dict[str, str]: A dictionary containing the module's metadata. The keys include:
                - "module_name": The name of the module (if found).
                - "methods": A list of method names exported by the module (if any).

        Raises:
            Exception: If there is an error parsing the module, an error message is sent to the tooter and an empty dictionary is returned.
        """
        self.grpc_client: GRPCClient
        ms = self.grpc_client.get_module_source(module_ref, block_hash, net)

        if ms.v0:
            bs = io.BytesIO(bytes.fromhex(ms.v0))
        else:
            bs = io.BytesIO(bytes.fromhex(ms.v1))  # type: ignore

        try:
            module = wadze.parse_module(bs.read())
        except Exception as e:
            tooter_message = f"{net.value}: New module get_module_metadata failed with error  {e}."
            self.tooter.send_to_tooter(tooter_message)
            return {}

        results = {}
        if "export" in module.keys():
            for line in module["export"]:
                split_line = str(line).split("(")
                if split_line[0] == "ExportFunction":
                    split_line = str(line).split("'")
                    name = split_line[1]

                    if name[:5] == "init_":
                        results["module_name"] = name[5:]
                    else:
                        method_name = name.split(".")[1] if "." in name else name
                        if "methods" in results:
                            results["methods"].append(method_name)
                        else:
                            results["methods"] = [method_name]

        return results

    async def process_new_module(self, net: NET, module_ref: str, tx: CCD_BlockItemSummary):
        """
        Processes a new module by fetching its metadata and updating the database.
        Args:
            net (NET): The network type (MAINNET or TESTNET).
            module_ref (str): The reference of the module to process.
        Returns:
            None
        Raises:
            Exception: If there is an error while fetching module metadata.
        The function performs the following steps:
        1. Determines the database to use based on the network type.
        2. Fetches the module metadata using the provided module reference.
        3. If an error occurs during metadata fetching, sends an error message to the tooter.
        4. Constructs a module dictionary with the fetched metadata.
        5. Updates the database with the new module information using a bulk write operation.
        6. Sends a success message to the tooter with the module reference and name.
        """

        self.mainnet: dict[Collections, Collection]
        self.testnet: dict[Collections, Collection]
        self.grpc_client: GRPCClient
        self.tooter: Tooter

        db_to_use = net_db(self, net)

        try:
            assert tx.block_info is not None
            results = self.get_module_metadata(net, tx.block_info.hash, module_ref)
        except Exception as e:
            tooter_message = f"{net.value}: New module failed with error  {e}."
            self.tooter.send_to_tooter(tooter_message)
            print(tooter_message)
            raise Exception(f"Error processing new module: {e}")

        module = {
            "_id": module_ref,
            "module_name": (results["module_name"] if "module_name" in results.keys() else None),
            "methods": results["methods"] if "methods" in results.keys() else [],
            "verification": ModuleVerification(verification_status="not_started").model_dump(
                exclude_none=True
            ),
        }

        _ = db_to_use[Collections.modules].bulk_write(
            [ReplaceOne({"_id": module_ref}, module, upsert=True)]
        )
        tooter_message = (
            f"{net.value}: New module processed {module_ref} with name {module['module_name']}."
        )
        print(tooter_message)
        self.tooter.send_to_tooter(tooter_message)

    async def verify_module(self, net: NET, concordium_client: ConcordiumClient, module_ref: str):
        """
        Verifies a module against the source its build information links to,
        and saves and sends the result.

        1. Saves the module with the Concordium client.
        2. Reads its embedded build information (image, command, archive hash,
           source link) with `cargo concordium print-build-info`.
        3. Refuses any build image that is not one of Concordium's, before
           downloading anything.
        4. Downloads the source archive once, within MAX_SOURCE_BYTES, and
           unpacks it within MAX_UNPACKED_BYTES and MAX_ARCHIVE_MEMBERS.
        5. Runs `cargo concordium verify-build` on that same archive
           (`--source`), with a timeout. cargo runs the build through the
           docker wrapper in verify_runtime, which sandboxes it.
        6. Removes everything it wrote to tmp/, whatever the outcome.

        Args:
            net (NET): The network type (mainnet or testnet).
            concordium_client (ConcordiumClient): The Concordium client used to interact with the blockchain.
            module_ref (str): The reference ID of the module to verify.
        """
        self.motor_mainnet: dict[Collections, AsyncCollection]
        self.motor_testnet: dict[Collections, AsyncCollection]

        db_to_use = self.motor_mainnet if net == NET.MAINNET else self.motor_testnet

        # Absolute: cargo runs inside the unpacked source, where a relative
        # path points nowhere. concordium_client.save_module writes the
        # module to tmp/<ref>.out relative to the working directory.
        module_path = os.path.abspath(f"tmp/{module_ref}.out")
        archive_path = os.path.abspath(f"tmp/source_{module_ref}.archive")
        source_dir = os.path.abspath(f"tmp/source_{module_ref}")
        try:
            verification = await self._verification_of(
                net, concordium_client, module_ref, module_path, archive_path, source_dir
            )
        finally:
            for leftover in (module_path, archive_path):
                if os.path.exists(leftover):
                    os.remove(leftover)
            shutil.rmtree(source_dir, ignore_errors=True)
        await self.save_and_send(net, module_ref, db_to_use, verification)

    async def _verification_of(
        self,
        net: NET,
        concordium_client: ConcordiumClient,
        module_ref: str,
        module_path: str,
        archive_path: str,
        source_dir: str,
    ) -> ModuleVerification:
        def failed(explanation: str, **fields) -> ModuleVerification:
            return ModuleVerification(
                verified=False,
                verification_status="verified_failed",
                verification_timestamp=dt.datetime.now().astimezone(dt.UTC),
                explanation=explanation,
                **fields,
            )

        if os.path.exists(module_path):
            os.remove(module_path)
        shutil.rmtree(source_dir, ignore_errors=True)

        try:
            concordium_client.save_module(net, module_ref)
        except Exception as e:
            print(f"EXCEPTION: {e}")
            return failed(
                str(e),
                build_image_used=None,
                build_command_used=None,
                archive_hash=None,
                link_to_source_code=None,
                source_code_at_verification_time="",
            )

        try:
            cargo_run = subprocess.run(
                ["cargo", "concordium", "print-build-info", "--module", module_path],
                capture_output=True,
                text=True,
                timeout=BUILD_INFO_TIMEOUT_S,
            )
        except subprocess.TimeoutExpired:
            return failed(
                "Verification did not complete: reading the build information did not "
                f"finish within {BUILD_INFO_TIMEOUT_S} seconds."
            )
        build_info = parse_build_info(cargo_run.stderr)
        if build_info is None:
            print("No build info found.")
            return failed("No embedded build information found.")
        if "link_to_source_code" not in build_info:
            return failed("No source code found.")
        build_image_used = build_info["build_image_used"]
        build_command_used = build_info["build_command_used"]
        archive_hash = build_info["archive_hash"]
        link_to_source_code = build_info["link_to_source_code"]
        build = dict(
            build_image_used=build_image_used,
            build_command_used=build_command_used,
            archive_hash=archive_hash,
            link_to_source_code=link_to_source_code,
            source_code_at_verification_time="",
        )

        if not build_image_allowed(build_image_used):
            # The docker wrapper refuses it too; this says why, and saves the
            # download.
            return failed(
                f"Verification did not complete: the build image {build_image_used} is not "
                "one of Concordium's verifiable-build images, so it was not run.",
                **build,
            )

        try:
            archive_bytes = await download_source(link_to_source_code)
        except (httpx.HTTPError, httpx.InvalidURL) as exc:
            print(f"HTTP Exception for {link_to_source_code} - {exc}")
            return failed(f"HTTP Exception for {link_to_source_code} - {exc}", **build)
        except SourceArchiveRefused as refusal:
            return failed(f"Verification did not complete: {refusal}", **build)
        print(f"{link_to_source_code=} retrieved.")

        try:
            with open(archive_path, "wb") as f:
                f.write(archive_bytes)
            os.makedirs(source_dir, exist_ok=True)
            unpack_source(archive_bytes, source_dir)
            module_name_on_disk = next(os.walk(source_dir))[1][0]
            build_dir = os.path.join(source_dir, module_name_on_disk)
            with open(os.path.join(build_dir, "src", "lib.rs"), "r") as file:
                source_code_at_verification_time = file.read()
        except SourceArchiveRefused as refusal:
            return failed(f"Verification did not complete: {refusal}", **build)
        except Exception as e:
            print(f"EXCEPTION: {e}")
            return failed(str(e), **build)

        print(
            f"{dt.datetime.now().astimezone(dt.UTC)}: Starting subprocess.run for verify-build..."
        )
        try:
            cargo_run = subprocess.run(
                [
                    cargo_concordium_for(build_image_used),
                    "concordium",
                    "verify-build",
                    "--module",
                    module_path,
                    # The archive checked above, rather than cargo fetching
                    # the link again and perhaps getting something else.
                    "--source",
                    archive_path,
                ],
                capture_output=True,
                text=True,
                cwd=build_dir,
                timeout=VERIFY_BUILD_TIMEOUT_S,
            )
        except subprocess.TimeoutExpired:
            return failed(
                "Verification did not complete: the build did not finish within "
                f"{VERIFY_BUILD_TIMEOUT_S} seconds.",
                **build,
            )
        except Exception as e:
            print(f"Build error: {str(e)}")
            return failed(str(e), **build)

        if cargo_run.returncode != 0:
            print(f"Error: {cargo_run.stderr}")
            return failed(verify_failure_explanation(cargo_run.stderr), **build)

        print(f"{dt.datetime.now().astimezone(dt.UTC)}: Subprocess.run for verify-build done.")
        last_line = (_ANSI.sub("", cargo_run.stderr).splitlines() or [""])[-1]
        verified = last_line == "Source and module match."
        return ModuleVerification(
            verified=verified,
            verification_status="verified_success",
            verification_timestamp=dt.datetime.now().astimezone(dt.UTC),
            explanation=(
                "Source and module match." if verified else "Source and module do not match."
            ),
            build_image_used=build_image_used,
            build_command_used=build_command_used,
            archive_hash=archive_hash,
            link_to_source_code=link_to_source_code,
            source_code_at_verification_time=source_code_at_verification_time,
        )

    async def save_and_send(
        self,
        net,
        module_ref,
        db_to_use,
        verification: ModuleVerification,
    ):
        """
        Asynchronously saves the module verification status to the database and sends a notification.
        Args:
            net (Network): The network instance.
            module_ref (str): The reference ID of the module.
            db_to_use (Database): The database instance to use for saving the verification status.
            verification (ModuleVerification): The verification object containing the verification status and explanation.
        Returns:
            None
        Side Effects:
            - Updates the module's verification status in the database.
            - Sends a notification message to the tooter service.
        Example:
            await save_and_send(net, module_ref, db_to_use, verification)
        """
        self.mainnet: dict[Collections, Collection]
        self.testnet: dict[Collections, Collection]
        db_to_use = net_db(self, net)
        print(f"{module_ref=}: verified status {verification.verified=}")
        module_from_collection = db_to_use[Collections.modules].find_one({"_id": module_ref})
        assert module_from_collection is not None
        module_from_collection.update({"verification": verification.model_dump(exclude_none=True)})

        _ = db_to_use[Collections.modules].bulk_write(
            [ReplaceOne({"_id": module_ref}, module_from_collection, upsert=True)]
        )
        tooter_message = f"{net.value}: Module {module_ref} with name {module_from_collection['module_name']} added verification with status {verification.verified}. Explanation: {verification.explanation}."
        print(tooter_message)
        self.tooter.send_to_tooter(tooter_message)
