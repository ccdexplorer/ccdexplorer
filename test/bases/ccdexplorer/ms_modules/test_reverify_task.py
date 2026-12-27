"""The worker end of the module page's "Verify again" button.

The api sends a `verify_module` task with only the module reference to the
queue this worker already consumes; the task runs the same verify_module a
deployment does, on the worker's own net.
"""

from ccdexplorer.domain.generic import NET
from ccdexplorer.ms_modules import core

REF = "ab" * 32


def test_the_task_is_registered_under_the_name_the_api_sends():
    assert "verify_module" in core.celery_app.tasks


def test_it_verifies_that_module_on_the_workers_net(monkeypatch):
    seen = []

    async def verify(net, concordium_client, module_ref):
        seen.append((net, concordium_client, module_ref))

    monkeypatch.setattr(core.subscriber, "verify_module", verify)

    core.verify_module(module_ref=REF)

    assert seen == [(NET(core.RUN_ON_NET), core.concordium_client, REF)]
