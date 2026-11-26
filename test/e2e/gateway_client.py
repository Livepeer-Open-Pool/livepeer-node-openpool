"""A gateway's client, as a customer of the pool would write one.

It uses Livepeer's published gateway SDK and nothing of Open Pool's: it is
told where its signer is and which app it wants, finds a runner through the
signer's discovery, pays the orchestrator with the signer's tickets, and
prints what the app answered. The end-to-end run starts it to show that a
stock gateway works against the pool's orchestrator unchanged.

    uv run --with livepeer-gateway==<version> python gateway_client.py <signer URL> <app>
"""

from __future__ import annotations

import asyncio
import json
import sys

from livepeer_gateway import runner_selector


async def main(signer_url: str, app: str) -> int:
    cursor = await runner_selector(
        signer_url=signer_url,
        app=app,
        body={"prompt": "hi from the gateway SDK"},
        timeout=60,
    )
    result = await cursor.next()
    print(
        json.dumps(
            {
                "orchestrator": result.runner.orchestrator_url,
                "runner": {"url": result.runner_url, "app": result.runner.app},
                "session_id": result.session_id,
                "content_type": result.content_type,
                "answer": result.data,
            }
        )
    )
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print(__doc__, file=sys.stderr)
        sys.exit(2)
    sys.exit(asyncio.run(main(sys.argv[1], sys.argv[2])))
