"""python -m jobsched <migrate|api|consumer|watcher|executor>"""
from __future__ import annotations

import logging
import os
import signal
import sys
import threading

from prometheus_client import start_http_server

from .config import Settings

COMMANDS = ("migrate", "api", "consumer", "watcher", "executor")


def serve(component, s: Settings) -> None:
    start_http_server(s.metrics_port)                      # /metrics for Prometheus (probes use the same port)
    stop = component.stop
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    component.run()


def main(argv=None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if len(argv) != 1 or argv[0] not in COMMANDS:
        print(__doc__, file=sys.stderr)
        return 2
    logging.basicConfig(level=os.environ.get("JOBSCHED_LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(name)s %(message)s")
    s, cmd = Settings.from_env(), argv[0]
    if cmd == "migrate":
        from .db import migrate
        migrate(s)
    elif cmd == "api":
        import uvicorn
        from .api import create_app
        start_http_server(s.metrics_port)              # /metrics stays off the public API port
        uvicorn.run(create_app(s), host="0.0.0.0", port=int(os.environ.get("PORT", "8080")), log_level="info")
    elif cmd == "consumer":
        from .consumer import ConsumerService
        serve(ConsumerService(s), s)
    elif cmd == "watcher":
        from .bus import Bus
        from .cache import Cache
        from .db import make_pool
        from .kube import Kube
        from .watcher import Watcher
        serve(Watcher(s, pool=make_pool(s), cache=Cache(s), bus=Bus(s), kube=Kube(os.environ.get("KUBECONFIG"))), s)
    elif cmd == "executor":
        from .bus import Bus
        from .cache import Cache
        from .executor import Executor
        from .kube import Kube
        serve(Executor(s, kube=Kube(os.environ.get("KUBECONFIG")), cache=Cache(s), bus=Bus(s)), s)
    return 0


if __name__ == "__main__":
    sys.exit(main())
