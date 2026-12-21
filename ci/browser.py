"""Use an ephemeral loopback port, even when the interactive dashboard is open."""

import os
import subprocess
from threading import Thread

from server import create


def main():
    with create(0) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            for drill in ("0", "1"):
                subprocess.run(
                    ["node", "dashboard/tests/browser.cjs"],
                    env=dict(os.environ, DASHBOARD_PORT=str(server.server_port), DRILL=drill),
                    check=True,
                )
        finally:
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    main()
