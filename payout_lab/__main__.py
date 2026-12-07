from argparse import ArgumentParser
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread

import uvicorn

from payout_lab import policy_pb2_grpc
from payout_lab.api import create_app
from payout_lab.events import MemoryBroker, publish_one
from payout_lab.policy import DemoPolicy, policy_channel
from payout_lab.store import Store


def run_events(store, stop):
    broker = MemoryBroker()
    while not stop.is_set():
        published = publish_one(store, broker)
        delivered = broker.deliver_one(store.settle)
        if not published and not delivered:
            stop.wait(0.01)


def main():
    parser = ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="payout-lab-") as workdir, policy_channel(DemoPolicy()) as channel:
        store = Store(Path(workdir) / "payouts.sqlite")
        app = create_app(store, policy_pb2_grpc.PolicyStub(channel))
        stop = Event()
        worker = Thread(target=run_events, args=(store, stop))
        worker.start()
        try:
            uvicorn.run(app, host="127.0.0.1", port=args.port, access_log=False)
        finally:
            stop.set()
            worker.join()


if __name__ == "__main__":
    main()
