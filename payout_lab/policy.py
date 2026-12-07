from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import grpc

from payout_lab import policy_pb2, policy_pb2_grpc

POLICY_LIMIT = 8000


class DemoPolicy(policy_pb2_grpc.PolicyServicer):
    def Check(self, request, context):
        if not request.wallet_id or request.amount_minor <= 0 or request.currency != "RUB":
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "invalid payout")
        verdict = (
            policy_pb2.APPROVE if request.amount_minor <= POLICY_LIMIT else policy_pb2.DECLINE
        )
        return policy_pb2.CheckResponse(verdict=verdict)


@contextmanager
def policy_channel(servicer):
    with ThreadPoolExecutor(max_workers=8) as pool:
        server = grpc.server(pool)
        policy_pb2_grpc.add_PolicyServicer_to_server(servicer, server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        try:
            with grpc.insecure_channel(f"127.0.0.1:{port}") as channel:
                grpc.channel_ready_future(channel).result(timeout=5)
                yield channel
        finally:
            server.stop(grace=0).wait(timeout=5)
