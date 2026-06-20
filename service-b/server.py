import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import time
import uuid
import json
import threading
from concurrent import futures
import grpc
import proto.tracing_pb2 as pb2
import proto.tracing_pb2_grpc as pb2_grpc

COLLECTOR_ADDR = os.getenv("COLLECTOR_ADDR", "localhost:50052")
GRPC_PORT = os.getenv("GRPC_PORT", "50051")

def report_span_to_collector(span_data):
    try:
        channel = grpc.insecure_channel(COLLECTOR_ADDR)
        stub = pb2_grpc.CollectorServiceStub(channel)
        stub.ReportSpan(span_data, timeout=5)
        channel.close()
    except Exception as e:
        print(f"[ServiceB] Failed to report span: {e}", flush=True)

class CallChainServicer(pb2_grpc.CallChainServicer):
    def Process(self, request, context):
        trace_id = request.trace_id
        span_id = str(uuid.uuid4())[:16]
        parent_span_id = ""
        start = time.time()
        operation = "ServiceB.Process"

        delay_ms = request.delay_ms if request.delay_ms > 0 else 100
        time.sleep(delay_ms / 1000.0)

        duration_us = int((time.time() - start) * 1_000_000)
        status_code = 200

        span = pb2.SpanData(
            trace_id=trace_id,
            span_id=span_id,
            parent_span_id=parent_span_id,
            service_name="service-b",
            operation=operation,
            start_time_us=int(start * 1_000_000),
            duration_us=duration_us,
            status_code=status_code,
            request_params=json.dumps({"payload": request.payload, "delay_ms": delay_ms}),
        )

        threading.Thread(target=report_span_to_collector, args=(span,), daemon=True).start()

        return pb2.Response(
            trace_id=trace_id,
            result=f"processed by B with {delay_ms}ms delay",
            status_code=status_code,
        )

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    pb2_grpc.add_CallChainServicer_to_server(CallChainServicer(), server)
    server.add_insecure_port(f"[::]:{GRPC_PORT}")
    server.start()
    print(f"[ServiceB] gRPC server listening on :{GRPC_PORT}", flush=True)
    server.wait_for_termination()

if __name__ == "__main__":
    serve()
