import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import time
import uuid
import json
import threading
from concurrent import futures
import grpc
from flask import Flask, request as http_request, jsonify
import proto.tracing_pb2 as pb2
import proto.tracing_pb2_grpc as pb2_grpc

SERVICE_B_ADDR = os.getenv("SERVICE_B_ADDR", "localhost:50051")
COLLECTOR_ADDR = os.getenv("COLLECTOR_ADDR", "localhost:50052")
HTTP_PORT = int(os.getenv("HTTP_PORT", "8080"))

app = Flask(__name__)

def report_span_to_collector(span_data):
    try:
        channel = grpc.insecure_channel(COLLECTOR_ADDR)
        stub = pb2_grpc.CollectorServiceStub(channel)
        stub.ReportSpan(span_data, timeout=5)
        channel.close()
    except Exception as e:
        print(f"[ServiceA] Failed to report span: {e}", flush=True)

@app.route("/call", methods=["POST"])
def call_service_b():
    body = http_request.get_json(silent=True) or {}
    payload = body.get("payload", "hello")
    delay_ms = body.get("delay_ms", 100)

    trace_id = str(uuid.uuid4())
    span_id = str(uuid.uuid4())[:16]
    start = time.time()
    operation = "ServiceA.CallServiceB"
    status_code = 200

    try:
        channel = grpc.insecure_channel(SERVICE_B_ADDR)
        stub = pb2_grpc.CallChainStub(channel)
        grpc_request = pb2.Request(
            trace_id=trace_id,
            payload=payload,
            delay_ms=delay_ms,
        )
        response = stub.Process(grpc_request, timeout=10)
        channel.close()
    except grpc.RpcError as e:
        status_code = 500
        response = pb2.Response(trace_id=trace_id, result=f"gRPC error: {e.code()}", status_code=500)

    duration_us = int((time.time() - start) * 1_000_000)

    span = pb2.SpanData(
        trace_id=trace_id,
        span_id=span_id,
        parent_span_id="",
        service_name="service-a",
        operation=operation,
        start_time_us=int(start * 1_000_000),
        duration_us=duration_us,
        status_code=status_code,
        request_params=json.dumps({"payload": payload, "delay_ms": delay_ms}),
    )

    threading.Thread(target=report_span_to_collector, args=(span,), daemon=True).start()

    return jsonify({
        "trace_id": response.trace_id,
        "result": response.result,
        "status_code": response.status_code,
        "duration_us": duration_us,
    })

if __name__ == "__main__":
    print(f"[ServiceA] HTTP server listening on :{HTTP_PORT}", flush=True)
    app.run(host="0.0.0.0", port=HTTP_PORT)
