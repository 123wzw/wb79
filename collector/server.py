import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import time
import traceback
from datetime import datetime, timedelta
from concurrent import futures
import grpc
from flask import Flask, request as http_request, jsonify
from flask_cors import CORS
import clickhouse_driver
import proto.tracing_pb2 as pb2
import proto.tracing_pb2_grpc as pb2_grpc

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", "9000"))
GRPC_PORT = os.getenv("GRPC_PORT", "50052")
HTTP_PORT = int(os.getenv("HTTP_PORT", "8081"))

app = Flask(__name__)
CORS(app, resources={r"/api/*": {"origins": "*"}}, supports_credentials=False, methods=["GET", "POST", "OPTIONS"], allow_headers=["Content-Type"])

@app.errorhandler(Exception)
def handle_unhandled_exception(e):
    print(f"[Collector] Unhandled exception: {e}\n{traceback.format_exc()}", flush=True)
    return jsonify({"error": "Internal server error", "detail": str(e)}), 500

@app.errorhandler(404)
def handle_not_found(e):
    return jsonify({"error": "Not found"}), 404

@app.errorhandler(405)
def handle_method_not_allowed(e):
    return jsonify({"error": "Method not allowed"}), 405

CH_CLIENT = None

def get_ch_client():
    global CH_CLIENT
    if CH_CLIENT is None:
        for attempt in range(30):
            try:
                client = clickhouse_driver.Client(
                    host=CLICKHOUSE_HOST,
                    port=CLICKHOUSE_PORT,
                )
                client.execute("SELECT 1")
                CH_CLIENT = client
                break
            except Exception:
                print(f"[Collector] Waiting for ClickHouse... attempt {attempt+1}", flush=True)
                time.sleep(2)
        if CH_CLIENT is None:
            raise RuntimeError("Cannot connect to ClickHouse")
    return CH_CLIENT

def init_clickhouse():
    client = get_ch_client()
    client.execute("""
        CREATE TABLE IF NOT EXISTS spans (
            trace_id String,
            span_id String,
            parent_span_id String,
            service_name String,
            operation String,
            start_time_us Int64,
            duration_us Int64,
            status_code Int32,
            request_params String,
            timestamp DateTime64(6, 'UTC')
        ) ENGINE = MergeTree()
        PARTITION BY toYYYYMM(timestamp)
        ORDER BY (service_name, timestamp)
    """)
    print("[Collector] ClickHouse table 'spans' ready", flush=True)

class CollectorServicer(pb2_grpc.CollectorServiceServicer):
    def ReportSpan(self, request, context):
        try:
            client = get_ch_client()
            ts = time.strftime('%Y-%m-%d %H:%M:%S.%f', time.gmtime(request.start_time_us / 1_000_000))
            client.execute(
                "INSERT INTO spans VALUES",
                [(
                    request.trace_id,
                    request.span_id,
                    request.parent_span_id,
                    request.service_name,
                    request.operation,
                    request.start_time_us,
                    request.duration_us,
                    request.status_code,
                    request.request_params,
                    ts,
                )],
            )
        except Exception as e:
            print(f"[Collector] Insert error: {e}", flush=True)
            return pb2.ReportResponse(ok=False)
        return pb2.ReportResponse(ok=True)

@app.route("/api/latency", methods=["GET"])
def query_latency():
    service_name = http_request.args.get("service_name", "")
    start_time = http_request.args.get("start_time", "")
    end_time = http_request.args.get("end_time", "")
    interval = http_request.args.get("interval", "60")

    if not service_name or not start_time or not end_time:
        return jsonify({"error": "service_name, start_time, end_time are required"}), 400

    try:
        interval_sec = int(interval)
    except ValueError:
        return jsonify({"error": "interval must be integer"}), 400

    SUPPORTED_FORMATS = [
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%d %H:%M:%S.%f",
        "%Y-%m-%dT%H:%M:%S.%f",
        "%Y-%m-%d",
    ]

    start_dt = None
    end_dt = None
    for fmt in SUPPORTED_FORMATS:
        if start_dt is None:
            try:
                start_dt = datetime.strptime(start_time, fmt)
            except ValueError:
                pass
        if end_dt is None:
            try:
                end_dt = datetime.strptime(end_time, fmt)
            except ValueError:
                pass

    if start_dt is None or end_dt is None:
        return jsonify({"error": f"Invalid time format. Supported: {SUPPORTED_FORMATS}"}), 400

    try:
        client = get_ch_client()
        interval_expr = f"toStartOfInterval(timestamp, INTERVAL {interval_sec} SECOND)"
        rows = client.execute(
            f"""
            SELECT
                {interval_expr} AS time_bucket,
                avg(duration_us) AS avg_duration,
                count() AS span_count
            FROM spans
            WHERE service_name = %(svc)s
              AND timestamp >= %(start_dt)s
              AND timestamp <= %(end_dt)s
            GROUP BY time_bucket
            ORDER BY time_bucket
            """,
            {"svc": service_name, "start_dt": start_dt, "end_dt": end_dt},
        )

        points = []
        for row in rows:
            bucket_dt = row[0]
            points.append({
                "time_bucket": str(bucket_dt),
                "avg_duration_us": round(float(row[1]), 2),
                "span_count": int(row[2]),
            })

        return jsonify({
            "service_name": service_name,
            "points": points,
        })
    except clickhouse_driver.errors.DatabaseError as e:
        print(f"[Collector] ClickHouse query error: {e}\n{traceback.format_exc()}", flush=True)
        return jsonify({"error": "Database query failed", "detail": str(e)}), 500
    except Exception as e:
        print(f"[Collector] Unexpected error: {e}\n{traceback.format_exc()}", flush=True)
        return jsonify({"error": "Internal server error", "detail": str(e)}), 500

@app.route("/api/slow-requests", methods=["GET"])
def slow_requests():
    service_name = http_request.args.get("service_name", "")
    threshold_ms = http_request.args.get("threshold_ms", "500")
    minutes = http_request.args.get("minutes", "5")
    limit = http_request.args.get("limit", "100")

    try:
        threshold_us = int(threshold_ms) * 1000
        minutes_int = int(minutes)
        limit_int = int(limit)
    except ValueError:
        return jsonify({"error": "threshold_ms, minutes, limit must be integers"}), 400

    end_dt = datetime.utcnow()
    start_dt = end_dt - timedelta(minutes=minutes_int)

    try:
        client = get_ch_client()

        where_clauses = [
            "duration_us >= %(threshold_us)s",
            "timestamp >= %(start_dt)s",
            "timestamp <= %(end_dt)s",
        ]
        params = {
            "threshold_us": threshold_us,
            "start_dt": start_dt,
            "end_dt": end_dt,
        }

        if service_name:
            where_clauses.append("service_name = %(svc)s")
            params["svc"] = service_name

        where_sql = " AND ".join(where_clauses)

        rows = client.execute(
            f"""
            SELECT
                trace_id,
                span_id,
                service_name,
                operation,
                duration_us,
                status_code,
                request_params,
                start_time_us,
                timestamp
            FROM spans
            WHERE {where_sql}
            ORDER BY duration_us DESC
            LIMIT %(limit)s
            """,
            {**params, "limit": limit_int},
        )

        items = []
        for row in rows:
            items.append({
                "trace_id": row[0],
                "span_id": row[1],
                "service_name": row[2],
                "operation": row[3],
                "duration_us": int(row[4]),
                "duration_ms": round(int(row[4]) / 1000.0, 2),
                "status_code": int(row[5]),
                "request_params": row[6],
                "start_time_us": int(row[7]),
                "timestamp": str(row[8]),
            })

        return jsonify({
            "service_name": service_name or "all",
            "threshold_ms": int(threshold_ms),
            "minutes": minutes_int,
            "count": len(items),
            "items": items,
        })
    except clickhouse_driver.errors.DatabaseError as e:
        print(f"[Collector] ClickHouse slow-requests query error: {e}\n{traceback.format_exc()}", flush=True)
        return jsonify({"error": "Database query failed", "detail": str(e)}), 500
    except Exception as e:
        print(f"[Collector] Slow requests unexpected error: {e}\n{traceback.format_exc()}", flush=True)
        return jsonify({"error": "Internal server error", "detail": str(e)}), 500

def serve_grpc():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    pb2_grpc.add_CollectorServiceServicer_to_server(CollectorServicer(), server)
    server.add_insecure_port(f"[::]:{GRPC_PORT}")
    server.start()
    print(f"[Collector] gRPC server listening on :{GRPC_PORT}", flush=True)
    server.wait_for_termination()

if __name__ == "__main__":
    init_clickhouse()

    import threading
    grpc_thread = threading.Thread(target=serve_grpc, daemon=True)
    grpc_thread.start()

    print(f"[Collector] HTTP server listening on :{HTTP_PORT}", flush=True)
    app.run(host="0.0.0.0", port=HTTP_PORT)
