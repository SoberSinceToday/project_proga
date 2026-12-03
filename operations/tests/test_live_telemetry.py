"""Optional integration test for the provisioned observability components."""

import asyncio
import os
from pathlib import Path
from uuid import uuid4

import pytest

from infrastructure.host import Process
from infrastructure.state import Rejected

CONFIG = (
    Path(__file__).resolve().parents[2] / "infrastructure" / "install" / "telemetry"
)
METRICS = """
import http.server, json
received=[]
class Server(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header('Content-Type', 'text/plain; version=0.0.4')
        self.end_headers()
        if self.path == '/metrics':
            self.wfile.write(b'# TYPE ukassa_project_up gauge\\nukassa_project_up{business="test",project="shop",release="live"} 0\\n')
        else:
            self.wfile.write(json.dumps(received).encode())
    def do_POST(self):
        payload=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        if self.headers['Authorization']=='Bearer test-alert-token':
            received.extend(item['labels'] for item in payload['alerts'])
        self.send_response(200)
        self.end_headers()
http.server.HTTPServer(('127.0.0.1',8092),Server).serve_forever()
"""
CHECK = """
import json, sys, time, urllib.parse, urllib.request
trace=sys.argv[1]
now=str(time.time_ns())
attrs=[{'key':'service.name','value':{'stringValue':'ukassa-operations'}}]
span={'traceId':trace,'spanId':'0000000000000011','name':'live_probe','kind':1,'startTimeUnixNano':now,'endTimeUnixNano':now}
log={'traceId':trace,'spanId':span['spanId'],'timeUnixNano':now,'body':{'stringValue':'live_probe'}}
def read(url, body=None):
    request=urllib.request.Request(url, headers={'Content-Type':'application/json'}, data=body)
    with urllib.request.urlopen(request, timeout=3) as response:
        return response.read()
def post(signal, top, inner, key, value):
    body={top:[{'resource':{'attributes':attrs},inner:[{key:[value]}]}]}
    return read('http://127.0.0.1:4318/v1/'+signal,json.dumps(body).encode())
for _ in range(25):
    try:
        if all(read('http://127.0.0.1:'+path) for path in ('3100/ready','3200/ready','3000/api/health')):
            post('traces','resourceSpans','scopeSpans','spans',span)
            post('logs','resourceLogs','scopeLogs','logRecords',log)
            break
    except OSError:
        time.sleep(2)
else:
    sys.exit('Observability services did not become ready')
query=urllib.parse.urlencode({'query':'{service_name="ukassa-operations"} |= "live_probe"'})
for _ in range(55):
    try:
        alerts=json.loads(read('http://127.0.0.1:8092/received'))
        tempo=read('http://127.0.0.1:3200/api/traces/'+trace)
        loki=json.loads(read('http://127.0.0.1:3100/loki/api/v1/query_range?'+query))
        if any(alert.get('project')=='shop' and alert.get('release')=='live' for alert in alerts) and b'live_probe' in tempo and loki['data']['result']:
            print('Grafana webhook, Tempo span and Loki log verified')
            break
    except OSError:
        pass
    time.sleep(2)
else:
    sys.exit('Missing webhook or accepted OTLP records')
"""


@pytest.mark.skipif(
    os.getenv("UKASSA_TELEMETRY_TEST") != "1",
    reason="requires observability Docker images",
)
def test_provisioned_telemetry_stack() -> None:
    """Prove Grafana sends an authenticated alert and OTLP reaches Loki and Tempo."""

    async def scenario() -> None:
        """Use a private container network namespace with no published host ports."""
        proc = Process()
        root = "telemetry-fixture-" + uuid4().hex[:12]
        suffixes = ("metrics", "prom", "loki", "tempo", "collector", "grafana")
        names = [f"{root}-{item}" for item in suffixes]
        configs = {
            "prom": (
                "prom/prometheus:v3.5.0",
                "prometheus.yml",
                "/etc/prometheus/prometheus.yml",
                [
                    "--web.listen-address=127.0.0.1:9090",
                    "--config.file=/etc/prometheus/prometheus.yml",
                ],
            ),
            "loki": (
                "grafana/loki:3.5.0",
                "loki.yaml",
                "/etc/loki/config.yaml",
                ["-config.file=/etc/loki/config.yaml"],
            ),
            "tempo": (
                "grafana/tempo:2.8.1",
                "tempo.yaml",
                "/etc/tempo.yaml",
                ["-config.file=/etc/tempo.yaml"],
            ),
            "collector": (
                "otel/opentelemetry-collector-contrib:0.129.1",
                "otel.yaml",
                "/etc/otel/config.yaml",
                ["--config=/etc/otel/config.yaml"],
            ),
            "grafana": (
                "grafana/grafana:12.1.0",
                "grafana",
                "/etc/grafana/provisioning",
                [],
            ),
        }
        try:
            await proc.run(
                "docker",
                "run",
                "-d",
                "--name",
                names[0],
                "python:3.12-alpine",
                "python",
                "-c",
                METRICS,
            )
            for suffix, name in zip(suffixes[1:], names[1:], strict=True):
                image, source, mount, args = configs[suffix]
                extra = (
                    ("-e", "OPERATIONS_ALERT_TOKEN=test-alert-token")
                    if suffix == "grafana"
                    else ()
                )
                if suffix == "tempo":
                    extra = ("--tmpfs", "/var/tempo:rw,uid=10001,gid=10001")
                await proc.run(
                    "docker",
                    "run",
                    "-d",
                    "--name",
                    name,
                    "--network",
                    f"container:{names[0]}",
                    "-v",
                    f"{CONFIG / source}:{mount}:ro",
                    *extra,
                    image,
                    *args,
                    timeout=120,
                )
            output = await proc.run(
                "docker",
                "exec",
                names[0],
                "python",
                "-c",
                CHECK,
                uuid4().hex,
                timeout=175,
            )
            assert b"Grafana webhook, Tempo span and Loki log verified" in (
                output or b""
            )
        except Rejected as error:
            # Keep bootstrap diagnostics from the isolated test stack only.
            logs = [
                (
                    name,
                    (
                        await proc.run(
                            "docker",
                            "logs",
                            "--tail",
                            "12",
                            name,
                            merged=True,
                            optional=True,
                        )
                        or b""
                    ).decode(errors="replace"),
                )
                for name in names
            ]
            pytest.fail(f"{error}: {logs}")
        finally:
            for name in reversed(names):
                await proc.run("docker", "rm", "-fv", name, optional=True)

    asyncio.run(scenario())
