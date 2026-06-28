#!/usr/bin/env python3
"""
Kubernetes Observability dashboard backend.

Serves the static UI and a small JSON API whose values are computed live
from the OTEL metrics stored in ClickHouse (otel.otel_metrics_gauge).

No third-party dependencies - stdlib only.
"""
import base64
import json
import os
import urllib.request
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# ---- Config (override via env) ----------------------------------------------
CH_URL = os.environ.get("CH_URL", "http://localhost:30123/")
CH_USER = os.environ.get("CH_USER", "default")
CH_PASS = os.environ.get("CH_PASS", "otelpoc123")
CH_DB = os.environ.get("CH_DB", "otel")
TABLE = f"{CH_DB}.otel_metrics_gauge"
PORT = int(os.environ.get("PORT", "8088"))
HERE = os.path.dirname(os.path.abspath(__file__))

RESTART_THRESHOLD = 3          # container restarts at/above this = "restart loop"
PHASE_NAME = {1: "Pending", 2: "Running", 3: "Succeeded", 4: "Failed", 5: "Unknown"}


# ---- ClickHouse helper ------------------------------------------------------
def ch(sql):
    """Run SQL against ClickHouse, return list-of-dicts (FORMAT JSON)."""
    body = (sql.strip() + " FORMAT JSON").encode("utf-8")
    req = urllib.request.Request(CH_URL, data=body, method="POST")
    token = base64.b64encode(f"{CH_USER}:{CH_PASS}".encode()).decode()
    req.add_header("Authorization", "Basic " + token)
    with urllib.request.urlopen(req, timeout=15) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    return payload.get("data", [])


def one(sql, default=0):
    rows = ch(sql)
    if not rows:
        return default
    return list(rows[0].values())[0]


# ---- Snapshot computation ---------------------------------------------------
def cluster_name():
    rows = ch(f"SELECT DISTINCT ResourceAttributes['k8s.node.name'] AS n "
              f"FROM {TABLE} WHERE MetricName='k8s.node.condition_ready' AND n!=''")
    names = [r["n"] for r in rows if r.get("n")]
    if len(names) == 1:
        return names[0]
    return "kubernetes"


def get_nodes():
    return ch(f"""
        SELECT ResourceAttributes['k8s.node.name'] AS node,
               toInt32(argMax(Value, TimeUnix)) AS ready,
               dateDiff('second', max(TimeUnix), now()) AS last_seen_s
        FROM {TABLE}
        WHERE MetricName='k8s.node.condition_ready' AND node!=''
        GROUP BY node ORDER BY node
    """)


def get_restart_loops():
    return ch(f"""
        SELECT ResourceAttributes['k8s.namespace.name'] AS ns,
               ResourceAttributes['k8s.pod.name'] AS pod,
               ResourceAttributes['k8s.container.name'] AS container,
               toInt32(argMax(Value, TimeUnix)) AS restarts,
               dateDiff('second', max(TimeUnix), now()) AS last_seen_s
        FROM {TABLE}
        WHERE MetricName='k8s.container.restarts'
        GROUP BY ns, pod, container
        HAVING restarts >= {RESTART_THRESHOLD}
        ORDER BY restarts DESC
    """)


def get_bad_pods():
    # latest phase per pod, keep anything that is not Running/Succeeded
    return ch(f"""
        SELECT ns, pod, phase, last_seen_s FROM (
            SELECT ResourceAttributes['k8s.namespace.name'] AS ns,
                   ResourceAttributes['k8s.pod.name'] AS pod,
                   toInt32(argMax(Value, TimeUnix)) AS phase,
                   dateDiff('second', max(TimeUnix), now()) AS last_seen_s
            FROM {TABLE}
            WHERE MetricName='k8s.pod.phase' AND pod!=''
            GROUP BY ns, pod
        ) WHERE phase IN (1, 4, 5) ORDER BY phase DESC, pod
    """)


def get_degraded_deployments():
    return ch(f"""
        SELECT a.dep AS dep, a.ns AS ns, a.avail AS avail, b.desired AS desired FROM
          (SELECT ResourceAttributes['k8s.deployment.name'] AS dep,
                  ResourceAttributes['k8s.namespace.name'] AS ns,
                  toInt32(argMax(Value, TimeUnix)) AS avail
           FROM {TABLE} WHERE MetricName='k8s.deployment.available' GROUP BY dep, ns) a
        INNER JOIN
          (SELECT ResourceAttributes['k8s.deployment.name'] AS dep,
                  toInt32(argMax(Value, TimeUnix)) AS desired
           FROM {TABLE} WHERE MetricName='k8s.deployment.desired' GROUP BY dep) b
        ON a.dep = b.dep
        WHERE a.avail < b.desired
        ORDER BY dep
    """)


def get_node_pressure():
    # k8s.node.condition_* for pressure conditions if present (>0 means active).
    rows = ch(f"""
        SELECT MetricName, ResourceAttributes['k8s.node.name'] AS node,
               toInt32(argMax(Value, TimeUnix)) AS v
        FROM {TABLE}
        WHERE MetricName IN ('k8s.node.condition_memory_pressure',
                             'k8s.node.condition_disk_pressure',
                             'k8s.node.condition_pid_pressure')
        GROUP BY MetricName, node HAVING v > 0
    """)
    return rows


def workload_totals():
    pods = ch(f"""
        SELECT phase, count() AS c FROM (
          SELECT ResourceAttributes['k8s.pod.uid'] AS uid,
                 toInt32(argMax(Value, TimeUnix)) AS phase
          FROM {TABLE} WHERE MetricName='k8s.pod.phase' GROUP BY uid
        ) GROUP BY phase
    """)
    total = sum(int(r["c"]) for r in pods)
    running = sum(int(r["c"]) for r in pods if int(r["phase"]) == 2)
    namespaces = int(one(f"SELECT uniqExact(ResourceAttributes['k8s.namespace.name']) "
                         f"FROM {TABLE} WHERE MetricName='k8s.namespace.phase'"))
    return total, running, namespaces


def data_freshness():
    return int(one(f"SELECT dateDiff('second', max(TimeUnix), now()) FROM {TABLE}", 999))


def metrics_inventory():
    return ch(f"""
        SELECT MetricName, count() AS rows,
               count()/greatest(uniqExact(TimeUnix),1) AS series_per_scrape
        FROM {TABLE} GROUP BY MetricName ORDER BY rows DESC
    """)


def build_snapshot():
    nodes = get_nodes()
    restarts = get_restart_loops()
    bad_pods = get_bad_pods()
    degraded = get_degraded_deployments()
    pressure = get_node_pressure()
    total_pods, running_pods, namespaces = workload_totals()
    fresh = data_freshness()
    name = cluster_name()

    node_unavailable = [n for n in nodes if int(n["ready"]) == 0]

    # ---- alerts (severity, resource, reason, last_seen) ----
    alerts = []
    for n in node_unavailable:
        alerts.append({"sev": "r", "resource": n["node"],
                       "reason": "Node NotReady", "last": int(n["last_seen_s"])})
    for r in restarts:
        sev = "r" if int(r["restarts"]) >= 5 else "y"
        alerts.append({"sev": sev, "resource": r["pod"],
                       "reason": f"{r['container']}: {r['restarts']} restarts",
                       "last": int(r["last_seen_s"])})
    for p in bad_pods:
        ph = int(p["phase"])
        sev = "r" if ph in (4, 5) else "y"
        alerts.append({"sev": sev, "resource": p["pod"],
                       "reason": f"Pod {PHASE_NAME.get(ph, ph)}", "last": int(p["last_seen_s"])})
    for d in degraded:
        alerts.append({"sev": "y", "resource": d["dep"],
                       "reason": f"Deployment {d['avail']}/{d['desired']} available", "last": 0})
    for pr in pressure:
        cond = pr["MetricName"].split("condition_")[-1].replace("_", " ")
        alerts.append({"sev": "y", "resource": pr["node"],
                       "reason": f"Node {cond}", "last": 0})

    sev_rank = {"r": 0, "y": 1, "g": 2}
    alerts.sort(key=lambda a: (sev_rank[a["sev"]], a["last"]))

    # ---- health classification ----
    if node_unavailable:
        health = "Critical"
    elif restarts or bad_pods or degraded or pressure:
        health = "Warning"
    else:
        health = "Healthy"

    metrics = {
        "restart_loops": {"count": len(restarts),
                          "items": [f"{r['pod']} / {r['container']} ({r['restarts']})" for r in restarts]},
        "failed_pending": {"count": len(bad_pods),
                           "items": [f"{p['pod']} ({PHASE_NAME.get(int(p['phase']), p['phase'])})" for p in bad_pods]},
        "node_pressure": {"count": len(pressure),
                          "items": [f"{p['node']} ({p['MetricName'].split('condition_')[-1]})" for p in pressure]},
        "node_unavailable": {"count": len(node_unavailable),
                             "items": [n["node"] for n in node_unavailable]},
    }

    cluster = {
        "name": name,
        "health": health,
        "nodes": len(nodes),
        "namespaces": namespaces,
        "pods_total": total_pods,
        "pods_running": running_pods,
        "issues": len(alerts),
        "last_seen_s": fresh,
        "metrics": metrics,
        "alerts": alerts,
    }

    healthy = 1 if health == "Healthy" else 0
    warning = 1 if health == "Warning" else 0
    critical = 1 if health == "Critical" else 0
    pod_health_pct = round(100 * running_pods / total_pods) if total_pods else 100

    fleet = {
        "clusters_total": 1,
        "healthy": healthy,
        "warning": warning,
        "critical": critical,
        "pod_health_pct": pod_health_pct,
        "pods_running": running_pods,
        "pods_total": total_pods,
        "data_age_s": fresh,
        "clusters": [{
            "name": name, "health": health, "nodes": len(nodes),
            "namespaces": namespaces, "issues": len(alerts), "last_seen_s": fresh,
        }],
    }
    return fleet, cluster


# ---- HTTP handler -----------------------------------------------------------
class Handler(BaseHTTPRequestHandler):
    def _send(self, code, body, ctype="application/json"):
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode("utf-8")
        elif isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass  # quiet

    def do_GET(self):
        path = self.path.split("?")[0]
        try:
            if path in ("/", "/index.html"):
                with open(os.path.join(HERE, "index.html"), "rb") as f:
                    self._send(200, f.read(), "text/html; charset=utf-8")
            elif path == "/api/health":
                self._send(200, {"ok": True, "clickhouse": CH_URL})
            elif path == "/api/fleet":
                fleet, _ = build_snapshot()
                self._send(200, fleet)
            elif path == "/api/cluster":
                _, cluster = build_snapshot()
                self._send(200, cluster)
            elif path == "/api/metrics":
                self._send(200, {"metrics": metrics_inventory()})
            else:
                self._send(404, {"error": "not found", "path": path})
        except urllib.error.URLError as e:
            self._send(502, {"error": "clickhouse unreachable", "detail": str(e)})
        except Exception as e:  # noqa
            self._send(500, {"error": type(e).__name__, "detail": str(e)})


if __name__ == "__main__":
    print(f"Dashboard on http://localhost:{PORT}  (ClickHouse: {CH_URL})")
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
