"""End to end on a running cluster: every tenant submits a training job, one
tenant runs an inference service, a controller replica is killed mid-run, and
the run passes only if every job finishes and the ownership audit is clean.

Usage: python3 script/e2e.py  (expects kubectl pointed at the cluster)
"""

import json
import subprocess
import sys
import time
import urllib.request

API = "http://127.0.0.1:18080"
RUN = str(int(time.time()))
IMAGE = sys.argv[1] if len(sys.argv) > 1 else "atlas-workload:cpu"


def tenants():
    out = subprocess.run(
        ["go", "run", "./script/yaml2json", "var/tenants.yaml"], check=True, capture_output=True, text=True
    ).stdout
    return json.loads(out)


def call(method, path, token, body=None):
    req = urllib.request.Request(API + path, method=method, data=json.dumps(body).encode() if body else None)
    req.add_header("Authorization", "Bearer " + token)
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def main():
    pf = subprocess.Popen(["kubectl", "-n", "atlas-system", "port-forward", "svc/atlas-api", "18080:80", "19000:9000"],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(3)
    try:
        ts = tenants()
        jobs = {}
        for t in ts:
            body = {"kind": "training", "name": "train", "idempotency_key": "e2e-" + RUN, "gpus": 1, "image": IMAGE,
                    "command": ["python", "train.py"], "args": [], "cpu_millis": 1000, "memory_mib": 768,
                    "pod_annotations": {"workload.atlas.dev/purpose": "e2e"}}
            code, j = call("POST", "/v1/jobs", t["token"], body)
            assert code in (200, 201), (code, j)
            again, j2 = call("POST", "/v1/jobs", t["token"], body)
            assert again == 200 and j2["id"] == j["id"], "replay did not return the same job"
            jobs[j["id"]] = t["token"]
        t0 = ts[0]
        code, inf = call("POST", "/v1/jobs", t0["token"], {
            "kind": "inference", "name": "serve", "idempotency_key": "e2e-inf-" + RUN, "gpus": 0, "image": IMAGE,
            "command": ["python", "serve.py"], "replicas": 1, "cpu_millis": 200, "memory_mib": 512})
        assert code in (200, 201), (code, inf)
        print(f"submitted {len(jobs)} training jobs and one inference service")

        time.sleep(5)
        pods = subprocess.run(["kubectl", "-n", "atlas-system", "get", "pods", "-l", "app.kubernetes.io/name=atlas-controller",
                               "-o", "jsonpath={.items[0].metadata.name}"], capture_output=True, text=True).stdout
        subprocess.run(["kubectl", "-n", "atlas-system", "delete", "pod", pods, "--wait=false"], check=True, capture_output=True)
        print(f"killed controller {pods}")

        deadline = time.time() + 600
        while time.time() < deadline:
            states = {}
            for jid, tok in jobs.items():
                _, j = call("GET", f"/v1/jobs/{jid}", tok)
                states[j["state"]] = states.get(j["state"], 0) + 1
            _, i = call("GET", f"/v1/jobs/{inf['id']}", t0["token"])
            print(f"training {states} inference {i['state']}", flush=True)
            if states.get("SUCCEEDED") == len(jobs) and i["state"] == "RUNNING":
                break
            time.sleep(10)
        else:
            sys.exit("jobs did not finish")
        subprocess.run(["go", "run", "./script/grpc_smoke", "127.0.0.1:19000", ts[1]["token"], IMAGE, "grpc-" + RUN], check=True)
        code, c = call("DELETE", f"/v1/jobs/{inf['id']}", t0["token"])
        assert code == 200 and c["state"] == "CANCELLED", (code, c)
        print("inference cancelled")
        audit()
    finally:
        pf.terminate()


def audit():
    """Runs the ownership audit against the cluster's Postgres and fails the
    run on any violation."""
    secret = subprocess.run(["kubectl", "-n", "atlas-system", "get", "secret", "atlas-pg-app", "-o",
                             "jsonpath={.data.password}"], check=True, capture_output=True, text=True).stdout
    import base64
    pw = base64.b64decode(secret).decode()
    pg = subprocess.Popen(["kubectl", "-n", "atlas-system", "port-forward", "svc/atlas-pg-rw", "15432:5432"],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(3)
    try:
        db = f"postgres://atlas:{pw}@127.0.0.1:15432/atlas?sslmode=require"
        out = subprocess.run(["go", "run", "./cmd/atlas-audit", "-db", db, "-kubeconfig",
                              subprocess.run(["sh", "-c", "echo ${KUBECONFIG:-$HOME/.kube/config}"], capture_output=True, text=True).stdout.strip()],
                             capture_output=True, text=True)
        rep = json.loads(out.stdout)
        print(f"audit: {rep['objects']} objects, {rep['jobs']} jobs, {rep['transitions']} transitions, "
              f"{rep['total_violations']} violations")
        if rep["total_violations"]:
            print(json.dumps(rep["findings"][:20], indent=2))
            sys.exit("ownership audit failed")
    finally:
        pg.terminate()


if __name__ == "__main__":
    main()
