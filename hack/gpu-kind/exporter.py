"""A fake DCGM exporter, for trying the GPU views of k9s without GPUs.

It runs on each node that advertises nvidia.com/gpu, finds the pods of that
node that ask for GPUs, gives each its devices in order, and serves the DCGM
series for them on :9400/metrics, with the labels the real exporter uses in
Kubernetes mode. Only the Python standard library is used.

How busy a pod's GPUs are comes from its annotation fake-gpu.k9s.io/load:
  busy  ~85-98% utilization, most of the memory
  wave  swings between 10% and 90% over two minutes (the default)
  idle  0-2%: k9s calls it idle once the pod has run for the idle window
  hot   ~95% and 88-93°C, past the critical temperature
Change it live with kubectl annotate --overwrite; the next scrape shows it.
"""

import json
import math
import os
import random
import ssl
import time
import urllib.request
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE = os.environ["NODE_NAME"]
GPUS = int(os.environ.get("GPU_COUNT", "4"))
MODEL = os.environ.get("GPU_MODEL", "NVIDIA A100-SXM4-40GB")
FB_TOTAL = int(os.environ.get("GPU_MEMORY_MIB", "40960"))
RESOURCE = "nvidia.com/gpu"
ANNOTATION = "fake-gpu.k9s.io/load"
SA = "/var/run/secrets/kubernetes.io/serviceaccount"
API = "https://kubernetes.default.svc"

_ctx = ssl.create_default_context(cafile=f"{SA}/ca.crt")
_cache = {"at": 0.0, "pods": []}


def node_pods():
    """The running pods of this node that ask for GPUs, oldest first."""
    if time.time() - _cache["at"] < 5:
        return _cache["pods"]
    with open(f"{SA}/token") as f:
        token = f.read().strip()
    req = urllib.request.Request(
        f"{API}/api/v1/pods?fieldSelector=spec.nodeName%3D{NODE},status.phase%3DRunning",
        headers={"Authorization": f"Bearer {token}"},
    )
    with urllib.request.urlopen(req, context=_ctx, timeout=5) as r:
        items = json.load(r)["items"]
    pods = []
    for p in items:
        for c in p["spec"]["containers"]:
            n = int((c.get("resources", {}).get("limits", {}) or {}).get(RESOURCE, 0))
            if n:
                pods.append(
                    {
                        "namespace": p["metadata"]["namespace"],
                        "pod": p["metadata"]["name"],
                        "container": c["name"],
                        "gpus": n,
                        "load": (p["metadata"].get("annotations") or {}).get(ANNOTATION, "wave"),
                        "created": p["metadata"]["creationTimestamp"],
                    }
                )
    pods.sort(key=lambda p: (p["created"], p["namespace"], p["pod"]))
    _cache.update(at=time.time(), pods=pods)
    return pods


def figures(load, gpu):
    """Utilization %, memory used MiB, temperature °C and power W."""
    t = time.time()
    jitter = random.uniform(-2, 2)
    if load == "busy":
        util = 91 + 6 * math.sin(t / 7 + gpu) + jitter
    elif load == "idle":
        util = random.uniform(0, 2)
    elif load == "hot":
        util = 95 + jitter
    elif load == "free":
        util = 0
    else:  # wave
        util = 50 + 40 * math.sin(2 * math.pi * t / 120 + gpu)
    util = max(0.0, min(100.0, util))
    if load == "free":
        used = 0
    elif load == "idle":
        used = 0.05 * FB_TOTAL
    else:
        used = (0.3 + 0.6 * util / 100) * FB_TOTAL
    temp = 90 + jitter / 2 if load == "hot" else 30 + 0.45 * util + jitter / 2
    power = 60 + 3.4 * util
    return round(util), round(used), round(temp), round(power, 1)


def metrics():
    devices = []  # (gpu index, owner or None, load)
    nxt = 0
    for p in node_pods():
        for _ in range(p["gpus"]):
            if nxt < GPUS:
                devices.append((nxt, p, p["load"]))
                nxt += 1
    devices += [(i, None, "free") for i in range(nxt, GPUS)]

    series = {
        "DCGM_FI_DEV_GPU_UTIL": ("gauge", "GPU utilization (in %)."),
        "DCGM_FI_DEV_FB_USED": ("gauge", "Framebuffer memory used (in MiB)."),
        "DCGM_FI_DEV_FB_FREE": ("gauge", "Framebuffer memory free (in MiB)."),
        "DCGM_FI_DEV_GPU_TEMP": ("gauge", "GPU temperature (in C)."),
        "DCGM_FI_DEV_POWER_USAGE": ("gauge", "Power draw (in W)."),
    }
    lines = {name: [] for name in series}
    for gpu, owner, load in sorted(devices, key=lambda d: d[0]):
        lbl = {
            "gpu": str(gpu),
            "UUID": f"GPU-{zlib.crc32(f'{NODE}/{gpu}'.encode()):08x}-fake",
            "device": f"nvidia{gpu}",
            "modelName": MODEL,
            "Hostname": NODE,
            "DCGM_FI_DRIVER_VERSION": "550.54.15",
        }
        if owner:
            lbl.update(namespace=owner["namespace"], pod=owner["pod"], container=owner["container"])
        text = ",".join(f'{k}="{v}"' for k, v in lbl.items())
        util, used, temp, power = figures(load, gpu)
        values = {
            "DCGM_FI_DEV_GPU_UTIL": util,
            "DCGM_FI_DEV_FB_USED": used,
            "DCGM_FI_DEV_FB_FREE": FB_TOTAL - used,
            "DCGM_FI_DEV_GPU_TEMP": temp,
            "DCGM_FI_DEV_POWER_USAGE": power,
        }
        for name, v in values.items():
            lines[name].append(f"{name}{{{text}}} {v}")
    out = []
    for name, (kind, help_) in series.items():
        out += [f"# HELP {name} {help_}", f"# TYPE {name} {kind}", *lines[name]]
    return "\n".join(out) + "\n"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/metrics":
            self.send_error(404)
            return
        try:
            body = metrics().encode()
        except Exception as e:  # noqa: BLE001 - a scrape reports what went wrong
            self.send_error(500, str(e))
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("", 9400), Handler).serve_forever()
