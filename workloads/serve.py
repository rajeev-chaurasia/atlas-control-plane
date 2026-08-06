"""A small inference service: one linear classifier behind /predict.

It uses the standard library HTTP server so the image carries nothing but
torch. /healthz answers only once the model is loaded and has run a warm-up
batch on its device, which is what the Deployment's readiness probe waits for.
"""

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import torch
from torch import nn

device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
torch.manual_seed(7)
model = nn.Sequential(nn.Linear(784, 256), nn.ReLU(), nn.Linear(256, 10)).to(device).eval()
with torch.no_grad():
    model(torch.zeros(1, 784, device=device))
info = {
    "device": torch.cuda.get_device_name(0) if device.type == "cuda" else "cpu",
    "cuda_available": torch.cuda.is_available(),
    "job": os.environ.get("ATLAS_JOB_ID", ""),
}


class Handler(BaseHTTPRequestHandler):
    def _send(self, code: int, body: dict) -> None:
        raw = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:
        if self.path == "/healthz":
            self._send(200, info)
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self) -> None:
        if self.path != "/predict":
            self._send(404, {"error": "not found"})
            return
        n = int(self.headers.get("Content-Length", "0"))
        try:
            rows = json.loads(self.rfile.read(n))["inputs"]
            x = torch.tensor(rows, dtype=torch.float32, device=device)
            if x.dim() != 2 or x.shape[1] != 784 or x.shape[0] > 256:
                raise ValueError("inputs must be at most 256 rows of 784 floats")
        except (ValueError, KeyError, TypeError) as e:
            self._send(400, {"error": str(e)})
            return
        with torch.no_grad():
            pred = model(x).argmax(dim=1).tolist()
        self._send(200, {"predictions": pred, **info})

    def log_message(self, *args) -> None:
        pass


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
