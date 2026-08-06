"""A small training job that proves an admitted job reached its device.

The data is synthetic and generated from a fixed seed, so the job needs no
network access and every attempt of the same job trains on the same data.
The last line of output is a JSON record the evidence collector reads.
"""

import json
import os
import time

import torch
from torch import nn


def main() -> None:
    steps = int(os.environ.get("ATLAS_TRAIN_STEPS", "400"))
    batch = int(os.environ.get("ATLAS_TRAIN_BATCH", "256"))
    torch.manual_seed(int(os.environ.get("ATLAS_TRAIN_SEED", "7")))

    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    name = torch.cuda.get_device_name(0) if device.type == "cuda" else "cpu"

    # Ten Gaussian classes in 784 dimensions, the shape of MNIST without the
    # download.
    centers = torch.randn(10, 784) * 0.08
    model = nn.Sequential(nn.Linear(784, 512), nn.ReLU(), nn.Linear(512, 256), nn.ReLU(), nn.Linear(256, 10)).to(device)
    opt = torch.optim.AdamW(model.parameters(), lr=1e-3)
    loss_fn = nn.CrossEntropyLoss()

    start = time.perf_counter()
    first_loss = last_loss = None
    for step in range(steps):
        y = torch.randint(0, 10, (batch,))
        x = centers[y] + torch.randn(batch, 784)
        x, y = x.to(device), y.to(device)
        loss = loss_fn(model(x), y)
        opt.zero_grad(set_to_none=True)
        loss.backward()
        opt.step()
        if step == 0:
            first_loss = loss.item()
        if step % 100 == 0:
            print(f"step {step} loss {loss.item():.4f}", flush=True)
    if device.type == "cuda":
        torch.cuda.synchronize()
    last_loss = loss.item()
    elapsed = time.perf_counter() - start

    print(json.dumps({
        "atlas_result": "train",
        "job": os.environ.get("ATLAS_JOB_ID", ""),
        "attempt": int(os.environ.get("ATLAS_ATTEMPT", "0")),
        "cuda_available": torch.cuda.is_available(),
        "device": name,
        "torch": torch.__version__,
        "steps": steps,
        "first_loss": round(first_loss, 4),
        "last_loss": round(last_loss, 4),
        "seconds": round(elapsed, 3),
        "samples_per_second": round(steps * batch / elapsed, 1),
    }), flush=True)


if __name__ == "__main__":
    main()
