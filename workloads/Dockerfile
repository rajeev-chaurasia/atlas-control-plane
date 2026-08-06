# One image for both workloads. BASE selects CPU or CUDA torch: the CPU build
# runs on kind, the CUDA build on the L4 node.
ARG BASE=python:3.12-slim
FROM ${BASE}
ARG TORCH_INDEX=https://download.pytorch.org/whl/cpu
RUN if ! python -c "import torch" 2>/dev/null; then \
      pip install --no-cache-dir --index-url "${TORCH_INDEX}" torch==2.9.1; \
    fi
RUN useradd --uid 10001 --create-home atlas
USER 10001
WORKDIR /app
COPY train.py serve.py ./
ENV PYTHONUNBUFFERED=1
CMD ["python", "train.py"]
