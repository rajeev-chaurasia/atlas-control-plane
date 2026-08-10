FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
# Set only for the deliberately broken images release qualification uses,
# for example TAGS=fault_slow.
ARG TAGS=""
RUN CGO_ENABLED=0 go build -trimpath -tags "${TAGS}" \
      -ldflags "-s -w -X github.com/rajeev-chaurasia/atlas-control-plane/internal/run.Version=${VERSION}" \
      -o /out/ ./cmd/...

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ /usr/local/bin/
USER 65532
ENTRYPOINT ["/usr/local/bin/atlas-controller"]
