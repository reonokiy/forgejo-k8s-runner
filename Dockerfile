# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS builder
WORKDIR /src

ARG TARGETOS
ARG TARGETARCH

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/forgejo-k8s-runner ./cmd/forgejo-k8s-runner

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/forgejo-k8s-runner /usr/local/bin/forgejo-k8s-runner
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/forgejo-k8s-runner"]
