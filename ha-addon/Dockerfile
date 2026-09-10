ARG BUILD_FROM=ghcr.io/home-assistant/amd64-base:3.20
FROM docker.io/library/golang:1.26.8-alpine3.24@sha256:ce864e7223ac17b1775e6fd0b4c0db580c2eb50e7953a427916379e4b92a1628 AS builder

RUN apk add --no-cache git

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -buildvcs=false -ldflags="-s -w" -o /usr/bin/energy-optimiser .

FROM ${BUILD_FROM}

COPY --from=builder /usr/bin/energy-optimiser /usr/bin/energy-optimiser
COPY ha-addon/run.sh /etc/services.d/energy-optimiser/run

RUN chmod a+x /etc/services.d/energy-optimiser/run
