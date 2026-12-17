FROM golang:1.26 AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /out/syncd ./cmd/syncd

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /out/syncd /usr/local/bin/syncd
EXPOSE 9090
ENTRYPOINT ["/usr/local/bin/syncd"]
CMD ["-config", "/etc/pg2dm-sync/config.yaml"]
