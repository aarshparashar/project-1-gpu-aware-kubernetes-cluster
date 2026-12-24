FROM golang:1.26-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/control-plane ./control_plane

FROM alpine:3.25
RUN adduser -D -u 10001 app
USER app
COPY --from=builder /out/control-plane /usr/local/bin/control-plane
EXPOSE 8080
ENTRYPOINT ["control-plane"]
