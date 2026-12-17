FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /gateway ./cmd/gateway

FROM gcr.io/distroless/static-debian12
COPY --from=build /gateway /gateway
COPY gateway.example.json /etc/gateway.json
EXPOSE 8080
ENTRYPOINT ["/gateway", "-config", "/etc/gateway.json"]
