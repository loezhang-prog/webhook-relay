FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go *.sql ./
RUN CGO_ENABLED=0 go build -trimpath -o /webhook-relay .

FROM alpine:3.23
RUN apk add --no-cache ca-certificates
COPY --from=build /webhook-relay /usr/local/bin/webhook-relay
USER 65532:65532
ENTRYPOINT ["webhook-relay"]
