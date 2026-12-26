FROM golang:1.23.1-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /app/k8s-cr-operator .

FROM alpine:3.20
RUN apk add --no-cache ca-certificates && adduser -S -D -H -h /app appuser
WORKDIR /app
COPY --from=builder /app/k8s-cr-operator /app/k8s-cr-operator
USER appuser
EXPOSE 8081
CMD ["./k8s-cr-operator"]
