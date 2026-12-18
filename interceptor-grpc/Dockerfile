# Build from the repository root so the shared api/ module is available:
#   docker build -f interceptor-grpc/Dockerfile -t interceptor-grpc:latest .
FROM golang:1.23.1-alpine

RUN apk add --no-cache build-base

WORKDIR /src
COPY api/ ./api/
COPY interceptor-grpc/go.mod interceptor-grpc/go.sum ./interceptor-grpc/
WORKDIR /src/interceptor-grpc
RUN go mod download

COPY interceptor-grpc/ .
RUN go build -o /app/main .

WORKDIR /app
RUN adduser -S -D -H -h /app appuser
USER appuser
EXPOSE 3000
CMD ["./main"]
