FROM repo-hb.bluteam.ir/infra/golang:1.24 AS builder
WORKDIR /app
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o controller .

FROM repo-hb.bluteam.ir/infra/alpine:latest
COPY --from=builder /app/controller /controller
ENTRYPOINT ["/controller"]