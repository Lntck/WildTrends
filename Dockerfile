FROM golang:1.25-alpine AS build

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /app/bin/wildtrends ./cmd/app
RUN CGO_ENABLED=0 GOOS=linux go build -o /app/bin/producer ./cmd/producer

FROM alpine:3.20
RUN adduser -D -g '' app
WORKDIR /app
COPY --from=build /app/bin/wildtrends /app/wildtrends
COPY --from=build /app/bin/producer /app/producer
USER app
EXPOSE 8080
ENTRYPOINT ["/app/wildtrends"]
