FROM golang:1.24-alpine AS build
WORKDIR /app
COPY . .
RUN CGO_ENABLED=0 go build -o /raftkv ./cmd/server

FROM alpine:3.20
COPY --from=build /raftkv /raftkv
CMD ["/raftkv"]
