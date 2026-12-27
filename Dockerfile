FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.* ./
RUN go mod download
COPY *.go *.sql ./
RUN --mount=type=cache,target=/root/.cache/go-build CGO_ENABLED=0 go build -o /blinkut .
FROM alpine:3.22
COPY --from=build /blinkut /blinkut
USER 10001
ENTRYPOINT ["/blinkut"]
