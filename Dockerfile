# syntax=docker/dockerfile:1

# Build a static binary.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/flashcart ./cmd/server

# Run it on a minimal, non-root base image.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/flashcart /flashcart
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/flashcart"]
