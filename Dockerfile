# ---- build stage ----
FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/server ./cmd/server
RUN mkdir /data

# ---- runtime stage: tiny, non-root ----
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/server /server
# Writable Raft data directory for the non-root user (used when PEERS is set).
COPY --from=build --chown=nonroot:nonroot /data /data
EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/server"]
