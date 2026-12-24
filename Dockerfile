# pgcurrent as a container image: one static binary, with the demo page
# built in, on a base image with no shell or package manager.
#
#   docker build -t pgcurrent .
#   docker run -e PGCURRENT_DB=... -e PGCURRENT_CONFIG=/etc/pgcurrent/pgcurrent.yaml \
#     -v ./pgcurrent.yaml:/etc/pgcurrent/pgcurrent.yaml:ro -p 8080:8080 pgcurrent

FROM golang:1.26-alpine AS build
WORKDIR /src
# Dependencies first, so that they are downloaded again only when they change.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /pgcurrent ./cmd/pgcurrent

# Includes CA certificates, for databases reached over TLS.
FROM gcr.io/distroless/static:nonroot
COPY --from=build /pgcurrent /pgcurrent
# All interfaces: a container's own loopback cannot be reached from outside.
ENV PGCURRENT_ADDR=:8080
EXPOSE 8080
USER nonroot
ENTRYPOINT ["/pgcurrent"]
