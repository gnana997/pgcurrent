# The release image: the binary GoReleaser built for the platform, on a base
# image with no shell or package manager. To build an image from source,
# use the Dockerfile instead.

# Includes CA certificates, for databases reached over TLS.
FROM gcr.io/distroless/static:nonroot
ARG TARGETPLATFORM
COPY $TARGETPLATFORM/pgcurrent /pgcurrent
# All interfaces: a container's own loopback cannot be reached from outside.
ENV PGCURRENT_ADDR=:8080
EXPOSE 8080
USER nonroot
ENTRYPOINT ["/pgcurrent"]
