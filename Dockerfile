# syntax=docker/dockerfile:1
FROM golang:1.26 AS build
WORKDIR /src/atlas
COPY go.mod go.sum ./
COPY . .
# atlas/go.mod replaces github.com/radryc/monofs with ../monofs, and monofs
# itself replaces kvs/cfg/sse/sqlagregator with sibling modules. BuildKit named
# contexts keep the same workspace layout as local development.
COPY --from=monofs . /src/monofs
COPY --from=kvs . /src/kvs
COPY --from=cfg . /src/cfg
COPY --from=sse . /src/sse
COPY --from=sqlagregator . /src/sqlagregator
RUN go mod download
ARG TARGET=atlasd
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/atlas ./cmd/${TARGET}

FROM gcr.io/distroless/static-debian12:nonroot AS atlasd
COPY --from=build /out/atlas /usr/local/bin/atlasd
USER nonroot:nonroot
EXPOSE 8088 8089
ENTRYPOINT ["/usr/local/bin/atlasd"]

FROM gcr.io/distroless/static-debian12:nonroot AS atlas-agent
COPY --from=build /out/atlas /usr/local/bin/atlas-agent
USER nonroot:nonroot
EXPOSE 8091
ENTRYPOINT ["/usr/local/bin/atlas-agent"]

FROM gcr.io/distroless/static-debian12:nonroot AS atlas-gateway
COPY --from=build /out/atlas /usr/local/bin/atlas-gateway
USER nonroot:nonroot
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/atlas-gateway"]
