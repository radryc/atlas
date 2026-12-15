# syntax=docker/dockerfile:1
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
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
