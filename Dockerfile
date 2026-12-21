FROM golang:1.27-alpine AS build

WORKDIR /src
COPY go.mod ./
COPY *.go ./

ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /kv .

FROM scratch

COPY --from=build /kv /kv
USER 65532:65532
EXPOSE 8080

ENTRYPOINT ["/kv"]
