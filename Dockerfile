FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/crow ./cmd/crow

FROM alpine:3
# Jobs run through /bin/sh, so keep a real userland here; tzdata makes CRON_TZ work.
RUN apk add --no-cache tzdata ca-certificates \
 && adduser -D -u 10001 crow \
 && mkdir /data && chown crow /data
COPY --from=build /out/crow /usr/local/bin/crow
USER crow
ENV ENV_MODE=production HOST=0.0.0.0 PORT=8080 DATA_DIR=/data
VOLUME /data
EXPOSE 8080
ENTRYPOINT ["crow"]
