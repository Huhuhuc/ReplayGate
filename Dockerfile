# syntax=docker/dockerfile:1
FROM golang:1.23-bookworm AS gobuild
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/replaygate ./cmd/replaygate

# Build the real GameNet replay verifier from the public repository at a
# pinned commit so the runtime image contains no unverified binary.
FROM debian:bookworm-slim AS replaybuild
RUN apt-get update \
 && apt-get install -y --no-install-recommends build-essential cmake ca-certificates curl \
 && rm -rf /var/lib/apt/lists/*
ARG GAMENET_COMMIT=02f95832c51cce8c4198693e505bbf2bfc6e13f1
RUN curl -fsSL --retry 3 -o /tmp/gamenet.tar.gz \
      "https://github.com/Huhuhuc/GameNet/archive/${GAMENET_COMMIT}.tar.gz" \
 && mkdir /gamenet \
 && tar -xzf /tmp/gamenet.tar.gz --strip-components=1 -C /gamenet
RUN cmake -S /gamenet -B /gamenet/build -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF \
 && cmake --build /gamenet/build --target replay -j 2

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates libstdc++6 \
 && rm -rf /var/lib/apt/lists/*
COPY --from=gobuild /out/replaygate /usr/local/bin/replaygate
COPY --from=replaybuild /gamenet/build/replay /usr/local/bin/replay
RUN mkdir -p /data/artifacts && chown -R 65534:65534 /data
USER 65534:65534
WORKDIR /app
ENV REPLAY_BIN=/usr/local/bin/replay
EXPOSE 8080 9091
ENTRYPOINT ["/usr/local/bin/replaygate"]
CMD ["all"]
