FROM node:22-alpine AS ui
WORKDIR /ui
COPY --from=frontend /package*.json ./
RUN npm ci --no-audit --no-fund
COPY --from=frontend /src ./src
COPY --from=frontend /index.html /tsconfig*.json /vite.config.ts ./
RUN npm run build

FROM golang:1.25-alpine AS backend
WORKDIR /src
COPY go.mod go.sum ./
ARG GOPROXY=https://proxy.golang.org,direct
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /datatrace .

FROM alpine:3.22
WORKDIR /app
COPY --from=backend /datatrace /app/datatrace
COPY --from=ui /ui/dist /app/web
RUN mkdir logs && chown 10001:10001 logs && ln -s /settings/config.yaml config.yaml
USER 10001:10001
ENTRYPOINT ["/app/datatrace"]
