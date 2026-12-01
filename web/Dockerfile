# syntax=docker/dockerfile:1
# Build context: web/ (the repo-root .dockerignore excludes web/).
#   docker build -f web/Dockerfile web
# Multi-arch (amd64 + arm64): the bundle is built once on the build platform; only nginx is per-arch.
#
# Auth0 settings are public client values, baked into the bundle at build time (Vite env). Without
# them the page says Auth0 is not configured; the API works either way.
FROM --platform=$BUILDPLATFORM node:22-alpine AS build
WORKDIR /src
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY . .
ARG VITE_AUTH0_DOMAIN="" VITE_AUTH0_CLIENT_ID="" VITE_AUTH0_AUDIENCE="" VITE_AUTH0_CONNECTION=""
ENV VITE_AUTH0_DOMAIN=$VITE_AUTH0_DOMAIN VITE_AUTH0_CLIENT_ID=$VITE_AUTH0_CLIENT_ID \
    VITE_AUTH0_AUDIENCE=$VITE_AUTH0_AUDIENCE VITE_AUTH0_CONNECTION=$VITE_AUTH0_CONNECTION
RUN npx tsc -p tsconfig.app.json --noEmit && npx vite build

# Unprivileged nginx (uid 101, listens on 8080). It serves the static app only: /api is routed to
# the API by the ingress, on the same origin, so the API needs no CORS.
FROM nginxinc/nginx-unprivileged:1.29-alpine
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /src/dist /usr/share/nginx/html
EXPOSE 8080
