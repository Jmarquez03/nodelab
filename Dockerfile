# Image for built-in workloads: docker build -t ghcr.io/jmarquez03/nodelab:latest .
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY . .
# The UI is not needed inside nodes; a stub satisfies the embed.
RUN mkdir -p web/dist && touch web/dist/index.html && CGO_ENABLED=0 go build -o /nodelab .

FROM alpine:3
LABEL org.opencontainers.image.source=https://github.com/Jmarquez03/nodelab
COPY --from=build /nodelab /usr/local/bin/nodelab
ENTRYPOINT ["nodelab"]
