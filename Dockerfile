# Builds the examples/emailer demo.
#   docker build -t go-jobqueue-emailer .
#   docker run --rm -p 8080:8080 go-jobqueue-emailer
#   docker run --rm -p 8080:8080 -e REDIS_URL=redis://host.docker.internal:6379/0 go-jobqueue-emailer
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /emailer ./examples/emailer

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /emailer /emailer
EXPOSE 8080
ENTRYPOINT ["/emailer", "-addr", ":8080"]
