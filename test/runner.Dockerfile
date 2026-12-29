FROM golang:1.26-bookworm AS unit
ENV GOTOOLCHAIN=local GOMAXPROCS=2 CGO_ENABLED=0
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY api api
COPY cmd cmd
COPY internal internal
RUN go build ./cmd/... ./internal/...
COPY integrations integrations
COPY config config
COPY charts charts
COPY hack hack
COPY test test
RUN go test -exec=/bin/true ./...

FROM unit AS charts
COPY --from=alpine/helm:3.19.0 /usr/bin/helm /usr/local/bin/helm
COPY Makefile .

FROM charts AS integration
RUN CGO_ENABLED=0 go build -o /fixtures/manager/manager ./cmd && \
    CGO_ENABLED=0 go build -o /fixtures/fake/fakebackend ./test/fakebackend && \
    cp test/e2e/testdata/manager.Dockerfile /fixtures/manager/Dockerfile && \
    cp test/e2e/testdata/fake.Dockerfile /fixtures/fake/Dockerfile && \
    touch /etc/tmo-isolated-runner

FROM integration AS argo
ADD https://raw.githubusercontent.com/argoproj/argo-cd/v3.4.3/manifests/core-install.yaml /fixtures/argocd-core.yaml
RUN echo '77814b42f755e2998e51dc592d9b2034726690b74717cda9ea45e09adb451f1d  /fixtures/argocd-core.yaml' | sha256sum -c -
