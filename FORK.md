# Embedding Cloudflare Tunnel

This fork adds an in-process Cloudflare Tunnel to a Go program. `Tunnel.Listen` returns a `net.Listener` that accepts connections from the Cloudflare edge. Serve your HTTP handler on it with `http.Serve`. The listener uses an in-memory origin and needs no local TCP port, Unix socket file, or `cloudflared` subprocess.

## Use from another Go module

The published branch is `embed` and its module path is `github.com/jpillora/cloudflared`. Use Go 1.27.4 or later. Copy the fork's `replace` directives into your own `go.mod` before adding the dependency. Go ignores replacements declared by a dependency. Use the directives from the revision you select, especially when changing revisions.

```sh
go mod edit \
  -replace=github.com/urfave/cli/v2=github.com/ipostelnik/cli/v2@v2.3.1-0.20210324024421-b6ea8234fe3d \
  -replace=github.com/prometheus/golang_client=github.com/prometheus/golang_client@v1.12.1 \
  -replace=gopkg.in/yaml.v3=gopkg.in/yaml.v3@v3.0.1 \
  -replace=github.com/quic-go/quic-go=github.com/cloudflare/quic-go@v0.0.0-20261201204347-3d60640f24e2
go get github.com/jpillora/cloudflared@embed
```

The `go get` command records the version it resolves. For local development, point your module at a checkout of the generated `embed` branch.

```sh
go mod edit -replace=github.com/jpillora/cloudflared=../cloudflared
```

```go
import (
    "context"
    "net/http"

    "github.com/jpillora/cloudflared/cmd/cloudflared/tunnel"
    "github.com/jpillora/cloudflared/connection"
    "github.com/rs/zerolog"
)

func serveTunnel(ctx context.Context, log *zerolog.Logger, handler http.Handler) error {
    listener, err := tunnel.New(tunnel.Config{
        Logger: log,
        Sink: connection.EventSinkFunc(func(event connection.Event) {
            if event.EventType == connection.SetURL {
                log.Info().Str("hostname", event.URL).Msg("Quick Tunnel allocated")
            }
        }),
    }).Listen(ctx)
    if err != nil {
        return err
    }
    defer func() { _ = listener.Close() }()
    return http.Serve(listener, tunnel.ClientIPMiddleware(handler))
}
```

- With an empty `Config.Token`, the connector provisions a public Quick Tunnel. The `SetURL` event carries the bare hostname, and `Connected` signals an edge registration. The hostname changes every run.
- Set `Config.Token` to run a named tunnel. Set `LocalOrigin: true` to keep routing to your in-memory handler when the dashboard pushes ingress configuration. `Tunnel.GetMetadata` reports the named tunnel's dashboard routes when available, including under the local-origin override.
- Cancel the context or close the listener to stop the connector. Create a new `Tunnel` for each run. `Listen` returns before edge startup finishes. Startup failures close the listener and are logged through `Config.Logger`.
- `MetricsAddr` enables a TCP metrics and diagnostics listener. The first embedded run replaces the process-wide Prometheus default registerer and gatherer with a shared registry that tolerates duplicate cloudflared registrations. Use an explicit Prometheus registry for host metrics.
- `ClientIPMiddleware` uses the edge's `Cf-Connecting-Ip` header to populate `RemoteAddr`.

Run the [fileserver example](embed/examples/fileserver/main.go) against a directory you intend to expose at a public URL.

```sh
go run ./embed/examples/fileserver /path/to/directory
```

## Sync with upstream

`origin` is the GitHub fork and `upstream` is `https://github.com/cloudflare/cloudflared.git`. `master` mirrors Cloudflare. Maintain the embedding changes on `embed-patches`, which uses Cloudflare imports and builds independently. Work on that branch for all source changes, including changes to the example.

Rebase the patch branch and resolve changes in upstream code there.

```sh
git fetch origin
git fetch upstream
git switch embed-patches
git rebase upstream/master
make test lint
```

Generate the public branch from the tested patch tip. The rewrite changes the module path, matching imports, and build references in one commit. The detached checkout leaves the current public branch available until the generated tree passes validation.

```sh
git switch --detach embed-patches
bash scripts/rename-fork.sh
make test
bash scripts/check-embed-consumer.sh
git add -u
git commit -m "Generate the jpillora module namespace"
git switch -C embed
```

Lint the patch branch, where whole-file lint applies to files changed by hand. The generated namespace rewrites imports across upstream packages. The consumer check builds the fileserver from a temporary Go module with the generated fork as a dependency. If upstream changes Go or its module replacements, update the consumer instructions above. Keep any published revisions that consumers pin reachable through a release tag or a branch before replacing published history.

The shared `StartServer` path keeps CLI lifecycle outside the embedded connector, including OS signals, Sentry, systemd notification, PID files, and autoupdate. The embedded and CLI paths share Quick Tunnel provisioning, including response bounds and validation. They use the upstream transport defaults, which currently start on QUIC and can fall back to HTTP/2.
