"""The domains package ecosystems install from, to add to a `NetworkConfig` allowlist, as in
`allow=["api.example.com", *PYTHON_NETWORK_ALLOW, *CARGO_NETWORK_ALLOW]`. Imports nothing from
the rest of the SDK.
"""

PYTHON_NETWORK_ALLOW = ["pypi.org", "files.pythonhosted.org"]
"""pip and uv's package index and file host."""

ALPINE_NETWORK_ALLOW = ["dl-cdn.alpinelinux.org"]
"""apk's default mirror, which the workspace image uses."""

NPM_NETWORK_ALLOW = ["registry.npmjs.org"]
"""The npm registry."""

CARGO_NETWORK_ALLOW = ["index.crates.io", "static.crates.io"]
"""crates.io's sparse index and crate downloads."""

GO_NETWORK_ALLOW = ["proxy.golang.org", "sum.golang.org"]
"""The Go module proxy and checksum database."""
