# Trino Maintenance Operator: authentication

Use existing Secrets in the Helm release namespace. Set `gateway.url` and, for an authenticated
coordinator, `coordinator.allowedURLs` to trusted HTTPS base URLs. The two clients must use
different Secrets. No Secret API permissions, Secret copies or changes to TrinoCluster are needed.

```yaml
gateway:
  url: https://gateway.example.com
  credentialsSecret:
    name: trino-gateway-auth
    usernameKey: admin_username
    passwordKey: admin_password
coordinator:
  credentialsSecret:
    name: trino-maintenance-auth
  allowedURLs:
    - https://trino-general.example.com
    - https://trino-etl.example.com
```

Choose one row per client. The examples below are fields under `gateway` or `coordinator`;
omit `allowedURLs` when coordinator authentication is disabled.

| Mode | Client fields | Required Secret keys |
|---|---|---|
| Anonymous | `credentialsSecret: {name: ""}` | None |
| Basic | `credentialsSecret: {name: auth}` | `username`, `password` |
| Custom Basic | `credentialsSecret: {name: auth, usernameKey: user, passwordKey: pass}` | `user`, `pass` |
| Gateway Bearer | `credentialsSecret: {name: auth}` | `token` |
| Gateway Bearer, custom token | `credentialsSecret: {name: auth, tokenKey: access_token}` | `access_token` |

With only a Secret name the manager detects the standard keys, rejects mixed credentials and ignores
unrelated keys. Explicit settings select one scheme: kubelet projects just the required keys into
`/etc/credentials/gateway` or `/etc/credentials/coordinator` using `secret.items`. Overriding
only one Basic key leaves the other at its default. All mounts are read-only.

- Key overrides require a Secret name. Use distinct Basic keys, each 1-253 ASCII letters,
  digits, dots, underscores or hyphens. `.` and names starting with `..` are invalid.
- Basic requires both values in the same Secret. A password-only Secret is not sufficient.
- `tokenKey` is Gateway-only and excludes all Basic settings. Never put credential values
  in values, flags or environment variables.
- Missing required keys prevent startup. Empty or malformed credentials never enable anonymous
  access. Update Secret values together; the manager reads one mounted generation per request.
  Allow time for kubelet propagation. Changing key mappings changes the Pod
  template; rotating the Secret values does not require a restart.
