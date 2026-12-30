# Trino Maintenance Operator: authentication

Use existing Secrets in the Helm release namespace. Set `gateway.url` to a trusted HTTPS base
URL when either client uses authentication. The two clients must use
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
```

For each authenticated coordinator request, the operator checks the current Gateway registrations
and uses the matching HTTPS `proxyTo`, including for OFF routes. No per-cluster chart settings are
needed. Restrict Gateway registration writes to administrators trusted with the shared credentials.

Choose one row per client. The examples below are fields under `gateway` or `coordinator`.

| Mode | Client fields | Required Secret keys |
|---|---|---|
| Anonymous | `credentialsSecret: {name: ""}` | None |
| Basic | `credentialsSecret: {name: auth}` | `username`, `password` |
| Custom Basic | `credentialsSecret: {name: auth, usernameKey: user, passwordKey: pass}` | `user`, `pass` |
| Gateway Basic, fixed username | `username: admin` and `credentialsSecret: {name: auth}` | `password` |
| Gateway Basic, fixed username and custom key | `username: admin` and `credentialsSecret: {name: auth, passwordKey: admin_password}` | `admin_password` |
| Gateway Bearer | `credentialsSecret: {name: auth}` | `token` |
| Gateway Bearer, custom token | `credentialsSecret: {name: auth, tokenKey: access_token}` | `access_token` |

With only a Secret name the manager detects the standard keys, rejects mixed credentials and ignores
unrelated keys. Explicit settings select one scheme: kubelet projects just the required keys into
`/etc/credentials/gateway` or `/etc/credentials/coordinator` using `secret.items`. Overriding
only one Basic key leaves the other at its default. All mounts are read-only.

- Key overrides require a Secret name. Use distinct Basic keys, each 1-253 ASCII letters,
  digits, dots, underscores or hyphens. `.` and names starting with `..` are invalid.
- Only Gateway accepts a static `username`. It is visible in the manager arguments and requires
  a password Secret. Do not combine it with `usernameKey` or `tokenKey`. Omit it to read the
  username from the Secret. Static names must be nonempty strings without colons, control
  characters or surrounding whitespace.
- The coordinator always requires both Basic values in the same Secret when authenticated.
- `tokenKey` is Gateway-only and excludes all Basic settings. Never put passwords or tokens
  in values, flags or environment variables.
- Missing required keys prevent startup. Empty or malformed credentials never enable anonymous
  access. Update Secret values together; the manager reads one mounted generation per request.
  Allow time for kubelet propagation. Changing key mappings or `gateway.username` changes the Pod
  template; rotating the Secret values does not require a restart.
