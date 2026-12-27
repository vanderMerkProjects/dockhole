# dockhole

dockhole creates Pi-hole local DNS records from Docker container labels.
It works the way Traefik does: a container says which names it wants, and
dockhole creates the records in Pi-hole by itself. When the container is
removed, the record goes away again.

```yaml
services:
  app:
    image: example/app
    labels:
      - dockhole.enable=true
      - dockhole.name=app.example.com
```

With `HOST_RECORD=docker-host-1.example.com`, this creates the CNAME record
`app.example.com → docker-host-1.example.com` in Pi-hole.

- Runs one container per Docker host and follows that host's Docker events
  through the Docker socket, mounted read-only.
- Every name points at the host it runs on (`HOST_RECORD`), unless a label
  sets another target.
- Services opt in. Nothing happens to a container without the opt-in label.
- Talks to Pi-hole v6 through its REST API. It writes only the entries it
  created, one at a time, and never rewrites records it doesn't own.
- Small static binary with no dependencies outside the Go standard library,
  in a `scratch` image.

## Quick start

```yaml
services:
  dockhole:
    image: ghcr.io/vandermerkprojects/dockhole:latest
    restart: always
    environment:
      TZ: UTC
      PIHOLE_URL: https://pihole.example.com
      PIHOLE_PASSWORD: your-app-password
      HOST_RECORD: docker-host-1.example.com
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock:ro
      - dockhole-data:/data

volumes:
  dockhole-data:
```

1. Create an app password in Pi-hole: **Settings → Web interface / API →
   Configure app password**. Use it as `PIHOLE_PASSWORD`. dockhole does not
   need your login password, and app passwords also work with two-factor
   authentication on.
2. Make sure `HOST_RECORD` resolves in Pi-hole, normally as a local A record
   for the Docker host (**Local DNS → DNS Records**). A CNAME pointing at a
   name Pi-hole can't answer for doesn't resolve.
3. Start dockhole once with `DRY_RUN=true` and read the log: every entry it
   would write or remove shows as a `dry run: would add` or
   `dry run: would delete` line. Nothing in a dry-run log says a record was
   created or deleted. Dry run keeps track of what it would have done while it
   runs, so removing a container later logs the matching `would delete`.

[`docker-compose.yml`](docker-compose.yml) has every setting as a
`${VARIABLE}`, ready to use as a Portainer stack with stack environment
variables.

## Labels

| Label | Example | Meaning |
|---|---|---|
| `dockhole.enable` | `true` | Opts the service in. With `ENABLE_BY_DEFAULT=true` every container is in, and `dockhole.enable=false` opts one out. |
| `dockhole.name` | `app.example.com,www.example.com` | The names to create, comma-separated. |
| `dockhole.target` | `docker-host-2.example.com` | Optional. Uses this target instead of `HOST_RECORD` for this service. For A records, one or more IP addresses: `192.0.2.20,2001:db8::20`. |
| `dockhole.type` | `cname` or `a` | Optional. Overrides `RECORD_TYPE` for this service. |

The `dockhole` prefix can be changed with `LABEL_PREFIX`. With
`LABEL_PREFIX=dns.example`, the labels become `dns.example.enable`,
`dns.example.name` and so on.

Names are lowercased and a trailing dot is dropped. Wildcards and invalid
names are skipped with a warning in the log.

## Configuration

Every setting is an environment variable.

| Variable | Values | Default | What it decides |
|---|---|---|---|
| `PIHOLE_URL` | URL | required | The Pi-hole to write to, e.g. `https://pihole.example.com`. A trailing `/admin` or `/api` is ignored. |
| `PIHOLE_PASSWORD` | text | required | Pi-hole app password. |
| `PIHOLE_PASSWORD_FILE` | path | | Read the password from this file instead (Docker secrets). |
| `HOST_RECORD` | host name | required for `cname` | Default CNAME target: the local record of the host this copy runs on. |
| `RECORD_TYPE` | `cname`, `a` | `cname` | CNAME records to `HOST_RECORD`, or A/AAAA records to `HOST_IP`. |
| `HOST_IP` | IP addresses | | Default addresses for A records, comma-separated; IPv4 and IPv6 both work. Required with `RECORD_TYPE=a`. |
| `NAME_SOURCE` | `label`, `traefik`, `both` | `label` | Where names come from. See [Traefik](#traefik). |
| `LABEL_PREFIX` | text | `dockhole` | Prefix of the labels above. |
| `ENABLE_BY_DEFAULT` | `true`, `false` | `false` | Whether containers without `dockhole.enable` are included. |
| `TRAEFIK_DOMAINS` | domains | | Keep only Traefik names in these domains, comma-separated. Empty keeps all of them. |
| `CLEANUP` | `never`, `on_remove`, `on_stop` | `on_remove` | When a record is deleted again. See [Ownership and cleanup](#ownership-and-cleanup). |
| `CLEANUP_DELAY` | seconds, `0` = at once | `30` | How long a record whose container went away is kept, so a recreated container takes it over without the name disappearing. |
| `ADOPT_EXISTING` | `true`, `false` | `false` | Whether an identical record that already exists is taken over, so cleanup may delete it later. |
| `ON_CONFLICT` | `skip`, `overwrite` | `skip` | What happens when a name already exists with another target. Both are logged. |
| `RECONCILE_ON_START` | `true`, `false` | `true` | Check all containers at start, then follow events. With `false`, only containers with new events are handled. |
| `RECONCILE_INTERVAL` | seconds, `0` = off | `0` | Repeat the full check on a timer. |
| `RETRY_INTERVAL` | seconds | `30` | How often to retry while Pi-hole or Docker can't be reached. |
| `DRY_RUN` | `true`, `false` | `false` | Log what would change without writing to Pi-hole or the state file. |
| `PIHOLE_INSECURE_TLS` | `true`, `false` | `false` | Accept a self-signed Pi-hole certificate. |
| `PIHOLE_TIMEOUT` | seconds | `15` | Timeout of one Pi-hole request. |
| `STATE_FILE` | path | `/data/state.json` | Where dockhole remembers which records it owns. Keep it on a volume. |
| `DOCKER_HOST` | `unix://…`, `tcp://…` | `unix:///var/run/docker.sock` | Docker API endpoint. See [Docker socket](#docker-socket). |
| `LOG_LEVEL` | `debug`, `info`, `warn`, `error` | `info` | Log detail. |
| `TZ` | time zone | `UTC` | Time zone of the log timestamps. |

dockhole checks the whole configuration at start and reports every problem at
once.

## Record types

**CNAME (default).** Each name becomes `name → HOST_RECORD`. Moving a host to
a new address then means changing one A record in Pi-hole, not every
service's record.

**A.** With `RECORD_TYPE=a`, each name gets one `dns.hosts` entry per address
in `HOST_IP`, for example both an IPv4 and an IPv6 address. Use this when the
host has no local DNS record of its own.

Either mode can be overridden for one service with `dockhole.type` and
`dockhole.target`.

## Traefik

dockhole doesn't need Traefik. If you use it anyway, dockhole can read names
from the `Host()` matchers in the container's
`traefik.http.routers.<router>.rule` labels:

| `NAME_SOURCE` | Names come from |
|---|---|
| `label` (default) | `dockhole.name` only |
| `traefik` | Traefik `Host()` rules only |
| `both` | `dockhole.name` if the container has it, otherwise its Traefik rules |

The opt-in label is required in every mode (unless `ENABLE_BY_DEFAULT=true`).
Only `Host()` is read; `HostRegexp()`, `HostSNI()` and wildcard hosts are
ignored.

A router often answers for a public name too:

```text
Host(`app.example.com`) || Host(`app.internal.example.com`)
```

A local record for `app.example.com` would override public DNS for everyone
using this Pi-hole. Set `TRAEFIK_DOMAINS=internal.example.com` to take only
the internal names from Traefik rules.

## Ownership and cleanup

Pi-hole v6 stores local records as plain strings (`IP name` and
`alias,target`) with no comment field, so the records can't say who created
them. dockhole keeps a state file (`STATE_FILE`) of the records it created
or adopted. **Cleanup only ever deletes records in that file.** Keep the file
on a volume; a dockhole that loses it no longer knows which records are its
own and leaves them all alone.

| `CLEANUP` | A record is deleted when |
|---|---|
| `on_remove` (default) | the container is removed. Stopped containers keep their records. |
| `on_stop` | the container stops. It is created again when the container starts. |
| `never` | never. dockhole still creates records, and updates the ones it owns. |

A record is not deleted the moment its container goes away. It waits
`CLEANUP_DELAY` (30 seconds by default), and a container that asks for the
name meanwhile takes it over. Redeploys, watchtower updates and
`docker compose up` recreate a container by removing the old one and
starting a new one; the new one keeps the record, and Pi-hole never sees the
name disappear. The log shows `deleting it unless a container claims the name
first` when the old container goes, then `kept record` when the new one
claims the name. Without a container claiming it, the record is deleted when
the delay is over. With `CLEANUP_DELAY=0`, the record is deleted at the end of
the same sync, still after any new container in that sync claimed it.

Records whose containers disappeared while dockhole wasn't running are
released by the full check at start (`RECONCILE_ON_START=true`) and deleted
`CLEANUP_DELAY` later. Switching from `never` to another policy releases those
records at the next full check.

When several containers on one host ask for the same name with the same
target, the record stays until the last of them goes away. If they ask for
different targets, the first one keeps the name and the other is logged and
skipped. When the first one goes away, the other one takes the name over in
the same sync, as happens when a redeploy changes `dockhole.target`.

### Existing records

When a name already exists in Pi-hole:

- **Same target.** Left alone and not owned, unless `ADOPT_EXISTING=true`.
  dockhole then takes the record over, and cleanup deletes it later like a
  record dockhole created.
- **Different target, `ON_CONFLICT=skip` (default).** Left alone, with a
  warning in the log.
- **Different target, `ON_CONFLICT=overwrite`.** The existing entries are
  replaced, with a warning in the log. dockhole remembers what it replaced
  and puts it back when its own record is deleted. A hosts line that also
  serves other names is written back without this name.

If someone deletes a record dockhole owns in the Pi-hole web interface,
dockhole creates it again at the next event for that container, or at the
next full check (`RECONCILE_INTERVAL`).

### Several dockhole instances on one Pi-hole

Run one dockhole per Docker host, all writing to the same Pi-hole, and give
each its own `HOST_RECORD` and its own state file. Each instance tracks only
its own state; it can't see what the others own.

**Use `ON_CONFLICT=skip` (the default) in this setup.** With `overwrite`, two
instances whose containers claim the same name would replace each other's
record on every check, and each would also restore the other's record as the
"original" when its own is removed. With `skip`, the first instance to
create a name keeps it and the others log a conflict.

For the same reason, don't combine `ADOPT_EXISTING=true` with several
instances that may claim the same names. Two instances would both adopt the
record, and the first one to clean up would delete it while the other still
uses it.

If Pi-hole itself is replicated (for example with a sync tool that copies
local DNS records to other Pi-holes), point every dockhole at the primary
Pi-hole and let the sync tool copy the records on.

## Docker socket

dockhole only reads from Docker: it lists and inspects containers and
follows events. Mounting the socket with `:ro` doesn't limit the Docker API,
though. To restrict it, put a Docker socket proxy in front and allow only
the container and event endpoints, then point `DOCKER_HOST` at it:

```yaml
environment:
  DOCKER_HOST: tcp://socket-proxy:2375
```

The image runs as root by default, because the Docker socket is normally
owned by `root:docker`. To run as another user, set `user:` and add the
socket's group with `group_add:`, and make sure `/data` is writable for that
user.

## Health

The image has a `HEALTHCHECK` (`dockhole healthcheck`). The container turns
unhealthy when the last sync failed and is waiting for a retry, usually
because Pi-hole can't be reached or rejects the password.

## How it works

dockhole subscribes to container `start`, `die` and `destroy` events, then
(with `RECONCILE_ON_START`) checks every container once. For each container
it compares three things: the records the labels ask for, the records it
owns, and what Pi-hole holds. Then it fixes the difference with single-item
`PUT`/`DELETE` calls on `/api/config/dns/hosts` and
`/api/config/dns/cnameRecords`. A sync is idempotent, so repeated or replayed
events are harmless. After a dropped event stream, dockhole reconnects and
asks Docker to replay events from where it left off.

dockhole waits until no event has arrived for a second (at most ten seconds
while events keep coming) and handles them together, so starting a stack of
ten containers costs one read of Pi-hole's records. Pi-hole reloads its
DNS resolver after each change, so expect a short reload per created or
deleted entry.

## Building

```sh
go test ./...
docker build -t dockhole .
```

The image builds for `linux/amd64`, `linux/arm64` and `linux/arm/v7`.

## License

[MIT](LICENSE)
