# Monitoring: Prometheus and Grafana

Local operations monitoring ([ODP-55](https://github.com/FilipeOliveira94/open-data-platform/issues/55), [ADR-0009](../decisions/0009-observability.md)). It is not for business BI. Today Prometheus holds its own and Grafana's metrics; pipeline metrics and dashboards come with ODP-56, alerts with ODP-59.

## Start and stop

```bash
make monitoring-up     # creates the password on the first run, then starts both
make monitoring-stop   # stops both, keeps their data
```

The services are the Compose profile `monitoring`, which no other target starts. They need no other service of the stack.

## Access

| Service | Address | Login |
| --- | --- | --- |
| Grafana | http://localhost:3000 (`GRAFANA_PORT`) | user `admin`, password in `~/.config/odp/grafana/admin.password` |
| Prometheus | http://localhost:9090 (`PROMETHEUS_PORT`) | none |

Both ports listen on `127.0.0.1` only, so another device on the network cannot reach them. Any user or program on this PC can, and Prometheus asks for no password. Containers of the same Compose project reach them as `grafana:3000` and `prometheus:9090`.

Read the password in your own terminal, from the file above. It is not in `.env`, in the repository or in any log.

## Secrets

`make monitoring-auth` writes two files in `ODP_GRAFANA_SECRETS_DIR` (default `~/.config/odp/grafana`, mode 600), and keeps files that exist:

| File | What it is |
| --- | --- |
| `admin.password` | Password of the `admin` user |
| `secret.key` | Key Grafana uses to encrypt the secrets of data sources in its database |

`grafana-auth-init` copies them into a volume that only Grafana reads, and stops the profile when one is missing or blank.

- **Change the password:** write the new one in `admin.password` and run `make monitoring-up`. It applies the file at every start, so a password changed in Grafana's own pages is replaced by the file's.
- **Do not replace `secret.key`** once a data source holds a password: Grafana can no longer decrypt it.

## What it keeps and sends

- Prometheus keeps 15 days of samples, up to 1 GB, in the volume `odp_prometheus_data`. Grafana keeps its database in `odp_grafana_data`.
- Grafana's data source is provisioned from [`docker/grafana/provisioning`](../../docker/grafana/provisioning/datasources/prometheus.yml) and cannot be edited in the pages.
- Grafana's usage reports, update checks, news feed, Gravatar, external snapshots and plugin downloads are off.
