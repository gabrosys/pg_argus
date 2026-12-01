# CNPG Integration

pg_argus in a CloudNativePG (CNPG) cluster, loaded from its OCI extension image ([design section 11.2](../../docs/design.md#112-extension-image)). The kind tests of `crates/pg_argus/tests/cnpg*.rs` deploy this `Cluster` from [`cluster.yaml.tmpl`](cluster.yaml.tmpl).

On CloudNativePG, the extension image goes in `spec.postgresql.extensions`, and the role is a managed role. CloudNativePG revokes CONNECT from PUBLIC on `app`, `postgres` and `template1`, so the role needs `GRANT CONNECT ON DATABASE app, postgres, template1 TO argus_monitor`.

## Cluster

```yaml
apiVersion: postgresql.cnpg.io/v1
kind: Cluster
metadata:
  name: pg
spec:
  instances: 3
  imageName: ghcr.io/cloudnative-pg/postgresql:18.7-minimal-trixie
  storage:
    size: 1Gi
  bootstrap:
    initdb:
      database: app
  env:
    - name: POD_UID
      valueFrom:
        fieldRef:
          fieldPath: metadata.uid
    - name: NODE_NAME
      valueFrom:
        fieldRef:
          fieldPath: spec.nodeName
  managed:
    roles:
      - name: argus_monitor
        ensure: present
        login: false
        inRoles: [pg_monitor]
  postgresql:
    shared_preload_libraries: [pg_argus]
    extensions:
      - name: pg-argus
        image:
          reference: <registry>/pg_argus:1.0.0-pg18
    parameters:
      pg_argus.default_database: app
      pg_argus.metric_prefix: cnpg  # names of CNPG Monitoring
      pg_argus.role: argus_monitor
      pg_argus.metrics_files: /projected/argus/default.yaml,/projected/*.metrics.yaml
      pg_argus.otlp_endpoint: https://collector.observability.svc:4318
      pg_argus.otlp_headers_file: /projected/argus/headers
  projectedVolumeTemplate:
    sources:
      - configMap:
          name: cnpg-default-monitoring
          items: [{key: queries, path: argus/default.yaml}]
      - configMap:
          name: custom-queries  # every key ends in .metrics.yaml
      - secret:
          name: otlp-auth
          items: [{key: headers, path: argus/headers}]
```

- The extension image uses CNPG's default paths for image-volume extensions, `/share` for `extension_control_path` and `/lib` for `dynamic_library_path`, so the `Cluster` needs no path settings. In the prototype CNPG set `dynamic_library_path` to `$libdir:/extensions/<name>/lib`, and `shared_preload_libraries` loaded the library from there. The image is built from the operand image's PostgreSQL headers: `postgresql-server-dev-18` from PGDG for the CNPG images, pinned to the image's package version.
- The `pg_argus` settings go in `spec.postgresql.parameters`, which accepts names with one dot.
- `pg_argus.default_database` repeats `initdb.database`. CNPG could set it from the `Cluster` in a later CNPG release.
- The query files come from ConfigMaps mounted through `projectedVolumeTemplate` under `/projected`. The kubelet updates the mounted files about a minute after a ConfigMap change (55 and 65 s in the prototype) by swapping the `..data` link, and the launcher notices the new inode and modification time at its next planning round. A ConfigMap mounted without `items` projects all its keys, so a key added later appears in the running pods. Changing `projectedVolumeTemplate` itself, for example to add a ConfigMap or an item, makes CNPG roll the instances. `cnpg-default-monitoring` is the ConfigMap CNPG copies into the cluster's namespace.
- CNPG sets `max_worker_processes = 32` by default, so no change is needed.
- An `initdb` bootstrap makes CNPG revoke CONNECT from PUBLIC on `postgres` and `template1` (`initdb.go:461-482` at 1a61c1ac; `bootstrap.initdb.allowPublicConnectToPostgres` keeps `postgres` open) and on the application database (`metrics_exporter_role.go:68-86`), leaving it to the database owner and CNPG's exporter role, so an administrator runs `GRANT CONNECT ON DATABASE app, postgres, template1 TO argus_monitor` once (see [Running next to CNPG Monitoring](#running-next-to-cnpg-monitoring)); without it the queries that target those databases plan nothing there. CNPG creates the managed role after PostgreSQL starts, so the launcher's first rounds find no role and plan nothing until it exists ([design section 3.2](../../docs/design.md#32-launcher), step 4).

## Running next to CNPG Monitoring

CNPG's instance manager keeps its own metrics endpoint. It runs its queries when the endpoint is scraped and caches the results for `metricsQueriesTTL` (30 s by default), so once nothing scrapes it, its queries stop and only pg_argus runs them.

| CNPG `spec.monitoring` | pg_argus |
|---|---|
| `customQueriesConfigMap`, `customQueriesSecret` | The same ConfigMaps or Secrets, mounted through `projectedVolumeTemplate` and listed in `pg_argus.metrics_files` |
| Default queries, unless `disableDefaultQueries` is set | The `cnpg-default-monitoring` ConfigMap, mounted and listed the same way |
| `metricsQueriesTTL` | `pg_argus.default_interval` and `pg_argus.query_intervals` |
| `cnpg.io/reload` label on the ConfigMap or Secret | Not needed: the kubelet updates the mounted file (see the notes above) |
| `tls`, `enablePodMonitor` and the relabelings | Not applicable: pg_argus pushes over OTLP and serves no endpoint |
| `cnpg_metrics_exporter` role | `pg_argus.role`, which needs the CONNECT grant above |

With `pg_argus.metric_prefix = 'cnpg'` both exporters produce the same names, and a backend that receives both stores every series twice under different resource attributes or job labels. Keep the default prefix while both are in use, or stop scraping CNPG's endpoint. The metrics derived from the CNPG `Cluster` object (`cnpg_collector_replica_mode`, `fencing_on`, `nodes_used`, `sync_replicas{value=min,max,expected}`, `manual_switchover_required`, `replicas_diverged`, `pg_wal{value=volume_size,volume_max}`, the deprecated backup timestamps) come only from CNPG: an extension cannot read the Kubernetes API. The exporter-process metrics of CNPG's endpoint (`go_*`, `cache_hits`, `cache_miss`, `last_update_timestamp`, `cnpg_errors_total{errorUserQueries}` and the metrics of CNPG-I plugins) describe its Go process, its scrape cache and its plugins; pg_argus has none of them. Collectors appear in the `backends` query as sessions of `pg_argus.role` with application name `pg_argus.application_name`; the launcher, which reports no state, does not. The limits of [design section 4.3](../../docs/design.md#43-limits) can cap a query that CNPG exports in full.

`pg_argus.server_logs` stays off on CNPG. CNPG blocks `logging_collector`, `log_destination`, `log_directory` and `log_filename` in the `Cluster` spec, sets `log_destination = csvlog`, and reads the log through FIFOs in its instance manager. `OTEL_EXPORTER_OTLP_*` endpoint variables in the `Cluster`'s `env` and `envFrom` turn on CNPG's own log export, from the release that contains pull request 11783, and pg_argus ignores them there ([design section 4.6](../../docs/design.md#46-export)). Use the `pg_argus` GUCs, with the headers in a projected Secret.

## Tests

[`kind.sh`](kind.sh) creates the kind cluster, with the operator manifest read from the cloudnative-pg checkout named by `CNPG_REPO`; the `cnpg`, `cnpg_parity` and `cnpg_failover` tests are ignored by default and need `PG_ARGUS_PACKAGES_DIR` with the image that [`tools/package/oci.sh`](../package/oci.sh) saves. Run them with `cargo test -p pg_argus --features pg18,test-hooks --test cnpg -- --ignored` (or `pg19`, and `--test cnpg_parity` or `--test cnpg_failover`).
