# Deployment configuration

- [Prometheus scrape and alert settings](prometheus.yml) and [alert rules](alerts.yml).
- [Grafana provisioning](grafana/provisioning/) wires the Prometheus data source and dashboard provider; [the dashboard](grafana/dashboards/vigil.json) contains the Vigil panels.
- [Kubernetes manifest](k8s/vigil.yaml) describes the Kubernetes deployment.
- The root [Docker Compose file](../docker-compose.yml) starts Vigil, Prometheus, and Grafana together. Add `--profile load` to start the load generator.
- The root [Fly configuration](../fly.toml) deploys Vigil as a persistent service; its WAL needs the mounted volume.
