# Dedicated Super Planet Hosting

Run a customer on a dedicated Linux host with Docker Compose v2 and Python 3.11 or newer. The stack has one gateway, one API, one TimescaleDB server with separate Super Planet and OpenFGA databases, one OpenFGA service, and one persistent NATS JetStream service. The platform can share an image registry and backup service. Customer databases, brokers, file volumes, and credentials belong to their own project.

## Create a customer

1. Put the customer certificate and key on the host. Copy `customer.example.json` to a file in a protected host directory. Set the customer HTTPS origin, IdP issuer, JWKS URL, resource audience, allowed OAuth clients, and exact published image digest.
2. Run `python3 deploy/cloud/customer.py --state-root /var/lib/super-tower/state --spec /etc/super-tower/customer.json apply`. The command creates credentials on first use, initializes the databases, imports the OpenFGA model, checks runtime capabilities, and starts HTTPS. A healthy repeat with the same desired configuration keeps the running services.
3. Register the approved identity with `operator provision-person` using the actual OIDC issuer, authorized client ID, provider subject, and approved domain consent. Use `operator grant-role` for domain access. Use the private API inside the Compose network for source and type registration. Customers can claim eligible sources through the public API once configured.
4. Run the real client flow against the customer URL. Verify OAuth, a source upload, the new record for the same account, and client-specific revocation. The IdP access token needs `iss`, `sub`, the configured `aud`, `azp` or `client_id`, and the relevant `records.read` or `records.write` scopes.

The gateway forwards to port 17843 in the API container. The API checks its published route set and rejects the internal service credentials there. Port 17842 serves private administrative requests and readiness. PostgreSQL, NATS, and OpenFGA have no published ports in the cloud stack. Local development uses the repository root Compose file.

## Backup and recovery

Run `customer.py --state-root … --spec … backup /protected/checkpoints/2026-12-04T1200Z` on the host. Choose a new checkpoint directory on encrypted storage. Expect a maintenance window while the API and JetStream are stopped. The checkpoint contains the application and OpenFGA database dumps, a cold JetStream snapshot with consumer state, files, a deletion manifest, and artifact checksums. Use `--vault s3://bucket --kms-key KEY_ARN` for an encrypted off-host copy. A completed `backup.json` is the upload marker.

Keep the latest erasure manifest available independently of the selected checkpoint. For recovery, use a fresh host or a fresh Compose project by assigning a new `deployment` name in the same customer's spec. Run `restore CHECKPOINT --erasure-manifest LATEST_MANIFEST`. The command verifies checksums, restores state, reapplies erasure, and starts the private API. The operator compares recovered consent, sources, identity links, and OpenFGA grants to the current authorization records before running `publish-restored --actor OPERATOR --erasure-manifest LATEST_MANIFEST`. A restored snapshot retains the permission state at its checkpoint time. If recovery is waiting for cleanup acknowledgements, process them over the private API and rerun the same restore command. The rerun resumes verification without replacing the restored data. Rehearse recovery for accepted events that had not yet committed to PostgreSQL.

## Monitoring and releases

Run `customer.py --state-root … --spec … metrics /var/lib/node_exporter/textfile_collector/super-tower.prom` on a timer with a host-authorized account. Load `alerts.yaml` in Prometheus and configure the team's alert receiver. The export checks capabilities, queued receipt age, DB filesystem usage, and checkpoint age. For off-host operations also monitor successful transfers and backup bucket access. After testing, publish version tags through the backend workflow and deploy by OCI digest. Keep the matching prior image and a recovery point for upgrades. Restore a database checkpoint only when the rollback procedure accounts for writes since that point.

## Cloud automation and self-service

`aws/` provisions a private EC2 instance, public HTTPS through ALB and ACM, Route 53, narrowly scoped SSM and deployment access, and a versioned encrypted backup bucket. Supply two existing public edge subnets, a private instance subnet with HTTPS egress, and a Docker-ready AMI. Build the bootstrap bundle with `python3 deploy/cloud/release_archive.py super-tower-bootstrap.tar.gz`, upload it to the release bucket, and pass the printed SHA-256. Add the approved OIDC and image settings as a Secrets Manager version. The instance service reads that approved definition and retries bootstrap. An operator can use SSM Session Manager for private operations.

Start `controller.py --registry REGISTRY.json --state /var/lib/super-tower/control` on a management host behind an authenticated TLS edge. It listens on loopback. An approved registry entry maps a customer name to a SHA-256 fingerprint of a random bearer and a deployment driver. A `compose` entry supplies an absolute `spec` path for a preassigned host. An `aws` entry supplies `infra_dir`, `region`, and an approved `settings` file. Keep the infrastructure state for each customer separate. `POST /v1/customers/{customer}/deployment` queues that definition with no request body. `GET` on the same path returns its status. A repeat returns the current job, and a failed job can be retried.

## Availability

Set `"ha": true` in a fresh local rehearsal spec to run three JetStream servers and two API processes. The API checks that the event and advisory streams actually have three replicas. `python3 deploy/cloud/smoke.py --image IMAGE --ha --postgres-failover` stops a JetStream leader and an API process, then separately fences a PostgreSQL primary and promotes its streaming replica. The rehearsal runs within one physical failure domain. PostgreSQL promotion in the rehearsal is explicit.

For separate hosts, supply a PostgreSQL primary failover endpoint with TimescaleDB and TLS, a private and redundant OpenFGA endpoint with the customer's store/model, three JetStream servers across failure domains, and a shared POSIX filesystem for attachments. Use `compose.external-ha.yaml` with the base cloud file on each API/gateway host. Mount the same customer files, supply the external database and broker URLs and the broker CA, and apply migrations once with the migration role before starting replicas. Add the gateways to the same HTTPS load balancer. Validate failover and restoration in the target environment before assigning an uptime commitment.

## Local verification

```sh
docker build -t wt-cloud-ci:local -f services/watch-tower-api/Dockerfile .
python3 deploy/cloud/smoke.py --image wt-cloud-ci:local --via-controller
python3 deploy/cloud/smoke.py --image wt-cloud-ci:local --ha --postgres-failover
python3 deploy/cloud/upgrade_smoke.py --previous-image PREVIOUS_IMAGE --image wt-cloud-ci:local
```

The smoke uses a disposable Keycloak realm and actual OpenFGA and TimescaleDB services. It verifies a trusted HTTPS path with synthetic identities. Customer-owned IdPs and infrastructure need the same checks against their real endpoints.
