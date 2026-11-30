# RetailSync Security

Security best practices, hardening recommendations, and secret management
for the RetailSync CDC pipeline.

## Secrets Management

### Never commit secrets
- `.env` — database credentials, Databricks tokens (already in `.gitignore`)
- `terraform.tfvars` — Databricks token, Kafka SASL credentials (in `.gitignore`)
- `dbt/profiles.yml` — Databricks token (use `profiles.yml.template`)

### Use environment variables or a secret manager

**Databricks token:**
```bash
export DATABRICKS_TOKEN="dapi..."   # or use Databricks secrets CLI
```

**Kafka SASL credentials:**
```bash
export TF_VAR_kafka_sasl_username="..."
export TF_VAR_kafka_sasl_password="..."
```

**Production recommendation:** Store secrets in HashiCorp Vault, AWS Secrets
Manager, Azure Key Vault, or GCP Secret Manager. Inject at runtime via
environment variables or a secrets sidecar.

### Rotate credentials regularly
- Databricks personal access tokens: rotate every 90 days
- Database passwords: rotate every 90 days
- Kafka SASL credentials: rotate every 90 days

## Authentication & Authorization

### Databricks
- **Development:** Personal Access Token (PAT) — acceptable for dev/testing
- **Production:** Use Databricks Service Principals with OAuth
  - Create a service principal in the Databricks workspace
  - Grant only the permissions needed (SQL access, volume access)
  - Use client secret flow instead of PAT

### PostgreSQL
- Use dedicated application user (`retail`) with limited privileges
- Do not use `postgres` superuser for application connections
- Enable `pg_hba.conf` to restrict connections to specific networks

### Kafka / Kafka Connect
- **Development:** PLAINTEXT protocol (localhost only)
- **Production:** SASL_SSL or SSL with client certificates
- Restrict Kafka Connect REST API (port 8083) to internal network only

## Network Security

### Docker Compose (local development)
- Ports exposed: 5432 (Postgres), 9092 (Kafka), 8083 (Connect), 8080 (Airflow)
- These are bound to localhost by default in the compose file
- Do not expose these ports on public networks

### Production
- Deploy in a private VPC/subnet
- Use security groups to restrict ingress:
  - Postgres: only from application servers
  - Kafka: only from application servers + Databricks compute
  - Kafka Connect: only from internal management network
  - Databricks SQL Warehouse: only from corporate VPN/IP allowlist
- Enable TLS encryption in transit for all inter-service communication

## Data Security

### Encryption at rest
- PostgreSQL: enable pgcrypto or transparent data encryption
- Kafka: enable log encryption with customer-managed keys
- Delta Lake: enable server-side encryption with CMK on Databricks
- S3/ADLS/GCS: enable bucket encryption with CMK

### Data minimization
- Bronze layer retains raw CDC events (append-only) — consider retention policy
- Do not store sensitive PII in plain text in Gold marts accessible to all users
- Consider row-level security or column masking for sensitive fields (email, city)

## Audit & Logging

- Enable Databricks audit logging for all table access
- Enable Kafka audit logging for produce/consume operations
- Enable PostgreSQL `log_statement = 'all'` for audit trail (production)
- Stream logs to centralized logging (ELK, Splunk, CloudWatch)

## Vulnerability Management

- Keep dependencies updated (Python packages, Docker images, Terraform providers)
- Run `pip audit` or `safety` regularly on Python dependencies
- Run `trivy` or `grype` on Docker images
- Subscribe to Databricks and Confluent security advisories

## Incident Response

If credentials are compromised:
1. Revoke the Databricks token immediately
2. Rotate PostgreSQL `retail` user password
3. Rotate Kafka SASL credentials
4. Review Databricks audit logs for unauthorized access
5. Rotate any secrets that may have been exposed in logs

## Checklist

- [ ] `.env` is not committed (in `.gitignore`)
- [ ] `terraform.tfvars` is not committed (in `.gitignore`)
- [ ] `dbt/profiles.yml` is not committed (use template)
- [ ] Databricks token uses `sensitive = true` in Terraform variables
- [ ] Kafka SASL credentials use `sensitive = true` in Terraform variables
- [ ] Terraform state stored in encrypted remote backend
- [ ] Production uses PLAINTEXT disabled (SASL_SSL/SSL)
- [ ] Production uses Databricks Service Principals instead of PAT
- [ ] Network security groups restrict access to data services
- [ ] Audit logging enabled on Databricks and PostgreSQL
