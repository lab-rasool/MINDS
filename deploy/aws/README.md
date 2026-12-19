# MINDS on AWS, inside a private VPC

`minds.yaml` is one CloudFormation stack:

- **Amazon RDS for PostgreSQL** (`db.t4g.medium`, encrypted, not public, 7-day backups, deletion protection). The master password lives in AWS Secrets Manager, which RDS rotates every 7 days.
- **One EC2 instance** (`m7g.large`, Amazon Linux 2023, 200 GB encrypted disk). It runs MINDS and is the researchers' workspace. There's no SSH and no public IP: access is through AWS Systems Manager Session Manager.
- **A systemd timer** on the instance. It rebuilds the database from the GDC clinical and biospecimen exports every 12 hours. MINDS 0.3.0 and later replace the tables in one transaction, and queries keep working while the data loads.
- **An S3 bucket** for MINDS wheels. The instance installs the newest one under `wheels/`, or `MindsRef` from GitHub (default `main`) when the prefix is empty.

## Network requirements

- One private subnet for the instance, and private subnets in two Availability Zones for the database.
- Outbound HTTPS from the instance's subnet, through a NAT gateway or a central egress, to:
  - GDC (`api.gdc.cancer.gov`, `portal.gdc.cancer.gov`);
  - PyPI and GitHub;
  - the Amazon Linux package repositories.
- AWS APIs (Systems Manager, Secrets Manager, S3) through the NAT or through VPC endpoints. If AWS APIs resolve to interface endpoints with private DNS, pass the endpoints' security group as `EndpointsSecurityGroupId`. The stack adds one rule to that group (443 from the instance) and removes it on delete.
- Optional: an S3 gateway endpoint. IDC serves imaging from public S3 buckets in us-east-1. Through a gateway endpoint, downloads skip the NAT and its data charges.

The instance accepts no inbound connections, and its only outbound access is HTTPS. The database accepts 5432 from the instance only and has no egress.

## Deploy

```bash
AMI=$(aws ssm get-parameter --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64 \
  --query Parameter.Value --output text)
aws cloudformation deploy --stack-name minds --template-file deploy/aws/minds.yaml --capabilities CAPABILITY_IAM \
  --parameter-overrides AmiId=$AMI VpcId=vpc-... InstanceSubnetId=subnet-... DbSubnetIds=subnet-...,subnet-... \
  EndpointsSecurityGroupId=sg-...   # leave this one out if AWS APIs go through the NAT
```

Keep `AmiId` the same on later updates. A new AMI replaces the instance and wipes its disk, including home folders and cohort downloads. The database is unaffected. The OS gets patches through `dnf`.

`*.params.json` files in this folder are gitignored. Keep your account's parameter values in one, and pass it with `--parameters file://...` to `create-stack` or `create-change-set`.

The instance starts once the database exists. On its first boot it installs MINDS, then starts the first database build, which shows its progress in `journalctl -u minds-update`. To have the first boot install your own build, upload the wheel (see below) while RDS is creating the database. The bucket exists a minute into the deployment.

## Install a patched MINDS

```bash
uv build --wheel --out-dir dist
aws s3 cp dist/med_minds-*.whl s3://<ArtifactsBucket>/wheels/
aws ssm send-command --instance-ids <InstanceId> --document-name AWS-RunShellScript \
  --parameters 'commands=["/opt/minds/bin/minds-install"]'
```

`minds-install` reinstalls even when the version number hasn't changed. The refresh refuses to run MINDS older than 0.3.0, because those versions append a copy of every row on each update.

## Use

```bash
aws ssm start-session --target <InstanceId>     # needs the Session Manager plugin
bash -l                                         # PATH, and TLS to RDS (PGSSLMODE=verify-full)
mkdir -p ~/work && cd ~/work && minds-env       # writes ./.env (0600), which MINDS reads
python
>>> import med_minds
>>> med_minds.get_tables()
```

`minds-env` reads the password from Secrets Manager each time, so rerun it after RDS rotates the secret. Cohort downloads go to the instance disk.

To reach the database from a laptop, forward a port through the instance:

```bash
aws ssm start-session --target <InstanceId> --document-name AWS-StartPortForwardingSessionToRemoteHost \
  --parameters host=<DbEndpoint>,portNumber=5432,localPortNumber=5432
```

Database refresh logs: `journalctl -u minds-update`. To rebuild now: `sudo systemctl start minds-update`.

## Cost

About $130 a month on demand at us-east-1 list prices:

| Item | Cost |
|---|---|
| m7g.large instance | ~$60 |
| db.t4g.medium | ~$47 |
| 200 GB gp3 instance disk | ~$16 |
| 50 GB RDS storage | ~$6 |

Stopping the instance when it's idle removes the instance charge. A NAT gateway, if the stack needs one, costs extra.

## Tear down

The database is named after the stack.

```bash
aws rds modify-db-instance --db-instance-identifier <stack name> --no-deletion-protection --apply-immediately
B=<ArtifactsBucket>   # versioned, so delete every version
aws s3api delete-objects --bucket $B --delete "$(aws s3api list-object-versions --bucket $B \
  --query '{Objects: [Versions, DeleteMarkers][][].{Key: Key, VersionId: VersionId}}' --output json)"
aws cloudformation delete-stack --stack-name <stack name>
```

Deleting the stack keeps a final RDS snapshot.
