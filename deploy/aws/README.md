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

## Data lake

`minds-lake.yaml` is a second, optional stack. It keeps GDC, PDC and IDC metadata in S3 and lets AWS do what `update()` and the `Aggregator` do on the instance. The PostgreSQL stack keeps working without it, and it doesn't need the PostgreSQL stack.

Every 12 hours, an EventBridge schedule starts a Step Functions state machine:

1. **Ingest.** A Lambda function (`lake/ingest.py`) runs once for each source, all five at the same time. It copies the source's newest release into `s3://<LakeBucket>/raw/<source>/release=<release>/`:
   - `gdc_clinical` and `gdc_biospecimen`: GDC's clinical and biospecimen exports, the same TSVs that `update()` loads;
   - `gdc_files`: metadata of every open-access GDC file and its cases;
   - `pdc`: PDC's studies, cases, diagnoses and study reports;
   - `idc`: IDC's series index, from the `idc-index-data` wheel on PyPI (its checksum is checked).

   A release that's already in S3 is skipped. If a source fails, the lake keeps its previous release, and the run is marked failed at the end.
2. **Check for new releases.** If no source had a new release, the run stops here.
3. **Glue ETL job** (`lake_etl.py`, Glue 5.0 Spark). It writes Parquet tables under `curated/current/<table>/` and keeps each release under `curated/history/<table>/release=<release>/`. The GDC and PDC tables match the PostgreSQL ones: same names, rows and column names (lowercased), with the same values read as missing. The job also builds:
   - `gdc_files`: open-access GDC files, one row per file and case;
   - `idc_series`: IDC's series index;
   - `cases`: one row per patient, with `in_gdc`, `in_pdc` and `in_idc` flags and a `sources` summary such as `GDC + PDC`. A patient is a GDC case, a PDC case with no GDC case in MINDS, or an IDC patient with no GDC case. PDC cases join GDC cases through the GDC link that PDC keeps, and IDC patients join through the submitter ID, as in the aggregator;
   - `files`: every GDC file, PDC study report and IDC series, one row per file and patient.
4. **Glue crawlers.** They catalog the tables in the Glue databases `minds` (current) and `minds_history` (every release, partitioned by `release`). They crawl the curated Parquet, not the raw files, because names like GDC's `cases.case_id` aren't valid column names in Athena.
5. **Redshift Spectrum schemas.** It creates the external schemas `lake` and `lake_history` in Redshift Serverless the first time, and leaves them alone after that.

**Lake Formation** governs the tables. The `curated/` location is registered with it, and the two databases give new tables no IAM-only access, so a principal needs a Lake Formation grant to read them. The stack grants `SELECT` on every table, now and later, to:
- the admin role (`AdminRoleArn`);
- the MINDS instance (`InstanceRoleName`);
- Redshift;
- Quick Sight's role (current tables only).

Lake Formation checks Quick Sight's Athena queries against the signed-in Quick Sight user as well, so each Quick Sight user who reads the lake needs a grant of their own (see `lake_dashboard.py`).

To grant someone else, use `aws lakeformation grant-permissions` or the Lake Formation console.

To query, use any of these:
- **Athena**, in the `minds` workgroup, for example from the SDK with `MINDS_BACKEND=athena`;
- **Redshift Serverless**, in Query Editor v2: `SELECT * FROM lake.cases LIMIT 10`;
- **Quick Sight**, through an Athena data source that uses the stack's `QuickSightRoleArn`. `python deploy/aws/lake_dashboard.py --stack <stack> --user <Quick Sight user>` creates that data source, a dashboard of clinical charts and of patients by source, and the user's Lake Formation grant.

### Deploy the lake

The stack needs a Lake Formation data lake admin to make its grants. Make the role that deploys it an admin, and keep the account's other settings:

```bash
ROLE=arn:aws:iam::<account>:role/aws-reserved/sso.amazonaws.com/AWSReservedSSO_AWSAdministratorAccess_<id>
aws lakeformation get-data-lake-settings --query DataLakeSettings --output json > lf.json
python3 -c "import json; s = json.load(open('lf.json')); s['DataLakeAdmins'].append({'DataLakePrincipalIdentifier': '$ROLE'}); json.dump(s, open('lf.json', 'w'))"
aws lakeformation put-data-lake-settings --data-lake-settings file://lf.json
```

`aws cloudformation package` uploads the Lambda code and the Glue script. `lake/pdc.py` is a link to `app/med_minds/pdc.py`, so the ingest uses the SDK's PDC client.

```bash
aws cloudformation package --template-file deploy/aws/minds-lake.yaml --s3-bucket <ArtifactsBucket> --s3-prefix lake \
  --output-template-file /tmp/minds-lake.yaml
aws cloudformation deploy --stack-name minds-lake --template-file /tmp/minds-lake.yaml --s3-bucket <ArtifactsBucket> \
  --s3-prefix lake --capabilities CAPABILITY_IAM --parameter-overrides VpcId=vpc-... \
  IngestSubnetIds=subnet-...,subnet-... RedshiftSubnetIds=subnet-...,subnet-... EndpointsSecurityGroupId=sg-... \
  AdminRoleArn=$ROLE InstanceRoleName=<the minds stack's InstanceRole> ArtifactsBucket=<ArtifactsBucket>
```

The ingest subnets need outbound HTTPS to `api.gdc.cancer.gov`, `portal.gdc.cancer.gov`, `pdc.cancer.gov`, `pypi.org` and `files.pythonhosted.org`, and to AWS APIs. Redshift needs no outbound access.

The first refresh starts on the schedule. To start it now, and to rebuild even when no release is new:

```bash
aws stepfunctions start-execution --state-machine-arn <RefreshStateMachine> --input '{"force": true}'
```

The Glue databases and the Athena workgroup have fixed names (`minds`, `minds_history`, `minds`), which are the SDK's defaults, so an account has one lake.

### Lake cost

A few dollars a month, plus Quick Sight users:

| Item | Cost |
|---|---|
| Glue ETL job, 2 DPU for about 5 minutes per new release | ~$0.10 a run |
| Glue crawlers | ~$0.05 a run |
| Lambda, Step Functions | under $1 a month |
| S3, about 1 GB per release | ~$0.03 a month per release |
| Athena | $5 per TB scanned; a query of the whole lake scans about 1 GB |
| Redshift Serverless, 4 RPU | $0.375 per RPU-hour, billed only while queries run |
| Quick Sight Enterprise | ~$24 per author and $3 per reader per month |

### Tear down the lake

```bash
aws s3 rm s3://<LakeBucket> --recursive
aws cloudformation delete-stack --stack-name minds-lake
```
