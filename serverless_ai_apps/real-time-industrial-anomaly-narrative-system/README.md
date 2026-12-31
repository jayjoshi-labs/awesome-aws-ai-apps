# Real-Time Industrial Anomaly & Narrative System

Watches a stream of industrial sensor readings, flags readings outside their normal range, and sends an alert with a plain-English incident narrative written by Claude on Amazon Bedrock.

## How it works

```
Sensors -> Kinesis -> Lambda (detect) -> Step Functions
                                           1. Lambda (narrate) -> Claude on Bedrock
                                           2. S3: store the report
                                           3. SNS: send the alert
```

- **Detection is rule-based.** Each metric is compared with a normal range. A score of 1 is the edge of the range, and anything above it is an anomaly. There is no trained model.
- **One alert per sensor per 10 minutes** by default, so a faulty sensor does not flood your inbox or your Bedrock bill.
- **Alerts still go out if Bedrock fails**, with a plain summary in place of the narrative.

## Deploy

You need the AWS CLI, signed in to an account that can create these resources, and access to the Claude model in Amazon Bedrock.

```bash
./aws/deploy.sh you@example.com
```

Confirm the subscription email from AWS, or no alerts will reach you. The script prints the stream and bucket names used below. Set `AWS_REGION` to deploy outside `us-east-1`.

## Try it

```bash
pip install -r requirements.txt

# Works without AWS
python app.py score '{"sensor_id": "motor-03", "vibration": 7.8, "temperature": 65}'

export AWS_DEFAULT_REGION=us-east-1
export KINESIS_STREAM_NAME=<StreamName from deploy.sh>
export REPORTS_BUCKET=<ReportsBucketName from deploy.sh>

python app.py send '{"sensor_id": "motor-03", "vibration": 7.8, "temperature": 65}'
python app.py reports
```

A reading is a JSON object with a `sensor_id` and any of the configured metrics. Extra fields, such as `site_id`, are passed on to the narrative.

## Settings

Change these template parameters in the CloudFormation console or with `aws cloudformation deploy --parameter-overrides`.

| Parameter | Default | Meaning |
|---|---|---|
| `SensorLimits` | temperature 10 to 80, vibration 0 to 5, pressure 90 to 115 | Normal range per metric, as JSON. **Set these for your equipment.** |
| `AlertWindowSeconds` | 600 | At most one alert per sensor in each window |
| `BedrockModelId` | `global.anthropic.claude-sonnet-5-6` | The `global.` profile can process data in any region. Use a `us.` profile to stay in the US. |
| `ShardCount` | 1 | Kinesis capacity |

## Cost and clean-up

The Kinesis stream is billed by the hour even when idle. Everything else is billed by use. To remove it all:

```bash
aws cloudformation delete-stack --stack-name real-time-industrial-anomaly-narrative-system
```

The reports bucket and the `industrial-anomaly-deploy-*` bucket are kept. Delete them yourself if you no longer need them.

## Tests

```bash
pip install pytest && python -m pytest -q tests
```
