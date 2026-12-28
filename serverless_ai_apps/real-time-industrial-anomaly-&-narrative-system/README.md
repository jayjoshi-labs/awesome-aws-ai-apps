# 📊 Real-Time Industrial Anomaly & Narrative System

A serverless, real-time data pipeline that ingests high-velocity IoT sensor data from Amazon Kinesis, orchestrates AI model inference on AWS ECS Fargate via Step Functions, and generates automated natural-language incident narratives using Amazon Bedrock LLMs. Designed for industrial and infrastructure operators managing multi-site IoT networks who need immediate root-cause insights without managing orchestration infrastructure.

---

## ✨ Features

- **Real-time IoT Ingestion**: Reads high-velocity sensor data from Amazon Kinesis Data Streams
- **Serverless Orchestration**: Step Functions automates the workflow without custom code
- **AI Inference on ECS Fargate**: Runs custom model inference in a serverless container environment
- **Automated Narrative Generation**: Leverages Amazon Bedrock LLMs to produce incident root-cause reports
- **Persistent Storage**: S3 buckets for raw sensor data, model outputs, and audit logs
- **Instant Notifications**: SNS topics alert stakeholders when anomalies are detected
- **Zero Infrastructure Management**: All resources are provisioned via IaC (SAM/CloudFormation)

---

## 📋 Prerequisites

| Requirement | Details |
|------------|--------|
| **AWS Account** | Active account with sufficient IAM permissions |
| **AWS CLI** | `aws` CLI v2 configured with `~/.aws/credentials` |
| **Python** | `3.9+` (for local development/testing) |
| **SAM CLI** | `sam` v1.80.0+ (for local build & deploy) |
| **Docker** | Optional, for local container simulation |
| **IAM Permissions** | `kinesis:GetRecords`, `stepfunctions:StartExecution`, `ecs:RunTask`, `bedrock:InvokeModel`, `s3:PutObject`, `sns:Publish` |

> 💡 Tip: Use an IAM user/role with `AdministratorAccess` or a custom policy scoped to the services listed above.

---

## 🛠️ Installation

```bash
# 1. Clone the repository
git clone https://github.com/your-org/real-time-anomaly-narrative.git
cd real-time-anomaly-narrative

# 2. Install Python dependencies
pip install -r requirements.txt

# 3. Bootstrap SAM (once per region)
sam bootstrap

# 4. Deploy the infrastructure
sam deploy --guided
```

> 📦 `requirements.txt` includes: `boto3`, `aws-sam-cli`, `pydantic`, `python-dotenv`

---

## ⚙️ Configuration

Create a `.env` file in the project root (or use SAM parameter overrides):

```env
# AWS Resources
KINESIS_STREAM_NAME=industrial-sensors-stream
STEP_FUNCTION_ARN=arn:aws:states:us-east-1:123456789012:stateMachine:AnomalyPipeline
ECS_CLUSTER=industrial-iot-cluster
ECS_SERVICE=anomaly-detection-service
BEDROCK_MODEL_ID=anthropic.claude-3-5-sonnet-20240620-v1:0
S3_BUCKET=industrial-anomaly-logs
SNS_TOPIC_ARN=arn:aws:sns:us-east-1:123456789012:anomaly-alerts

# Application
ENVIRONMENT=production
LOG_LEVEL=INFO
MAX_RECORD_BATCH=500
```

### 🔑 Required IAM Policies (inline example)

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow", "Action": "kinesis:GetRecords", "Resource": "*" },
    { "Effect": "Allow", "Action": "bedrock:InvokeModel", "Resource": "*" },
    { "Effect": "Allow", "Action": "ecs:RunTask", "Resource": "*" },
    { "Effect": "Allow", "Action": "states:StartExecution", "Resource": "*" },
    { "Effect": "Allow", "Action": "s3:PutObject", "Resource": "arn:aws:s3:::industrial-anomaly-logs/*" },
    { "Effect": "Allow", "Action": "sns:Publish", "Resource": "arn:aws:sns:us-east-1:123456789012:anomaly-alerts" }
  ]
}
```

---

## 🚀 Usage

### 🔄 Local Development (SAM)

```bash
# Start the SAM local API (simulates Kinesis + Step Functions)
sam local start-api --port 3000

# Push a sample sensor record
curl -X POST http://localhost:3000/ingest \
  -H "Content-Type: application/json" \
  -d '{"sensor_id": "temp-01", "temperature": 98.6, "vibration": 4.2, "timestamp": 1730000000}'
```

### ☁️ Production Flow

1. **Producer** sends JSON sensor records to the Kinesis stream
2. **Step Functions** triggers an ECS Fargate task upon new record detection
3. **ECS Container** runs inference (e.g., isolation forest, LSTM autoencoder)
4. **Bedrock LLM** receives anomaly score + raw telemetry → generates natural-language narrative
5. **S3** stores the narrative + raw data snapshot
6. **SNS** publishes a notification to subscribed endpoints (email, Slack, PagerDuty)

### 📡 Example Incoming Payload

```json
{
  "sensor_id": "vibration-motor-03",
  "temperature": 85.2,
  "vibration": 7.8,
  "pressure": 101.3,
  "timestamp": 1730000100,
  "site_id": "north-plant-2"
}
```

### 📄 Example Generated Narrative (from Bedrock)

> **🚨 Anomaly Detected at north-plant-2**
> - **Sensor**: vibration-motor-03
> - **Issue**: Vibration spike to 7.8 m/s² (threshold: 5.0 m/s²)
> - **Temperature**: 85.2°C (within normal range: 70–80°C)
> - **Root Cause Likely**: Bearing wear or misalignment
> - **Recommended Action**: Schedule preventive maintenance within 4 hours
> - **Timestamp**: 2024-10-24 14:01:40 UTC

---

## ☁️ AWS Setup Guide

### 1. Create Kinesis Data Stream
```bash
aws kinesis create-stream \
  --stream-name industrial-sensors-stream \
  --shard-count 4
```

### 2. Provision S3 Bucket
```bash
aws s3 mb s3://industrial-anomaly-logs --region us-east-1
```

### 3. Create SNS Topic & Subscribe
```bash
aws sns create-topic --name anomaly-alerts
aws sns subscribe \
  --topic-arn arn:aws:sns:us-east-1:123456789012:anomaly-alerts \
  --protocol email \
  --endpoint ops-team@example.com
```

### 4. ECS Cluster + Fargate Service
- Create an **ECS Cluster** (name: `industrial-iot-cluster`)
- Define a **Task Definition** using the provided Docker image
- Set **Fargate** as the launch type
- Configure CloudWatch Logs and resource vCPU/memory (e.g., 0.5 vCPU, 2GB)

### 5. Step Functions State Machine
The included `statemachine.asl.json` orchestrates:
```
Kinesis → Wait/Transform → ECS RunTask → Bedrock InvokeModel → S3 PutObject → SNS Publish → End
```

Deploy via SAM:
```bash
sam build
sam deploy --capabilities CAPABILITY_NAMED_IAM
```

### 6. IAM Roles & Policies
Ensure the ECS task role has permissions to:
- `bedrock:InvokeModel`
- `s3:PutObject` (target bucket)
- `sns:Publish` (target topic)
- `logs:CreateLogStream` (for CloudWatch)

---

## 💰 Cost Considerations

| Service | Approx. Cost Model | Monthly Estimate (1M records) |
|---------|-------------------|-------------------------------|
| **Kinesis** | $0.015 per GB ingested + $0.015 per shard-hour | ~$15–$30 |
| **ECS Fargate** | $0.04048 per vCPU-hour + $0.004445 per GB-hour | ~$200–$400 (depends on inference load) |
| **Step Functions** | $0.025 per 1,000 state transitions | ~$25 |
| **Bedrock (Claude 3.5 Sonnet)** | $3.00 per 1M input tokens, $15.00 per 1M output tokens | ~$10–$50 (varies by narrative length) |
| **S3** | $0.023 per GB stored + $0.0004 per 10K requests | ~$5 |
| **SNS** | $0.50 per 100K notifications | ~$5 |

> 💡 **Tip**: Use Kinesis Data Firehose to batch records to S3, and enable Step Functions **distributed execution** for parallel processing to reduce per-invocation costs.

---

## 🛠️ Troubleshooting

| Symptom | Likely Cause | Fix |
|--------|--------------|-----|
| **Step Functions never starts** | ECS task role missing `bedrock:InvokeModel` or `s3:PutObject` | Attach required IAM policy to task execution role |
| **Kinesis `GetRecords` returns `ProvisionedThroughputExceededException`** | Stream shard count too low | Increase shard count or use on-demand mode |
| **Bedrock `AccessDeniedException`** | Model not enabled in region or insufficient account quota | Enable model via Bedrock console; request quota increase |
| **SNS email not received** | Subscription not confirmed | Check email inbox for `ConfirmSubscription` link, click it |
| **ECS task fails on startup** | Docker image not found or incompatible base image | Verify `sam build` succeeded; test locally with `docker run` |
| **Narratives are empty or truncated** | Bedrock token limits exceeded | Truncate raw telemetry before LLM input; increase max tokens in prompt |

### 🔍 Debug Mode
Run with SAM local logging:
```bash
sam local invoke AnomalyPipeline --event events/sensor-event.json --log-level debug
```

---

## 📄 License

This project is licensed under the **MIT License** - see the [LICENSE](LICENSE) file for details.

---

*Built with ❤️ for industrial IoT operators. Powered by AWS serverless services and generative AI.*