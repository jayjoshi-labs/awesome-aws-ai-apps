#!/bin/bash
# Deployment script for Real-Time Industrial Anomaly & Narrative System

set -e

echo "Deploying Real-Time Industrial Anomaly & Narrative System to AWS..."

# Set AWS region
export AWS_REGION=${AWS_REGION:-us-east-1}

# Deploy CloudFormation stack
aws cloudformation deploy \
    --template-file cloudformation/template.yaml \
    --stack-name real-time-industrial-anomaly-&-narrative-system \
    --capabilities CAPABILITY_IAM \
    --region $AWS_REGION

echo "Deployment complete!"
