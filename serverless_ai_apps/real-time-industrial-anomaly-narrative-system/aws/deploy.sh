#!/usr/bin/env bash
# Deploy the Real-Time Industrial Anomaly & Narrative System.
# Usage: ./aws/deploy.sh [alert-email]
set -euo pipefail

STACK_NAME="real-time-industrial-anomaly-narrative-system"
export AWS_REGION="${AWS_REGION:-us-east-1}" AWS_DEFAULT_REGION="${AWS_REGION:-us-east-1}"
TEMPLATE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/cloudformation/template.yaml"

command -v aws >/dev/null || { echo "ERROR: install the AWS CLI first" >&2; exit 1; }

# The Lambda code is uploaded to a deployment bucket, created on first use.
ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
BUCKET="industrial-anomaly-deploy-${ACCOUNT_ID}-${AWS_REGION}"
if ! aws s3api head-bucket --bucket "$BUCKET" >/dev/null 2>&1; then
  echo "Creating deployment bucket $BUCKET"
  aws s3 mb "s3://$BUCKET"
fi

PACKAGED="$(mktemp)"
trap 'rm -f "$PACKAGED"' EXIT
aws cloudformation package --template-file "$TEMPLATE" --s3-bucket "$BUCKET" \
  --output-template-file "$PACKAGED" >/dev/null

echo "Deploying $STACK_NAME to $AWS_REGION"
# Without an email argument, a redeploy keeps the address already set on the stack.
aws cloudformation deploy --template-file "$PACKAGED" --stack-name "$STACK_NAME" \
  --capabilities CAPABILITY_IAM --no-fail-on-empty-changeset \
  ${1:+--parameter-overrides "AlertEmail=$1"}

aws cloudformation describe-stacks --stack-name "$STACK_NAME" \
  --query "Stacks[0].Outputs[*].[OutputKey,OutputValue]" --output table
