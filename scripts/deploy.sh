#!/usr/bin/env bash
# Deploy the CloudFormation stack and upload the Glue scripts.
#
# Usage: scripts/deploy.sh [ParameterKey=Value ...]
#   STACK_NAME   stack name (default: serverless-data-lake)
#   AWS_REGION   region (default: your configured region)
#
# Examples
#   scripts/deploy.sh
#   scripts/deploy.sh EnableSchedule=true GlueNumberOfWorkers=4
#   scripts/deploy.sh QuickSightPrincipalArn=arn:aws:quicksight:us-east-1:111122223333:user/default/me
set -euo pipefail

cd "$(dirname "$0")/.."
STACK_NAME="${STACK_NAME:-serverless-data-lake}"
REGION_ARGS=()
[ -n "${AWS_REGION:-}" ] && REGION_ARGS=(--region "$AWS_REGION")

command -v aws >/dev/null || { echo "The AWS CLI is required"; exit 1; }

echo "Deploying stack $STACK_NAME..."
OVERRIDES=()
[ "$#" -gt 0 ] && OVERRIDES=(--parameter-overrides "$@")
aws cloudformation deploy \
  --template-file template.yaml \
  --stack-name "$STACK_NAME" \
  --capabilities CAPABILITY_IAM \
  --no-fail-on-empty-changeset \
  "${REGION_ARGS[@]}" "${OVERRIDES[@]}"

output() {
  aws cloudformation describe-stacks --stack-name "$STACK_NAME" "${REGION_ARGS[@]}" \
    --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue" --output text
}

BUCKET=$(output LakeBucketName)
echo "Uploading Glue scripts to s3://$BUCKET/scripts/ ..."
aws s3 cp glue/ "s3://$BUCKET/scripts/" --recursive --exclude "*" --include "*.py" "${REGION_ARGS[@]}"

echo
echo "Done. Stack outputs:"
aws cloudformation describe-stacks --stack-name "$STACK_NAME" "${REGION_ARGS[@]}" \
  --query "Stacks[0].Outputs[].[OutputKey,OutputValue]" --output table
echo
echo "Next: send data with  python3 scripts/generate_orders.py --stream $(output FirehoseStreamName) --count 5000 --days 14 --bad-rate 0.05"
echo "Then: scripts/run_pipeline.sh"
