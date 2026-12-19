#!/usr/bin/env bash
# Empty both buckets and delete the stack (CloudFormation cannot delete non-empty buckets).
#
# Usage: scripts/cleanup.sh        (STACK_NAME defaults to serverless-data-lake)
set -euo pipefail

STACK_NAME="${STACK_NAME:-serverless-data-lake}"
REGION_ARGS=()
[ -n "${AWS_REGION:-}" ] && REGION_ARGS=(--region "$AWS_REGION")

output() {
  aws cloudformation describe-stacks --stack-name "$STACK_NAME" "${REGION_ARGS[@]}" \
    --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue" --output text
}

LAKE=$(output LakeBucketName)
RESULTS=$(output AthenaResultsBucketName)

read -r -p "Delete stack $STACK_NAME and ALL data in s3://$LAKE and s3://$RESULTS? [y/N] " ANSWER
[ "$ANSWER" = "y" ] || { echo "Aborted."; exit 0; }

aws s3 rm "s3://$LAKE" --recursive "${REGION_ARGS[@]}"
aws s3 rm "s3://$RESULTS" --recursive "${REGION_ARGS[@]}"
aws cloudformation delete-stack --stack-name "$STACK_NAME" "${REGION_ARGS[@]}"
echo "Waiting for the stack to be deleted..."
aws cloudformation wait stack-delete-complete --stack-name "$STACK_NAME" "${REGION_ARGS[@]}"
echo "Deleted. The Glue job bookmarks and Data Catalog tables were removed with the stack."
