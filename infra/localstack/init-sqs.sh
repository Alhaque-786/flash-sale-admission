#!/bin/bash
# Creates the admissions FIFO queue and its dead-letter queue in LocalStack.
# For real AWS, run the same commands with `aws` instead of `awslocal`.
set -euo pipefail

awslocal sqs create-queue --queue-name admissions-dlq.fifo --attributes FifoQueue=true

DLQ_URL=$(awslocal sqs get-queue-url --queue-name admissions-dlq.fifo --query QueueUrl --output text)
DLQ_ARN=$(awslocal sqs get-queue-attributes --queue-url "$DLQ_URL" --attribute-names QueueArn --query Attributes.QueueArn --output text)

cat > /tmp/admissions-attrs.json <<EOF
{
  "FifoQueue": "true",
  "DeduplicationScope": "messageGroup",
  "FifoThroughputLimit": "perMessageGroupId",
  "VisibilityTimeout": "30",
  "RedrivePolicy": "{\"deadLetterTargetArn\":\"${DLQ_ARN}\",\"maxReceiveCount\":\"20\"}"
}
EOF

awslocal sqs create-queue --queue-name admissions.fifo --attributes file:///tmp/admissions-attrs.json
echo "SQS queues ready"
