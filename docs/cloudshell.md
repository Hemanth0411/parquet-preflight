# Running in AWS CloudShell

AWS CloudShell comes with Python and `boto3` preinstalled and automatically inherits the IAM identity you are signed in with in the AWS Console.

## Quick start

1. Open **AWS CloudShell** from the top navigation bar of the AWS Management Console.
2. Install the package (no `[s3]` extra needed in CloudShell):

   ```bash
   pip install parquet-preflight
   ```

3. Run an audit against any S3 prefix your IAM identity can list:

   ```bash
   parquet-preflight audit s3://your-bucket/your-prefix/
   ```

4. Optionally sample Parquet footer overhead on the 10 smallest files (uses 8-byte Range GETs):

   ```bash
   parquet-preflight audit s3://your-bucket/your-prefix/ --sample-footers 10
   ```

## Least-privilege IAM policy

For `audit` in default mode (LIST-only), only `s3:ListBucket` is required. Add `s3:GetObject` only if you pass `--sample-footers`.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListTargetPrefix",
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::your-bucket",
      "Condition": {
        "StringLike": {
          "s3:prefix": ["your-prefix/*"]
        }
      }
    },
    {
      "Sid": "OptionalFooterRangeGet",
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": "arn:aws:s3:::your-bucket/your-prefix/*"
    }
  ]
}
```
