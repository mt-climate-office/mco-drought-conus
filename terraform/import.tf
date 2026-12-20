# The task role's invalidation policy was created by hand with the same
# name and document as aws_iam_role_policy.task_cloudfront_invalidation.
# Importing it puts it under this stack. Remove this block after the
# import is applied.
import {
  to = aws_iam_role_policy.task_cloudfront_invalidation[0]
  id = "mco-drought-conus-task:mco-drought-conus-cloudfront-invalidation"
}
