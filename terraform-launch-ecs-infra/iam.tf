resource "aws_iam_role_policy" "ecs_db_secret_read" {
  name = "${local.name_prefix}-db-secret-read"
  role = "ecsTaskExecutionRole"

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["secretsmanager:GetSecretValue"]
        Resource = aws_db_instance.postgres.master_user_secret[0].secret_arn
      }
    ]
  })
}
