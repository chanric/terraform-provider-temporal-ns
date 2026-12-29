# A version that runs on AWS Lambda.
resource "temporalns_worker_deployment_version" "lambda" {
  deployment_name = "billing"
  build_id        = "build-1"

  scaling_group = {
    lambda_function_arn = "arn:aws:lambda:us-west-2:111122223333:function:billing-worker:1"
    invocation_role_arn = "arn:aws:iam::111122223333:role/temporal-invocation"
    external_id         = "my-external-id"
  }
}

# A version that runs on a Google Cloud Run Worker Pool.
resource "temporalns_worker_deployment_version" "cloud_run" {
  deployment_name = "invoicing"
  build_id        = "build-1"

  cloud_run = {
    project_id              = "my-project"
    region                  = "us-central1"
    worker_pool             = "invoicing-build-1"
    invoker_service_account = "temporal-invoker@my-project.iam.gserviceaccount.com"
    max_instances           = 5
  }
}

# A version that runs on Amazon Bedrock AgentCore Runtime.
resource "temporalns_worker_deployment_version" "agent_core" {
  deployment_name = "assistant"
  build_id        = "build-1"

  wait_for_task_queues = true
  agent_core = {
    endpoint_arn        = "arn:aws:bedrock-agentcore:us-west-2:111122223333:runtime/assistant-a1b2c3d4e5/runtime-endpoint/build_1"
    invocation_role_arn = "arn:aws:iam::111122223333:role/temporal-invocation"
    external_id         = "my-external-id"
  }
}
