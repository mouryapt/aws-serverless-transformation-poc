"""
cdk/app.py
----------
AWS CDK Python application — provisions the entire Transformation Platform stack.

Stack: TransformationPlatformStack
  - DynamoDB single-table (TransformationStore)
  - SQS Dead Letter Queue
  - EventBridge custom bus (transformation-events)
  - Lambda functions: api_handler, event_processor
  - API Gateway REST API
  - Step Functions Express Workflow
  - IAM roles with least-privilege policies
  - X-Ray tracing enabled on all applicable resources
  - CloudWatch alarms for operational observability

Usage:
  cdk synth --context env=staging
  cdk deploy --context env=staging
  cdk deploy --context env=production --require-approval broadening
"""

import json
import os
from pathlib import Path

import aws_cdk as cdk
import aws_cdk.aws_apigateway as apigw
import aws_cdk.aws_dynamodb as dynamodb
import aws_cdk.aws_events as events
import aws_cdk.aws_events_targets as targets
import aws_cdk.aws_iam as iam
import aws_cdk.aws_lambda as lambda_
import aws_cdk.aws_logs as logs
import aws_cdk.aws_sns as sns
import aws_cdk.aws_sqs as sqs
import aws_cdk.aws_stepfunctions as sfn
import aws_cdk.aws_cloudwatch as cloudwatch
import aws_cdk.aws_cloudwatch_actions as cw_actions
from constructs import Construct

# ── Repo root ─────────────────────────────────────────────────────────────────
REPO_ROOT = Path(__file__).parent.parent


class TransformationPlatformStack(cdk.Stack):
    """
    Single stack for the entire Transformation Platform.
    Environment-aware: reads 'env' context value (staging | production).
    """

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        env_name = self.node.try_get_context("env") or "staging"
        is_prod = env_name == "production"

        # ── Tags ──────────────────────────────────────────────────────────────
        cdk.Tags.of(self).add("Project", "TransformationPlatform")
        cdk.Tags.of(self).add("Environment", env_name)
        cdk.Tags.of(self).add("ManagedBy", "CDK")
        cdk.Tags.of(self).add("Owner", "mourya-padmanabhuni")

        # ── Dead Letter Queue ─────────────────────────────────────────────────
        dlq = sqs.Queue(
            self,
            "TransformationDLQ",
            queue_name=f"transformation-dlq-{env_name}.fifo",
            fifo=True,
            content_based_deduplication=True,
            retention_period=cdk.Duration.days(14),
            encryption=sqs.QueueEncryption.KMS_MANAGED,
            visibility_timeout=cdk.Duration.seconds(300),
        )

        # ── DynamoDB single-table ─────────────────────────────────────────────
        table = dynamodb.Table(
            self,
            "TransformationStore",
            table_name=f"TransformationStore-{env_name}",
            partition_key=dynamodb.Attribute(name="PK", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="SK", type=dynamodb.AttributeType.STRING),
            billing_mode=dynamodb.BillingMode.PAY_PER_REQUEST,
            removal_policy=cdk.RemovalPolicy.RETAIN if is_prod else cdk.RemovalPolicy.DESTROY,
            point_in_time_recovery=is_prod,
            encryption=dynamodb.TableEncryption.AWS_MANAGED,
            stream=dynamodb.StreamViewType.NEW_AND_OLD_IMAGES,
        )

        # GSI: query by status + created_at
        table.add_global_secondary_index(
            index_name="StatusCreatedAtIndex",
            partition_key=dynamodb.Attribute(name="status", type=dynamodb.AttributeType.STRING),
            sort_key=dynamodb.Attribute(name="created_at", type=dynamodb.AttributeType.STRING),
            projection_type=dynamodb.ProjectionType.ALL,
        )

        # ── EventBridge custom bus ────────────────────────────────────────────
        event_bus = events.EventBus(
            self,
            "TransformationEventBus",
            event_bus_name=f"transformation-events-{env_name}",
        )

        # ── SNS alerts topic ──────────────────────────────────────────────────
        alerts_topic = sns.Topic(
            self,
            "TransformationAlertsTopic",
            topic_name=f"transformation-alerts-{env_name}",
            display_name="Transformation Platform Alerts",
        )

        # ── Shared Lambda environment variables ───────────────────────────────
        common_env = {
            "DYNAMODB_TABLE": table.table_name,
            "EVENT_BUS_NAME": event_bus.event_bus_name,
            "AWS_REGION_NAME": self.region,
            "POWERTOOLS_SERVICE_NAME": "transformation-platform",
            "LOG_LEVEL": "INFO",
        }

        # ── Lambda: api_handler ───────────────────────────────────────────────
        api_handler_log_group = logs.LogGroup(
            self,
            "ApiHandlerLogGroup",
            log_group_name=f"/aws/handlers/transformation-api-handler-{env_name}",
            retention=logs.RetentionDays.ONE_MONTH if is_prod else logs.RetentionDays.ONE_WEEK,
            removal_policy=cdk.RemovalPolicy.DESTROY,
        )

        api_handler_fn = lambda_.Function(
            self,
            "ApiHandlerFunction",
            function_name=f"transformation-api-handler-{env_name}",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="api_handler.handler",
            code=lambda_.Code.from_asset(str(REPO_ROOT / "lambda")),
            environment={**common_env},
            timeout=cdk.Duration.seconds(30),
            memory_size=256,
            tracing=lambda_.Tracing.ACTIVE,
            log_group=api_handler_log_group,
            reserved_concurrent_executions=100 if is_prod else 10,
        )

        table.grant_read_write_data(api_handler_fn)
        event_bus.grant_put_events_to(api_handler_fn)

        # ── Lambda: event_processor ───────────────────────────────────────────
        event_processor_log_group = logs.LogGroup(
            self,
            "EventProcessorLogGroup",
            log_group_name=f"/aws/handlers/transformation-event-processor-{env_name}",
            retention=logs.RetentionDays.ONE_MONTH if is_prod else logs.RetentionDays.ONE_WEEK,
            removal_policy=cdk.RemovalPolicy.DESTROY,
        )

        event_processor_fn = lambda_.Function(
            self,
            "EventProcessorFunction",
            function_name=f"transformation-event-processor-{env_name}",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="event_processor.handler",
            code=lambda_.Code.from_asset(str(REPO_ROOT / "lambda")),
            environment={**common_env},  # STATE_MACHINE_ARN added below
            timeout=cdk.Duration.seconds(60),
            memory_size=256,
            tracing=lambda_.Tracing.ACTIVE,
            log_group=event_processor_log_group,
            dead_letter_queue=dlq,
            reserved_concurrent_executions=50 if is_prod else 5,
        )

        table.grant_read_write_data(event_processor_fn)
        dlq.grant_send_messages(event_processor_fn)

        # ── Step Functions state machine ──────────────────────────────────────
        with open(str(REPO_ROOT / "statemachine" / "transformation_workflow.json")) as f:
            raw_definition = f.read()

        # Placeholder Lambda ARNs for the state machine definition
        # In practice these would be real Lambda functions — using api_handler_fn as stand-in
        definition_substitutions = {
            "ValidateLambdaArn": api_handler_fn.function_arn,
            "TransformLambdaArn": api_handler_fn.function_arn,
            "PersistLambdaArn": api_handler_fn.function_arn,
            "FailureHandlerLambdaArn": api_handler_fn.function_arn,
            "EventBusName": event_bus.event_bus_name,
        }

        sfn_log_group = logs.LogGroup(
            self,
            "StateMachineLogGroup",
            log_group_name=f"/aws/states/transformation-workflow-{env_name}",
            retention=logs.RetentionDays.ONE_MONTH if is_prod else logs.RetentionDays.ONE_WEEK,
            removal_policy=cdk.RemovalPolicy.DESTROY,
        )

        state_machine = sfn.CfnStateMachine(
            self,
            "TransformationWorkflow",
            state_machine_name=f"TransformationWorkflow-{env_name}",
            state_machine_type="EXPRESS",
            definition_string=raw_definition,
            definition_substitutions=definition_substitutions,
            logging_configuration=sfn.CfnStateMachine.LoggingConfigurationProperty(
                level="ALL",
                include_execution_data=True,
                destinations=[
                    sfn.CfnStateMachine.LogDestinationProperty(
                        cloud_watch_logs_log_group=sfn.CfnStateMachine.CloudWatchLogsLogGroupProperty(
                            log_group_arn=sfn_log_group.log_group_arn
                        )
                    )
                ],
            ),
            tracing_configuration=sfn.CfnStateMachine.TracingConfigurationProperty(enabled=True),
            role_arn=self._create_sfn_role(api_handler_fn, event_bus).role_arn,
        )

        # Inject STATE_MACHINE_ARN into event_processor environment
        event_processor_fn.add_environment("STATE_MACHINE_ARN", state_machine.attr_arn)
        event_processor_fn.add_environment("DLQ_URL", dlq.queue_url)

        # Grant event_processor permission to start executions
        event_processor_fn.add_to_role_policy(
            iam.PolicyStatement(
                actions=["states:StartExecution"],
                resources=[state_machine.attr_arn],
            )
        )

        # ── EventBridge rule: route events to event_processor ─────────────────
        events.Rule(
            self,
            "TransformationRequestedRule",
            event_bus=event_bus,
            rule_name=f"transformation-requested-{env_name}",
            description="Route TransformationRequested events to the event processor Lambda",
            event_pattern=events.EventPattern(
                source=["transformation.api"],
                detail_type=["TransformationRequested"],
            ),
            targets=[
                targets.LambdaFunction(
                    event_processor_fn,
                    dead_letter_queue=dlq,
                    retry_attempts=2,
                )
            ],
        )

        # ── API Gateway REST API ───────────────────────────────────────────────
        api_log_group = logs.LogGroup(
            self,
            "ApiGatewayLogGroup",
            log_group_name=f"/aws/apigateway/transformation-api-{env_name}",
            retention=logs.RetentionDays.ONE_MONTH if is_prod else logs.RetentionDays.ONE_WEEK,
            removal_policy=cdk.RemovalPolicy.DESTROY,
        )

        api = apigw.RestApi(
            self,
            "TransformationApi",
            rest_api_name=f"transformation-api-{env_name}",
            description="Transformation Platform REST API",
            deploy_options=apigw.StageOptions(
                stage_name=env_name,
                logging_level=apigw.MethodLoggingLevel.INFO,
                data_trace_enabled=True,
                metrics_enabled=True,
                tracing_enabled=True,
                access_log_destination=apigw.LogGroupLogDestination(api_log_group),
                access_log_format=apigw.AccessLogFormat.clf(),
                throttling_burst_limit=500 if is_prod else 50,
                throttling_rate_limit=200 if is_prod else 20,
            ),
            default_cors_preflight_options=apigw.CorsOptions(
                allow_origins=apigw.Cors.ALL_ORIGINS,
                allow_methods=apigw.Cors.ALL_METHODS,
            ),
        )

        lambda_integration = apigw.LambdaIntegration(
            api_handler_fn,
            proxy=True,
            allow_test_invoke=not is_prod,
        )

        transformations = api.root.add_resource("transformations")
        transformations.add_method("GET", lambda_integration)
        transformations.add_method("POST", lambda_integration)

        transformation_by_id = transformations.add_resource("{id}")
        transformation_by_id.add_method("GET", lambda_integration)
        transformation_by_id.add_method("DELETE", lambda_integration)

        # ── CloudWatch Alarms ─────────────────────────────────────────────────
        # Lambda error rate alarm
        cloudwatch.Alarm(
            self,
            "ApiHandlerErrorAlarm",
            alarm_name=f"transformation-api-handler-errors-{env_name}",
            metric=api_handler_fn.metric_errors(period=cdk.Duration.minutes(5)),
            threshold=5,
            evaluation_periods=1,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            alarm_description="API handler Lambda error count >= 5 in 5 minutes",
            actions_enabled=True,
        ).add_alarm_action(cw_actions.SnsAction(alerts_topic))

        # DLQ depth alarm
        cloudwatch.Alarm(
            self,
            "DLQDepthAlarm",
            alarm_name=f"transformation-dlq-depth-{env_name}",
            metric=dlq.metric_approximate_number_of_messages_visible(period=cdk.Duration.minutes(5)),
            threshold=1,
            evaluation_periods=1,
            comparison_operator=cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
            alarm_description="Messages in DLQ — manual investigation required",
            actions_enabled=True,
        ).add_alarm_action(cw_actions.SnsAction(alerts_topic))

        # ── Outputs ───────────────────────────────────────────────────────────
        cdk.CfnOutput(self, "ApiGatewayUrl", value=api.url, description="API Gateway base URL")
        cdk.CfnOutput(self, "DynamoDBTableName", value=table.table_name)
        cdk.CfnOutput(self, "EventBusName", value=event_bus.event_bus_name)
        cdk.CfnOutput(self, "StateMachineArn", value=state_machine.attr_arn)
        cdk.CfnOutput(self, "DLQUrl", value=dlq.queue_url)

    def _create_sfn_role(self, lambda_fn: lambda_.Function, event_bus: events.EventBus) -> iam.Role:
        """Create a least-privilege IAM role for the Step Functions state machine."""
        role = iam.Role(
            self,
            "StateMachineRole",
            assumed_by=iam.ServicePrincipal("states.amazonaws.com"),
            description="Execution role for TransformationWorkflow state machine",
        )

        role.add_to_policy(
            iam.PolicyStatement(
                sid="InvokeLambda",
                actions=["lambda:InvokeFunction"],
                resources=[lambda_fn.function_arn, f"{lambda_fn.function_arn}:*"],
            )
        )

        role.add_to_policy(
            iam.PolicyStatement(
                sid="PutEvents",
                actions=["events:PutEvents"],
                resources=[event_bus.event_bus_arn],
            )
        )

        role.add_to_policy(
            iam.PolicyStatement(
                sid="CloudWatchLogs",
                actions=[
                    "logs:CreateLogDelivery",
                    "logs:GetLogDelivery",
                    "logs:UpdateLogDelivery",
                    "logs:DeleteLogDelivery",
                    "logs:ListLogDeliveries",
                    "logs:PutLogEvents",
                    "logs:PutResourcePolicy",
                    "logs:DescribeResourcePolicies",
                    "logs:DescribeLogGroups",
                ],
                resources=["*"],
            )
        )

        role.add_to_policy(
            iam.PolicyStatement(
                sid="XRayTracing",
                actions=["xray:PutTraceSegments", "xray:PutTelemetryRecords", "xray:GetSamplingRules"],
                resources=["*"],
            )
        )

        return role


# ── App entry point ───────────────────────────────────────────────────────────
app = cdk.App()

env_name = app.node.try_get_context("env") or "staging"
account = os.environ.get("CDK_DEFAULT_ACCOUNT", "123456789012")
region = os.environ.get("CDK_DEFAULT_REGION", "eu-west-2")

TransformationPlatformStack(
    app,
    "TransformationPlatformStack",
    env=cdk.Environment(account=account, region=region),
    description=f"AWS Serverless Transformation Platform ({env_name})",
)

app.synth()
