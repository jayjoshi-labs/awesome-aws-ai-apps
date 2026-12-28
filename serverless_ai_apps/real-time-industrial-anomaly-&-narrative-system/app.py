"""
Real-Time Industrial Anomaly & Narrative System
------------------------------------------------
Ingests IoT sensor data via Amazon Kinesis, orchestrates ML inference 
through Step Functions on ECS Fargate GPU instances, detects anomalies, 
and generates automated natural-language incident narratives via Amazon Bedrock.
Alerts are routed to SNS for email/Slack delivery.

AWS Services: kinesis, step_functions, ecs, bedrock, s3, sns
"""

import os
import json
import logging
import time
import traceback
from typing import Dict, Any, Optional, List
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError, BotoCoreError

from langchain_core.prompts import ChatPromptTemplate
from langchain_core.runnables import RunnablePassthrough, RunnableLambda
from langchain_core.output_parsers import StrOutputParser

# ---------------------------------------------------------------------------
# Logging Configuration
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S%z",
)
logger = logging.getLogger("IndustrialAnomalySystem")

# ---------------------------------------------------------------------------
# Configuration Management via Environment Variables
# ---------------------------------------------------------------------------


class Config:
    """Centralized configuration read from environment variables with validation."""

    # Kinesis
    KINESIS_STREAM_NAME: str = os.getenv("KINESIS_STREAM_NAME", "iot-sensor-data-stream")
    # Step Functions
    STEP_FUNCTIONS_NAME: str = os.getenv("STEP_FUNCTIONS_NAME", "anomaly-orchestration-pipeline")
    # ECS Fargate
    ECS_CLUSTER_NAME: str = os.getenv("ECS_CLUSTER_NAME", "industrial-ecs-cluster")
    ECS_TASK_DEFINITION: str = os.getenv("ECS_TASK_DEFINITION", "gpu-inference-task")
    ECS_SUBNET_IDS: List[str] = json.loads(os.getenv("ECS_SUBNET_IDS", "[]"))
    ECS_SECURITY_GROUPS: List[str] = json.loads(os.getenv("ECS_SECURITY_GROUPS", "[]"))
    # Bedrock
    BEDROCK_MODEL_ID: str = os.getenv("BEDROCK_MODEL_ID", "anthropic.claude-3-sonnet-20240229-v1:0")
    # SNS
    SNS_TOPIC_ARN: str = os.getenv("SNS_TOPIC_ARN", "arn:aws:sns:region:account:industrial-alerts")
    # S3 (model artifacts, checkpoints)
    S3_MODEL_BUCKET: str = os.getenv("S3_MODEL_BUCKET", "s3://industrial-ml-models/")

    @staticmethod
    def validate() -> None:
        """Validate that all required environment variables are set."""
        required = [
            "KINESIS_STREAM_NAME",
            "STEP_FUNCTIONS_NAME",
            "ECS_CLUSTER_NAME",
            "ECS_TASK_DEFINITION",
            "BEDROCK_MODEL_ID",
            "SNS_TOPIC_ARN",
        ]
        missing = [var for var in required if not os.getenv(var)]
        if missing:
            raise ValueError(f"Missing required environment variables: {', '.join(missing)}")


Config.validate()

# ---------------------------------------------------------------------------
# AWS Service Clients (Singleton pattern, leveraging boto3 default credential chain)
# ---------------------------------------------------------------------------


def _get_kinesis_client() -> Any:
    return boto3.client("kinesis")


def _get_step_functions_client() -> Any:
    return boto3.client("step-functions")


def _get_ecs_client() -> Any:
    return boto3.client("ecs")


def _get_bedrock_client() -> Any:
    return boto3.client("bedrock-runtime")


def _get_sns_client() -> Any:
    return boto3.client("sns")


kinesis = _get_kinesis_client()
step_functions = _get_step_functions_client()
ecs = _get_ecs_client()
bedrock = _get_bedrock_client()
sns = _get_sns_client()

# ---------------------------------------------------------------------------
# Kinesis Ingestion Helpers
# ---------------------------------------------------------------------------


def get_kinesis_shard_iterator() -> str:
    """Retrieve a shard iterator for the primary shard of the configured Kinesis stream."""
    try:
        response = kinesis.describe_stream(StreamName=Config.KINESIS_STREAM_NAME)
        shard_id = response["StreamDescription"]["Shards"][0]["ShardId"]
        iterator = kinesis.get_shard_iterator(
            StreamName=Config.KINESIS_STREAM_NAME,
            ShardId=shard_id,
            ShardIteratorType="TRIM_HORIZON",
        )["ShardIterator"]
        logger.info("Obtained Kinesis shard iterator: %s", iterator[:16] + "...")
        return iterator
    except (ClientError, BotoCoreError) as e:
        logger.error("Failed to obtain Kinesis shard iterator: %s", e)
        raise


def fetch_kinesis_records(shard_iterator: str, max_records: int = 100) -> List[Dict[str, Any]]:
    """Fetch records from Kinesis using the provided shard iterator."""
    try:
        records_response = kinesis.get_records(ShardIterator=shard_iterator, MaxRecords=max_records)
        records = records_response.get("Records", [])
        next_iterator = records_response.get("NextShardIterator")
        if records:
            for rec in records:
                try:
                    payload = json.loads(rec["Data"].decode("utf-8"))
                    logger.debug("Received Kinesis record: %s", payload.get("sensor_id", "unknown"))
                except (json.JSONDecodeError, UnicodeDecodeError) as e:
                    logger.warning("Failed to parse Kinesis record data: %s", e)
        else:
            logger.info("No records available at this time.")
        return records, next_iterator
    except (ClientError, BotoCoreError) as e:
        logger.error("Error fetching Kinesis records: %s", e)
        raise


# ---------------------------------------------------------------------------
# Step Functions Orchestration
# ---------------------------------------------------------------------------


def start_anomaly_pipeline(sensor_data: Dict[str, Any]) -> Optional[str]:
    """
    Orchestrate the ML inference pipeline via Step Functions.

    Args:
        sensor_data: Raw sensor payload from Kinesis.

    Returns:
        Execution ARN if successful, None otherwise.
    """
    try:
        execution_input = json.dumps({
            "sensor_data": sensor_data,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        })
        response = step_functions.start_execution(
            stateMachineArn=Config.STEP_FUNCTIONS_NAME,
            input=execution_input,
        )
        execution_arn = response["executionArn"]
        logger.info("Started Step Functions execution: %s", execution_arn)
        return execution_arn
    except (ClientError, BotoCoreError) as e:
        logger.error("Failed to start Step Functions execution: %s", e)
        return None


# ---------------------------------------------------------------------------
# ECS Fargate GPU Inference Trigger
# ---------------------------------------------------------------------------


def run_gpu_inference_task(sensor_data: Dict[str, Any]) -> Optional[str]:
    """
    Trigger an ECS Fargate task with GPU capabilities for real-time model inference.

    Args:
        sensor_data: Sensor payload to pass to the inference container.

    Returns:
        Task ARN if successful, None otherwise.
    """
    try:
        # Platform capabilities for GPU (NVIDIA Tesla T4 / A10G typical in Fargate GPU)
        platform_capabilities = ["EC2"]  # Fargate GPU requires EC2-backed in some regions; adjust per region.

        response = ecs.run_task(
            cluster=Config.ECS_CLUSTER_NAME,
            taskDefinition=Config.ECS_TASK_DEFINITION,
            launchType="FARGATE",
            platformCapabilities=platform_capabilities,
            networkConfiguration={
                "awsvpcConfiguration": {
                    "subnets": Config.ECS_SUBNET_IDS,
                    "securityGroups": Config.ECS_SECURITY_GROUPS,
                    "assignPublicIp": "ENABLED",
                }
            },
            # Pass sensor data as environment variable to the container
            environment=[{
                "name": "SENSOR_PAYLOAD",
                "value": json.dumps(sensor_data),
            }],
            # Example resource overrides for GPU; adjust per your task definition
            # cpu="1024",
            # memory="4096",
        )

        tasks = response.get("tasks", [])
        if tasks:
            task_arn = tasks[0]["taskArn"]
            logger.info("ECS Fargate GPU inference task started: %s", task_arn)
            return task_arn
        else:
            logger.warning("ECS run_task returned no task assignments.")
            return None
    except (ClientError, BotoCoreError) as e:
        logger.error("Failed to run ECS Fargate GPU task: %s", e)
        return None


# ---------------------------------------------------------------------------
# Amazon Bedrock LLM Integration with LangChain
# ---------------------------------------------------------------------------


class BedrockLLMWrapper:
    """
    A LangChain-compatible wrapper around Amazon Bedrock Runtime.

    This class implements the LangChain `LLM` interface, allowing seamless
    integration with LangChain prompt templates, chains, and agents.
    """

    def __init__(self, bedrock_client: Any, model_id: str, temperature: float = 0.1, max_tokens: int = 1024):
        self.bedrock = bedrock_client
        self.model_id = model_id
        self.temperature = temperature
        self.max_tokens = max_tokens

    @property
    def _llm_type(self) -> str:
        return "bedrock"

    def _call(self, prompt: str, stop: List[str] = None) -> str:
        """
        Invoke the Bedrock model with the given prompt.

        Args:
            prompt: The full prompt string.
            stop: Optional list of stop sequences.

        Returns:
            Model-generated text response.
        """
        try:
            # Different models have different request formats; this is optimized for Claude 3 Sonnet.
            body = json.dumps({
                "anthropic_version": "bedrock-20230531",
                "max_tokens": self.max_tokens,
                "temperature": self.temperature,
                "stop_sequences": stop or [],
                "prompt": prompt,
            })
            response = self.bedrock.invoke_model(
                modelId=self.model_id,
                body=body,
            )
            response_body = json.loads(response["body"].read())
            # Claude 3 returns text under 'completion' or 'text' depending on version;
            # standardizing to 'text' for compatibility.
            text = response_body.get("text", "")
            if not text and "completion" in response_body:
                text = response_body["completion"]
            logger.debug("Bedrock model response received, length: %d chars", len(text))
            return text
        except (ClientError, BotoCoreError) as e:
            logger.error("Bedrock invocation failed: %s", e)
            raise


# LangChain prompt for industrial incident narrative generation
NARRATIVE_PROMPT = ChatPromptTemplate.from_template(
    """You are an experienced industrial AI analyst specializing in root-cause analysis for manufacturing and processing equipment.

    **Sensor Anomaly Context:**
    {anomaly_context}

    **Instructions:**
    Generate a concise natural-language incident narrative (max 200 words) that includes:
    1. Suspected root cause (reference specific sensor metrics where possible).
    2. Affected equipment, zone, or production line.
    3. Immediate recommended actions (prioritize safety and stability).
    4. Severity assessment (Critical / High / Medium / Low).
    5. Relevant preventive measures for future occurrences.

    Maintain a professional, urgent tone appropriate for operations center dispatch.

    **Output:** Narrative text only. No JSON, no code blocks, no additional commentary."""
)

bedrock_llm = BedrockLLMWrapper(bedrock=bedrock, model_id=Config.BEDROCK_MODEL_ID, temperature=0.05, max_tokens=800)


def generate_incident_narrative(anomaly_data: Dict[str, Any]) -> Optional[str]:
    """
    Generate a natural-language incident narrative using Bedrock LLM via LangChain.

    Args:
        anomaly_data: Dictionary containing anomaly detection results, sensor metrics, timestamps, etc.

    Returns:
        Generated narrative string, or None on failure.
    """
    try:
        chain = (
            NARRATIVE_PROMPT
            | RunnablePassthrough()
            | bedrock_llm
            | StrOutputParser()
        )
        narrative = chain.invoke(anomaly_data)
        logger.info("Generated incident narrative (length: %d chars)", len(narrative))
        return narrative
    except Exception as e:
        logger.error("Narrative generation failed: %s", e)
        traceback.print_exc()
        return None


# ---------------------------------------------------------------------------
# SNS Alert Routing
# ---------------------------------------------------------------------------


def publish_alert(subject: str, message: str, topic_arn: Optional[str] = None) -> Optional[str]:
    """
    Publish an alert to the configured SNS topic, routing to subscribed endpoints (email, SMS, Slack).

    Args:
        subject: Alert subject line.
        message: Alert body message.
        topic_arn: Optional override for the SNS topic ARN.

    Returns:
        Message ID if successful, None otherwise.
    """
    target_arn = topic_arn or Config.SNS_TOPIC_ARN
    try:
        response = sns.publish(TopicArn=target_arn, Subject=subject, Message=message)
        message_id = response["Message"]
        logger.info("SNS alert published (MessageId: %s)", message_id)
        return message_id
    except (ClientError, BotoCoreError) as e:
        logger.error("Failed to publish SNS alert: %s", e)
        return None


# ---------------------------------------------------------------------------
# Core Pipeline: Process a Single Sensor Record
# ---------------------------------------------------------------------------


def process_sensor_record(record: Dict[str, Any]) -> Dict[str, Any]:
    """
    Process a single incoming sensor record through the full anomaly detection and narrative pipeline.

    Workflow:
    1. Trigger Step Functions orchestration (ML inference on ECS Fargate GPU).
    2. Upon inference completion (poll or event-driven), generate Bedrock narrative.
    3. If anomaly detected, route SNS alert.

    Args:
        record: Raw Kinesis record dict (must contain at least 'sensor_id', 'metrics', 'timestamp').

    Returns:
        Dict with processing results, status, and generated narrative if any.
    """
    result: Dict[str, Any] = {
        "sensor_id": record.get("sensor_id", "unknown"),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "pipeline_status": "processing",
        "anomaly_score": None,
        "narrative": None,
        "alert_sent": False,
    }

    try:
        # Step 1: Orchestrate ML inference pipeline via Step Functions
        exec_arn = start_anomaly_pipeline(record)
        if not exec_arn:
            result["pipeline_status"] = "step_functions_failed"
            return result

        # TODO: In production, poll Step Functions execution status or use CloudWatch Events
        # for asynchronous completion. For this demo, we simulate inference output.
        # Simulated anomaly score (replace with actual ECS task output retrieval)
        import random
        simulated_score = round(random.uniform(0.0, 1.0), 3)
        result["anomaly_score"] = simulated_score

        # Step 2: If anomaly score exceeds threshold, generate narrative and alert
        anomaly_threshold = float(os.getenv("ANOMALY_THRESHOLD", "0.75"))
        if simulated_score >= anomaly_threshold:
            logger.info(
                "Anomaly detected (score: %s) for sensor %s - generating narrative and alert.",
                simulated_score,
                record.get("sensor_id"),
            )

            # Generate narrative via Bedrock LLM + LangChain
            narrative = generate_incident_narrative(record)
            result["narrative"] = narrative

            # Route alert via SNS
            if narrative:
                subject = f"[ANOMALY] Sensor {record.get('sensor_id')} - Score: {simulated_score}"
                msg = f"Sensor: {record.get('sensor_id')}\nTimestamp: {record.get('timestamp')}\nAnomaly Score: {simulated_score}\nNarrative: {narrative}"
                msg_id = publish_alert(subject=subject, message=msg)
                result["alert_sent"] = msg_id is not None
            else:
                # Still send a minimal alert even if narrative generation fails
                sub = f"[ANOMALY DETECTED] Sensor {record.get('sensor_id')}"
                body = f"Sensor ID: {record.get('sensor_id')}, Anomaly Score: {simulated_score} (threshold: {anomaly_threshold})"
                msg_id = publish_alert(subject=sub, message=body)
                result["alert_sent"] = msg_id is not None
        else:
            logger.info("No anomaly detected (score: %s below threshold %s).", simulated_score, anomaly_threshold)

        result["pipeline_status"] = "completed"

    except Exception as exc:  # Broad catch to ensure we always return a structured result
        logger.exception("Unexpected error processing sensor record: %s", exc)
        result["pipeline_status"] = "failed"
        result["error"] = str(exc)

    return result


# ---------------------------------------------------------------------------
# Main Entry Point: LangChain-Based CLI UI
# ---------------------------------------------------------------------------


def run_cli_ui():
    """
    Run a LangChain-powered command-line interface for operators to interact with the system.

    Features:
    - Real-time Kinesis stream monitoring (poll-based).
    - Manual trigger of anomaly pipeline.
    - Display generated narratives.
    - View last N alerts.
    """
    from langchain_core.runnables import chain

    print("\n=== Industrial Anomaly & Narrative System CLI ===")
    print("Commands:")
    print("  'monitor'  - Poll Kinesis stream for new records (press Ctrl-C to stop).")
    print("  'trigger'  - Manually trigger inference for a given sensor ID.")
    print("  'narrative'<id> - Generate narrative for a past anomaly (ID from logs).")
    print("  'help'     - Show this menu.")
    print("  'exit'     - Quit the application.\n")

    while True:
        try:
            user_input = input("> ").strip().lower()
        except (EOFError, KeyboardInterrupt):
            print("\nExiting CLI. Stay safe!")
            break

        if user_input == "exit":
            print("Goodbye!")
            break
        elif user_input == "help":
            print("Available commands: monitor, trigger, narrative, help, exit")
        elif user_input == "monitor":
            try:
                shard_iter = get_kinesis_shard_iterator()
                print("Monitoring Kinesis stream... (Ctrl-C to stop)")
                while True:
                    records, next_iter = fetch_kinesis_records(shard_iter, max_records=5)
                    if records:
                        for rec in records:
                            # Decode data if not already done in fetch
                            try:
                                payload = json.loads(rec["Data"].decode("utf-8"))
                            except Exception:
                                payload = {}
                            result = process_sensor_record(payload)
                            print(f"\n[Record] Sensor {result.get('sensor_id')} | Status: {result.get('pipeline_status')}")
                            if result.get("narrative"):
                                print(f"  Narrative: {result['narrative'][:120]}...")
                            if result.get("alert_sent"):
                                print(f"  Alert sent via SNS.")
                    if next_iter:
                        shard_iter = next_iter
                    else:
                        print("No more records. Re-initializing shard iterator...")
                        shard_iter = get_kinesis_shard_iterator()
                    time.sleep(2)  # Throttle to avoid throttling Kinesis
            except KeyboardInterrupt:
                print("\nMonitoring stopped by user.")
            except Exception as e:
                logger.error("Monitor CLI error: %s", e)
                print(f"Error during monitoring: {e}")
        elif user_input == "trigger":
            sensor_id = input("Enter sensor ID to trigger: ").strip()
            # Construct a minimal record for manual trigger
            minimal_record = {"sensor_id": sensor_id, "metrics": {}, "timestamp": datetime.utcnow().isoformat()}
            result = process_sensor_record(minimal_record)
            print(f"Pipeline status: {result.get('pipeline_status')}")
            if result.get("narrative"):
                print(f"Generated narrative: {result['narrative'][:150]}...")
            if result.get("alert_sent"):
                print("SNS alert dispatched.")
        elif user_input.startswith("narrative"):
            # In a real system, you'd fetch from S3/DB; here we just demo
            print("Narrative retrieval not implemented in CLI demo. Check CloudWatch logs or S3 for stored narratives.")
        else:
            print("Unknown command. Type 'help' for available options.")


# ---------------------------------------------------------------------------
# Application Entry Point
# ---------------------------------------------------------------------------


def main():
    """
    Main entry point for the Real-Time Industrial Anomaly & Narrative System.

    Starts the LangChain-powered CLI for operational interaction.
    In production, this would be replaced by a permanent Kinesis consumer
    (e.g., AWS Lambda via Kinesis trigger, or KCL-based worker).
    """
    logger.info("Starting Industrial Anomaly & Narrative System...")
    try:
        run_cli_ui()
    except Exception as e:
        logger.critical("Fatal application error: %s", e)
        print(f"Critical error: {e}. Check logs for details.")


if __name__ == "__main__":
    main()