from airflow import DAG
from airflow.providers.amazon.aws.operators.emr import EmrCreateJobFlowOperator, EmrAddStepsOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
import pendulum
import os

local_tz = pendulum.timezone("Asia/Kolkata")

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": days_ago(0),
    "timezone": local_tz,
}

dag = DAG(
    "FINALDAG",
    default_args=default_args,
    description="DAG to create an EMR cluster and submit Spark steps",
    schedule_interval="3 9 * * *",
    tags=["emr", "spark"],
    catchup=False,
)

# Read important values from environment variables (set these in Airflow environment/Connections/Variables)
LOG_BUCKET = os.getenv("LOG_BUCKET", "<your-log-bucket>")
S3_BUCKET = os.getenv("S3_BUCKET", "<your-bucket>")
EMR_RELEASE_LABEL = os.getenv("EMR_RELEASE_LABEL", "emr-7.1.0")
EMR_SERVICE_ROLE = os.getenv("EMR_SERVICE_ROLE", "<EMR-Service-Role-ARN>")
EMR_JOBFLOW_ROLE = os.getenv("EMR_JOBFLOW_ROLE", "<EMR-JobFlow-Role>")
EC2_KEYNAME = os.getenv("EC2_KEYNAME", "<ec2-keypair>")
EC2_SUBNET = os.getenv("EC2_SUBNET", "<subnet-id>")
MASTER_SG = os.getenv("MASTER_SG", "<master-sg>")
SLAVE_SG = os.getenv("SLAVE_SG", "<slave-sg>")

JOB_FLOW_OVERRIDES = {
    "Name": "prod-cluster",
    "LogUri": f"s3://{LOG_BUCKET}/elasticmapreduce",
    "ReleaseLabel": EMR_RELEASE_LABEL,
    # Use env vars for all ARNs/role names
    "ServiceRole": EMR_SERVICE_ROLE,
    "Instances": {
        "InstanceGroups": [
            {
                "Name": "Primary",
                "Market": "ON_DEMAND",
                "InstanceRole": "MASTER",
                "InstanceType": "m5.xlarge",
                "InstanceCount": 1,
                "EbsConfiguration": {
                    "EbsBlockDeviceConfigs": [
                        {
                            "VolumeSpecification": {"VolumeType": "gp2", "SizeInGB": 32},
                            "VolumesPerInstance": 2,
                        }
                    ]
                },
            }
        ],
        "Ec2KeyName": EC2_KEYNAME,
        "Ec2SubnetId": EC2_SUBNET,
        "EmrManagedMasterSecurityGroup": MASTER_SG,
        "EmrManagedSlaveSecurityGroup": SLAVE_SG,
        "KeepJobFlowAliveWhenNoSteps": True,
        "TerminationProtected": False,
    },
    "Applications": [{"Name": "Hadoop"}, {"Name": "Spark"}],
    "VisibleToAllUsers": True,
    "JobFlowRole": EMR_JOBFLOW_ROLE,
    "Tags": [{"Key": "env", "Value": os.getenv("ENV", "prod")}],
    "ScaleDownBehavior": "TERMINATE_AT_TASK_COMPLETION",
    "AutoTerminationPolicy": {"IdleTimeout": int(os.getenv("EMR_IDLE_TIMEOUT", "60"))},
}

SPARK_STEPS = [
    {
        "Name": "s3Job",
        "ActionOnFailure": "CONTINUE",
        "HadoopJarStep": {
            "Jar": "command-runner.jar",
            "Args": [
                "spark-submit",
                "--deploy-mode", "client",
                "--master",
                "local[*]",
                f"s3://{S3_BUCKET}/pyfiles/s3.py",
            ],
        },
    },
    {
        "Name": "SnowJob",
        "ActionOnFailure": "CONTINUE",
        "HadoopJarStep": {
            "Jar": "command-runner.jar",
            "Args": [
                "spark-submit",
                "--deploy-mode",
                "client",
                "--packages",
                "net.snowflake:spark-snowflake_2.12:3.1.1",
                "--master",
                "local[*]",
                f"s3://{S3_BUCKET}/pyfiles/snow.py",
            ],
        },
    },
    {
        "Name": "MasterJob",
        "ActionOnFailure": "CONTINUE",
        "HadoopJarStep": {
            "Jar": "command-runner.jar",
            "Args": [
                "spark-submit",
                "--deploy-mode",
                "client",
                "--packages",
                "net.snowflake:spark-snowflake_2.12:3.1.1",
                "--master",
                "local[*]",
                f"s3://{S3_BUCKET}/pyfiles/master.py",
            ],
        },
    },
]

create_emr_cluster = EmrCreateJobFlowOperator(
    task_id="create_emr_cluster",
    job_flow_overrides=JOB_FLOW_OVERRIDES,
    aws_conn_id=os.getenv("AWS_CONN_ID", "aws_default"),
    region_name=os.getenv("AWS_REGION", "ap-south-1"),
    dag=dag,
)

add_spark_steps = EmrAddStepsOperator(
    task_id="add_spark_steps",
    job_flow_id="{{ task_instance.xcom_pull(task_ids='create_emr_cluster', key='return_value') }}",
    aws_conn_id=os.getenv("AWS_CONN_ID", "aws_default"),
    steps=SPARK_STEPS,
    dag=dag,
)

create_emr_cluster >> add_spark_steps
