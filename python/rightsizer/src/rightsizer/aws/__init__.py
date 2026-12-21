"""AWS SageMaker AI & AWS Batch integration (aws.md).

Stdlib-only at import time; ``boto3`` / ``botocore`` are imported lazily inside
``install()`` and live importer/submit helpers.
"""

from __future__ import annotations

from . import batch, sagemaker
from ._catalog import aws_batch_ec2_catalog, aws_fargate_combos, is_legal_fargate_combo, sagemaker_catalog
from ._hook import attach_client, install, size_batch_params, size_sagemaker_params, uninstall
from ._importer import import_batch, import_batch_jobs, import_sagemaker, import_sagemaker_jobs
from ._patterns import batch_key, classify_failure, sagemaker_key, strip_sdk_job_suffix

__all__ = [
    "attach_client",
    "aws_batch_ec2_catalog",
    "aws_fargate_combos",
    "batch",
    "batch_key",
    "classify_failure",
    "import_batch",
    "import_batch_jobs",
    "import_sagemaker",
    "import_sagemaker_jobs",
    "install",
    "is_legal_fargate_combo",
    "sagemaker",
    "sagemaker_catalog",
    "sagemaker_key",
    "size_batch_params",
    "size_sagemaker_params",
    "strip_sdk_job_suffix",
    "uninstall",
]
