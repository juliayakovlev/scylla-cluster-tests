#!/usr/bin/env python3

"""Unit tests for AWS cluster functionality."""

from unittest.mock import Mock, patch

import botocore.exceptions
import pytest

from sdcm.cluster_aws import _run_instances


def make_client_error(code: str, message: str = "") -> botocore.exceptions.ClientError:
    """Build a botocore ClientError with the given code."""
    error_response = {"Error": {"Code": code, "Message": message}}
    return botocore.exceptions.ClientError(error_response, "ReleaseAddress")


@pytest.fixture
def no_retry_backoff():
    """Make exponential_retry's backoff instant, so retry tests don't sleep for the whole budget."""
    with patch("tenacity.nap.time.sleep") as mock_sleep:
        yield mock_sleep


def test_run_instances_throttled_call_succeeds_on_retry(no_retry_backoff):
    """A RunInstances call that AWS throttles succeeds once the throttle clears."""
    ec2_service = Mock()
    throttle_error = make_client_error("RequestLimitExceeded", "Request limit exceeded.")
    ec2_service.create_instances.side_effect = [throttle_error, throttle_error, ["i-0123456789abcdef0"]]

    assert _run_instances(ec2_service, ImageId="ami-0e6e06e8d563755c2") == ["i-0123456789abcdef0"]
    assert ec2_service.create_instances.call_count == 3
    ec2_service.create_instances.assert_called_with(ImageId="ami-0e6e06e8d563755c2")


def test_run_instances_raises_throttle_error_when_retries_exhausted(no_retry_backoff):
    """A throttle that outlasts all attempts raises the original RequestLimitExceeded error."""
    ec2_service = Mock()
    ec2_service.create_instances.side_effect = make_client_error("RequestLimitExceeded", "Request limit exceeded.")

    with pytest.raises(botocore.exceptions.ClientError, match="RequestLimitExceeded"):
        _run_instances(ec2_service)

    assert ec2_service.create_instances.call_count == 5
    assert sum(call.args[0] for call in no_retry_backoff.call_args_list) == pytest.approx(75)


@pytest.mark.parametrize(
    "error_code", ["InsufficientInstanceCapacity", "InternalError"], ids=["capacity_error", "server_error"]
)
def test_run_instances_does_not_retry_other_errors(no_retry_backoff, error_code):
    """A capacity error fails at once, so the AZ fallback moves on to the next AZ in seconds."""
    ec2_service = Mock()
    ec2_service.create_instances.side_effect = make_client_error(error_code)

    with pytest.raises(botocore.exceptions.ClientError, match=error_code):
        _run_instances(ec2_service)

    assert ec2_service.create_instances.call_count == 1
    no_retry_backoff.assert_not_called()
