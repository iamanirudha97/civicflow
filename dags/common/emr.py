"""EMR Serverless operator with a working failure path.

The Amazon provider on MWAA (9.34.0) has a bug in deferrable mode: when the
job fails or the wait times out, the trigger sends
{"status": "failure", "message": ...} without "job_details", and the
operator's execute_complete raises KeyError('job_details'). The task still
fails, but the alert hides the EMR error and the job id, and a job that
outlived the wait is never cancelled.

This subclass remembers the job id in XCom before deferring (execute_complete
runs in a fresh operator, so self.job_id is gone by then), and on any
non-success event cancels the job and fails with the job id and EMR's message.
"""

from typing import Any

from airflow.providers.amazon.aws.operators.emr import EmrServerlessStartJobOperator
from airflow.sdk.exceptions import AirflowException, TaskDeferred

JOB_ID_XCOM_KEY = "emr_job_run_id"


class EmrServerlessJobOperator(EmrServerlessStartJobOperator):

    def execute(self, context, event: dict[str, Any] | None = None):
        try:
            return super().execute(context, event)
        except TaskDeferred:
            if self.job_id:
                context["ti"].xcom_push(key=JOB_ID_XCOM_KEY, value=self.job_id)
            raise

    def execute_complete(self, context, event: dict[str, Any] | None = None):
        if event and event.get("status") == "success":
            return super().execute_complete(context, event)

        ti = context["ti"]
        job_id = (event or {}).get("job_details", {}).get("job_id") or ti.xcom_pull(
            task_ids=ti.task_id, key=JOB_ID_XCOM_KEY, map_indexes=ti.map_index
        )
        message = (event or {}).get("message", "no event received")

        if job_id:
            # Already-finished jobs reject the cancel; that is expected.
            try:
                self.hook.conn.cancel_job_run(
                    applicationId=self.application_id, jobRunId=job_id
                )
                self.log.info("Cancelled EMR Serverless job %s", job_id)
            except Exception as error:  # noqa: BLE001
                self.log.info("Job %s not cancelled (likely already finished): %s", job_id, error)

        raise AirflowException(f"EMR Serverless job {job_id} failed: {message}")
