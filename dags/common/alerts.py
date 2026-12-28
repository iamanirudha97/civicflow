import logging

log = logging.getLogger(__name__)


def alert_on_failure(context) -> None:
    """Failure alert path: one greppable ERROR line per failed task try.

    On MWAA, task logs ship to CloudWatch, so a metric filter or a search
    for "NYC311_ALERT" finds every failure.
    """

    ti = context["ti"]

    log.error(
        "NYC311_ALERT task failed | dag=%s task=%s map_index=%s run_id=%s "
        "try=%s exception=%r",
        ti.dag_id,
        ti.task_id,
        getattr(ti, "map_index", -1),
        ti.run_id,
        ti.try_number,
        context.get("exception"),
    )
