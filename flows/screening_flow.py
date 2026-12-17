"""Produce the daily screening report through the LITE-003 engine interface."""

from datetime import datetime

from prefect import flow, get_run_logger
from prefect.runtime import flow_run

from config.universe import symbol_quarantine_statement, universe_statement
from flows.run_outcome import raise_if_incomplete
from utils import screening_engine
from utils.screening_report import (
    JAKARTA,
    EngineRun,
    build_report,
    validate_report,
    write_report,
)


def run_engine(as_of_bar: str, strategies: list[str] | None) -> EngineRun:
    return screening_engine.run_engine(as_of_bar, strategies)


def scheduled_as_of_bar(scheduled_start: datetime) -> str:
    if scheduled_start.utcoffset() is None:
        raise ValueError("scheduled start time has no time zone")
    return scheduled_start.astimezone(JAKARTA).date().isoformat()


@flow(name="Screening 1d")
def screening_1d_flow(
    as_of_bar: str | None = None,
    strategies: list[str] | None = None,
    report_dir: str = "/app/reports",
    rerun: bool = False,
) -> None:
    if as_of_bar is None:
        scheduled_start = flow_run.scheduled_start_time
        as_of_bar = scheduled_as_of_bar(scheduled_start)
        get_run_logger().info(
            "as_of_bar=%s source=scheduled_start_time scheduled=%s",
            as_of_bar, scheduled_start.isoformat(),
        )
    else:
        get_run_logger().info("as_of_bar=%s source=parameter", as_of_bar)
    universe = universe_statement()
    quarantine = symbol_quarantine_statement()

    engine_run = None
    engine_error = None
    try:
        engine_run = run_engine(as_of_bar, strategies)
    except Exception as error:
        engine_error = error

    report = build_report(
        as_of_bar=as_of_bar,
        generated_at=datetime.now(JAKARTA),
        universe=universe,
        quarantine=quarantine,
        requested_strategies=strategies,
        engine_run=engine_run,
        engine_error=engine_error,
    )
    validate_report(report)
    path = write_report(report, report_dir, rerun=rerun)
    status = report["status"]
    get_run_logger().info("Screening 1d status=%s signals=%d path=%s", status, len(report["signals"]), path)

    reasons = []
    if status == "FAILED":
        reasons.append("status FAILED")
    n_symbols_failed = report["data"]["n_symbols_failed"]
    if n_symbols_failed > 0:
        reasons.append(f"{n_symbols_failed} symbols failed in the engine")
    raise_if_incomplete("Screening 1d", reasons)
