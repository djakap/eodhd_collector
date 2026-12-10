"""Report an incomplete run after its flow has logged the result."""


def raise_if_incomplete(flow_name: str, reasons: list[str]) -> None:
    if reasons:
        raise RuntimeError(
            f"RUN TIDAK LENGKAP — {flow_name}: {' ; '.join(reasons)}. "
            "Data yang sudah ditulis tetap ada."
        )
