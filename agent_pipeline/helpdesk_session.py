from dataclasses import dataclass


@dataclass
class InvestigationSession:
    request_id: str
    finding: dict | None = None
