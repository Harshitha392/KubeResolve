import logging
from contextvars import ContextVar

incident_id_var: ContextVar[str] = ContextVar("incident_id", default="-")


class IncidentIdFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.incident_id = incident_id_var.get()
        return True


def setup_logging(service: str) -> None:
    handler = logging.StreamHandler()
    handler.addFilter(IncidentIdFilter())
    handler.setFormatter(logging.Formatter(
        f"%(asctime)s %(levelname)s {service} incident=%(incident_id)s %(name)s: %(message)s"
    ))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(logging.INFO)
