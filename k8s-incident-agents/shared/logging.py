import contextvars
import logging

incident_id_var = contextvars.ContextVar("incident_id", default="-")


class IncidentLogFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.incident_id = incident_id_var.get()
        return True


def configure_logging() -> None:
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    formatter = logging.Formatter(
        "%(asctime)s incident_id=%(incident_id)s %(levelname)s %(name)s %(message)s"
    )
    if not root.handlers:
        root.addHandler(logging.StreamHandler())
    for handler in root.handlers:
        if not any(isinstance(item, IncidentLogFilter) for item in handler.filters):
            handler.addFilter(IncidentLogFilter())
        handler.setFormatter(formatter)


def set_incident_id(incident_id: str) -> contextvars.Token:
    return incident_id_var.set(incident_id)


def reset_incident_id(token: contextvars.Token) -> None:
    incident_id_var.reset(token)
