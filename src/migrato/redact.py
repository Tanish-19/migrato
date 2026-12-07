import logging
import re


def redact(message, cfg=None):
    text = str(message)
    text = re.sub(r"(?i)([a-z][a-z0-9+.-]*://)[^\s/@]+@", r"\1[redacted]@", text)
    text = re.sub(r"""(?i)((?:password|passwd|pwd|secret|token)\s*[:=]\s*)(?:"[^"]*"|'[^']*'|[^\s,;]+)""",
                  r"\1[redacted]", text)
    text = re.sub(r"(?im)^(DETAIL|CONTEXT):.*$", r"\1: [redacted]", text)
    text = re.sub(r"(?i)(Duplicate entry )'[^']*'", r"\1'[redacted]'", text)
    if cfg:
        for side in ("source", "target"):
            try:
                password = cfg.credentials(side)["password"]
            except (KeyError, TypeError, ValueError, RuntimeError):
                continue
            if password:
                text = text.replace(password, "[redacted]")
    return text


class SafeFormatter(logging.Formatter):
    def __init__(self, cfg):
        super().__init__("%(asctime)s %(levelname)s %(message)s")
        self.cfg = cfg

    def format(self, record):
        return redact(super().format(record), self.cfg)


def safe_data(value, cfg):
    if isinstance(value, dict):
        return {key: safe_data(
            [{field: row[field] for field in ("table", "type") if field in row} for row in item]
            if key == "discrepancies" and isinstance(item, list) else item, cfg)
            for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [safe_data(item, cfg) for item in value]
    return redact(value, cfg) if isinstance(value, str) else value
