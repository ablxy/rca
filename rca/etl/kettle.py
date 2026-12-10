"""Locate the logging configuration in an exported PDI job or transformation."""
from pathlib import Path
from xml.etree import ElementTree


def log_sources(path: Path):
    root = ElementTree.parse(path).getroot()
    result = {}
    for tag in ("job-log-table", "trans-log-table", "step-log-table", "jobentry-log-table"):
        node = root.find(".//" + tag)
        if node is None:
            continue
        result[tag] = {k: node.findtext(k) or "" for k in ("connection", "schema", "table")}
        result[tag]["fields"] = {f.findtext("id"): f.findtext("name") for f in node.findall("field")
                                 if f.findtext("enabled") == "Y"}
    return result
