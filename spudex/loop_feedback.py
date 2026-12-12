from pathlib import Path
from typing import Any, Dict, List, Optional


def execution_settings_summary(settings: Dict[str, Any]) -> Dict[str, bool]:
    full_access = bool(settings.get("full_access"))
    policy_enabled = not full_access and bool(settings.get("policy_enabled", True))
    return {
        "full_access": full_access,
        "policy_enabled": policy_enabled,
        "policy_disabled": full_access,
        "allow_host_package_managers": bool(settings.get("allow_host_package_managers")),
        "allow_package_tool_installs": bool(settings.get("allow_installs")),
        "allow_network": bool(settings.get("allow_network")),
    }


def _argv_list(value: Any) -> List[str]:
    if isinstance(value, (list, tuple)):
        return [str(item) for item in value if str(item or "").strip()]
    return []


def _executable(argv: List[str]) -> str:
    if not argv:
        return ""
    return Path(str(argv[0] or "")).name


def command_failure_context(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    missing: List[Dict[str, Any]] = []
    latest = {}
    for row in rows:
        if not isinstance(row, dict) or ("argv" not in row and row.get("action") != "verify"):
            continue
        argv = _argv_list(row.get("argv"))
        error = row.get("error") if isinstance(row.get("error"), dict) else {}
        item = {
            "attempt": row.get("attempt"),
            "argv": argv,
            "executable": str(error.get("executable") or _executable(argv) or "").strip(),
            "destination": row.get("destination") or "",
            "ok": bool(row.get("ok")),
            "status": str(row.get("status") or "").strip(),
            "returncode": row.get("returncode"),
            "error_code": str(error.get("code") or "").strip(),
            "message": str(error.get("message") or "").strip(),
        }
        if item["error_code"] == "executable_not_found":
            missing.append(item)
        latest = item
    return {
        "missing_executables": missing[-8:],
        "latest_attempt": latest,
    }


def recorded_command_failure(row: Dict[str, Any]) -> str:
    label = "Verification" if row.get("verification") else "Command"
    destination = row.get("destination")
    if destination:
        label += f" on {destination}"
    code = row.get("returncode")
    detail = (row.get("error") or {}).get("message")
    if code is None:
        return str(detail or f"{label} did not return an exit status.")
    statement = f"{label} exited with code {code}."
    if detail:
        return f"{statement} {detail}"
    if not row.get("stderr"):
        return f"{statement} It returned no error output."
    return statement


def repeated_missing_executable(argv: List[str], rows: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    current = _executable(argv)
    if not current:
        return None
    for row in reversed(rows):
        if not isinstance(row, dict):
            continue
        row_argv = _argv_list(row.get("argv"))
        if bool(row.get("ok")) and row_argv and _executable(row_argv) != current:
            return None
        error = row.get("error") if isinstance(row.get("error"), dict) else {}
        row_executable = str(error.get("executable") or _executable(row_argv) or "").strip()
        if str(error.get("code") or "") == "executable_not_found" and row_executable == current:
            return {
                "code": "repeated_missing_executable",
                "executable": current,
                "argv": list(argv),
                "message": (
                    f"Executable '{current}' was already reported missing. "
                    "Install the tool first or choose a different built-in/Python fallback before retrying it."
                ),
            }
    return None
