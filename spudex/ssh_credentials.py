"""Keep explicit SSH passwords out of Terminal transcripts and process arguments."""
from __future__ import annotations

import re
import shlex
from pathlib import Path
from typing import Any

REDACTED = "[redacted]"
_WORD = r"""(?:'(?:[^']*)'|"(?:\\.|[^"\\])*"|\\.|[^\s;|&<>'"\\])+"""
_SSHPASS = re.compile(rf"\bsshpass[ \t]+-p[ \t]*(?P<value>{_WORD})")
_ENV_PASSWORD = re.compile(rf"\bSSHPASS[ \t]*=[ \t]*(?P<value>{_WORD})")
_LABELED_PASSWORD = re.compile(rf"\b(?:ssh[ \t]+)?password(?:[ \t]+is[ \t]+|[ \t]*[:=][ \t]*)(?P<value>{_WORD})", re.I)


def _word_value(word: str) -> str:
    try:
        values = shlex.split(word)
        return values[0] if len(values) == 1 else ""
    except ValueError:
        return ""


def password_argument(argv: list[str], *, include_redacted: bool = False) -> tuple[int, str] | None:
    """Recognize direct sshpass -p VALUE and sshpass -pVALUE invocations."""
    if len(argv) < 3 or Path(argv[0]).name != "sshpass" or not argv[1].startswith("-p"):
        return None
    index = 2 if argv[1] == "-p" else 1
    value = argv[index] if index == 2 else argv[index][2:]
    return (index, value) if value and (include_redacted or value != REDACTED) else None


def explicit_passwords(text: str, *, user_input: bool = False) -> set[str]:
    patterns = [_SSHPASS, _ENV_PASSWORD]
    if user_input and re.search(r"\bssh\b", text, re.I):
        patterns.append(_LABELED_PASSWORD)
    passwords = {
        value for pattern in patterns for match in pattern.finditer(text)
        if (value := _word_value(match["value"])) and value != REDACTED
    }
    passwords.update(inline_logins(text).values())
    return passwords


def redact(value: Any, passwords: set[str]) -> Any:
    if isinstance(value, str):
        for pattern in (_SSHPASS, _ENV_PASSWORD):
            value = pattern.sub(
                lambda match: match[0][:match.start("value") - match.start()] + REDACTED,
                value,
            )
        for password in sorted(passwords, key=len, reverse=True):
            if value == "-p" + password:
                return "-p" + REDACTED
            # Preserve neighboring letters/digits when a short numeric secret
            # also occurs in an unrelated host, path or timestamp.
            value = re.sub(r"(?<!\w)" + re.escape(password) + r"(?!\w)", lambda _: REDACTED, value)
        return value
    if isinstance(value, (list, tuple)):
        return [redact(item, passwords) for item in value]
    if isinstance(value, dict):
        return {key: redact(item, passwords) for key, item in value.items()}
    return value


def _literal_shell_command(text: str) -> bool:
    quote = ""
    escaped = False
    for char in text:
        if escaped:
            escaped = False
        elif char == "\\" and quote != "'":
            escaped = True
        elif quote:
            if quote == char:
                quote = ""
            elif quote == '"' and char in "$`":
                return False
        elif char in "'\"":
            quote = char
        elif char in ";&|<>$`\r\n*?[]{}()~":
            return False
    return not quote and not escaped


_SSH_SWITCHES = {"-T", "-t", "-tt", "-n", "-q", "-4", "-6", "-v", "-vv", "-vvv"}
_SSH_OPTIONS_WITH_VALUE = {"-p", "-l", "-o", "-F", "-i", "-J", "-S", "-L", "-R", "-D"}


def ssh_invocation(argv: list[str]) -> list[str] | None:
    """Get the SSH client argv from a direct ssh or supported sshpass call."""
    wrapper = password_argument(argv, include_redacted=True)
    if wrapper:
        argv = argv[wrapper[0] + 1:]
    elif argv and Path(argv[0]).name == "sshpass" and len(argv) > 2 and argv[1] == "-e":
        argv = argv[2:]
    return argv if argv and Path(argv[0]).name == "ssh" else None


def split_ssh_command(ssh: list[str]) -> tuple[str, list[tuple[str, str]], list[str]] | None:
    """Split OpenSSH options, including options between destination and command."""
    options = []
    target = ""
    index = 1
    while index < len(ssh):
        word = ssh[index]
        if word == "--" and not target:
            index += 1
            if index == len(ssh):
                return None
            return ssh[index], options, ssh[index + 1:]
        if word in _SSH_SWITCHES:
            options.append((word, ""))
            index += 1
        elif word in _SSH_OPTIONS_WITH_VALUE:
            if index + 1 == len(ssh):
                return None
            options.append((word, ssh[index + 1]))
            index += 2
        elif word[:2] in _SSH_OPTIONS_WITH_VALUE and len(word) > 2:
            options.append((word[:2], word[2:]))
            index += 1
        elif word.startswith("-"):
            return None
        elif not target:
            target = word
            index += 1
        else:
            break
    return (target, options, ssh[index:]) if target else None


def ssh_command_destination(argv: list[str], command_text: str = "") -> str:
    """Return the endpoint for commands with a directly identifiable SSH target."""
    if command_text and not _literal_shell_command(command_text):
        return ""
    ssh = ssh_invocation(argv)
    parsed = split_ssh_command(ssh) if ssh else None
    if parsed is None or not parsed[2]:
        return ""
    target, options, _ = parsed
    match = _SSH_TARGET.fullmatch(target)
    if not match:
        return ""
    explicit_port = next((value for flag, value in reversed(options) if flag == "-p"), "")
    configured_port = next(
        (value.partition("=")[2] for flag, value in options if flag == "-o" and value.lower().startswith("port=")),
        "22",
    )
    port = explicit_port or configured_port
    if not port.isdecimal() or not 1 <= int(port) <= 65535:
        return ""
    return f"ssh://{match['host'].lower()}:{int(port)}"


def ssh_pipes_sudo_password(argv: list[str]) -> bool:
    ssh = ssh_invocation(argv)
    parsed = split_ssh_command(ssh) if ssh else None
    if not parsed:
        return False
    script = " ".join(parsed[2])
    return bool(re.search(r"\bsudo\s+(?:-[^\s;|&]+\s+)*(?:--stdin|-[a-zA-Z]*S[a-zA-Z]*)(?=\s|$)", script))


def password_ssh_invocation(argv: list[str], command_text: str) -> tuple[list[str], str] | None:
    """Prepare a direct password SSH process. Leave unrelated commands alone."""
    password_option = password_argument(argv, include_redacted=True)
    if password_option is None:
        return None
    index, password = password_option
    if password == REDACTED:
        raise ValueError("The saved SSH password is redacted. Provide the current login again or use an SSH key.")
    ssh = argv[index + 1:]
    if not ssh or Path(ssh[0]).name != "ssh":
        return None
    if command_text and not _literal_shell_command(command_text):
        raise ValueError("Use an argv array for the password SSH command, and put any separate local shell steps in a different tool call.")
    arguments = ssh[1:]
    options = []
    for name, default in (("PreferredAuthentications", "password"), ("NumberOfPasswordPrompts", "1")):
        setting = name.lower() + "="
        if not any(arg.lower().removeprefix("-o").startswith(setting) for arg in arguments):
            options.extend(("-o", f"{name}={default}"))
    return [argv[0], "-e", ssh[0], *options, *arguments], password


# OpenSSH does not accept a password embedded in its destination. Recognize
# this common way of supplying credentials in chat before the model sees it.
_INLINE_LOGIN = re.compile(
    r"(?<![\w.-])(?P<user>[a-zA-Z_][\w.-]*):(?P<password>[^\s@<>\"']+)@"
    r"(?P<host>\[[0-9a-fA-F:]+\]|[a-zA-Z0-9][a-zA-Z0-9.-]*)"
    r"(?::(?P<port>\d{1,5})(?!\d))?"
)
_SSH_TARGET = re.compile(r"(?:(?P<user>[a-zA-Z_][\w.-]*)@)?(?P<host>\[[0-9a-fA-F:]+\]|[a-zA-Z0-9][a-zA-Z0-9.-]*)")
_EXTERNAL_PORT = re.compile(r"\b(?:on|using|at)\s+port\s+(\d{1,5})(?!\d)", re.I)
SSHAddress = tuple[str, str, int]


def inline_logins(text: str) -> dict[SSHAddress, str]:
    if not re.search(r"\bssh\b", text, re.I):
        return {}
    matches = list(_INLINE_LOGIN.finditer(text))
    external_port = _EXTERNAL_PORT.search(text) if len(matches) == 1 else None
    credentials = {}
    for match in matches:
        password = match["password"]
        port = int(match["port"] or (external_port[1] if external_port else 22))
        if 1 <= port <= 65535 and password != REDACTED:
            credentials[(match["user"], match["host"].strip("[]").lower(), port)] = password
    return credentials


def mask_inline_logins(value: Any, passwords: set[str]) -> Any:
    """Remove the password segment before the model composes an SSH call."""
    if isinstance(value, str):
        def replace(match: re.Match[str]) -> str:
            if match["password"] not in passwords and match["password"] != REDACTED:
                return match[0]
            port = f":{match['port']}" if match["port"] else ""
            return f"{match['user']}@{match['host']}{port}"
        return _INLINE_LOGIN.sub(replace, value)
    if isinstance(value, (list, tuple)):
        return [mask_inline_logins(item, passwords) for item in value]
    if isinstance(value, dict):
        return {key: mask_inline_logins(item, passwords) for key, item in value.items()}
    return value


def protected_ssh_invocation(
    argv: list[str], command_text: str, credentials: dict[SSHAddress, str],
    *, user_request: str = "",
) -> tuple[list[str], SSHAddress, str] | None:
    """Select an exact user-supplied destination with a private password."""
    if not argv or (not credentials and not user_request):
        return None
    wrapper = password_argument(argv, include_redacted=True)
    ssh = ssh_invocation(argv)
    parsed = split_ssh_command(ssh) if ssh else None
    if not parsed:
        return None

    target, ssh_options, remote = parsed
    port = 22
    user = ""
    known_hosts: list[str] = []
    timeout: list[str] = []
    compatible = True
    for flag, value in ssh_options:
        if flag in {"-T", "-n", "-q", "-4", "-6"}:
            continue
        if flag == "-p":
            try:
                port = int(value)
            except ValueError:
                return None
        elif flag == "-l":
            user = value
        elif flag == "-o":
            name, _, option = value.partition("=")
            name = name.lower()
            if name == "userknownhostsfile" and Path(option).is_absolute() and not any(char.isspace() for char in option):
                known_hosts = ["-o", f"UserKnownHostsFile={option}"]
            elif name == "connecttimeout" and option.isdecimal():
                timeout = ["-o", f"ConnectTimeout={min(int(option), 60)}"]
            elif name not in {"stricthostkeychecking", "batchmode", "preferredauthentications",
                              "passwordauthentication", "pubkeyauthentication", "numberofpasswordprompts",
                              "clearallforwardings", "identitiesonly"}:
                compatible = False
        else:
            compatible = False
    target_match = _SSH_TARGET.fullmatch(target)
    if not target_match:
        return None
    user = user or target_match["user"] or ""
    address = (user, target_match["host"].strip("[]").lower(), port)
    password = credentials.get(address)
    if not password:
        if wrapper and credentials and wrapper[1] in {*credentials.values(), REDACTED}:
            raise ValueError("The supplied SSH password belongs to a different account, host, or port.")
        if not (wrapper and user_request and compatible and remote and 1 <= port <= 65535):
            return None
        candidate = wrapper[1]
        if candidate == REDACTED:
            return None
        required = [user, address[1], candidate]
        if port != 22:
            required.append(str(port))
        if not all(
            value and re.search(r"(?<![\w.-])" + re.escape(value) + r"(?![\w-]|\.\w)", user_request)
            for value in required
        ):
            return None
        password = candidate
    if not compatible or (command_text and not _literal_shell_command(command_text)):
        raise ValueError("Use one direct SSH command with argv for this password-protected destination.")
    if not remote:
        raise ValueError("Include the remote command to run using the SSH connection.")
    # Use a fresh direct connection so an SSH config alias, proxy or mux
    # cannot redirect a password approved for this exact endpoint.
    command = [
        "/usr/bin/ssh" if Path("/usr/bin/ssh").is_file() else "ssh",
        "-F", "/dev/null", "-T", "-o", "StrictHostKeyChecking=yes",
        "-o", "PreferredAuthentications=password", "-o", "PubkeyAuthentication=no",
        "-o", "NumberOfPasswordPrompts=1", "-o", "ClearAllForwardings=yes",
        *(timeout or ["-o", "ConnectTimeout=10"]), *known_hosts,
        "-p", str(port), "-l", user, "--", address[1], *remote,
    ]
    return command, address, password
