"""Store a Steam user Web API key locally without exposing it in shell history."""

import getpass
import os
import re
import tempfile
import warnings
from pathlib import Path

SECRET_DIR = Path(__file__).resolve().parents[1] / ".local" / "secrets"


def save_key(value):
    key = value.strip()
    if not re.fullmatch(r"[a-fA-F0-9]{32}", key):
        raise ValueError("Ожидается ключ Steam из 32 шестнадцатеричных символов.")
    SECRET_DIR.mkdir(mode=0o700, parents=True, exist_ok=True)
    if SECRET_DIR.is_symlink() or SECRET_DIR.stat().st_uid != os.getuid():
        raise ValueError("Каталог секретов должен принадлежать текущему пользователю.")
    SECRET_DIR.chmod(0o700)
    path = SECRET_DIR / "steam_web_api_key"
    with tempfile.NamedTemporaryFile(dir=SECRET_DIR, delete=False) as tmp:
        tmp_path = Path(tmp.name)
        try:
            tmp.write((key + "\n").encode("ascii"))
            tmp.flush()
            # The host directory is private. Compose mounts only this file for its non-root reader.
            os.fchmod(tmp.fileno(), 0o444)
            os.replace(tmp_path, path)
        finally:
            tmp_path.unlink(missing_ok=True)
    return path


if __name__ == "__main__":
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            path = save_key(getpass.getpass("Steam Web API key (ввод скрыт): "))
    except getpass.GetPassWarning:
        raise SystemExit("Откройте скрипт в интерактивном терминале для скрытого ввода.") from None
    except (ValueError, EOFError) as exc:
        raise SystemExit(str(exc) or "Ввод отменён.") from None
    print(f"Ключ сохранён в {path}")
