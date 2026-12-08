"""Create the local Compose .env using only the Python standard library."""

import base64
import os
import secrets
from pathlib import Path


def main():
    directory = Path(__file__).resolve().parent
    template = (directory / ".env.example").read_text(encoding="utf-8")
    values = {
        "AIRFLOW_DB_PASSWORD": secrets.token_hex(24),
        "WAREHOUSE_PASSWORD": secrets.token_hex(24),
        "AIRFLOW_ADMIN_PASSWORD": secrets.token_urlsafe(24),
        "AIRFLOW_WEB_SECRET": secrets.token_hex(32),
        "AIRFLOW_FERNET_KEY": base64.urlsafe_b64encode(secrets.token_bytes(32)).decode(),
    }
    settings = []
    for line in template.splitlines():
        key, delimiter, _ = line.partition("=")
        if delimiter and key in values:
            line = f"{key}={values[key]}"
        settings.append(line)
    try:
        # Exclusive creation preserves credentials belonging to an existing stack.
        fd = os.open(directory / ".env", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as output:
            output.write("\n".join(settings) + "\n")
    except FileExistsError:
        print("Using existing .env")
    else:
        print("Created .env")


if __name__ == "__main__":
    main()
