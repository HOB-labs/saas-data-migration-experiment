"""Verify Snowflake using the authentication configured in nosql_to_snowflake.py."""

import ast
import os
from pathlib import Path

import snowflake.connector

MAIN_PROGRAM = Path(__file__).with_name("nosql_to_snowflake.py")
SETTING_NAMES = (
    "SF_ACCOUNT", "SF_USER", "SF_AUTHENTICATOR", "SF_PASSWORD",
    "SF_PRIVATE_KEY_FILE", "SF_ROLE",
    "SF_WAREHOUSE", "SF_DATABASE", "SF_SCHEMA",
)
BASE_REQUIRED = (
    "SF_ACCOUNT", "SF_USER", "SF_ROLE", "SF_WAREHOUSE",
    "SF_DATABASE", "SF_SCHEMA",
)


def load_main_program_settings() -> dict[str, str]:
    """Read literal settings without importing or executing the main program."""
    try:
        source = MAIN_PROGRAM.read_text(encoding="utf-8")
        module = ast.parse(source, filename=str(MAIN_PROGRAM))
    except (OSError, SyntaxError) as error:
        raise SystemExit(f"Cannot read the main program configuration: {error}") from error

    settings: dict[str, str] = {}
    for node in module.body:
        for target in getattr(node, "targets", ()):
            setting_name = getattr(target, "id", "")
            if setting_name not in SETTING_NAMES:
                continue
            try:
                value = ast.literal_eval(node.value)
            except (ValueError, TypeError) as error:
                raise SystemExit(
                    f"{setting_name} must be a quoted value in {MAIN_PROGRAM.name}."
                ) from error
            if type(value) is not str:
                raise SystemExit(
                    f"{setting_name} must be a quoted value in {MAIN_PROGRAM.name}."
                )
            settings[setting_name] = value

    authenticator = settings.get("SF_AUTHENTICATOR", "").lower()
    if authenticator not in {"externalbrowser", "user-configured", "keypair"}:
        raise SystemExit(
            "Set SF_AUTHENTICATOR in nosql_to_snowflake.py to 'externalbrowser', "
            "'user-configured', or 'keypair'."
        )

    required = list(BASE_REQUIRED)
    if authenticator == "user-configured":
        required.append("SF_PASSWORD")
    elif authenticator == "keypair":
        required.append("SF_PRIVATE_KEY_FILE")
    missing = [name for name in required if not settings.get(name)]
    if missing:
        raise SystemExit(
            "Complete the following values in the SNOWFLAKE AUTHENTICATION block of "
            f"{MAIN_PROGRAM.name}: {', '.join(missing)}"
        )
    return settings


def main() -> None:
    settings = load_main_program_settings()
    authenticator = settings["SF_AUTHENTICATOR"].lower()
    parameters = {
        "account": settings["SF_ACCOUNT"],
        "user": settings["SF_USER"],
        "role": settings["SF_ROLE"],
        "warehouse": settings["SF_WAREHOUSE"],
        "database": settings["SF_DATABASE"],
        "schema": settings["SF_SCHEMA"],
    }
    if authenticator == "externalbrowser":
        parameters["authenticator"] = "externalbrowser"
        print("Opening your browser for Snowflake authentication...")
    elif authenticator == "keypair":
        key_file = Path(settings.get("SF_PRIVATE_KEY_FILE", "")).expanduser()
        if not key_file.is_file():
            raise SystemExit(f"Private-key file was not found: {key_file}")
        parameters["private_key_file"] = str(key_file)
        passphrase = settings.get("SF_PRIVATE_KEY_FILE_PWD") or os.getenv("SNOWFLAKE_PRIVATE_KEY_FILE_PWD", "")
        if passphrase:
            parameters["private_key_file_pwd"] = passphrase
        print(f"Testing key-pair authentication for user {settings['SF_USER']}...")
    else:
        parameters["user-configured"] = settings["SF_PASSWORD"]
        print(f"Testing user-configured authentication for user {settings['SF_USER']}...")
    parameters.update({
        "login_timeout": int(os.getenv("SNOWFLAKE_LOGIN_TIMEOUT", "30")),
        "network_timeout": int(os.getenv("SNOWFLAKE_NETWORK_TIMEOUT", "60")),
        "socket_timeout": int(os.getenv("SNOWFLAKE_SOCKET_TIMEOUT", "30")),
    })

    try:
        with snowflake.connector.connect(**parameters):
            pass
    except ValueError as error:
        if authenticator == "keypair":
            raise SystemExit(
                "The private-key passphrase could not decrypt the local key file. "
                "Re-enter the passphrase used when the .p8 file was created. "
                "To verify it locally without exposing it, run: "
                "openssl pkey -in ~/.snowflake/keys/nosql_to_snowflake.p8 -check -noout"
            ) from error
        raise
    except snowflake.connector.errors.Error as error:
        raise SystemExit(f"Snowflake authentication or connection failed: {error}") from error

    print("Connection successful. Snowflake accepted the configured authentication method.")


if __name__ == "__main__":
    main()
