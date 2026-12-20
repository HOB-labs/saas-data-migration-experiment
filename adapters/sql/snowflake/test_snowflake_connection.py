"""Verify the shared key-pair Snowflake configuration without running a migration."""

import snowflake.connector
from config import SNOWFLAKE_USER, snowflake_connection_parameters


def main() -> None:
    print(f"Testing Snowflake authentication for user {SNOWFLAKE_USER}...")
    try:
        with snowflake.connector.connect(**snowflake_connection_parameters()):
            pass
    except ValueError as error:
        raise SystemExit(
            "The local private-key passphrase could not decrypt the configured key file. "
            "Re-enter the passphrase used when the key was created."
        ) from error
    except snowflake.connector.errors.Error as error:
        raise SystemExit(f"Snowflake authentication or connection failed: {error}") from error
    print("Connection successful. Snowflake accepted the configured authentication method.")


if __name__ == "__main__":
    main()
