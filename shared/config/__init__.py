"""shared.config — runtime configuration and secrets management.

Exports the SecretProvider Protocol and the get_secret_provider() factory.
All application code that needs secrets must import from here.
"""

from shared.config.secrets import (
    AwsSecretsManagerProvider,
    EnvProvider,
    SecretNotFoundError,
    SecretProvider,
    VaultProvider,
    get_secret_provider,
)

__all__ = [
    "SecretProvider",
    "SecretNotFoundError",
    "AwsSecretsManagerProvider",
    "VaultProvider",
    "EnvProvider",
    "get_secret_provider",
]
